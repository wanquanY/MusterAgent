//! Assemble the frozen execution/source material independently of fresh Dialogue facts.
//!
//! Reads run in a few concurrent stages: the folded Ledger and other
//! fact-independent reads; then every structure read the folded facts allow;
//! then the baseline decision; then hydration of only what the request uses;
//! then the reads that depend on hydrated entries or the selected baseline.
use super::history_selection::HistoryOutline;
use super::measured_usage::MeasuredUsageSource;
use super::*;
use musteragent_context::{ContextBaselineAdmission, ContextBaselineCandidate};

impl PostgresContextMaterialSource {
    pub(super) fn load_material_for_source<'a>(
        &'a self,
        input: &'a ContextPlanInput,
        source: RunSource,
        dialogue_window: Option<DialogueContextWindow>,
        admission: Option<&'a dyn ContextBaselineAdmission>,
    ) -> musteragent_runtime_contract::ApplicationFuture<
        'a,
        Result<ContextMaterial, PostgresContextMaterialError>,
    > {
        // Keep the materialization state machine off callers' stack frames.
        // Bounded concurrency must not multiply large nested async frames.
        Box::pin(async move {
            let run_id = source.run_context.run_id;
            let tenant_id = source.run_context.tenant_id;
            let runtime_snapshot: &musteragent_runtime_snapshot::RuntimeSnapshotContent =
                &source.snapshot;
            let ledger_cutoff = ConversationSeq::new(source.ledger_cutoff)
                .map_err(|_| PostgresContextMaterialError::CorruptState)?;
            let source_selector = source_selection::selector(
                &source.run_context,
                source.visibility,
                runtime_snapshot.context_policy.effective_source_selection(),
            );
            let isolated = source_selector.policy
                != musteragent_runtime_snapshot::ContextSourceSelectionPolicy::LegacyAdmissionV1;
            // Independent reads share the already frozen Run/cut. Keep fan-out
            // bounded; each reader releases its connection before further I/O.
            let (
                mut facts,
                next_assistant_response_ordinal,
                resolved,
                plan_selection,
                model_action_rejection,
            ) = slow_stage(
                run_id,
                "material_ledger",
                Box::pin(async {
                    tokio::try_join!(
                        Self::load_ledger_facts_on(
                            &self.pool,
                            self.ledger_decoder.as_ref(),
                            tenant_id,
                            source.run_context.conversation_id,
                            source_selector,
                            source.ledger_cutoff,
                        ),
                        load_next_assistant_response_ordinal(
                            &self.pool,
                            &source.run_context,
                            source.ledger_cutoff,
                        ),
                        async {
                            musteragent_runtime_snapshot::application_catalog::resolve_tool_catalog(
                                runtime_snapshot,
                                self.application_catalogs.as_deref(),
                            )
                            .await
                            .map_err(application_material_error)
                        },
                        self.observe_plan_selection(input, &source, dialogue_window.as_ref()),
                        self.load_model_action_rejection(tenant_id, run_id, ledger_cutoff),
                    )
                }),
            )
            .await?;
            if source.run_context.activity_kind == ActivityKind::Evaluation {
                // Keep the evaluator's own durable history while excluding sibling
                // execution transcripts; source evidence enters through its envelope.
                facts
                    .messages
                    .retain(|_, message| message.source_run_id == Some(source.run_context.run_id));
                facts
                    .model_completions
                    .retain(|_, completion| completion.run_id == Some(source.run_context.run_id));
            }
            let active_branch_id = facts.active_branch_id;
            runtime_snapshot
                .validate_resolved_tool_catalog(&resolved.catalog)
                .map_err(|_| PostgresContextMaterialError::CorruptState)?;
            let (mut exposed_tool_keys, mut disclosed_skill_refs) =
                discovery_projection(runtime_snapshot, &facts, &resolved.catalog)?;
            let evaluation = source.run_context.activity_kind == ActivityKind::Evaluation
                && runtime_snapshot.uses_closed_evaluation_profile();
            let tool_policy = if evaluation {
                exposed_tool_keys.clear();
                disclosed_skill_refs.clear();
                ContextToolPolicy::DenyAll
            } else {
                ContextToolPolicy::SnapshotDiscovery
            };
            let has_run_local_message = facts
                .messages
                .values()
                .any(|message| message.source_run_id == Some(source.run_context.run_id));
            let retry_stimulus_record_id = facts
                .retry_source_message_id
                .map(|id| {
                    facts
                        .messages
                        .get(&id)
                        .filter(|message| message.role == CanonicalRole::User)
                        .map(|message| message.record_id)
                        .ok_or(PostgresContextMaterialError::CorruptStateAt(
                            "retry_stimulus",
                        ))
                })
                .transpose()?;
            // A stimulus whose message left the visible set (retraction,
            // evaluation isolation) drops its consumption cut with it.
            let consumed_stimulus_cuts: Vec<_> = std::mem::take(&mut facts.consumed_control_cuts)
                .into_iter()
                .filter_map(|(message_id, (consumed_sequence, kind))| {
                    facts
                        .messages
                        .get(&message_id)
                        .map(|message| ConsumedStimulusCut {
                            stimulus_record_id: message.record_id,
                            consumed_sequence,
                            kind,
                        })
                })
                .collect();
            let pending_native_reply = provenance::pending_native_reply(
                source.run_context.activity_kind,
                source.run_context.run_id,
                &runtime_snapshot.prompt.sections,
                &facts,
            );
            let delegation_input = if source.run_context.activity_kind == ActivityKind::Delegation {
                Some(
                    facts
                        .delegation_input
                        .take()
                        .ok_or(PostgresContextMaterialError::NoModelInput)?,
                )
            } else {
                None
            };
            let coordination_input =
                if source.run_context.activity_kind == ActivityKind::Coordination {
                    Some(
                        facts
                            .coordination_input
                            .take()
                            .ok_or(PostgresContextMaterialError::NoModelInput)?,
                    )
                } else {
                    None
                };
            let standing_goal_input =
                if source.run_context.activity_kind == ActivityKind::Automation {
                    if let Some(goal_input) = facts.standing_goal_input.take() {
                        Some(goal_input)
                    } else if !has_run_local_message {
                        return Err(PostgresContextMaterialError::NoModelInput);
                    } else {
                        None
                    }
                } else {
                    None
                };
            let judge_input = if evaluation {
                Some(
                    facts
                        .standing_goal_judge_input
                        .take()
                        .ok_or(PostgresContextMaterialError::NoModelInput)?,
                )
            } else {
                None
            };
            let (
                (prompt_sections, disclosed_skills, memories, instincts, execution_plan),
                (
                    assistant_origins,
                    exchange_sources,
                    interrupted,
                    dialogue_entries,
                    delegation_entry,
                    coordination_entry,
                    goal_entry,
                    judge_entry,
                    delegation_reports,
                ),
                usage_anchor,
            ) = slow_stage(
                run_id,
                "material_sources",
                Box::pin(async {
                    tokio::try_join!(
                        async {
                            tokio::try_join!(
                                self.materialize_contents(
                                    tenant_id,
                                    runtime_snapshot
                                        .prompt
                                        .sections
                                        .iter()
                                        .map(|section| &section.content_ref),
                                ),
                                self.materialize_skills(
                                    tenant_id,
                                    &runtime_snapshot.skills,
                                    &disclosed_skill_refs,
                                ),
                                self.materialize_memories(
                                    tenant_id,
                                    run_id,
                                    &runtime_snapshot.memory.selected,
                                ),
                                self.materialize_instincts(tenant_id, &runtime_snapshot.instincts),
                                self.materialize_execution_plan(tenant_id, run_id),
                            )
                        },
                        async {
                            tokio::try_join!(
                                load_assistant_origins(&self.pool, tenant_id, &facts),
                                self.load_tool_exchange_sources(
                                    tenant_id,
                                    source.run_context.conversation_id,
                                    &facts,
                                    pending_native_reply,
                                ),
                                self.materialize_interrupted_exchanges(tenant_id, &facts),
                                self.materialize_dialogue_history(input, dialogue_window.as_ref()),
                                async {
                                    match delegation_input {
                                        Some(input) => self
                                            .materialize_delegation_input(tenant_id, input)
                                            .await
                                            .map(Some),
                                        None => Ok(None),
                                    }
                                },
                                async {
                                    match coordination_input {
                                        Some(input) => self
                                            .materialize_coordination_input(tenant_id, input)
                                            .await
                                            .map(Some),
                                        None => Ok(None),
                                    }
                                },
                                async {
                                    match standing_goal_input {
                                        Some(input) => self
                                            .materialize_standing_goal_input(tenant_id, input)
                                            .await
                                            .map(Some),
                                        None => Ok(None),
                                    }
                                },
                                async {
                                    match judge_input {
                                        Some(input) => self
                                            .materialize_standing_goal_judge_input(tenant_id, input)
                                            .await
                                            .map(Some),
                                        None => Ok(None),
                                    }
                                },
                                self.delegation_report_history(
                                    &source.run_context,
                                    source.ledger_cutoff,
                                    &facts,
                                ),
                            )
                        },
                        async {
                            if isolated {
                                Ok(None)
                            } else {
                                self.load_usage_anchor(tenant_id, &facts).await
                            }
                        },
                    )
                }),
            )
            .await?;
            // Entries every request hydrates: public history pages, reconstructed
            // interrupted batches, approval observations, and special activity inputs.
            let mut attachment_display_names = dialogue_entries.attachment_display_names;
            attachment_display_names.extend(facts.attachment_display_names.clone());
            let mut hydrated = dialogue_entries.entries;
            hydrated.extend(interrupted.entries);
            hydrated.extend(delegation_reports);
            for entry in facts.approval_observations.entries() {
                let mut reachable = true;
                for id in &entry.source_record_ids {
                    reachable &= facts.record_reachable_from(*id, facts.active_branch_id)?;
                }
                if reachable {
                    hydrated.push(entry.clone());
                }
            }
            hydrated.extend(delegation_entry);
            hydrated.extend(coordination_entry);
            hydrated.extend(goal_entry);
            hydrated.extend(judge_entry);
            let mut excluded_assistant_content = exchange_sources.assistant_content_ids.clone();
            excluded_assistant_content.extend(interrupted.assistant_content_ids);
            let outline = HistoryOutline::new(
                &facts.messages,
                &exchange_sources,
                &excluded_assistant_content,
                &facts.model_completions,
                &assistant_origins,
            );
            let sequences = hydrated
                .iter()
                .map(|entry| entry.source_sequence)
                .chain(outline.outlines.iter().map(|entry| entry.source_sequence));
            let source_seq_from = sequences
                .clone()
                .min()
                .ok_or(PostgresContextMaterialError::NoModelInput)?;
            let source_seq_to = sequences
                .max()
                .ok_or(PostgresContextMaterialError::NoModelInput)?;
            let previous_context = slow_stage(
                run_id,
                "material_previous_plan",
                Box::pin(
                    self.load_previous_plan(
                        tenant_id,
                        source.run_context.conversation_id,
                        run_id,
                        super::baseline::PlanPredecessor {
                            next_iteration: input.next_iteration,
                            source_seq_to,
                            same_iteration_predecessor: plan_selection
                                .lineage
                                .and_then(|l| l.predecessor)
                                .map(|p| p.snapshot_id),
                        },
                        &facts,
                    ),
                ),
            )
            .await?
            .map(|plan| MaterializedContextBaseline {
                snapshot_id: plan.snapshot_id,
                source_seq_to: plan.source_seq_to,
                retained_record_ids: plan.retained_record_ids,
                summary: plan.summary,
            });
            let required = BTreeSet::new();
            let selection = outline.select(
                admission,
                previous_context
                    .as_ref()
                    .map(|baseline| ContextBaselineCandidate {
                        runtime_snapshot,
                        run_id,
                        admitted_sequence: source.visibility.admitted_sequence,
                        retry_stimulus_record_id,
                        consumed_stimulus_cuts: &consumed_stimulus_cuts,
                        model_action_rejection: model_action_rejection.as_ref(),
                        continuation_source_invocation_id: input.continuation_source_invocation_id,
                        baseline,
                        hydrated: &hydrated,
                        outlines: &outline.outlines,
                    }),
                &required,
            )?;
            let messages = selection.messages(
                std::mem::take(&mut facts.messages),
                &excluded_assistant_content,
            );
            let (mut entries, tool_exchanges) = slow_stage(
                run_id,
                "material_hydration",
                Box::pin(async {
                    tokio::try_join!(
                        self.materialize_messages(
                            tenant_id,
                            messages,
                            &excluded_assistant_content,
                            &facts.model_completions,
                            &assistant_origins,
                        ),
                        self.hydrate_tool_exchanges(
                            tenant_id,
                            exchange_sources,
                            selection.exchange_flags(),
                            &assistant_origins,
                        ),
                    )
                }),
            )
            .await?;
            let omitted_entries = selection.omitted(outline);
            entries.extend(hydrated);
            entries.extend(tool_exchanges.entries);
            entries.sort_by_key(|entry| entry.presentation_order);
            ensure_entry_provenance(&entries)?;
            let measured_source = MeasuredUsageSource::latest(&source.run_context, &entries);
            let measured_usage_policy = musteragent_runtime_snapshot::uses_measured_context_usage(
                runtime_snapshot
                    .context_policy
                    .compaction_policy_ref
                    .as_str(),
            );
            let (
                (),
                measured_usage,
                resolved_tools,
                rejected_sizes,
                derived_source_run_id,
                delegation_completions,
            ) = slow_stage(
                run_id,
                "material_views",
                Box::pin(async {
                    tokio::try_join!(
                        self.project_public_delivery_refs(
                            &source.run_context,
                            runtime_snapshot,
                            &mut entries,
                        ),
                        async {
                            if measured_usage_policy {
                                self.load_measured_usage(
                                    &source.run_context,
                                    measured_source,
                                    previous_context.as_ref(),
                                    facts
                                        .model_recovery
                                        .and_then(|id| assistant_origins.get(&id)),
                                )
                                .await
                            } else {
                                Ok(None)
                            }
                        },
                        async {
                            musteragent_context::resolve_context_tools(
                                runtime_snapshot,
                                &resolved,
                                self.application_catalogs.as_deref(),
                                &exposed_tool_keys,
                            )
                            .await
                            .map_err(application_material_error)
                        },
                        self.rejected_request_bytes(
                            &source.run_context,
                            facts.context_capacity_exceeded,
                            facts.primary_invocation_id,
                        ),
                        self.derived_source(&source.run_context),
                        self.delegation_completions(&source.run_context),
                    )
                }),
            )
            .await?;
            let (image_renditions, mut rendition_refs) =
                if let Some(renditions) = &self.image_renditions {
                    let loaded = musteragent_context::load_context_image_renditions(
                        renditions.as_ref(),
                        tenant_id,
                        &entries,
                        musteragent_context::RenditionLoadMode::CurrentRunOnly {
                            run_id: source.run_context.run_id,
                            admitted_sequence: source.visibility.admitted_sequence,
                        },
                        self.image_rendition_backfill.as_ref(),
                    )
                    .await
                    .map_err(|error| match error {
                        musteragent_runtime_content::ModelImageRenditionError::SourceCorrupt => {
                            PostgresContextMaterialError::CorruptStateAt(
                                "model_image_renditions_source",
                            )
                        }
                        musteragent_runtime_content::ModelImageRenditionError::NotFound => {
                            PostgresContextMaterialError::Content(
                                musteragent_runtime_content::ContentStoreError::NotFound,
                            )
                        }
                        musteragent_runtime_content::ModelImageRenditionError::Unauthorized => {
                            PostgresContextMaterialError::Content(
                                musteragent_runtime_content::ContentStoreError::Unauthorized,
                            )
                        }
                        musteragent_runtime_content::ModelImageRenditionError::Unavailable
                        | musteragent_runtime_content::ModelImageRenditionError::Corrupt => {
                            PostgresContextMaterialError::Content(
                                musteragent_runtime_content::ContentStoreError::Unavailable,
                            )
                        }
                    })?;
                    (loaded.renditions, loaded.extra_refs)
                } else {
                    (BTreeMap::new(), Vec::new())
                };
            let mut source_content_refs = tool_exchanges.current_replay_refs;
            source_content_refs.append(&mut rendition_refs);
            source_content_refs.sort_by(|left, right| left.content_id.cmp(&right.content_id));
            Ok(ContextMaterial {
                derived_source_run_id,
                superseding_control_id: source.superseding_control_id,
                resolved_tools,
                agent_instructions: None,
                desktop_source_host: None,
                dialogue_approval_context: None,
                dialogue_execution_context: None,
                plan_selection: Some(plan_selection),
                // `load_recorded` merges these with every reference this load read.
                source_content_refs,
                image_renditions,
                attachment_display_names,
                run_context: source.run_context,
                admitted_sequence: source.visibility.admitted_sequence,
                retry_stimulus_record_id,
                consumed_stimulus_cuts,
                runtime_snapshot: Arc::unwrap_or_clone(source.snapshot),
                tool_policy,
                exposed_tool_keys,
                prompt_sections,
                disclosed_skills,
                memories,
                instincts,
                execution_plan,
                delegation_completions,
                model_action_rejection,
                context_capacity_exceeded: facts.context_capacity_exceeded,
                context_capacity_cause: facts.context_capacity_cause,
                inline_content_unavailable: facts.inline_content_unavailable,
                model_recovery: facts.model_recovery,
                rejected_request_bytes: rejected_sizes.rejected_request_bytes,
                rejected_encoded_body_bytes: rejected_sizes.rejected_encoded_body_bytes,
                run_request_too_large_rejected_bytes: rejected_sizes
                    .run_request_too_large_rejected_bytes,
                measured_usage,
                entries,
                omitted_entries,
                next_assistant_response_ordinal,
                usage_anchor,
                previous_context,
                active_branch_id,
                ledger_cutoff,
                source_seq_from,
                source_seq_to,
            })
        })
    }

    async fn observe_plan_selection(
        &self,
        input: &ContextPlanInput,
        source: &RunSource,
        dialogue_window: Option<&DialogueContextWindow>,
    ) -> Result<musteragent_context::ContextPlanSelection, PostgresContextMaterialError> {
        crate::context_plan::lifecycle::observe(
            &mut *self.pool.acquire().await?,
            source.run_context.tenant_id,
            source.run_context.run_id,
            input.next_iteration,
            ConversationSeq::new(source.ledger_cutoff)
                .map_err(|_| PostgresContextMaterialError::CorruptState)?,
            ConversationSeq::new(source.observed_ledger_head)
                .map_err(|_| PostgresContextMaterialError::CorruptState)?,
            // An unfinished, governed dialogue history page is sealed independently
            // of later runtime steering. Primary planning must first finish that page.
            ConversationSeq::new(if dialogue_window.as_ref().is_some_and(|w| !w.complete()) {
                source.ledger_cutoff
            } else {
                source.observed_ledger_head
            })
            .map_err(|_| PostgresContextMaterialError::CorruptState)?,
        )
        .await
        .map_err(|error| match error {
            crate::PostgresContextPlanError::Database(error) => {
                PostgresContextMaterialError::Database(error)
            }
            crate::PostgresContextPlanError::SourceChanged => {
                PostgresContextMaterialError::StaleFence
            }
            _ => PostgresContextMaterialError::CorruptState,
        })
    }
}
