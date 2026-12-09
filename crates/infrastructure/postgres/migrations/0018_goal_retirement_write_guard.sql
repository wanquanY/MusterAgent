-- Goal retirement write guard (expand-only).
--
-- Standing Goal, Goal Pursuit/Evaluation, Goal inputs/sources and Owner Goals
-- were retired on 2026-12-09. Their tables and rows stay for historical reads;
-- no Runtime owner writes them any more. This migration makes that a database
-- invariant: every INSERT or UPDATE fails with `goal_retired` (SQLSTATE 55000,
-- object_not_in_prerequisite_state; never retryable).
--
-- DELETE stays allowed: privacy erasure, account deletion
-- (agent.owner_event_subscriptions / owner_source_input_receipts) and
-- ON DELETE CASCADE from conversations or parent Goal rows must keep working.
-- No foreign key into these tables uses SET NULL/SET DEFAULT or ON UPDATE
-- CASCADE, so no retained referential action needs an UPDATE.

CREATE FUNCTION runtime.reject_retired_goal_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'goal_retired' USING ERRCODE='55000',
  DETAIL=format('%I.%I is a retired Goal table and accepts no %s', TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_OP);
END $$;

DO $$
DECLARE
 retired TEXT;
BEGIN
 FOREACH retired IN ARRAY ARRAY[
  'runtime.standing_goals',
  'runtime.goal_pursuits',
  'runtime.goal_evaluations',
  'runtime.goal_evaluation_claims',
  'runtime.goal_evaluation_evidence',
  'runtime.goal_evaluation_health',
  'runtime.goal_evaluation_proposals',
  'runtime.goal_evaluation_proposal_evidence',
  'runtime.goal_inputs',
  'runtime.goal_processing_rules',
  'runtime.goal_run_processing_rules',
  'runtime.goal_wake_signals',
  'runtime.goal_wake_deliveries',
  'runtime.goal_deletions',
  'runtime.goal_result_review_retirements',
  'runtime.goal_review_retirement_scans',
  'agent.goal_source_bindings',
  'agent.owner_goal_draft_registrations',
  'agent.owner_goal_setup_deliveries',
  'agent.owner_event_subscriptions',
  'agent.owner_source_input_receipts',
  'projection.conversation_catalog_pursuit_runs'
 ] LOOP
  EXECUTE format(
   'CREATE TRIGGER goal_retired_write_guard BEFORE INSERT OR UPDATE ON %s
    FOR EACH ROW EXECUTE FUNCTION runtime.reject_retired_goal_write()',
   retired
  );
 END LOOP;
END $$;

-- An Owner Goal execution session can no longer be created, and no existing
-- session can become one. Existing Goal session rows stay readable and
-- deletable; other subjects are untouched.
CREATE FUNCTION agent.reject_retired_goal_session() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.subject_kind='goal' AND (TG_OP='INSERT' OR OLD.subject_kind IS DISTINCT FROM 'goal') THEN
  RAISE EXCEPTION 'goal_retired' USING ERRCODE='55000',
   DETAIL='agent.dialogue_sessions accepts no new Goal subject';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER goal_retired_session_guard BEFORE INSERT OR UPDATE OF subject_kind
 ON agent.dialogue_sessions
 FOR EACH ROW EXECUTE FUNCTION agent.reject_retired_goal_session();
