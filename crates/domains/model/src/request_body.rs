use musteragent_identity::DottedKey;
use thiserror::Error;

use crate::{ModelParameter, ModelRoute};

/// Minimum allowed signed `request.max_body_bytes` (1 MiB).
pub const MIN_MAX_REQUEST_BODY_BYTES: u64 = 1024 * 1024;
/// Default request body limit used when `request.max_body_bytes` is absent from
/// a signed route (unconfigured default or a snapshot frozen before the key was
/// emitted): 16 MiB.
pub const DEFAULT_MAX_REQUEST_BODY_BYTES: u64 = 16 * 1024 * 1024;
/// Maximum allowed signed `request.max_body_bytes` (512 MiB).
pub const MAX_MAX_REQUEST_BODY_BYTES: u64 = 512 * 1024 * 1024;
/// Signed route parameter key owned by the Runtime for wire request body bounds.
pub const MAX_REQUEST_BODY_BYTES_PARAMETER: &str = "request.max_body_bytes";

/// Admission-frozen serialized HTTP request body limit for one provider route.
///
/// `request.max_body_bytes` is optional. When absent, Runtime applies
/// [`DEFAULT_MAX_REQUEST_BODY_BYTES`] (16 MiB). When present, it must be an
/// integer within `[1 MiB, 512 MiB]`.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct RequestBodyProfile {
    pub max_body_bytes: u64,
}

impl RequestBodyProfile {
    #[must_use]
    pub const fn defaults() -> Self {
        Self {
            max_body_bytes: DEFAULT_MAX_REQUEST_BODY_BYTES,
        }
    }

    /// Parses and validates `request.max_body_bytes` from a signed `ModelRoute`.
    pub fn from_route(route: &ModelRoute) -> Result<Self, RequestBodyProfileError> {
        let key = DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER)
            .map_err(|_| RequestBodyProfileError::InvalidParameter)?;
        match route.parameters.get(&key) {
            None => Ok(Self::defaults()),
            Some(ModelParameter::Int(value)) => {
                let bytes =
                    u64::try_from(*value).map_err(|_| RequestBodyProfileError::OutOfRange)?;
                let profile = Self {
                    max_body_bytes: bytes,
                };
                profile.validate()?;
                Ok(profile)
            }
            Some(
                ModelParameter::Bool(_) | ModelParameter::Double(_) | ModelParameter::String(_),
            ) => Err(RequestBodyProfileError::InvalidParameter),
        }
    }

    pub fn validate(self) -> Result<(), RequestBodyProfileError> {
        if !(MIN_MAX_REQUEST_BODY_BYTES..=MAX_MAX_REQUEST_BODY_BYTES).contains(&self.max_body_bytes)
        {
            return Err(RequestBodyProfileError::OutOfRange);
        }
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Error)]
pub enum RequestBodyProfileError {
    #[error("request body limit parameter must be an integer")]
    InvalidParameter,
    #[error("request body limit parameter is outside Runtime bounds (1 MiB..=512 MiB)")]
    OutOfRange,
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::NonZeroU64;

    use musteragent_identity::{DottedKey, VersionedKey};

    use crate::{
        ApiFormat, ModelContractError, ModelEntryId, ModelParameter, ModelProviderId, ModelRoute,
        PricingVersionRef, ProviderStatePolicy,
    };

    use super::{
        DEFAULT_MAX_REQUEST_BODY_BYTES, MAX_MAX_REQUEST_BODY_BYTES,
        MAX_REQUEST_BODY_BYTES_PARAMETER, MIN_MAX_REQUEST_BODY_BYTES, RequestBodyProfile,
        RequestBodyProfileError,
    };

    fn route() -> ModelRoute {
        ModelRoute {
            route_ref: VersionedKey::new("registry.chat@1").expect("route"),
            resolved_model_key: "chat-model".to_owned(),
            model_provider_id: "019fa6de-38fd-7000-8000-000000000311"
                .parse::<ModelProviderId>()
                .expect("provider"),
            model_entry_id: "019fa6de-38fd-7000-8000-000000000312"
                .parse::<ModelEntryId>()
                .expect("entry"),
            api_format: ApiFormat::OpenAiResponses,
            adapter_version: VersionedKey::new("openai.responses-adapter@1").expect("adapter"),
            protocol_version: VersionedKey::new("openai.responses@1").expect("protocol"),
            context_window: NonZeroU64::new(32_768).expect("context"),
            max_output_tokens: NonZeroU64::new(4_096).expect("output"),
            capabilities: BTreeSet::new(),
            parameters: BTreeMap::new(),
            fallback_route_refs: Vec::new(),
            pricing_version_ref: PricingVersionRef::new("catalog:chat.price@1").expect("pricing"),
            provider_state_policy: ProviderStatePolicy::Stateless,
        }
    }

    fn key() -> DottedKey {
        DottedKey::new(MAX_REQUEST_BODY_BYTES_PARAMETER).expect("key")
    }

    #[test]
    fn absent_parameter_defaults_to_16_mib() {
        let route = route();
        assert_eq!(DEFAULT_MAX_REQUEST_BODY_BYTES, 16 * 1024 * 1024);
        assert_eq!(
            RequestBodyProfile::from_route(&route),
            Ok(RequestBodyProfile {
                max_body_bytes: DEFAULT_MAX_REQUEST_BODY_BYTES,
            })
        );
        assert_eq!(route.validate(), Ok(()));
    }

    #[test]
    fn accepts_valid_values_and_both_inclusive_bounds() {
        for bytes in [
            MIN_MAX_REQUEST_BODY_BYTES,
            32 * 1024 * 1024,
            MAX_MAX_REQUEST_BODY_BYTES,
        ] {
            let mut route = route();
            route.parameters.insert(
                key(),
                ModelParameter::Int(i64::try_from(bytes).expect("fits i64")),
            );
            assert_eq!(
                RequestBodyProfile::from_route(&route),
                Ok(RequestBodyProfile {
                    max_body_bytes: bytes,
                })
            );
            assert_eq!(route.validate(), Ok(()));
        }
    }

    #[test]
    fn rejects_out_of_range_values_as_typed_route_contract_error() {
        for value in [
            -1_i64,
            0,
            i64::try_from(MIN_MAX_REQUEST_BODY_BYTES - 1).expect("fits i64"),
            i64::try_from(MAX_MAX_REQUEST_BODY_BYTES + 1).expect("fits i64"),
        ] {
            let mut route = route();
            route.parameters.insert(key(), ModelParameter::Int(value));
            assert_eq!(
                RequestBodyProfile::from_route(&route),
                Err(RequestBodyProfileError::OutOfRange),
                "value={value}"
            );
            assert_eq!(
                route.validate(),
                Err(ModelContractError::InvalidRequestBodyProfile),
                "value={value}"
            );
        }
    }

    #[test]
    fn rejects_non_integer_parameter_values() {
        for value in [
            ModelParameter::Bool(true),
            ModelParameter::Double(16_777_216.0),
            ModelParameter::String("16777216".to_owned()),
        ] {
            let mut route = route();
            route.parameters.insert(key(), value.clone());
            assert_eq!(
                RequestBodyProfile::from_route(&route),
                Err(RequestBodyProfileError::InvalidParameter),
                "value={value:?}"
            );
            assert_eq!(
                route.validate(),
                Err(ModelContractError::InvalidRequestBodyProfile),
                "value={value:?}"
            );
        }
    }
}
