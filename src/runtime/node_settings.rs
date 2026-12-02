use error_stack::ResultExt as _;
use nervix_models::parse_duration_text;

use super::*;

/// A relay, processor, generator or emitter setting whose value does not parse. The node that
/// declares the setting names itself in the context its caller adds above this one.
#[derive(Debug, Error)]
pub(crate) enum NodeSettingError {
    /// The duration parser's own error is beneath.
    #[error("invalid {setting} '{value}'")]
    Duration {
        setting: NodeDurationSetting,
        value: String,
    },
    #[error("invalid {setting} '{value}': {cause}")]
    ByteSize {
        setting: NodeByteSizeSetting,
        value: String,
        cause: ubyte::Error,
    },
}

/// A duration a relay, processor, generator or emitter declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(crate) enum NodeDurationSetting {
    #[strum(serialize = "flush_each")]
    FlushEach,
    #[strum(serialize = "collect_for")]
    CollectFor,
}

/// A byte size a relay, processor, generator or emitter declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(crate) enum NodeByteSizeSetting {
    #[strum(serialize = "max_batch_size")]
    MaxBatchSize,
    #[strum(serialize = "input collection max_batch_size")]
    CollectMaxBatchSize,
}

impl Runtime {
    /// Parses one duration setting of a relay, processor, generator or emitter.
    pub(in crate::runtime) fn parse_runtime_node_duration_setting(
        setting: NodeDurationSetting,
        value: &str,
    ) -> error_stack::Result<Duration, NodeSettingError> {
        parse_duration_text(value).change_context_lazy(|| NodeSettingError::Duration {
            setting,
            value: value.to_string(),
        })
    }

    /// Parses one byte size setting of a relay, processor, generator or emitter.
    fn parse_runtime_node_byte_size(
        setting: NodeByteSizeSetting,
        value: &str,
    ) -> error_stack::Result<u64, NodeSettingError> {
        match value.parse::<ubyte::ByteUnit>() {
            Ok(size) => Ok(size.as_u64()),
            Err(cause) => Err(Report::new(NodeSettingError::ByteSize {
                setting,
                value: value.to_string(),
                cause,
            })),
        }
    }

    /// Parses the flush policy a route or emitter declares. The node that declares it names
    /// itself in the context it adds above a failure.
    pub(in crate::runtime) fn parse_runtime_node_flush_policy(
        policy: &FlushPolicy,
        immediate_minimum: Duration,
    ) -> error_stack::Result<RuntimeFlushPolicy, NodeSettingError> {
        let FlushPolicy::Each {
            interval,
            max_batch_size,
        } = policy
        else {
            return Ok(RuntimeFlushPolicy::Immediate {
                minimum: immediate_minimum,
            });
        };
        let interval =
            Self::parse_runtime_node_duration_setting(NodeDurationSetting::FlushEach, interval)?;
        let max_batch_size =
            Self::parse_runtime_node_byte_size(NodeByteSizeSetting::MaxBatchSize, max_batch_size)?;
        Ok(RuntimeFlushPolicy::Each {
            interval,
            max_batch_size,
        })
    }

    /// Parses the input collection policy a node declares, when it declares one.
    pub(in crate::runtime) fn parse_runtime_node_input_collect_policy(
        policy: Option<&nervix_models::InputCollectPolicy>,
    ) -> error_stack::Result<Option<RuntimeInputCollectPolicy>, NodeSettingError> {
        let Some(policy) = policy else {
            return Ok(None);
        };
        let interval = Self::parse_runtime_node_duration_setting(
            NodeDurationSetting::CollectFor,
            &policy.collect_for,
        )?;
        let max_batch_size = match policy.max_batch_size.as_deref() {
            Some(max_batch_size) => Some(Self::parse_runtime_node_byte_size(
                NodeByteSizeSetting::CollectMaxBatchSize,
                max_batch_size,
            )?),
            None => None,
        };
        Ok(Some(RuntimeInputCollectPolicy {
            interval,
            max_batch_size,
        }))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn runtime_duration_parsers_say_why_text_names_no_duration() {
        for (value, why) in [
            ("oops", "expected number at 0"),
            (
                TOO_LONG_DURATION_TEXT,
                "it is longer than a duration can be",
            ),
        ] {
            let error =
                Runtime::parse_runtime_node_duration_setting(NodeDurationSetting::FlushEach, value)
                    .expect_err("the flush interval names no duration");
            assert!(
                matches!(
                    error.current_context(),
                    NodeSettingError::Duration {
                        setting: NodeDurationSetting::FlushEach,
                        value: invalid,
                    } if invalid == value
                ),
                "{error:?}"
            );
            assert_eq!(
                format!("{error:#}"),
                format!("invalid flush_each '{value}': {why}")
            );
        }
    }

    #[test]
    fn node_flush_and_collection_policies_name_the_setting_that_does_not_parse() {
        assert_eq!(
            Runtime::parse_runtime_node_flush_policy(
                &FlushPolicy::Immediate,
                nervix_models::DataPlaneSettings::default().immediate_flush_minimum()
            )
            .expect("an immediate flush has nothing to parse"),
            RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum()
            }
        );
        assert_eq!(
            Runtime::parse_runtime_node_flush_policy(
                &FlushPolicy::Each {
                    interval: "250ms".to_string(),
                    max_batch_size: "1KiB".to_string(),
                },
                nervix_models::DataPlaneSettings::default().immediate_flush_minimum()
            )
            .expect("a valid cadence parses"),
            RuntimeFlushPolicy::Each {
                interval: Duration::from_millis(250),
                max_batch_size: 1024,
            }
        );
        let error = Runtime::parse_runtime_node_flush_policy(
            &FlushPolicy::Each {
                interval: "250ms".to_string(),
                max_batch_size: "lots".to_string(),
            },
            nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
        )
        .expect_err("the batch size names no size");
        assert!(
            matches!(
                error.current_context(),
                NodeSettingError::ByteSize {
                    setting: NodeByteSizeSetting::MaxBatchSize,
                    value,
                    ..
                } if value == "lots"
            ),
            "{error:?}"
        );
        assert!(
            format!("{error:#}").starts_with("invalid max_batch_size 'lots': "),
            "{error:#}"
        );

        assert_eq!(
            Runtime::parse_runtime_node_input_collect_policy(None)
                .expect("an absent collection policy has nothing to parse"),
            None
        );
        let collect =
            |collect_for: &str, max_batch_size: Option<&str>| nervix_models::InputCollectPolicy {
                collect_for: collect_for.to_string(),
                max_batch_size: max_batch_size.map(str::to_string),
            };
        assert_eq!(
            Runtime::parse_runtime_node_input_collect_policy(Some(&collect("1s", Some("2KiB"))))
                .expect("a valid collection policy parses"),
            Some(RuntimeInputCollectPolicy {
                interval: Duration::from_secs(1),
                max_batch_size: Some(2048),
            })
        );
        let error = Runtime::parse_runtime_node_input_collect_policy(Some(&collect("oops", None)))
            .expect_err("the collection interval names no duration");
        assert!(
            matches!(
                error.current_context(),
                NodeSettingError::Duration {
                    setting: NodeDurationSetting::CollectFor,
                    ..
                }
            ),
            "{error:?}"
        );
        let error =
            Runtime::parse_runtime_node_input_collect_policy(Some(&collect("1s", Some("lots"))))
                .expect_err("the collection batch size names no size");
        assert!(
            format!("{error:#}").starts_with("invalid input collection max_batch_size 'lots': "),
            "{error:#}"
        );
    }
}
