use crate::duck::BindInfo;
use google_cloud_spanner::model::request_options::Priority;
use google_cloud_spanner::transaction::TimestampBound;

use crate::config;
use crate::connection::ConnectionProfile;

/// Configuration for Spanner read timestamp bounds.
///
/// Constructed from named parameters in bind() and converted to
/// `TimestampBound` at query/read execution time.
#[derive(Clone)]
pub enum TimestampBoundConfig {
    ExactStaleness { secs: u64 },
    MaxStaleness { secs: u64 },
    ReadTimestamp { seconds: i64, nanos: i32 },
    MinReadTimestamp { seconds: i64, nanos: i32 },
}

impl TimestampBoundConfig {
    pub fn to_timestamp_bound(&self) -> TimestampBound {
        match self {
            Self::ExactStaleness { secs } => {
                TimestampBound::exact_staleness(std::time::Duration::from_secs(*secs))
            }
            Self::MaxStaleness { secs } => {
                TimestampBound::max_staleness(std::time::Duration::from_secs(*secs))
            }
            Self::ReadTimestamp { seconds, nanos } => {
                TimestampBound::read_timestamp(wkt::Timestamp::clamp(*seconds, *nanos))
            }
            Self::MinReadTimestamp { seconds, nanos } => {
                TimestampBound::min_read_timestamp(wkt::Timestamp::clamp(*seconds, *nanos))
            }
        }
    }
}

/// Get a named string parameter, returning None if absent, NULL, or empty string.
///
/// Empty strings are treated as absent so macro-generated `NULL` literals (`''`) do not
/// override config fallbacks. An explicit `project := ''` is therefore ignored.
pub fn get_named_string(bind: &BindInfo, name: &str) -> Option<String> {
    bind.get_named_parameter(name)
        .filter(|v| !v.is_null())
        .map(|v| v.to_string())
        .filter(|s| !s.is_empty())
}

/// Get a named integer parameter, returning None if absent or NULL.
pub fn get_named_int64(bind: &BindInfo, name: &str) -> Option<i64> {
    bind.get_named_parameter(name)
        .filter(|v| !v.is_null())
        .map(|v| v.to_int64())
}

/// Get a named boolean parameter, returning the default if absent or NULL.
pub fn get_named_bool(bind: &BindInfo, name: &str, default: bool) -> bool {
    bind.get_named_parameter(name)
        .filter(|v| !v.is_null())
        .map(|v| v.to_int64() != 0)
        .unwrap_or(default)
}

/// Selects whether a query or read uses Spanner's partition APIs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParallelismMode {
    /// Use partition APIs and fall back to a single read only before any row is delivered.
    Auto,
    /// Use partition APIs and propagate every error without falling back.
    Required,
    /// Use only a single read; do not call partition APIs.
    Off,
}

impl ParallelismMode {
    pub const fn uses_partitioned_api(self) -> bool {
        !matches!(self, Self::Off)
    }

    pub const fn allows_fallback(self, rows_delivered: bool) -> bool {
        matches!(self, Self::Auto) && !rows_delivered
    }
}

/// Resolve the parallelism mode, preserving `use_parallelism` compatibility.
///
/// An explicit `parallelism_mode` takes precedence over `use_parallelism`. Without it,
/// the legacy boolean maps `true` to `auto` and `false` (or NULL) to `off`.
pub fn resolve_parallelism_mode(
    parallelism_mode: Option<&str>,
    use_parallelism: bool,
) -> Result<ParallelismMode, Box<dyn std::error::Error>> {
    match parallelism_mode {
        Some(mode) => match mode.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(ParallelismMode::Auto),
            "required" => Ok(ParallelismMode::Required),
            "off" => Ok(ParallelismMode::Off),
            _ => Err(format!(
                "Invalid parallelism_mode '{mode}': must be 'auto', 'required', or 'off'"
            )
            .into()),
        },
        None if use_parallelism => Ok(ParallelismMode::Auto),
        None => Ok(ParallelismMode::Off),
    }
}

/// Validate options that only make sense for partitioned execution.
pub fn validate_parallelism_options(
    parallelism_mode: ParallelismMode,
    use_data_boost: bool,
    max_parallelism: Option<i64>,
) -> Result<(), Box<dyn std::error::Error>> {
    if use_data_boost && parallelism_mode != ParallelismMode::Required {
        return Err("use_data_boost=true requires parallelism_mode='required'".into());
    }

    if let Some(max_parallelism) = max_parallelism {
        if max_parallelism <= 0 {
            return Err("max_parallelism must be greater than zero".into());
        }
        if parallelism_mode == ParallelismMode::Off {
            return Err("max_parallelism requires parallelism_mode='auto' or 'required'".into());
        }
    }

    Ok(())
}

/// Reject overlong or non-printable tags without echoing their contents.
/// Keep valid bytes unchanged even when the service normalizes a leading '_'.
pub(crate) fn request_tag(bind: &BindInfo) -> Result<Option<String>, Box<dyn std::error::Error>> {
    Ok(validate_tag(
        "request_tag",
        get_named_string(bind, "request_tag"),
    )?)
}

pub(crate) fn validate_tag(name: &str, tag: Option<String>) -> Result<Option<String>, String> {
    if let Some(s) = &tag
        && (s.len() > 50 || !s.bytes().all(|b| (0x20..=0x7e).contains(&b)))
    {
        return Err(format!(
            "{name} requires at most 50 printable ASCII characters"
        ));
    }
    Ok(tag.filter(|s| !s.is_empty()))
}

/// Parse a priority string ("low", "medium", "high") into a Spanner Priority enum.
pub fn parse_priority(s: &str) -> Result<Priority, Box<dyn std::error::Error>> {
    match s.to_ascii_lowercase().as_str() {
        "low" => Ok(Priority::Low),
        "medium" => Ok(Priority::Medium),
        "high" => Ok(Priority::High),
        _ => Err(format!("Invalid priority '{s}': must be 'low', 'medium', or 'high'").into()),
    }
}

/// Parse an RFC 3339 timestamp string into (seconds, nanos) for Spanner's Timestamp.
fn parse_rfc3339_timestamp(s: &str) -> Result<(i64, i32), Box<dyn std::error::Error>> {
    let dt = time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339)?;
    Ok((dt.unix_timestamp(), dt.nanosecond() as i32))
}

/// Resolve timestamp bound parameters into a `TimestampBoundConfig`.
///
/// Returns `Ok(None)` for strong read (default, when no parameter is set).
/// Returns an error if more than one parameter is specified, or if values are invalid.
pub fn resolve_timestamp_bound(
    exact_staleness_secs: Option<i64>,
    max_staleness_secs: Option<i64>,
    read_timestamp: Option<&str>,
    min_read_timestamp: Option<&str>,
) -> Result<Option<TimestampBoundConfig>, Box<dyn std::error::Error>> {
    let count = [
        exact_staleness_secs.is_some(),
        max_staleness_secs.is_some(),
        read_timestamp.is_some(),
        min_read_timestamp.is_some(),
    ]
    .iter()
    .filter(|&&b| b)
    .count();

    if count > 1 {
        return Err("At most one timestamp bound parameter can be specified \
             (exact_staleness_secs, max_staleness_secs, read_timestamp, min_read_timestamp)"
            .into());
    }

    if let Some(secs) = exact_staleness_secs {
        if secs < 0 {
            return Err(format!("exact_staleness_secs must be non-negative, got {secs}").into());
        }
        return Ok(Some(TimestampBoundConfig::ExactStaleness {
            secs: secs as u64,
        }));
    }

    if let Some(secs) = max_staleness_secs {
        if secs < 0 {
            return Err(format!("max_staleness_secs must be non-negative, got {secs}").into());
        }
        return Ok(Some(TimestampBoundConfig::MaxStaleness {
            secs: secs as u64,
        }));
    }

    if let Some(ts) = read_timestamp {
        let (seconds, nanos) = parse_rfc3339_timestamp(ts)?;
        return Ok(Some(TimestampBoundConfig::ReadTimestamp { seconds, nanos }));
    }

    if let Some(ts) = min_read_timestamp {
        let (seconds, nanos) = parse_rfc3339_timestamp(ts)?;
        return Ok(Some(TimestampBoundConfig::MinReadTimestamp {
            seconds,
            nanos,
        }));
    }

    Ok(None)
}

/// Resolve the Spanner database resource path from named args and config options.
///
/// Resolution order (named arg overrides config for each component):
/// 1. project/instance/database named args, with config fallback for omitted components
/// 2. database_path named arg
/// 3. spanner_project/spanner_instance/spanner_database config
/// 4. spanner_database_path config
/// 5. error
pub fn resolve_database_path(bind: &BindInfo) -> Result<String, Box<dyn std::error::Error>> {
    let arg_project = get_named_string(bind, "project");
    let arg_instance = get_named_string(bind, "instance");
    let arg_database = get_named_string(bind, "database");
    let arg_database_path = get_named_string(bind, "database_path");

    if arg_database_path.is_some()
        && (arg_project.is_some() || arg_instance.is_some() || arg_database.is_some())
    {
        return Err(
            "cannot combine database_path with project, instance, or database named parameters"
                .into(),
        );
    }

    if arg_project.is_some() || arg_instance.is_some() || arg_database.is_some() {
        let project = arg_project.or_else(|| config::get_config_string(bind, "spanner_project"));
        let instance = arg_instance.or_else(|| config::get_config_string(bind, "spanner_instance"));
        let database = arg_database.or_else(|| config::get_config_string(bind, "spanner_database"));
        let p = project.ok_or(
            "project is required when instance or database is specified. \
             Use project := '...' or SET spanner_project = '...'",
        )?;
        let i = instance.ok_or(
            "instance is required when project or database is specified. \
             Use instance := '...' or SET spanner_instance = '...'",
        )?;
        let d = database.ok_or(
            "database is required when project or instance is specified. \
             Use database := '...' or SET spanner_database = '...'",
        )?;
        return Ok(format!("projects/{p}/instances/{i}/databases/{d}"));
    }

    if let Some(path) = get_named_string(bind, "database_path") {
        return Ok(path);
    }

    let cfg_project = config::get_config_string(bind, "spanner_project");
    let cfg_instance = config::get_config_string(bind, "spanner_instance");
    let cfg_database = config::get_config_string(bind, "spanner_database");

    if cfg_project.is_some() || cfg_instance.is_some() || cfg_database.is_some() {
        let p = cfg_project.ok_or(
            "project is required when instance or database is specified. \
             Use project := '...' or SET spanner_project = '...'",
        )?;
        let i = cfg_instance.ok_or(
            "instance is required when project or database is specified. \
             Use instance := '...' or SET spanner_instance = '...'",
        )?;
        let d = cfg_database.ok_or(
            "database is required when project or instance is specified. \
             Use database := '...' or SET spanner_database = '...'",
        )?;
        return Ok(format!("projects/{p}/instances/{i}/databases/{d}"));
    }

    if let Some(path) = config::get_config_string(bind, "spanner_database_path") {
        return Ok(path);
    }

    Err("No database specified. Use database_path := '...', or SET spanner_project/spanner_instance/spanner_database, or SET spanner_database_path".into())
}

/// Resolve the Spanner endpoint from named arg or config option.
pub fn resolve_endpoint(bind: &BindInfo) -> Option<String> {
    get_named_string(bind, "endpoint")
        .or_else(|| config::get_config_string(bind, "spanner_endpoint"))
}

/// Resolve the Spanner admin REST endpoint from named arg or config option.
pub fn resolve_admin_endpoint(bind: &BindInfo) -> Option<String> {
    get_named_string(bind, "admin_endpoint")
        .or_else(|| config::get_config_string(bind, "spanner_admin_endpoint"))
}

/// Resolve the complete connection target from one BindInfo snapshot.
///
/// Named values override session config independently, preserving the existing
/// database-component precedence while making endpoint mode and the emulator
/// environment part of the same typed decision.
pub(crate) fn resolve_connection_profile(
    bind: &BindInfo,
) -> Result<ConnectionProfile, Box<dyn std::error::Error>> {
    let database_path = resolve_database_path(bind)?;
    let endpoint = resolve_endpoint(bind);
    let endpoint_mode = get_named_string(bind, "endpoint_mode")
        .or_else(|| config::get_config_string(bind, "spanner_endpoint_mode"));
    let admin_endpoint = resolve_admin_endpoint(bind);
    let emulator_host = std::env::var("SPANNER_EMULATOR_HOST").ok();

    // Reject explicit empty roles instead of falling back to a different identity.
    let role = bind
        .get_named_parameter("database_role")
        .filter(|v| !v.is_null())
        .map(|v| v.to_string())
        .or_else(|| config::get_config_string(bind, "spanner_database_role"));
    ConnectionProfile::resolve(
        database_path,
        endpoint,
        endpoint_mode.as_deref(),
        admin_endpoint,
        emulator_host.as_deref(),
    )
    .and_then(|profile| profile.with_database_role(role))
    .and_then(|profile| profile.with_tls_settings(|name| config::get_config_string(bind, name)))
    .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::{ParallelismMode, resolve_parallelism_mode, validate_parallelism_options};

    #[test]
    fn parallelism_mode_accepts_documented_values_case_insensitively() {
        assert_eq!(
            resolve_parallelism_mode(Some("auto"), false).unwrap(),
            ParallelismMode::Auto
        );
        assert_eq!(
            resolve_parallelism_mode(Some("REQUIRED"), false).unwrap(),
            ParallelismMode::Required
        );
        assert_eq!(
            resolve_parallelism_mode(Some(" off "), true).unwrap(),
            ParallelismMode::Off
        );
    }

    #[test]
    fn parallelism_mode_rejects_unknown_values() {
        let err = resolve_parallelism_mode(Some("sometimes"), false).unwrap_err();
        assert!(err.to_string().contains("parallelism_mode"));
    }

    #[test]
    fn explicit_parallelism_mode_overrides_legacy_boolean() {
        assert_eq!(
            resolve_parallelism_mode(Some("off"), true).unwrap(),
            ParallelismMode::Off
        );
        assert_eq!(
            resolve_parallelism_mode(Some("required"), false).unwrap(),
            ParallelismMode::Required
        );
    }

    #[test]
    fn legacy_boolean_preserves_existing_behavior() {
        assert_eq!(
            resolve_parallelism_mode(None, true).unwrap(),
            ParallelismMode::Auto
        );
        assert_eq!(
            resolve_parallelism_mode(None, false).unwrap(),
            ParallelismMode::Off
        );
    }

    #[test]
    fn fallback_is_limited_to_auto_before_rows_are_delivered() {
        assert!(ParallelismMode::Auto.uses_partitioned_api());
        assert!(ParallelismMode::Required.uses_partitioned_api());
        assert!(!ParallelismMode::Off.uses_partitioned_api());
        assert!(ParallelismMode::Auto.allows_fallback(false));
        assert!(!ParallelismMode::Auto.allows_fallback(true));
        assert!(!ParallelismMode::Required.allows_fallback(false));
        assert!(!ParallelismMode::Off.allows_fallback(false));
    }

    #[test]
    fn data_boost_requires_partitioned_execution_without_fallback() {
        let off = validate_parallelism_options(ParallelismMode::Off, true, None).unwrap_err();
        assert!(off.to_string().contains("parallelism_mode='required'"));

        let auto = validate_parallelism_options(ParallelismMode::Auto, true, None).unwrap_err();
        assert!(auto.to_string().contains("parallelism_mode='required'"));

        assert!(validate_parallelism_options(ParallelismMode::Required, true, None).is_ok());
    }

    #[test]
    fn max_parallelism_must_be_positive_and_partitioned() {
        let zero =
            validate_parallelism_options(ParallelismMode::Required, false, Some(0)).unwrap_err();
        assert!(zero.to_string().contains("greater than zero"));

        let negative =
            validate_parallelism_options(ParallelismMode::Required, false, Some(-1)).unwrap_err();
        assert!(negative.to_string().contains("greater than zero"));

        let off = validate_parallelism_options(ParallelismMode::Off, false, Some(1)).unwrap_err();
        assert!(
            off.to_string()
                .contains("parallelism_mode='auto' or 'required'")
        );
    }
}
