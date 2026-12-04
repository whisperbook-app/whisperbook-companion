//! Content-free logs and metrics, exported as OTLP/HTTP JSON (ADR 0021, Q14–Q17).
//!
//! The record follows `telemetry-record.schema.json` of whisperbook-contracts
//! (1.2.0 proposal): each name fixes its kind, unit and required attributes,
//! and every attribute is typed, so no free text (a book's words, a title, a
//! path, an error message) can enter a record. Identifiers are SHA-256 hashes
//! salted per installation; the salt never leaves `data_dir`. Records a phone
//! sends (`POST /v1/telemetry`) are parsed into the same types, strictly.
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// `telemetry` in the host configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    /// The collector's OTLP/HTTP base URL, `http://HOST:PORT`, for example
    /// `http://127.0.0.1:4318` for a local `grafana/otel-lgtm`.
    pub endpoint: String,
    /// Seconds between exports.
    #[serde(default = "default_interval")]
    pub interval_seconds: u64,
}
fn default_interval() -> u64 {
    10
}
/// Records kept while the collector is unreachable; the oldest go first.
const MAX_PENDING: usize = 10_000;

/// Defines a closed set of attribute values with their contract spelling.
macro_rules! closed_enum {
    ($(#[$doc:meta])* $name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum $name { $($variant),+ }
        impl $name {
            #[cfg_attr(not(test), allow(dead_code))]
            pub(crate) fn as_str(self) -> &'static str {
                match self { $($name::$variant => $text),+ }
            }
            pub(crate) fn parse(text: &str) -> Option<Self> {
                match text { $($text => Some($name::$variant),)+ _ => None }
            }
        }
    };
}
closed_enum!(
    /// The part a record is about.
    Component { App => "app", Document => "document", Cast => "cast", Voice => "voice", Conductor => "conductor", Companion => "companion" }
);
closed_enum!(
    /// Where a record was made.
    Host { Phone => "phone", Server => "server" }
);
closed_enum!(
    /// Which process made a record.
    Process { Main => "main", Import => "import", Preparation => "preparation", ModelSetup => "modelsetup", Worker => "worker", Server => "server" }
);
closed_enum!(
    /// Where a model ran.
    Accelerator { Cpu => "cpu", Gpu => "gpu", Npu => "npu" }
);
closed_enum!(
    /// A log's severity.
    Severity { Info => "info", Warn => "warn", Error => "error" }
);
impl Component {
    pub(crate) fn of_adapter(adapter_id: &str) -> Self {
        match adapter_id {
            "whisperbook-document" => Component::Document,
            "whisperbook-cast" => Component::Cast,
            "whisperbook-voice" => Component::Voice,
            _ => Component::Companion,
        }
    }
}

fn lower_ascii(c: char) -> bool {
    c.is_ascii_lowercase()
}
/// An operation id the contract allows: `^(document|cast|voice|conductor)\.[a-z_]{1,32}$`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OperationId(String);
impl OperationId {
    pub(crate) fn new(text: &str) -> Option<Self> {
        let (module, name) = text.split_once('.')?;
        let ok = ["document", "cast", "voice", "conductor"].contains(&module)
            && (1..=32).contains(&name.len())
            && name.chars().all(|c| lower_ascii(c) || c == '_');
        ok.then(|| OperationId(text.to_owned()))
    }
}
/// A profile id: `^[a-z0-9][a-z0-9._-]{0,63}$`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProfileId(String);
impl ProfileId {
    pub(crate) fn new(text: &str) -> Option<Self> {
        let mut chars = text.chars();
        let ok = chars
            .next()
            .is_some_and(|c| lower_ascii(c) || c.is_ascii_digit())
            && text.len() <= 64
            && chars.all(|c| lower_ascii(c) || c.is_ascii_digit() || "._-".contains(c));
        ok.then(|| ProfileId(text.to_owned()))
    }
}
/// A contract error code, never a message: `^[a-z][a-z0-9_]{0,63}$`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ErrorCode(String);
impl ErrorCode {
    pub(crate) fn new(text: &str) -> Option<Self> {
        let mut chars = text.chars();
        let ok = chars.next().is_some_and(lower_ascii)
            && text.len() <= 64
            && chars.all(|c| lower_ascii(c) || c.is_ascii_digit() || c == '_');
        ok.then(|| ErrorCode(text.to_owned()))
    }
}
/// A version: `^[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.-]{1,32})?$`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Version(String);
impl Version {
    pub(crate) fn new(text: &str) -> Option<Self> {
        let split = text.find(['-', '+']).unwrap_or(text.len());
        let (core, suffix) = text.split_at(split);
        let parts: Vec<_> = core.split('.').collect();
        let core_ok = parts.len() == 3
            && parts
                .iter()
                .all(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()));
        let suffix_ok = suffix.is_empty()
            || ((2..=33).contains(&suffix.len())
                && suffix[1..]
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-'));
        (core_ok && suffix_ok).then(|| Version(text.to_owned()))
    }
}
/// The lower-case hex SHA-256 of an installation's salt and an identifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Hashed(String);
impl Hashed {
    /// A hash another installation made: 64 lower-case hex characters.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        (text.len() == 64
            && text
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)))
        .then(|| Hashed(text.to_owned()))
    }
}

/// One attribute value as OTLP and the contract carry it.
#[derive(Debug, Clone, PartialEq)]
enum AttributeValue {
    Text(String),
    Integer(i64),
    Flag(bool),
}

/// The contract's fixed list of attributes.
#[derive(Debug, Clone)]
pub(crate) struct Attributes {
    pub(crate) host: Host,
    pub(crate) component: Option<Component>,
    pub(crate) process: Option<Process>,
    pub(crate) operation_id: Option<OperationId>,
    pub(crate) profile_id: Option<ProfileId>,
    pub(crate) accelerator: Option<Accelerator>,
    pub(crate) adapter_version: Option<Version>,
    pub(crate) app_version: Option<Version>,
    pub(crate) error_code: Option<ErrorCode>,
    pub(crate) book_hash: Option<Hashed>,
    pub(crate) job_hash: Option<Hashed>,
    pub(crate) device_hash: Option<Hashed>,
    pub(crate) thermal_status: Option<u8>,
    pub(crate) screen_on: Option<bool>,
    pub(crate) charging: Option<bool>,
}
impl Default for Attributes {
    /// This host's own records: `server`.
    fn default() -> Self {
        Attributes {
            host: Host::Server,
            component: None,
            process: None,
            operation_id: None,
            profile_id: None,
            accelerator: None,
            adapter_version: None,
            app_version: None,
            error_code: None,
            book_hash: None,
            job_hash: None,
            device_hash: None,
            thermal_status: None,
            screen_on: None,
            charging: None,
        }
    }
}
const ALLOWED_ATTRIBUTES: [&str; 15] = [
    "component",
    "host",
    "process",
    "operation_id",
    "profile_id",
    "accelerator",
    "adapter_version",
    "app_version",
    "error_code",
    "book_hash",
    "job_hash",
    "device_hash",
    "thermal_status",
    "screen_on",
    "charging",
];
impl Attributes {
    fn pairs(&self) -> Vec<(&'static str, AttributeValue)> {
        use AttributeValue::{Flag, Integer, Text};
        let text = |s: &str| Text(s.to_owned());
        let mut pairs = vec![("host", text(self.host.as_str()))];
        let mut add = |key: &'static str, value: Option<AttributeValue>| {
            if let Some(v) = value {
                pairs.push((key, v));
            }
        };
        add("component", self.component.map(|v| text(v.as_str())));
        add("process", self.process.map(|v| text(v.as_str())));
        add(
            "operation_id",
            self.operation_id.as_ref().map(|v| text(&v.0)),
        );
        add("profile_id", self.profile_id.as_ref().map(|v| text(&v.0)));
        add("accelerator", self.accelerator.map(|v| text(v.as_str())));
        add(
            "adapter_version",
            self.adapter_version.as_ref().map(|v| text(&v.0)),
        );
        add("app_version", self.app_version.as_ref().map(|v| text(&v.0)));
        add("error_code", self.error_code.as_ref().map(|v| text(&v.0)));
        add("book_hash", self.book_hash.as_ref().map(|v| text(&v.0)));
        add("job_hash", self.job_hash.as_ref().map(|v| text(&v.0)));
        add("device_hash", self.device_hash.as_ref().map(|v| text(&v.0)));
        add(
            "thermal_status",
            self.thermal_status.map(|v| Integer(v as i64)),
        );
        add("screen_on", self.screen_on.map(Flag));
        add("charging", self.charging.map(Flag));
        pairs
    }
    /// Parses the contract's attribute object strictly: unknown keys and
    /// values outside their type or pattern are refused.
    fn parse(value: &Value) -> Result<Self, &'static str> {
        let object = value.as_object().ok_or("attributes must be an object")?;
        if object
            .keys()
            .any(|key| !ALLOWED_ATTRIBUTES.contains(&key.as_str()))
        {
            return Err("attribute not on the contract's list");
        }
        // A present text attribute must parse; an absent one stays None.
        fn text<'a>(
            object: &'a serde_json::Map<String, Value>,
            key: &str,
        ) -> Result<Option<&'a str>, &'static str> {
            object
                .get(key)
                .map(|v| v.as_str().ok_or("attribute must be a string"))
                .transpose()
        }
        fn typed<T>(
            object: &serde_json::Map<String, Value>,
            key: &str,
            parse: impl Fn(&str) -> Option<T>,
        ) -> Result<Option<T>, &'static str> {
            text(object, key)?
                .map(|s| parse(s).ok_or("attribute outside its type or pattern"))
                .transpose()
        }
        let flag = |key: &str| -> Result<Option<bool>, &'static str> {
            object
                .get(key)
                .map(|v| v.as_bool().ok_or("attribute must be a boolean"))
                .transpose()
        };
        let thermal_status = object
            .get("thermal_status")
            .map(|v| {
                v.as_u64()
                    .filter(|n| *n <= 6)
                    .map(|n| n as u8)
                    .ok_or("thermal_status is 0 to 6")
            })
            .transpose()?;
        Ok(Attributes {
            host: typed(object, "host", Host::parse)?.ok_or("host is required")?,
            component: typed(object, "component", Component::parse)?,
            process: typed(object, "process", Process::parse)?,
            operation_id: typed(object, "operation_id", OperationId::new)?,
            profile_id: typed(object, "profile_id", ProfileId::new)?,
            accelerator: typed(object, "accelerator", Accelerator::parse)?,
            adapter_version: typed(object, "adapter_version", Version::new)?,
            app_version: typed(object, "app_version", Version::new)?,
            error_code: typed(object, "error_code", ErrorCode::new)?,
            book_hash: typed(object, "book_hash", Hashed::parse)?,
            job_hash: typed(object, "job_hash", Hashed::parse)?,
            device_hash: typed(object, "device_hash", Hashed::parse)?,
            thermal_status,
            screen_on: flag("screen_on")?,
            charging: flag("charging")?,
        })
    }
}

/// The contract's names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Name {
    PreparationAudioRate,
    StageDuration,
    JobDuration,
    CastLineTime,
    ProcessPeakMemory,
    DeviceThermalStatus,
    QueueDepth,
    JobAttempts,
    JobFailures,
    ChapterFirstRecordingDelay,
    JobSubmitted,
    JobCompleted,
    JobFailed,
    JobRetried,
    ServerUnreachable,
    PreparationPaused,
    BookRestarted,
    PackInstalled,
}
impl Name {
    pub(crate) const ALL: [Name; 18] = [
        Name::PreparationAudioRate,
        Name::StageDuration,
        Name::JobDuration,
        Name::CastLineTime,
        Name::ProcessPeakMemory,
        Name::DeviceThermalStatus,
        Name::QueueDepth,
        Name::JobAttempts,
        Name::JobFailures,
        Name::ChapterFirstRecordingDelay,
        Name::JobSubmitted,
        Name::JobCompleted,
        Name::JobFailed,
        Name::JobRetried,
        Name::ServerUnreachable,
        Name::PreparationPaused,
        Name::BookRestarted,
        Name::PackInstalled,
    ];
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Name::PreparationAudioRate => "preparation.audio_rate",
            Name::StageDuration => "stage.duration",
            Name::JobDuration => "job.duration",
            Name::CastLineTime => "cast.line_time",
            Name::ProcessPeakMemory => "process.peak_memory",
            Name::DeviceThermalStatus => "device.thermal_status",
            Name::QueueDepth => "queue.depth",
            Name::JobAttempts => "job.attempts",
            Name::JobFailures => "job.failures",
            Name::ChapterFirstRecordingDelay => "chapter.first_recording_delay",
            Name::JobSubmitted => "job.submitted",
            Name::JobCompleted => "job.completed",
            Name::JobFailed => "job.failed",
            Name::JobRetried => "job.retried",
            Name::ServerUnreachable => "server.unreachable",
            Name::PreparationPaused => "preparation.paused",
            Name::BookRestarted => "book.restarted",
            Name::PackInstalled => "pack.installed",
        }
    }
    fn parse(text: &str) -> Option<Self> {
        Name::ALL.into_iter().find(|n| n.as_str() == text)
    }
    /// A metric's unit; `None` for a log.
    pub(crate) fn unit(self) -> Option<&'static str> {
        match self {
            Name::PreparationAudioRate | Name::DeviceThermalStatus => Some("1"),
            Name::StageDuration | Name::JobDuration | Name::CastLineTime => Some("ms"),
            Name::ProcessPeakMemory => Some("By"),
            Name::QueueDepth | Name::JobFailures => Some("{job}"),
            Name::JobAttempts => Some("{attempt}"),
            Name::ChapterFirstRecordingDelay => Some("s"),
            _ => None,
        }
    }
    /// Attributes the contract requires for this name.
    pub(crate) fn required(self) -> &'static [&'static str] {
        match self {
            Name::PreparationAudioRate
            | Name::DeviceThermalStatus
            | Name::ChapterFirstRecordingDelay
            | Name::ServerUnreachable
            | Name::PreparationPaused
            | Name::BookRestarted => &["host"],
            Name::CastLineTime => &["host", "profile_id"],
            Name::ProcessPeakMemory => &["host", "process"],
            Name::QueueDepth => &["component", "host"],
            Name::JobFailures | Name::JobFailed => &["component", "host", "error_code"],
            Name::PackInstalled => &["host", "component", "profile_id"],
            _ => &["component", "host", "operation_id"],
        }
    }
}

/// One content-free record.
#[derive(Debug, Clone)]
pub(crate) struct Record {
    name: Name,
    value: Option<f64>,
    severity: Option<Severity>,
    attributes: Attributes,
    time_unix_ms: u64,
}
impl Record {
    /// A metric made now; `None` when `name` is a log, the value is outside
    /// the name's range, or a required attribute is missing.
    pub(crate) fn metric(name: Name, value: f64, attributes: Attributes) -> Option<Self> {
        Record {
            name,
            value: Some(value),
            severity: None,
            attributes,
            time_unix_ms: now_ms(),
        }
        .checked()
        .ok()
    }
    /// A log made now; `None` when `name` is a metric or a required attribute is missing.
    pub(crate) fn log(name: Name, severity: Severity, attributes: Attributes) -> Option<Self> {
        Record {
            name,
            value: None,
            severity: Some(severity),
            attributes,
            time_unix_ms: now_ms(),
        }
        .checked()
        .ok()
    }
    fn checked(self) -> Result<Self, &'static str> {
        match (self.name.unit(), self.value, self.severity) {
            (Some(_), Some(v), None) => {
                if !v.is_finite() || v < 0.0 {
                    return Err("a metric's value is a non-negative number");
                }
                if self.name == Name::DeviceThermalStatus && (v.fract() != 0.0 || v > 6.0) {
                    return Err("device.thermal_status is an integer 0 to 6");
                }
            }
            (None, None, Some(_)) => {}
            _ => return Err("the name fixes whether this is a metric or a log"),
        }
        let present: Vec<_> = self.attributes.pairs().iter().map(|(k, _)| *k).collect();
        if !self.name.required().iter().all(|k| present.contains(k)) {
            return Err("a required attribute is missing");
        }
        Ok(self)
    }
    /// Parses one `telemetry-record` (version 1) strictly. Errors name the
    /// rule broken, never the content.
    pub(crate) fn from_contract_json(value: &Value) -> Result<Self, &'static str> {
        const FIELDS: [&str; 8] = [
            "telemetry_version",
            "kind",
            "name",
            "time_unix_ms",
            "value",
            "unit",
            "severity",
            "attributes",
        ];
        let object = value.as_object().ok_or("a record is an object")?;
        if object.keys().any(|k| !FIELDS.contains(&k.as_str())) {
            return Err("field not in the record schema");
        }
        if object.get("telemetry_version") != Some(&json!(1)) {
            return Err("telemetry_version must be 1");
        }
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .and_then(Name::parse)
            .ok_or("name not on the contract's list")?;
        let is_metric = name.unit().is_some();
        let kind = object.get("kind").and_then(Value::as_str);
        if kind != Some(if is_metric { "metric" } else { "log" }) {
            return Err("kind does not match the name");
        }
        let unit = object.get("unit");
        if is_metric && unit.and_then(Value::as_str) != name.unit() {
            return Err("unit does not match the name");
        }
        if !is_metric && unit.is_some() {
            return Err("a log has no unit");
        }
        let time_unix_ms = object
            .get("time_unix_ms")
            .and_then(Value::as_u64)
            .filter(|t| *t <= 9_007_199_254_740_991)
            .ok_or("time_unix_ms is a non-negative integer")?;
        let value = object
            .get("value")
            .map(|v| v.as_f64().ok_or("value is a number"))
            .transpose()?;
        let severity = object
            .get("severity")
            .map(|v| {
                v.as_str()
                    .and_then(Severity::parse)
                    .ok_or("severity is info, warn or error")
            })
            .transpose()?;
        let attributes =
            Attributes::parse(object.get("attributes").ok_or("attributes are required")?)?;
        Record {
            name,
            value,
            severity,
            attributes,
            time_unix_ms,
        }
        .checked()
    }
    /// Where the record was made.
    pub(crate) fn host(&self) -> Host {
        self.attributes.host
    }
    /// The record as the contract's `telemetry-record` (version 1).
    #[cfg(test)]
    pub(crate) fn to_contract_json(&self) -> Value {
        let attributes: serde_json::Map<String, Value> = self
            .attributes
            .pairs()
            .into_iter()
            .map(|(k, v)| {
                let v = match v {
                    AttributeValue::Text(s) => json!(s),
                    AttributeValue::Integer(n) => json!(n),
                    AttributeValue::Flag(b) => json!(b),
                };
                (k.to_owned(), v)
            })
            .collect();
        let mut record = json!({
            "telemetry_version": 1,
            "kind": if self.value.is_some() { "metric" } else { "log" },
            "name": self.name.as_str(),
            "time_unix_ms": self.time_unix_ms,
            "attributes": attributes,
        });
        if let (Some(value), Some(unit)) = (self.value, self.name.unit()) {
            record["value"] = json!(value);
            record["unit"] = json!(unit);
        }
        if let Some(severity) = self.severity {
            record["severity"] = json!(severity.as_str());
        }
        record
    }
    fn otlp_attributes(&self) -> Value {
        Value::Array(
            self.attributes
                .pairs()
                .into_iter()
                .map(|(k, v)| {
                    let v = match v {
                        AttributeValue::Text(s) => json!({"stringValue": s}),
                        // OTLP JSON carries 64-bit integers as strings.
                        AttributeValue::Integer(n) => json!({"intValue": n.to_string()}),
                        AttributeValue::Flag(b) => json!({"boolValue": b}),
                    };
                    json!({"key": k, "value": v})
                })
                .collect(),
        )
    }
    fn time_unix_nano(&self) -> String {
        (self.time_unix_ms as u128 * 1_000_000).to_string()
    }
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn resource() -> Value {
    json!({"attributes": [
        {"key": "service.name", "value": {"stringValue": "whisperbook-companion"}},
        {"key": "service.version", "value": {"stringValue": env!("CARGO_PKG_VERSION")}},
    ]})
}
fn scope() -> Value {
    json!({"name": "whisperbook-companion", "version": env!("CARGO_PKG_VERSION")})
}
/// The logs among `records` as an OTLP `ExportLogsServiceRequest` (JSON).
pub(crate) fn otlp_logs(records: &[Record]) -> Option<Value> {
    let logs: Vec<Value> = records
        .iter()
        .filter_map(|r| r.severity.map(|s| (r, s)))
        .map(|(r, severity)| {
            let (text, number) = match severity {
                Severity::Info => ("INFO", 9),
                Severity::Warn => ("WARN", 13),
                Severity::Error => ("ERROR", 17),
            };
            json!({
                "timeUnixNano": r.time_unix_nano(),
                "severityText": text,
                "severityNumber": number,
                "eventName": r.name.as_str(),
                "body": {"stringValue": r.name.as_str()},
                "attributes": r.otlp_attributes(),
            })
        })
        .collect();
    (!logs.is_empty()).then(|| {
        json!({"resourceLogs": [{"resource": resource(), "scopeLogs": [{"scope": scope(), "logRecords": logs}]}]})
    })
}
/// The metrics among `records` as an OTLP `ExportMetricsServiceRequest`
/// (JSON): one gauge per name, one data point per record.
pub(crate) fn otlp_metrics(records: &[Record]) -> Option<Value> {
    let metrics: Vec<Value> = Name::ALL
        .iter()
        .filter_map(|name| {
            let unit = name.unit()?;
            let points: Vec<Value> = records
                .iter()
                .filter(|r| r.name == *name)
                .map(|r| {
                    json!({
                        "timeUnixNano": r.time_unix_nano(),
                        "asDouble": r.value.unwrap_or_default(),
                        "attributes": r.otlp_attributes(),
                    })
                })
                .collect();
            (!points.is_empty()).then(
                || json!({"name": name.as_str(), "unit": unit, "gauge": {"dataPoints": points}}),
            )
        })
        .collect();
    (!metrics.is_empty()).then(|| {
        json!({"resourceMetrics": [{"resource": resource(), "scopeMetrics": [{"scope": scope(), "metrics": metrics}]}]})
    })
}

/// A collector address: plain HTTP to `host:port`, with an optional base path.
#[derive(Debug, Clone)]
struct Endpoint {
    authority: String,
    base: String,
}
impl Endpoint {
    fn parse(url: &str) -> Result<Self, String> {
        let rest = url
            .strip_prefix("http://")
            .ok_or("telemetry endpoint must be an http:// URL (OTLP/HTTP)")?;
        let (authority, base) = rest.split_once('/').unwrap_or((rest, ""));
        let (host, port) = authority
            .rsplit_once(':')
            .ok_or("telemetry endpoint needs HOST:PORT")?;
        if host.is_empty() || port.parse::<u16>().is_err() {
            return Err("telemetry endpoint needs HOST:PORT".into());
        }
        Ok(Endpoint {
            authority: authority.to_owned(),
            base: format!("/{}", base.trim_end_matches('/'))
                .trim_end_matches('/')
                .to_owned(),
        })
    }
}

/// The host's telemetry: a bounded buffer of records and their exporter.
pub(crate) struct Telemetry {
    endpoint: Endpoint,
    pub(crate) interval: Duration,
    salt: [u8; 32],
    pending: Mutex<Vec<Record>>,
}
impl Telemetry {
    /// Checks the configuration and loads the installation's salt from
    /// `data_dir/telemetry-salt`, creating it (0600) on first use.
    pub(crate) fn open(config: &TelemetryConfig, data_dir: &Path) -> Result<Self, String> {
        let endpoint = Endpoint::parse(&config.endpoint)?;
        if config.interval_seconds == 0 {
            return Err("telemetry interval_seconds must be at least 1".into());
        }
        let path = data_dir.join("telemetry-salt");
        let salt = match fs::read(&path) {
            Ok(bytes) => bytes
                .try_into()
                .map_err(|_| format!("{} must hold 32 bytes", path.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let mut salt = [0u8; 32];
                salt[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
                salt[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
                let mut file = {
                    use std::os::unix::fs::OpenOptionsExt;
                    fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .mode(0o600)
                        .open(&path)
                        .map_err(|e| format!("{}: {e}", path.display()))?
                };
                file.write_all(&salt)
                    .and_then(|_| file.sync_all())
                    .map_err(|e| format!("{}: {e}", path.display()))?;
                salt
            }
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        Ok(Telemetry {
            endpoint,
            interval: Duration::from_secs(config.interval_seconds),
            salt,
            pending: Mutex::new(vec![]),
        })
    }
    pub(crate) fn hash(&self, id: &str) -> Hashed {
        let mut hasher = Sha256::new();
        hasher.update(self.salt);
        hasher.update(id.as_bytes());
        Hashed(hex::encode(hasher.finalize()))
    }
    pub(crate) fn record(&self, record: Option<Record>) {
        let Some(record) = record else { return };
        let mut pending = self.pending.lock().unwrap();
        if pending.len() >= MAX_PENDING {
            pending.remove(0);
        }
        pending.push(record);
    }
    /// Sends what is pending. Records a collector refused or never received
    /// are dropped: telemetry never holds up jobs or grows without bound.
    pub(crate) async fn flush(&self) -> Result<(), String> {
        let records = std::mem::take(&mut *self.pending.lock().unwrap());
        let mut errors = Vec::new();
        if let Some(body) = otlp_logs(&records)
            && let Err(e) = self.post("/v1/logs", body).await
        {
            errors.push(format!("/v1/logs: {e}"));
        }
        if let Some(body) = otlp_metrics(&records)
            && let Err(e) = self.post("/v1/metrics", body).await
        {
            errors.push(format!("/v1/metrics: {e}"));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
    async fn post(&self, path: &str, body: Value) -> Result<(), String> {
        use http_body_util::{BodyExt, Full};
        let stream = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::net::TcpStream::connect(&self.endpoint.authority),
        )
        .await
        .map_err(|_| "collector connection timed out".to_owned())?
        .map_err(|e| format!("collector unreachable: {e}"))?;
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
                .await
                .map_err(|e| e.to_string())?;
        tokio::spawn(connection);
        let request = hyper::Request::post(format!("{}{path}", self.endpoint.base))
            .header("host", &self.endpoint.authority)
            .header("content-type", "application/json")
            .body(Full::new(hyper::body::Bytes::from(body.to_string())))
            .map_err(|e| e.to_string())?;
        let response = tokio::time::timeout(Duration::from_secs(10), sender.send_request(request))
            .await
            .map_err(|_| "collector did not answer".to_owned())?
            .map_err(|e| e.to_string())?;
        let status = response.status();
        let _ = response.into_body().collect().await;
        if status.is_success() {
            Ok(())
        } else {
            Err(format!("collector answered {status}"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The contract's table (whisperbook-contracts docs/telemetry.md, 1.2.0
    // proposal): name, unit, required attributes.
    const CONTRACT: [(&str, Option<&str>, &[&str]); 18] = [
        ("preparation.audio_rate", Some("1"), &["host"]),
        (
            "stage.duration",
            Some("ms"),
            &["component", "host", "operation_id"],
        ),
        (
            "job.duration",
            Some("ms"),
            &["component", "host", "operation_id"],
        ),
        ("cast.line_time", Some("ms"), &["host", "profile_id"]),
        ("process.peak_memory", Some("By"), &["host", "process"]),
        ("device.thermal_status", Some("1"), &["host"]),
        ("queue.depth", Some("{job}"), &["component", "host"]),
        (
            "job.attempts",
            Some("{attempt}"),
            &["component", "host", "operation_id"],
        ),
        (
            "job.failures",
            Some("{job}"),
            &["component", "host", "error_code"],
        ),
        ("chapter.first_recording_delay", Some("s"), &["host"]),
        (
            "job.submitted",
            None,
            &["component", "host", "operation_id"],
        ),
        (
            "job.completed",
            None,
            &["component", "host", "operation_id"],
        ),
        ("job.failed", None, &["component", "host", "error_code"]),
        ("job.retried", None, &["component", "host", "operation_id"]),
        ("server.unreachable", None, &["host"]),
        ("preparation.paused", None, &["host"]),
        ("book.restarted", None, &["host"]),
        ("pack.installed", None, &["host", "component", "profile_id"]),
    ];

    #[test]
    fn names_follow_the_contract_table() {
        for (name, (text, unit, required)) in Name::ALL.iter().zip(CONTRACT) {
            assert_eq!(name.as_str(), text);
            assert_eq!(name.unit(), unit, "{text}");
            assert_eq!(name.required(), required, "{text}");
        }
    }

    #[test]
    fn typed_values_refuse_free_text() {
        assert!(OperationId::new("cast.attribute").is_some());
        for bad in [
            "fake.run",
            "cast.",
            "cast.Attribute",
            "Pride and Prejudice",
            "cast.attribute x",
        ] {
            assert!(OperationId::new(bad).is_none(), "{bad}");
        }
        assert!(ErrorCode::new("unavailable").is_some());
        for bad in ["Elizabeth was not found", "", "1code", "Unavailable"] {
            assert!(ErrorCode::new(bad).is_none(), "{bad}");
        }
        for good in ["1.6.0", "0.3.2", "1.0.0-rc.1", "2.0.1+build.5"] {
            assert!(Version::new(good).is_some(), "{good}");
        }
        for bad in [
            "latest build",
            "1.6",
            "1.6.0.1",
            "v1.6.0",
            "1.6.0-",
            "1.6.0-a b",
        ] {
            assert!(Version::new(bad).is_none(), "{bad}");
        }
        assert!(ProfileId::new("en-speaker-ranker-v1-htp").is_some());
        for bad in ["Pride and Prejudice", "-x", "EN"] {
            assert!(ProfileId::new(bad).is_none(), "{bad}");
        }
        assert!(Hashed::parse(&"a".repeat(64)).is_some());
        for bad in ["book-78b21893".to_owned(), "A".repeat(64), "a".repeat(63)] {
            assert!(Hashed::parse(&bad).is_none(), "{bad}");
        }
    }

    fn job_attributes() -> Attributes {
        Attributes {
            component: Some(Component::Cast),
            operation_id: OperationId::new("cast.attribute"),
            adapter_version: Version::new("1.6.0"),
            ..Default::default()
        }
    }

    #[test]
    fn records_refuse_a_missing_attribute_or_the_wrong_kind() {
        assert!(Record::metric(Name::JobDuration, 12.0, job_attributes()).is_some());
        assert!(Record::metric(Name::JobFailures, 1.0, job_attributes()).is_none());
        assert!(Record::metric(Name::JobDuration, -1.0, job_attributes()).is_none());
        assert!(Record::metric(Name::JobCompleted, 1.0, job_attributes()).is_none());
        assert!(Record::log(Name::JobDuration, Severity::Info, job_attributes()).is_none());
        assert!(Record::log(Name::JobFailed, Severity::Error, job_attributes()).is_none());
        let failed = Attributes {
            error_code: ErrorCode::new("unsupported"),
            ..job_attributes()
        };
        assert!(Record::log(Name::JobFailed, Severity::Error, failed).is_some());
        assert!(Record::metric(Name::DeviceThermalStatus, 1.5, Attributes::default()).is_none());
        assert!(Record::metric(Name::DeviceThermalStatus, 7.0, Attributes::default()).is_none());
    }

    #[test]
    fn contract_json_round_trips_through_the_strict_parser() {
        let phone = Attributes {
            host: Host::Phone,
            process: Some(Process::Preparation),
            app_version: Version::new("1.6.33"),
            device_hash: Hashed::parse(&"b".repeat(64)),
            thermal_status: Some(1),
            screen_on: Some(true),
            charging: Some(false),
            ..Default::default()
        };
        let record = Record::metric(Name::PreparationAudioRate, 1.93, phone).unwrap();
        let value = record.to_contract_json();
        let parsed = Record::from_contract_json(&value).unwrap();
        assert_eq!(parsed.to_contract_json(), value);
        assert_eq!(parsed.host(), Host::Phone);
    }

    #[test]
    fn the_strict_parser_refuses_content_and_shape_errors() {
        let good = json!({"telemetry_version":1,"kind":"log","name":"job.failed","time_unix_ms":1,"severity":"error",
            "attributes":{"host":"phone","component":"cast","error_code":"unsupported"}});
        assert!(Record::from_contract_json(&good).is_ok());
        type Edit = Box<dyn Fn(&mut Value)>;
        let edits: Vec<Edit> = vec![
            Box::new(|v| v["message"] = json!("Could not attribute \"said Elizabeth\"")),
            Box::new(|v| v["attributes"]["book_title"] = json!("Pride and Prejudice")),
            Box::new(|v| v["attributes"]["error_code"] = json!("Elizabeth was not found")),
            Box::new(|v| v["attributes"]["book_hash"] = json!("book-78b21893")),
            Box::new(|v| v["attributes"]["host"] = json!("laptop")),
            Box::new(|v| v["attributes"]["thermal_status"] = json!(7)),
            Box::new(|v| v["attributes"]["screen_on"] = json!("yes")),
            Box::new(|v| v["name"] = json!("book.text")),
            Box::new(|v| v["kind"] = json!("metric")),
            Box::new(|v| v["value"] = json!(1)),
            Box::new(|v| v["severity"] = json!("fatal")),
            Box::new(|v| v["telemetry_version"] = json!(2)),
            Box::new(|v| {
                v["attributes"]
                    .as_object_mut()
                    .unwrap()
                    .remove("error_code");
            }),
        ];
        for (i, edit) in edits.iter().enumerate() {
            let mut case = good.clone();
            edit(&mut case);
            assert!(
                Record::from_contract_json(&case).is_err(),
                "case {i}: {case}"
            );
        }
        let metric = json!({"telemetry_version":1,"kind":"metric","name":"stage.duration","time_unix_ms":1,
            "value":279,"unit":"s","attributes":{"host":"phone","component":"cast","operation_id":"cast.attribute"}});
        assert!(Record::from_contract_json(&metric).is_err(), "wrong unit");
    }

    #[test]
    fn otlp_bodies_carry_names_units_and_typed_attributes() {
        let phone = Attributes {
            host: Host::Phone,
            thermal_status: Some(2),
            screen_on: Some(false),
            ..Default::default()
        };
        let records = vec![
            Record::metric(Name::JobDuration, 12.0, job_attributes()).unwrap(),
            Record::log(Name::JobCompleted, Severity::Info, job_attributes()).unwrap(),
            Record::log(Name::PreparationPaused, Severity::Warn, phone).unwrap(),
        ];
        let metrics = otlp_metrics(&records).unwrap();
        let metric = &metrics["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0];
        assert_eq!(metric["name"], "job.duration");
        assert_eq!(metric["unit"], "ms");
        assert_eq!(metric["gauge"]["dataPoints"][0]["asDouble"], 12.0);
        let logs = otlp_logs(&records).unwrap();
        let log = &logs["resourceLogs"][0]["scopeLogs"][0]["logRecords"];
        assert_eq!(log[0]["eventName"], "job.completed");
        assert_eq!(log[1]["severityText"], "WARN");
        let attributes = log[1]["attributes"].as_array().unwrap();
        assert!(attributes.contains(&json!({"key":"thermal_status","value":{"intValue":"2"}})));
        assert!(attributes.contains(&json!({"key":"screen_on","value":{"boolValue":false}})));
        assert!(otlp_logs(&records[..1]).is_none());
    }

    #[test]
    fn endpoints_are_plain_otlp_http() {
        let e = Endpoint::parse("http://127.0.0.1:4318").unwrap();
        assert_eq!(
            (e.authority.as_str(), e.base.as_str()),
            ("127.0.0.1:4318", "")
        );
        let e = Endpoint::parse("http://collector.local:4318/otlp/").unwrap();
        assert_eq!(e.base, "/otlp");
        for bad in [
            "https://x:4318",
            "127.0.0.1:4318",
            "http://x",
            "http://:4318",
            "http://x:port",
        ] {
            assert!(Endpoint::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn hashes_are_salted_per_installation() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let config = TelemetryConfig {
            endpoint: "http://127.0.0.1:4318".into(),
            interval_seconds: 10,
        };
        let first = Telemetry::open(&config, a.path()).unwrap();
        let again = Telemetry::open(&config, a.path()).unwrap();
        let other = Telemetry::open(&config, b.path()).unwrap();
        assert_eq!(first.hash("alice/e1"), again.hash("alice/e1"));
        assert_ne!(first.hash("alice/e1"), other.hash("alice/e1"));
        assert_eq!(first.hash("alice/e1").0.len(), 64);
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(a.path().join("telemetry-salt"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[tokio::test]
    async fn logs_failure_does_not_skip_metrics_flush() {
        let received = std::sync::Arc::new(Mutex::new(Vec::<String>::new()));
        let store = received.clone();
        let app = axum::Router::new().route(
            "/{*path}",
            axum::routing::post(move |uri: axum::http::Uri, _body: String| {
                let store = store.clone();
                async move {
                    let path = uri.path().to_owned();
                    store.lock().unwrap().push(path.clone());
                    if path == "/v1/logs" {
                        (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "fail")
                    } else {
                        (axum::http::StatusCode::OK, "{}")
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let config = TelemetryConfig {
            endpoint: format!("http://{addr}"),
            interval_seconds: 10,
        };
        let telemetry = Telemetry::open(&config, dir.path()).unwrap();
        telemetry.record(Record::log(
            Name::JobCompleted,
            Severity::Info,
            job_attributes(),
        ));
        telemetry.record(Record::metric(Name::JobDuration, 42.0, job_attributes()));

        let err = telemetry.flush().await.unwrap_err();
        assert!(err.contains("/v1/logs"), "{err}");
        assert!(!err.contains("/v1/metrics"), "{err}");
        let paths = received.lock().unwrap().clone();
        assert_eq!(paths, vec!["/v1/logs", "/v1/metrics"]);
    }
}
