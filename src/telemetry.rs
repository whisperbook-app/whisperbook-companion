//! Content-free logs and metrics exported as OTLP/HTTP(S) JSON (Contracts v2.0, ADR 0021 & 0028).
//!
//! Strictly validates `telemetry-record.schema.json` (`telemetry_version: 2`):
//! each name fixes its kind, unit, and required attributes, and every attribute is typed so no
//! free text (book words, titles, paths, error messages) can enter a record. Supports both local
//! `http://` and remote TLS-encrypted `https://` OTLP/HTTP collectors via `tokio-rustls` + `webpki-roots`.

use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// `telemetry` in the host configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    /// Collector OTLP/HTTP(S) base URL, e.g. `http://127.0.0.1:4318` or `https://otel.example.com`.
    pub endpoint: String,
    /// Seconds between exports.
    #[serde(default = "default_interval")]
    pub interval_seconds: u64,
}

fn default_interval() -> u64 {
    10
}

/// Records kept while the collector is unreachable; the oldest are dropped first.
const MAX_PENDING: usize = 10_000;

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
    /// The component a record is about.
    Component {
        App => "app",
        Document => "document",
        Cast => "cast",
        Voice => "voice",
        Conductor => "conductor",
        Companion => "companion"
    }
);
closed_enum!(
    /// Where a record was made.
    Host {
        Phone => "phone",
        Plugin => "plugin",
        Server => "server"
    }
);
closed_enum!(
    /// Which process made a record.
    Process {
        Main => "main",
        Import => "import",
        Preparation => "preparation",
        ModelSetup => "modelsetup",
        Plugin => "plugin",
        Worker => "worker",
        Server => "server"
    }
);
closed_enum!(
    /// Where a model ran.
    Accelerator {
        Cpu => "cpu",
        Gpu => "gpu",
        Npu => "npu"
    }
);
closed_enum!(
    /// A log's severity.
    Severity {
        Info => "info",
        Warn => "warn",
        Error => "error"
    }
);

impl Component {
    pub(crate) fn of_adapter(adapter_id: &str) -> Self {
        match adapter_id {
            "whisperbook-document" => Component::Document,
            "whisperbook-cast" => Component::Cast,
            "whisperbook-voice" => Component::Voice,
            "whisperbook-conductor" => Component::Conductor,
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

/// A semver version: `^[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.-]{1,32})?$`.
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

/// Lower-case hex SHA-256 of an installation's salt and an identifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Hashed(String);
impl Hashed {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        (text.len() == 64
            && text
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)))
        .then(|| Hashed(text.to_owned()))
    }
}

#[derive(Debug, Clone, PartialEq)]
enum AttributeValue {
    Text(String),
    Integer(i64),
    Flag(bool),
}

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

    fn parse(value: &Value) -> Result<Self, &'static str> {
        let object = value.as_object().ok_or("attributes must be an object")?;
        if object
            .keys()
            .any(|key| !ALLOWED_ATTRIBUTES.contains(&key.as_str()))
        {
            return Err("attribute not on the contract's list");
        }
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

#[derive(Debug, Clone)]
pub(crate) struct Record {
    name: Name,
    value: Option<f64>,
    severity: Option<Severity>,
    attributes: Attributes,
    time_unix_ms: u64,
}

impl Record {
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

    /// Parses one Contracts v2.0 `telemetry-record` (`telemetry_version: 2`) strictly.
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
        if object.get("telemetry_version") != Some(&json!(whisperbook_wire::TELEMETRY_VERSION)) {
            return Err("telemetry_version must be 2");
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

    pub(crate) fn host(&self) -> Host {
        self.attributes.host
    }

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
            "telemetry_version": whisperbook_wire::TELEMETRY_VERSION,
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

/// Collector endpoint supporting both `http://` and `https://` OTLP/HTTP (ADR 0028).
#[derive(Debug, Clone)]
struct Endpoint {
    https: bool,
    host: String,
    port: u16,
    authority: String,
    base: String,
}

impl Endpoint {
    fn parse(url: &str) -> Result<Self, String> {
        let (https, rest) = if let Some(r) = url.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = url.strip_prefix("http://") {
            (false, r)
        } else {
            return Err("telemetry endpoint must be an http:// or https:// URL (OTLP/HTTP)".into());
        };
        let (authority_raw, base) = rest.split_once('/').unwrap_or((rest, ""));
        if authority_raw.is_empty() {
            return Err("telemetry endpoint needs a host".into());
        }
        let (host, port) = if let Some((h, p)) = authority_raw.rsplit_once(':') {
            if h.is_empty() {
                return Err("telemetry endpoint needs HOST[:PORT]".into());
            }
            let port = p
                .parse::<u16>()
                .map_err(|_| "telemetry endpoint port must be a valid u16".to_owned())?;
            (h.to_owned(), port)
        } else if https {
            (authority_raw.to_owned(), 443)
        } else {
            return Err("plain http:// telemetry endpoint needs explicit HOST:PORT".into());
        };
        let authority = format!("{host}:{port}");
        Ok(Endpoint {
            https,
            host,
            port,
            authority,
            base: format!("/{}", base.trim_end_matches('/'))
                .trim_end_matches('/')
                .to_owned(),
        })
    }
}

fn tls_client_config() -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("valid default TLS versions")
    .with_root_certificates(roots)
    .with_no_client_auth();
    Arc::new(cfg)
}

pub(crate) struct Telemetry {
    endpoint: Endpoint,
    pub(crate) interval: Duration,
    salt: [u8; 32],
    pending: Mutex<Vec<Record>>,
}

impl Telemetry {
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
                let mut options = fs::OpenOptions::new();
                options.write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                let mut file = options
                    .open(&path)
                    .map_err(|e| format!("{}: {e}", path.display()))?;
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
        let tcp = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::net::TcpStream::connect((self.endpoint.host.as_str(), self.endpoint.port)),
        )
        .await
        .map_err(|_| "collector connection timed out".to_owned())?
        .map_err(|e| format!("collector unreachable: {e}"))?;

        if self.endpoint.https {
            let connector = tokio_rustls::TlsConnector::from(tls_client_config());
            let server_name = rustls::pki_types::ServerName::try_from(self.endpoint.host.clone())
                .map_err(|_| "invalid TLS server name".to_owned())?;
            let tls_stream =
                tokio::time::timeout(Duration::from_secs(5), connector.connect(server_name, tcp))
                    .await
                    .map_err(|_| "collector TLS handshake timed out".to_owned())?
                    .map_err(|e| format!("collector TLS error: {e}"))?;
            self.send_http1(tls_stream, path, body).await
        } else {
            self.send_http1(tcp, path, body).await
        }
    }

    async fn send_http1<S>(&self, stream: S, path: &str, body: Value) -> Result<(), String>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        use http_body_util::{BodyExt, Full};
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
    fn contract_json_v2_round_trips_strictly() {
        let phone = Attributes {
            host: Host::Phone,
            process: Some(Process::Preparation),
            app_version: Version::new("2.0.0"),
            device_hash: Hashed::parse(&"b".repeat(64)),
            thermal_status: Some(1),
            screen_on: Some(true),
            charging: Some(false),
            ..Default::default()
        };
        let record = Record::metric(Name::PreparationAudioRate, 1.93, phone).unwrap();
        let value = record.to_contract_json();
        assert_eq!(value["telemetry_version"], 2);
        let parsed = Record::from_contract_json(&value).unwrap();
        assert_eq!(parsed.to_contract_json(), value);
        assert_eq!(parsed.host(), Host::Phone);
    }

    #[test]
    fn strict_parser_rejects_v1_and_free_text() {
        let good = json!({
            "telemetry_version": 2,
            "kind": "log",
            "name": "job.failed",
            "time_unix_ms": 1,
            "severity": "error",
            "attributes": {"host": "plugin", "component": "cast", "error_code": "unsupported"}
        });
        assert!(Record::from_contract_json(&good).is_ok());

        let mut v1 = good.clone();
        v1["telemetry_version"] = json!(1);
        assert!(Record::from_contract_json(&v1).is_err());

        let mut free_text = good.clone();
        free_text["message"] = json!("leaked text");
        assert!(Record::from_contract_json(&free_text).is_err());
    }

    #[test]
    fn endpoints_support_http_and_https() {
        let e = Endpoint::parse("http://127.0.0.1:4318").unwrap();
        assert!(!e.https);
        assert_eq!(
            (e.authority.as_str(), e.base.as_str()),
            ("127.0.0.1:4318", "")
        );

        let e = Endpoint::parse("https://otel.example.com/otlp/").unwrap();
        assert!(e.https);
        assert_eq!(
            (e.authority.as_str(), e.base.as_str()),
            ("otel.example.com:443", "/otlp")
        );

        let e = Endpoint::parse("https://otel.example.com:8443/v2").unwrap();
        assert!(e.https);
        assert_eq!(
            (e.authority.as_str(), e.base.as_str()),
            ("otel.example.com:8443", "/v2")
        );

        for bad in [
            "127.0.0.1:4318",
            "http://x",
            "http://:4318",
            "http://x:port",
            "ftp://x:21",
        ] {
            assert!(Endpoint::parse(bad).is_err(), "{bad}");
        }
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
        let attrs = Attributes {
            component: Some(Component::Cast),
            operation_id: OperationId::new("cast.attribute"),
            adapter_version: Version::new("2.0.0"),
            ..Default::default()
        };
        telemetry.record(Record::log(
            Name::JobCompleted,
            Severity::Info,
            attrs.clone(),
        ));
        telemetry.record(Record::metric(Name::JobDuration, 42.0, attrs));

        let err = telemetry.flush().await.unwrap_err();
        assert!(err.contains("/v1/logs"), "{err}");
        assert!(!err.contains("/v1/metrics"), "{err}");
        assert_eq!(
            received.lock().unwrap().clone(),
            vec!["/v1/logs", "/v1/metrics"]
        );
    }
}
