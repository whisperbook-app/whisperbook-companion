//! Content-free logs and metrics, exported as OTLP/HTTP JSON (ADR 0021, Q14–Q17).
//!
//! The record follows `telemetry-record.schema.json` of whisperbook-contracts
//! (1.2.0 proposal): each name fixes its kind, unit and required attributes,
//! and every attribute is typed, so no free text (a book's words, a title, a
//! path, an error message) can enter a record. Identifiers are SHA-256 hashes
//! salted per installation; the salt never leaves `data_dir`.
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

/// The processor a record is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Component {
    Document,
    Cast,
    Voice,
    Companion,
}
impl Component {
    pub(crate) fn of_adapter(adapter_id: &str) -> Self {
        match adapter_id {
            "whisperbook-document" => Component::Document,
            "whisperbook-cast" => Component::Cast,
            "whisperbook-voice" => Component::Voice,
            _ => Component::Companion,
        }
    }
    fn as_str(self) -> &'static str {
        match self {
            Component::Document => "document",
            Component::Cast => "cast",
            Component::Voice => "voice",
            Component::Companion => "companion",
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
/// The lower-case hex SHA-256 of the installation's salt and an identifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Hashed(String);

/// The fixed list of attributes. The host is always `server` here.
#[derive(Debug, Clone, Default)]
pub(crate) struct Attributes {
    pub(crate) component: Option<Component>,
    pub(crate) operation_id: Option<OperationId>,
    pub(crate) error_code: Option<ErrorCode>,
    pub(crate) adapter_version: Option<Version>,
    pub(crate) job_hash: Option<Hashed>,
}
impl Attributes {
    fn pairs(&self) -> Vec<(&'static str, String)> {
        let mut pairs = vec![("host", "server".to_owned())];
        if let Some(c) = self.component {
            pairs.push(("component", c.as_str().to_owned()));
        }
        if let Some(v) = &self.operation_id {
            pairs.push(("operation_id", v.0.clone()));
        }
        if let Some(v) = &self.error_code {
            pairs.push(("error_code", v.0.clone()));
        }
        if let Some(v) = &self.adapter_version {
            pairs.push(("adapter_version", v.0.clone()));
        }
        if let Some(v) = &self.job_hash {
            pairs.push(("job_hash", v.0.clone()));
        }
        pairs
    }
}

/// The names this host emits, from the contract's fixed list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Name {
    JobDuration,
    QueueDepth,
    JobAttempts,
    JobFailures,
    JobSubmitted,
    JobCompleted,
    JobFailed,
    JobRetried,
}
impl Name {
    pub(crate) const ALL: [Name; 8] = [
        Name::JobDuration,
        Name::QueueDepth,
        Name::JobAttempts,
        Name::JobFailures,
        Name::JobSubmitted,
        Name::JobCompleted,
        Name::JobFailed,
        Name::JobRetried,
    ];
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Name::JobDuration => "job.duration",
            Name::QueueDepth => "queue.depth",
            Name::JobAttempts => "job.attempts",
            Name::JobFailures => "job.failures",
            Name::JobSubmitted => "job.submitted",
            Name::JobCompleted => "job.completed",
            Name::JobFailed => "job.failed",
            Name::JobRetried => "job.retried",
        }
    }
    /// A metric's unit; `None` for a log.
    pub(crate) fn unit(self) -> Option<&'static str> {
        match self {
            Name::JobDuration => Some("ms"),
            Name::QueueDepth | Name::JobFailures => Some("{job}"),
            Name::JobAttempts => Some("{attempt}"),
            _ => None,
        }
    }
    /// Attributes the contract requires for this name.
    pub(crate) fn required(self) -> &'static [&'static str] {
        match self {
            Name::QueueDepth => &["component", "host"],
            Name::JobFailures | Name::JobFailed => &["component", "host", "error_code"],
            _ => &["component", "host", "operation_id"],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Severity {
    Info,
    Error,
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
    /// A metric; `None` when `name` is a log, the value is negative or not
    /// finite, or a required attribute is missing.
    pub(crate) fn metric(name: Name, value: f64, attributes: Attributes) -> Option<Self> {
        (name.unit().is_some() && value.is_finite() && value >= 0.0)
            .then(|| Record {
                name,
                value: Some(value),
                severity: None,
                attributes,
                time_unix_ms: now_ms(),
            })
            .filter(Record::complete)
    }
    /// A log; `None` when `name` is a metric or a required attribute is missing.
    pub(crate) fn log(name: Name, severity: Severity, attributes: Attributes) -> Option<Self> {
        (name.unit().is_none())
            .then(|| Record {
                name,
                value: None,
                severity: Some(severity),
                attributes,
                time_unix_ms: now_ms(),
            })
            .filter(Record::complete)
    }
    fn complete(&self) -> bool {
        let present: Vec<_> = self.attributes.pairs().iter().map(|(k, _)| *k).collect();
        self.name.required().iter().all(|k| present.contains(k))
    }
    /// The record as the contract's `telemetry-record` (version 1).
    #[cfg(test)]
    pub(crate) fn to_contract_json(&self) -> Value {
        let attributes: serde_json::Map<String, Value> = self
            .attributes
            .pairs()
            .into_iter()
            .map(|(k, v)| (k.to_owned(), Value::String(v)))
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
            record["severity"] = json!(match severity {
                Severity::Info => "info",
                Severity::Error => "error",
            });
        }
        record
    }
    fn otlp_attributes(&self) -> Value {
        Value::Array(
            self.attributes
                .pairs()
                .into_iter()
                .map(|(k, v)| json!({"key": k, "value": {"stringValue": v}}))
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
        .filter(|r| r.severity.is_some())
        .map(|r| {
            let (text, number) = match r.severity {
                Some(Severity::Error) => ("ERROR", 17),
                _ => ("INFO", 9),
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
        if let Some(body) = otlp_logs(&records) {
            self.post("/v1/logs", body).await?;
        }
        if let Some(body) = otlp_metrics(&records) {
            self.post("/v1/metrics", body).await?;
        }
        Ok(())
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
    // proposal) for the names this host emits: name, unit, required attributes.
    const CONTRACT: [(&str, Option<&str>, &[&str]); 8] = [
        (
            "job.duration",
            Some("ms"),
            &["component", "host", "operation_id"],
        ),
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
    ];
    const ALLOWED: [&str; 15] = [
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
    }

    #[test]
    fn contract_json_holds_only_allowed_fields() {
        let record = Record::metric(Name::JobDuration, 12.5, job_attributes()).unwrap();
        let value = record.to_contract_json();
        let keys: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
        for key in &keys {
            assert!(
                [
                    "telemetry_version",
                    "kind",
                    "name",
                    "time_unix_ms",
                    "value",
                    "unit",
                    "severity",
                    "attributes"
                ]
                .contains(&key.as_str()),
                "{key}"
            );
        }
        assert_eq!(value["unit"], "ms");
        assert_eq!(value["kind"], "metric");
        for key in value["attributes"].as_object().unwrap().keys() {
            assert!(ALLOWED.contains(&key.as_str()), "{key}");
        }
    }

    #[test]
    fn otlp_bodies_carry_names_units_and_attributes() {
        let records = vec![
            Record::metric(Name::JobDuration, 12.0, job_attributes()).unwrap(),
            Record::log(Name::JobCompleted, Severity::Info, job_attributes()).unwrap(),
        ];
        let metrics = otlp_metrics(&records).unwrap();
        let metric = &metrics["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0];
        assert_eq!(metric["name"], "job.duration");
        assert_eq!(metric["unit"], "ms");
        assert_eq!(metric["gauge"]["dataPoints"][0]["asDouble"], 12.0);
        let logs = otlp_logs(&records).unwrap();
        let log = &logs["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0];
        assert_eq!(log["eventName"], "job.completed");
        assert_eq!(log["severityText"], "INFO");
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
}
