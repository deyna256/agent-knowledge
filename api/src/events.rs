use chrono::Utc;
use serde_json::{Value, json};
use std::io::Write;

pub fn record(service: &str, level: &str, event: &str, fields: Value) -> Value {
    let mut record = fields.as_object().cloned().unwrap_or_default();
    record.extend(
        json!({
            "timestamp": Utc::now().to_rfc3339(),
            "service_name": service,
            "level": level,
            "event": event,
        })
        .as_object()
        .expect("event envelope")
        .clone(),
    );
    Value::Object(record)
}

pub fn emit(service: &str, level: &str, event: &str, fields: Value) {
    let mut line = record(service, level, event, fields).to_string();
    line.push('\n');
    // A disconnected log collector must not fail the indexing transaction.
    let _ = std::io::stdout().lock().write_all(line.as_bytes());
}

pub fn transport(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect"
    } else if error.is_body() {
        "body"
    } else if error.is_decode() {
        "decode"
    } else if error.is_status() {
        "http_status"
    } else {
        "request"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_envelope_is_structured_and_cannot_be_overwritten() {
        let event = record(
            "agent-knowledge",
            "error",
            "index.failed",
            json!({
                "event":"untrusted", "job_id":"job", "stage":"source", "reason":"digest",
            }),
        );
        assert_eq!(event["event"], "index.failed");
        assert_eq!(event["job_id"], "job");
        assert_eq!(event["service_name"], "agent-knowledge");
        assert!(event["timestamp"].as_str().unwrap().ends_with("+00:00"));
    }
}
