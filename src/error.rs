//! Uniform HTTP & protocol error handling for Whisperbook Companion v2.0.0.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
    pub retryable: bool,
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ApiError {}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({
                "error": {
                    "code": self.code,
                    "message": self.message,
                    "retryable": self.retryable,
                }
            })),
        )
            .into_response()
    }
}

pub(crate) fn bad(code: &'static str, msg: impl Into<String>) -> ApiError {
    ApiError {
        status: StatusCode::BAD_REQUEST,
        code,
        message: msg.into(),
        retryable: false,
    }
}

pub(crate) fn conflict(code: &'static str, msg: impl Into<String>) -> ApiError {
    ApiError {
        status: StatusCode::CONFLICT,
        code,
        message: msg.into(),
        retryable: false,
    }
}

pub(crate) fn internal(e: impl std::fmt::Display) -> ApiError {
    ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "unavailable",
        message: e.to_string(),
        retryable: true,
    }
}

pub(crate) fn host_io(what: &str, e: impl std::fmt::Display) -> ApiError {
    ApiError {
        status: StatusCode::SERVICE_UNAVAILABLE,
        code: "unavailable",
        message: format!("{what}: {e}"),
        retryable: true,
    }
}

pub(crate) fn unauthorized(msg: impl Into<String>) -> ApiError {
    ApiError {
        status: StatusCode::UNAUTHORIZED,
        code: "unauthorized",
        message: msg.into(),
        retryable: false,
    }
}

pub(crate) fn forbidden() -> ApiError {
    ApiError {
        status: StatusCode::FORBIDDEN,
        code: "forbidden",
        message: "Scope does not grant this resource".into(),
        retryable: false,
    }
}

pub(crate) fn not_found(code: &'static str, msg: impl Into<String>) -> ApiError {
    ApiError {
        status: StatusCode::NOT_FOUND,
        code,
        message: msg.into(),
        retryable: false,
    }
}

pub(crate) fn missing() -> ApiError {
    not_found("not_found", "Resource unavailable")
}

pub(crate) fn rate_limited() -> ApiError {
    ApiError {
        status: StatusCode::TOO_MANY_REQUESTS,
        code: "rate_limited",
        message: "Too many failed pairing attempts; try again later".into(),
        retryable: true,
    }
}

pub(crate) fn book_deleting() -> ApiError {
    conflict("book_deleting", "The book is being deleted")
}

pub(crate) fn wall_limit_exceeded() -> ApiError {
    ApiError {
        status: StatusCode::GATEWAY_TIMEOUT,
        code: "resource_exhausted",
        message: "Processor exceeded wall-clock execution limit".into(),
        retryable: true,
    }
}

pub(crate) fn oversized_event() -> ApiError {
    bad("resource_exhausted", "Processor event exceeds 1 MiB")
}

/// Map internal/host codes onto the 7 normative Contracts v2.0 error codes.
pub(crate) fn portable_error(code: &str) -> &'static str {
    match code {
        "unsupported" | "unsupported_profile" | "unsupported_operation" => "unsupported",
        "invalid_input"
        | "invalid_request"
        | "invalid_profile"
        | "invalid_artifact_ref"
        | "undeclared_artifact"
        | "artifact_json"
        | "artifact_schema"
        | "artifact_canonical"
        | "artifact_metadata"
        | "invalid_execution_id"
        | "invalid_book_id"
        | "invalid_client_id" => "invalid_input",
        "conflict" | "execution_conflict" | "revision_conflict" | "command_conflict" => "conflict",
        "resource_exhausted" | "quota_exceeded" | "book_limit" => "resource_exhausted",
        "integrity_failure" | "artifact_integrity" | "module_protocol" => "integrity_failure",
        "cancelled" => "cancelled",
        _ => "unavailable",
    }
}
