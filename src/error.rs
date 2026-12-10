//! API errors, returned as RFC 9457 problem details (`application/problem+json`).

use axum::{
    Json,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct ApiError {
    #[serde(skip)]
    pub status: StatusCode,
    /// Short error type from the specification, e.g. `flow-not-found`.
    #[serde(rename = "type")]
    pub kind: String,
    pub title: String,
    #[serde(rename = "status")]
    pub status_code: u16,
    pub detail: String,
    /// Name of the underlying MXL status, when the error came from the SDK.
    #[serde(skip_serializing_if = "Option::is_none", rename = "mxlStatus")]
    pub mxl_status: Option<String>,
}

impl ApiError {
    pub fn new(status: StatusCode, kind: &str, detail: impl Into<String>) -> Self {
        Self {
            status,
            kind: kind.to_string(),
            title: status.canonical_reason().unwrap_or("Error").to_string(),
            status_code: status.as_u16(),
            detail: detail.into(),
            mxl_status: None,
        }
    }

    pub fn with_mxl(mut self, err: &mxl::Error) -> Self {
        self.mxl_status = Some(mxl_status_name(err));
        self
    }

    pub fn bad_request(kind: &str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, kind, detail)
    }
    pub fn not_found(kind: &str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, kind, detail)
    }
    pub fn conflict(kind: &str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, kind, detail)
    }
    pub fn unprocessable(kind: &str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, kind, detail)
    }
    pub fn internal(kind: &str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, kind, detail)
    }

    /// Maps an MXL error to the closest API error.
    pub fn from_mxl(kind_hint: &str, context: &str, err: &mxl::Error) -> Self {
        let detail = format!("{context}: {err}");
        let api = match err {
            mxl::Error::FlowNotFound | mxl::Error::NotFound => {
                Self::not_found("flow-not-found", detail)
            }
            mxl::Error::InvalidArg => Self::bad_request(kind_hint, detail),
            mxl::Error::Conflict | mxl::Error::Exists => Self::conflict(kind_hint, detail),
            mxl::Error::PermissionDenied => Self::new(StatusCode::FORBIDDEN, kind_hint, detail),
            mxl::Error::NoFabric => Self::unprocessable("interface-not-found", detail),
            mxl::Error::UnsupportedOperation => Self::unprocessable("unsupported-format", detail),
            _ => Self::internal(kind_hint, detail),
        };
        api.with_mxl(err)
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.kind, self.detail)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.status;
        let mut resp = (status, Json(self)).into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("application/problem+json"),
        );
        resp
    }
}

pub fn mxl_status_name(err: &mxl::Error) -> String {
    match err {
        mxl::Error::Unknown(s) => format!("MXL_STATUS_{s}"),
        mxl::Error::FlowNotFound => "MXL_ERR_FLOW_NOT_FOUND".into(),
        mxl::Error::OutOfRangeTooLate => "MXL_ERR_OUT_OF_RANGE_TOO_LATE".into(),
        mxl::Error::OutOfRangeTooEarly => "MXL_ERR_OUT_OF_RANGE_TOO_EARLY".into(),
        mxl::Error::InvalidFlowReader => "MXL_ERR_INVALID_FLOW_READER".into(),
        mxl::Error::InvalidFlowWriter => "MXL_ERR_INVALID_FLOW_WRITER".into(),
        mxl::Error::Timeout => "MXL_ERR_TIMEOUT".into(),
        mxl::Error::InvalidArg => "MXL_ERR_INVALID_ARG".into(),
        mxl::Error::Conflict => "MXL_ERR_CONFLICT".into(),
        mxl::Error::PermissionDenied => "MXL_ERR_PERMISSION_DENIED".into(),
        mxl::Error::FlowInvalid => "MXL_ERR_FLOW_INVALID".into(),
        mxl::Error::Interrupted => "MXL_ERR_INTERRUPTED".into(),
        mxl::Error::NoFabric => "MXL_ERR_NO_FABRIC".into(),
        mxl::Error::InvalidState => "MXL_ERR_INVALID_STATE".into(),
        mxl::Error::Internal => "MXL_ERR_INTERNAL".into(),
        mxl::Error::NotReady => "MXL_ERR_NOT_READY".into(),
        mxl::Error::NotFound => "MXL_ERR_NOT_FOUND".into(),
        mxl::Error::Exists => "MXL_ERR_EXISTS".into(),
        mxl::Error::UnsupportedOperation => "MXL_ERR_UNSUPPORTED".into(),
        other => format!("{other}"),
    }
}

/// `mxlCreateFlowWriter` reports a rejected flow definition as an unknown error; say so.
pub fn flow_writer_error(err: &mxl::Error) -> ApiError {
    match err {
        mxl::Error::Unknown(_) | mxl::Error::InvalidArg => ApiError::unprocessable(
            "invalid-flow-definition",
            format!(
                "MXL rejected the flow definition ({err}). Check the agent log for the parser message; \
                 a common cause is a missing 'urn:x-nmos:tag:grouphint/v1.0' tag"
            ),
        )
        .with_mxl(err),
        _ => ApiError::from_mxl("flow-writer-failed", "create flow writer", err),
    }
}

pub type ApiResult<T> = Result<T, ApiError>;
