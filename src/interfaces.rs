//! Fabric interface discovery and selection.

use mxl::fabrics::{Capabilities, EndpointAddress, FabricsInstance, InterfaceConfig, ProviderType};
use serde::{Deserialize, Serialize};

use crate::error::{ApiError, ApiResult};

/// Interface part of a target or initiator request. Every field is optional.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default)]
pub struct InterfaceRequest {
    /// `auto` (default), `tcp`, `verbs`, `efa` or `shm`.
    pub provider: Option<String>,
    /// Local fabric address to bind, usually the NIC's IP address.
    pub node: Option<String>,
    /// Service (port) to listen on. Targets get one from the agent's port pool when empty.
    pub service: Option<String>,
}

/// The interface a worker actually bound.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectedInterface {
    pub provider: String,
    pub node: Option<String>,
    pub service: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InterfaceView {
    pub provider: String,
    pub node: Option<String>,
    pub service: Option<String>,
    /// True for RDMA providers (efa, verbs), the only ones `auto` selects.
    pub rdma: bool,
    pub remote_write: bool,
    pub send_recv: bool,
    pub blocking_operations: bool,
    pub max_message_size: u64,
}

pub fn provider_name(p: &ProviderType) -> &'static str {
    match p {
        ProviderType::Any => "any",
        ProviderType::Tcp => "tcp",
        ProviderType::Verbs => "verbs",
        ProviderType::Efa => "efa",
        ProviderType::Shm => "shm",
    }
}

fn priority(p: &ProviderType) -> u8 {
    match p {
        ProviderType::Efa => 4,
        ProviderType::Verbs => 3,
        ProviderType::Tcp => 2,
        ProviderType::Shm => 1,
        ProviderType::Any => 0,
    }
}

/// RDMA providers: the only ones `auto` picks. `tcp` and `shm` must be named explicitly.
fn is_rdma(p: &ProviderType) -> bool {
    matches!(p, ProviderType::Efa | ProviderType::Verbs)
}

fn normalise_provider(p: Option<&str>) -> ApiResult<&'static str> {
    match p.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        None | Some("") | Some("auto") | Some("any") => Ok("any"),
        Some("tcp") => Ok("tcp"),
        Some("verbs") => Ok("verbs"),
        Some("efa") => Ok("efa"),
        Some("shm") => Ok("shm"),
        Some(other) => Err(ApiError::bad_request(
            "invalid-provider",
            format!("unknown provider '{other}', expected auto, tcp, verbs, efa or shm"),
        )),
    }
}

/// Lists interfaces that support Remote Write, optionally filtered by provider and node.
pub fn list(
    fabrics: &FabricsInstance,
    provider: Option<&str>,
    node: Option<&str>,
) -> ApiResult<Vec<InterfaceView>> {
    let prov = normalise_provider(provider)?;
    let provider = fabrics
        .provider_from_str(prov)
        .map_err(|e| ApiError::from_mxl("invalid-provider", "provider", &e))?;
    let query = InterfaceConfig::builder(
        EndpointAddress::new(node, None)
            .map_err(|e| ApiError::from_mxl("invalid-node", "node", &e))?,
    )
    .provider(provider.prov_type().clone())
    .caps(Capabilities::default())
    .build()
    .map_err(|e| ApiError::from_mxl("interface-query", "interface query", &e))?;
    let ifaces = match fabrics.get_interfaces(Some(query)) {
        Ok(i) => i,
        Err(mxl::Error::NotFound) | Err(mxl::Error::NoFabric) => return Ok(vec![]),
        Err(e) => return Err(ApiError::from_mxl("interface-query", "list interfaces", &e)),
    };
    Ok(ifaces
        .iter()
        .map(|i| InterfaceView {
            provider: provider_name(&i.provider).to_string(),
            node: i.endpoint_address.node().ok().flatten().map(str::to_string),
            service: i
                .endpoint_address
                .service()
                .ok()
                .flatten()
                .map(str::to_string),
            rdma: is_rdma(&i.provider),
            remote_write: i.caps.supports_remote_write(),
            send_recv: i.caps.supports_send_recv(),
            blocking_operations: i.caps.supports_blocking_operations(),
            max_message_size: i.caps.max_message_size(),
        })
        .collect())
}

/// Picks the best interface for a request: the requested provider, or for `auto` the best
/// RDMA interface (efa > verbs) on the requested (or default) node. `auto` never falls back
/// to `tcp` or `shm`: those carry no RDMA and must be requested by name.
pub fn select(
    fabrics: &FabricsInstance,
    req: &InterfaceRequest,
    default_provider: &str,
    default_node: Option<&str>,
    allowlist: &[String],
) -> ApiResult<(InterfaceConfig, SelectedInterface)> {
    let wanted = normalise_provider(req.provider.as_deref().or(Some(default_provider)))?;
    let node = req
        .node
        .as_deref()
        .or(default_node)
        .filter(|n| !n.is_empty());
    if let Some(n) = node
        && !allowlist.is_empty()
        && !allowlist.iter().any(|a| a == n)
    {
        return Err(ApiError::new(
            axum::http::StatusCode::FORBIDDEN,
            "interface-not-allowed",
            format!("node {n} is not in FABRICS_INTERFACE_ALLOWLIST"),
        ));
    }
    let provider = fabrics
        .provider_from_str(wanted)
        .map_err(|e| ApiError::from_mxl("invalid-provider", "provider", &e))?;
    let query = InterfaceConfig::builder(
        EndpointAddress::new(node, None)
            .map_err(|e| ApiError::from_mxl("invalid-node", "node", &e))?,
    )
    .provider(provider.prov_type().clone())
    .caps(Capabilities::default())
    .build()
    .map_err(|e| ApiError::from_mxl("interface-query", "interface query", &e))?;
    let interfaces = fabrics
        .get_interfaces(Some(query))
        .map_err(|e| ApiError::from_mxl("interface-not-found", "list interfaces", &e))?;
    let mut chosen = interfaces
        .iter()
        .filter(|i| i.caps.supports_remote_write())
        .filter(|i| wanted != "any" || is_rdma(&i.provider))
        .filter(|i| {
            allowlist.is_empty()
                || i.endpoint_address
                    .node()
                    .ok()
                    .flatten()
                    .is_some_and(|n| allowlist.iter().any(|a| a == n))
        })
        .max_by_key(|i| priority(&i.provider))
        .ok_or_else(|| {
            ApiError::unprocessable(
                "interface-not-found",
                if wanted == "any" {
                    format!(
                        "no RDMA interface (efa or verbs) with Remote Write{}; name provider 'tcp' explicitly to replicate without RDMA (testing only)",
                        node.map(|n| format!(" on node {n}")).unwrap_or_default()
                    )
                } else {
                    format!(
                        "no interface with Remote Write for provider '{wanted}'{}",
                        node.map(|n| format!(" on node {n}")).unwrap_or_default()
                    )
                },
            )
        })?;
    let bound_node = node.map(str::to_string).or_else(|| {
        chosen
            .endpoint_address
            .node()
            .ok()
            .flatten()
            .map(str::to_string)
    });
    let service = req.service.clone().filter(|s| !s.is_empty());
    chosen.set_endpoint_address(
        EndpointAddress::new(bound_node.as_deref(), service.as_deref())
            .map_err(|e| ApiError::from_mxl("invalid-node", "endpoint address", &e))?,
    );
    let selected = SelectedInterface {
        provider: provider_name(&chosen.provider).to_string(),
        node: bound_node,
        service,
    };
    Ok((chosen, selected))
}
