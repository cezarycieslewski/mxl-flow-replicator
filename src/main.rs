//! MXL Flow Replicator — node agent.
//!
//! Runs on every MXL host. Owns all MXL and MXL Fabrics objects for replication and exposes
//! the Agent API (`/agent/v1`) that a controller (or the bundled Postman collection) uses to
//! copy a flow from a domain on one host into a domain on another host.

mod api;
mod config;
mod domains;
mod error;
mod generator;
mod initiator;
mod interfaces;
mod metrics;
mod state;
mod target;

use std::{collections::HashMap, sync::Arc, sync::RwLock};

use clap::Parser;
use tokio::sync::broadcast;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing_subscriber::{EnvFilter, fmt};

use crate::{config::Config, domains::DomainRegistry, state::AppState};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut cfg = Config::parse();
    // Empty values from compose files (`FABRICS_NODE=`) mean "not set": EFA needs no node.
    cfg.fabric_node = cfg.fabric_node.filter(|n| !n.trim().is_empty());
    cfg.interface_allowlist.retain(|a| !a.trim().is_empty());
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,tower_http=info"));
    if cfg.log_format == "json" {
        fmt().with_env_filter(filter).json().init();
    } else {
        fmt().with_env_filter(filter).init();
    }

    let api = mxl::load_api(&cfg.mxl_lib)
        .map_err(|e| anyhow::anyhow!("cannot load MXL library '{}': {e}", cfg.mxl_lib))?;
    let fabrics_api = mxl::load_fabrics_api(&cfg.mxl_fabrics_lib).map_err(|e| {
        anyhow::anyhow!(
            "cannot load MXL Fabrics library '{}': {e}",
            cfg.mxl_fabrics_lib
        )
    })?;
    let mxl_version = mxl::get_version(&api)
        .map(|v| v.full)
        .unwrap_or_else(|_| "unknown".into());
    tracing::info!(%mxl_version, "MXL libraries loaded");

    let domains = DomainRegistry::load(
        &api,
        &cfg.domains,
        &cfg.domain_discovery,
        &cfg.domain_name_pattern,
    )?;
    let (events, _) = broadcast::channel(1024);
    let ports = state::PortPool::new(cfg.port_range()?);
    let node_id = cfg.node_id();

    let state = Arc::new(AppState {
        node_id: node_id.clone(),
        started_at: chrono::Utc::now(),
        mxl_version,
        fabrics_api,
        domains,
        targets: RwLock::new(HashMap::new()),
        initiators: RwLock::new(HashMap::new()),
        generators: RwLock::new(HashMap::new()),
        ports,
        events,
        config: cfg.clone(),
    });

    let app = api::router(state.clone())
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive());
    let listener = tokio::net::TcpListener::bind(&cfg.listen).await?;
    match cfg.default_provider.trim().to_ascii_lowercase().as_str() {
        "tcp" | "shm" => tracing::warn!(
            provider = %cfg.default_provider,
            "FABRICS_PROVIDER is not an RDMA provider: use it for testing only (efa in AWS, verbs on premises)"
        ),
        _ => {}
    }
    tracing::info!(listen = %cfg.listen, %node_id, provider = %cfg.default_provider, "Agent API listening on /agent/v1");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    // Orderly teardown: initiators first (so targets see a clean disconnect), then targets.
    tracing::info!("shutting down workers");
    let inits: Vec<_> = state
        .initiators
        .write()
        .unwrap()
        .drain()
        .map(|(_, h)| h)
        .collect();
    for h in inits {
        initiator::destroy(state.clone(), h).await;
    }
    let gens: Vec<_> = state
        .generators
        .write()
        .unwrap()
        .drain()
        .map(|(_, h)| h)
        .collect();
    for h in gens {
        generator::destroy(state.clone(), h).await;
    }
    let tgts: Vec<_> = state
        .targets
        .write()
        .unwrap()
        .drain()
        .map(|(_, h)| h)
        .collect();
    for h in tgts {
        target::destroy(state.clone(), h).await;
    }
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
}
