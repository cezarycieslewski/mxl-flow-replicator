//! Target worker: the destination side of a replication.
//!
//! Creates (or opens) the replica flow with the source's exact flow definition, wraps its
//! writer in a Fabrics target, returns the serialised `TargetInfo`, then runs the receive loop:
//! drain every completed grain or sample batch first, then commit them so local readers see
//! them (two-phase drain, see spec "Node Agent internals").

use std::{
    sync::{Arc, atomic::Ordering},
    thread,
    time::Duration,
};

use chrono::{DateTime, Utc};
use mxl::fabrics::target::{self, Target, TargetFlavor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::{
    domains::{Domain, Rational, is_replicable_format},
    error::{ApiError, ApiResult},
    interfaces::{self, InterfaceRequest, SelectedInterface},
    state::{FabricsApi, SharedState, StatsView, WorkerState, WorkerStats},
};

/// `POST /agent/v1/targets`
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTargetRequest {
    pub domain_id: String,
    /// The source flow's `flow_def.json`, as a JSON object or as a string.
    pub flow_def: Value,
    /// MXL flow options for the replica, e.g. `{"urn:x-mxl:option:history_duration/v1.0": 200000000}`.
    #[serde(default)]
    pub flow_options: Option<Value>,
    #[serde(default)]
    pub interface: InterfaceRequest,
    /// Free-form reference the controller uses for this target (e.g. replication id).
    #[serde(default)]
    pub label: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetView {
    pub id: Uuid,
    pub label: Option<String>,
    pub domain_id: Uuid,
    pub flow_id: String,
    pub flow_label: Option<String>,
    pub format: String,
    pub discrete: bool,
    pub rate: Rational,
    pub state: WorkerState,
    pub last_error: Option<String>,
    pub interface: SelectedInterface,
    /// Serialised `mxlFabricsTargetInfo`. Pass it unchanged to the source agent's
    /// `POST /agent/v1/initiators/{id}/targets`.
    pub target_info: String,
    /// True when this target created the replica flow, false when it opened an existing one.
    pub flow_created: bool,
    pub created_at: DateTime<Utc>,
    pub stats: StatsView,
}

pub struct TargetHandle {
    pub id: Uuid,
    pub label: Option<String>,
    pub domain_id: Uuid,
    pub flow_id: String,
    pub flow_label: Option<String>,
    pub format: String,
    pub discrete: bool,
    pub rate: Rational,
    pub interface: SelectedInterface,
    pub target_info: String,
    pub flow_created: bool,
    pub created_at: DateTime<Utc>,
    pub port: Option<u16>,
    pub stats: Arc<WorkerStats>,
    pub thread: std::sync::Mutex<Option<thread::JoinHandle<()>>>,
}

impl TargetHandle {
    pub fn view(&self) -> TargetView {
        TargetView {
            id: self.id,
            label: self.label.clone(),
            domain_id: self.domain_id,
            flow_id: self.flow_id.clone(),
            flow_label: self.flow_label.clone(),
            format: self.format.clone(),
            discrete: self.discrete,
            rate: self.rate,
            state: self.stats.state(),
            last_error: self.stats.last_error.lock().unwrap().clone(),
            interface: self.interface.clone(),
            target_info: self.target_info.clone(),
            flow_created: self.flow_created,
            created_at: self.created_at,
            stats: self.stats.view(),
        }
    }
}

struct SetupOk {
    target_info: String,
    interface: SelectedInterface,
    flow_created: bool,
    discrete: bool,
    rate: Rational,
}

/// Media parameters that must match between source and replica.
const MUST_MATCH: [&str; 12] = [
    "format",
    "media_type",
    "grain_rate",
    "sample_rate",
    "frame_width",
    "frame_height",
    "interlace_mode",
    "components",
    "channel_count",
    "bit_depth",
    "colorspace",
    "id",
];

pub fn compare_definitions(existing: &Value, requested: &Value) -> Result<(), String> {
    let mut diffs = vec![];
    for key in MUST_MATCH {
        if existing.get(key) != requested.get(key) {
            diffs.push(key);
        }
    }
    if diffs.is_empty() {
        Ok(())
    } else {
        Err(format!("fields differ: {}", diffs.join(", ")))
    }
}

pub async fn create(state: SharedState, req: CreateTargetRequest) -> ApiResult<Arc<TargetHandle>> {
    let domain = state.domains.get(&req.domain_id)?.clone();

    // Normalise the flow definition to an object, whichever form the controller sent.
    let flow_def: Value = match &req.flow_def {
        Value::String(s) => serde_json::from_str(s).map_err(|e| {
            ApiError::bad_request(
                "invalid-flow-definition",
                format!("flowDef string is not JSON: {e}"),
            )
        })?,
        Value::Object(_) => req.flow_def.clone(),
        _ => {
            return Err(ApiError::bad_request(
                "invalid-flow-definition",
                "flowDef must be an object or a JSON string",
            ));
        }
    };
    let flow_id = flow_def
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| Uuid::parse_str(s).is_ok())
        .ok_or_else(|| {
            ApiError::bad_request("invalid-flow-definition", "flowDef has no valid 'id'")
        })?
        .to_string();
    let format = flow_def
        .get("format")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if !is_replicable_format(Some(&format)) {
        return Err(ApiError::unprocessable(
            "unsupported-format",
            format!(
                "format '{format}' cannot be replicated over MXL Fabrics (video, audio and data only)"
            ),
        ));
    }
    let flow_label = flow_def
        .get("label")
        .and_then(Value::as_str)
        .map(str::to_string);

    // Refuse a flow that already has a writer, and a flow whose definition differs.
    if domain.instance.is_flow_active(&flow_id).unwrap_or(false) {
        return Err(ApiError::conflict(
            "destination-flow-has-writer",
            format!(
                "flow {flow_id} already has a writer in domain {}",
                domain.id
            ),
        ));
    }
    if let Ok(existing) = domain.flow_def(&flow_id)
        && let Err(why) = compare_definitions(&existing, &flow_def)
    {
        return Err(ApiError::conflict(
            "flow-definition-mismatch",
            format!(
                "flow {flow_id} exists in domain {} with another definition: {why}",
                domain.id
            ),
        ));
    }
    if state
        .targets
        .read()
        .unwrap()
        .values()
        .any(|t| t.domain_id == domain.id && t.flow_id == flow_id)
    {
        return Err(ApiError::conflict(
            "destination-flow-has-writer",
            format!(
                "this agent already has a target for flow {flow_id} in domain {}",
                domain.id
            ),
        ));
    }

    // Fabric service (port): the caller's, or one from the pool.
    let mut iface = req.interface.clone();
    let mut port = None;
    match iface.service.as_deref().filter(|s| !s.is_empty()) {
        Some(s) => {
            if let Ok(p) = s.parse::<u16>() {
                if !state.ports.reserve(p) {
                    return Err(ApiError::conflict(
                        "service-in-use",
                        format!("service {p} is already used by another target"),
                    ));
                }
                port = Some(p);
            }
        }
        None => {
            let p = state.ports.allocate().ok_or_else(|| {
                ApiError::new(
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "no-free-port",
                    "FABRICS_TARGET_PORTS is exhausted",
                )
            })?;
            iface.service = Some(p.to_string());
            port = Some(p);
        }
    }

    let id = Uuid::new_v4();
    let stats = Arc::new(WorkerStats::default());
    let (tx, rx) = oneshot::channel::<ApiResult<SetupOk>>();
    let flow_def_text = serde_json::to_string(&flow_def).unwrap();
    let options_text = req.flow_options.as_ref().map(|o| o.to_string());
    let worker_stats = stats.clone();
    let fabrics_api = state.fabrics_api.clone();
    let cfg = state.config.clone();
    let worker_state = state.clone();
    let worker_domain = domain.clone();

    let join = thread::Builder::new()
        .name(format!("target-{}", &id.to_string()[..8]))
        .spawn(move || {
            run_worker(
                id,
                worker_state,
                worker_domain,
                fabrics_api,
                flow_def_text,
                options_text,
                iface,
                cfg,
                worker_stats,
                tx,
            )
        })
        .map_err(|e| ApiError::internal("worker-spawn", e.to_string()))?;

    let setup = match rx.await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            let _ = join.join();
            if let Some(p) = port {
                state.ports.release(p);
            }
            return Err(e);
        }
        Err(_) => {
            let _ = join.join();
            if let Some(p) = port {
                state.ports.release(p);
            }
            return Err(ApiError::internal(
                "target-setup-failed",
                "target worker exited during setup",
            ));
        }
    };

    let handle = Arc::new(TargetHandle {
        id,
        label: req.label,
        domain_id: domain.id,
        flow_id,
        flow_label,
        format,
        discrete: setup.discrete,
        rate: setup.rate,
        interface: setup.interface,
        target_info: setup.target_info,
        flow_created: setup.flow_created,
        created_at: Utc::now(),
        port,
        stats,
        thread: std::sync::Mutex::new(Some(join)),
    });
    state.targets.write().unwrap().insert(id, handle.clone());
    state.emit("target", id, "READY", None);
    Ok(handle)
}

/// Stops the worker, which destroys the target and releases the flow writer.
pub async fn destroy(state: SharedState, handle: Arc<TargetHandle>) {
    handle.stats.set_state(WorkerState::Stopping);
    handle.stats.stop.store(true, Ordering::SeqCst);
    let join = handle.thread.lock().unwrap().take();
    if let Some(j) = join {
        let _ = tokio::task::spawn_blocking(move || j.join()).await;
    }
    if let Some(p) = handle.port {
        state.ports.release(p);
    }
    handle.stats.set_state(WorkerState::Stopped);
    state.emit("target", handle.id, "STOPPED", None);
}

#[allow(clippy::too_many_arguments)]
fn run_worker(
    id: Uuid,
    state: SharedState,
    domain: Domain,
    fabrics_api: FabricsApi,
    flow_def: String,
    options: Option<String>,
    iface: InterfaceRequest,
    cfg: crate::config::Config,
    stats: Arc<WorkerStats>,
    reply: oneshot::Sender<ApiResult<SetupOk>>,
) {
    // --- setup -----------------------------------------------------------------------------
    let setup = (|| -> ApiResult<(mxl::FlowWriter, TargetFlavor, SetupOk)> {
        let (writer, config_info, created) = domain
            .instance
            .create_flow_writer(&flow_def, options.as_deref())
            .map_err(|e| crate::error::flow_writer_error(&e))?;
        let fabrics = domain
            .instance
            .create_fabrics_instance(&fabrics_api)
            .map_err(|e| {
                ApiError::from_mxl("target-setup-failed", "create fabrics instance", &e)
            })?;
        let (iface_cfg, selected) = interfaces::select(
            &fabrics,
            &iface,
            &cfg.default_provider,
            cfg.fabric_node.as_deref(),
            &cfg.interface_allowlist,
        )?;
        let target_cfg = target::Config::new(iface_cfg, &writer);
        let tgt = fabrics
            .create_target()
            .map_err(|e| ApiError::from_mxl("target-setup-failed", "create target", &e))?;
        let (flavor, info) = tgt
            .setup(&target_cfg, &config_info)
            .map_err(|e| ApiError::from_mxl("target-setup-failed", "target setup", &e))?;
        let target_info = info
            .to_string()
            .map_err(|e| ApiError::from_mxl("target-setup-failed", "serialise target info", &e))?;
        // The target holds its own reference to the fabrics instance context, so `fabrics` may drop.
        drop(fabrics);
        let rate = config_info.common().grain_or_sample_rate();
        Ok((
            writer,
            flavor,
            SetupOk {
                target_info,
                interface: selected,
                flow_created: created,
                discrete: config_info.is_discrete_flow(),
                rate: rate.into(),
            },
        ))
    })();

    let (writer, flavor, rate) = match setup {
        Ok((w, f, ok)) => {
            let rate = mxl::Rational {
                numerator: ok.rate.numerator as _,
                denominator: ok.rate.denominator as _,
            };
            if reply.send(Ok(ok)).is_err() {
                return;
            }
            (w, f, rate)
        }
        Err(e) => {
            let _ = reply.send(Err(e));
            return;
        }
    };
    stats.set_state(WorkerState::Ready);

    // --- receive loop ----------------------------------------------------------------------
    let result = match flavor {
        TargetFlavor::Grain(t) => match writer.to_grain_writer() {
            Ok(w) => run_discrete(&state, id, &domain, t, w, rate, &stats),
            Err(e) => Err(e),
        },
        TargetFlavor::Samples(t) => match writer.to_samples_writer() {
            Ok(w) => run_continuous(&state, id, &domain, t, w, rate, &stats),
            Err(e) => Err(e),
        },
    };
    if let Err(e) = result {
        stats.set_error(format!("receive loop stopped: {e}"));
        stats.set_state(WorkerState::Failed);
        state.emit("target", id, "FAILED", Some(e.to_string()));
    }
}

/// How long without data before an ACTIVE target reports DEGRADED.
const STALL_AFTER: Duration = Duration::from_secs(2);

fn update_liveness(state: &SharedState, id: Uuid, stats: &WorkerStats) {
    let idle =
        crate::state::now_ms().saturating_sub(stats.last_activity_ms.load(Ordering::Relaxed));
    if stats.state() == WorkerState::Active
        && idle > STALL_AFTER.as_millis() as u64
        && stats.set_state(WorkerState::Degraded)
    {
        state.emit(
            "target",
            id,
            "DEGRADED",
            Some(format!("no data for {idle} ms")),
        );
    }
}

fn mark_active(state: &SharedState, id: Uuid, stats: &WorkerStats) {
    if stats.set_state(WorkerState::Active) {
        state.emit("target", id, "ACTIVE", None);
    }
}

fn run_discrete(
    state: &SharedState,
    id: Uuid,
    domain: &Domain,
    target: Target<target::states::Grain>,
    writer: mxl::GrainWriter,
    rate: mxl::Rational,
    stats: &WorkerStats,
) -> mxl::Result<()> {
    let mut pending: Vec<u64> = Vec::with_capacity(16);
    while !stats.should_stop() {
        // Phase 1: wait for one completion, then drain everything already completed.
        match target.read(Duration::from_millis(200)) {
            Ok(r) => pending.push(r.grain_index),
            Err(mxl::Error::NotReady) | Err(mxl::Error::Timeout) => {
                update_liveness(state, id, stats);
                continue;
            }
            Err(mxl::Error::Interrupted) => return Ok(()),
            Err(e) => return Err(e),
        }
        loop {
            match target.read_non_blocking() {
                Ok(r) => pending.push(r.grain_index),
                Err(mxl::Error::NotReady) | Err(mxl::Error::Timeout) => break,
                Err(mxl::Error::Interrupted) => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        // Phase 2: commit. The peer already wrote payload and grain header, including the
        // received slice count, so read it back before opening the grain.
        for idx in pending.drain(..) {
            let commit = (|| -> mxl::Result<u64> {
                let info = writer.get_grain_info(idx)?;
                let slices = info.validSlices;
                let size = info.grainSize as u64;
                if info.flags & 1 != 0 {
                    stats.invalid.fetch_add(1, Ordering::Relaxed);
                }
                writer.open_grain(idx)?.commit(slices)?;
                Ok(size)
            })();
            match commit {
                Ok(size) => {
                    stats.units.fetch_add(1, Ordering::Relaxed);
                    stats.batches.fetch_add(1, Ordering::Relaxed);
                    stats.bytes.fetch_add(size, Ordering::Relaxed);
                    stats.last_index.store(idx, Ordering::Relaxed);
                    let now = domain.instance.get_current_index(&rate);
                    stats
                        .latency_units
                        .store(now.saturating_sub(idx) as i64, Ordering::Relaxed);
                    stats.touch();
                    mark_active(state, id, stats);
                }
                Err(e) => {
                    stats.set_error(format!("commit grain {idx}: {e}"));
                }
            }
        }
    }
    Ok(())
}

fn run_continuous(
    state: &SharedState,
    id: Uuid,
    domain: &Domain,
    target: Target<target::states::Samples>,
    writer: mxl::SamplesWriter,
    rate: mxl::Rational,
    stats: &WorkerStats,
) -> mxl::Result<()> {
    let mut pending: Vec<(u64, usize)> = Vec::with_capacity(16);
    while !stats.should_stop() {
        match target.read(Duration::from_millis(200)) {
            Ok(r) => pending.push((r.head_index, r.count)),
            Err(mxl::Error::NotReady) | Err(mxl::Error::Timeout) => {
                update_liveness(state, id, stats);
                continue;
            }
            Err(mxl::Error::Interrupted) => return Ok(()),
            Err(e) => return Err(e),
        }
        loop {
            match target.read_non_blocking() {
                Ok(r) => pending.push((r.head_index, r.count)),
                Err(mxl::Error::NotReady) | Err(mxl::Error::Timeout) => break,
                Err(mxl::Error::Interrupted) => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        for (head, count) in pending.drain(..) {
            match writer.open_samples(head, count).and_then(|s| s.commit()) {
                Ok(()) => {
                    stats.units.fetch_add(count as u64, Ordering::Relaxed);
                    stats.batches.fetch_add(1, Ordering::Relaxed);
                    stats.last_index.store(head, Ordering::Relaxed);
                    let now = domain.instance.get_current_index(&rate);
                    stats
                        .latency_units
                        .store(now.saturating_sub(head) as i64, Ordering::Relaxed);
                    stats.touch();
                    mark_active(state, id, stats);
                }
                Err(e) => stats.set_error(format!("commit samples {head}+{count}: {e}")),
            }
        }
    }
    Ok(())
}
