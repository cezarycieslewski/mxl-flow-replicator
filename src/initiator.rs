//! Initiator worker: the source side of a replication.
//!
//! Reads the source flow and RDMA-writes every grain (or audio batch) into all attached
//! targets. One initiator serves any number of destinations of the same flow (fan-out).
//! Attach and detach requests reach the worker through a command queue, because MXL Fabrics
//! objects must only be used from one thread.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, atomic::Ordering, mpsc},
    thread,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use mxl::fabrics::{
    FabricsInstance, TargetInfo,
    initiator::{self, Initiator, InitiatorFlavor},
};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::{
    domains::{Domain, Rational, is_replicable_format},
    error::{ApiError, ApiResult},
    interfaces::{self, InterfaceRequest, SelectedInterface},
    state::{FabricsApi, SharedState, StatsView, WorkerState, WorkerStats},
};

/// `POST /agent/v1/initiators`
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateInitiatorRequest {
    pub domain_id: String,
    pub flow_id: String,
    #[serde(default)]
    pub interface: InterfaceRequest,
}

/// `POST /agent/v1/initiators/{id}/targets`
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachTargetRequest {
    /// `targetInfo` exactly as returned by the destination agent.
    pub target_info: String,
    /// Controller's reference for this destination (e.g. the remote target id). Generated when empty.
    #[serde(default)]
    pub target_ref: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AttachState {
    /// Added to the initiator; MXL is setting up the connection.
    Attaching,
    /// The initiator completed progress with this target added: transfers are being posted to it.
    /// MXL Fabrics does not report per-target connection state to the initiator, and it retries a
    /// lost connection by itself, so delivery is confirmed only by the destination target's
    /// counters (`GET /agent/v1/targets/{id}` on the destination agent).
    Attached,
    /// Not attached within AGENT_CONNECT_TIMEOUT_MS, or the add failed.
    Failed,
    Removing,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachedTargetView {
    pub target_ref: String,
    pub label: Option<String>,
    pub state: AttachState,
    pub added_at: DateTime<Utc>,
    pub attached_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InitiatorView {
    pub id: Uuid,
    pub domain_id: Uuid,
    pub flow_id: String,
    pub flow_label: Option<String>,
    pub format: String,
    pub discrete: bool,
    pub rate: Rational,
    pub state: WorkerState,
    pub last_error: Option<String>,
    pub interface: SelectedInterface,
    pub targets: Vec<AttachedTargetView>,
    pub created_at: DateTime<Utc>,
    pub stats: StatsView,
}

pub enum Command {
    Attach {
        target_ref: String,
        target_info: String,
        reply: oneshot::Sender<ApiResult<()>>,
    },
    Detach {
        target_ref: String,
        reply: oneshot::Sender<ApiResult<()>>,
    },
}

pub struct InitiatorHandle {
    pub id: Uuid,
    pub domain_id: Uuid,
    pub flow_id: String,
    pub flow_label: Option<String>,
    pub format: String,
    pub discrete: bool,
    pub rate: Rational,
    pub interface: SelectedInterface,
    /// Provider and node requested at creation, used to make POST /initiators idempotent.
    pub key: String,
    pub created_at: DateTime<Utc>,
    pub stats: Arc<WorkerStats>,
    pub attached: Arc<Mutex<Vec<AttachedTargetView>>>,
    pub commands: Mutex<mpsc::Sender<Command>>,
    pub thread: Mutex<Option<thread::JoinHandle<()>>>,
}

impl InitiatorHandle {
    pub fn view(&self) -> InitiatorView {
        InitiatorView {
            id: self.id,
            domain_id: self.domain_id,
            flow_id: self.flow_id.clone(),
            flow_label: self.flow_label.clone(),
            format: self.format.clone(),
            discrete: self.discrete,
            rate: self.rate,
            state: self.stats.state(),
            last_error: self.stats.last_error.lock().unwrap().clone(),
            interface: self.interface.clone(),
            targets: self.attached.lock().unwrap().clone(),
            created_at: self.created_at,
            stats: self.stats.view(),
        }
    }

    pub async fn send(
        &self,
        make: impl FnOnce(oneshot::Sender<ApiResult<()>>) -> Command,
    ) -> ApiResult<()> {
        let (tx, rx) = oneshot::channel();
        self.commands.lock().unwrap().send(make(tx)).map_err(|_| {
            ApiError::conflict("initiator-stopped", "the initiator worker is not running")
        })?;
        rx.await.map_err(|_| {
            ApiError::internal(
                "initiator-stopped",
                "the initiator worker stopped before answering",
            )
        })?
    }
}

struct SetupOk {
    interface: SelectedInterface,
    discrete: bool,
    rate: Rational,
}

pub fn initiator_key(domain: &Uuid, flow: &str, iface: &InterfaceRequest) -> String {
    format!(
        "{domain}/{flow}/{}/{}",
        iface
            .provider
            .as_deref()
            .unwrap_or("auto")
            .to_ascii_lowercase(),
        iface.node.as_deref().unwrap_or("")
    )
}

/// Creates an initiator, or returns the existing one for the same flow and interface.
/// The boolean is true when a new initiator was created.
pub async fn create(
    state: SharedState,
    req: CreateInitiatorRequest,
) -> ApiResult<(Arc<InitiatorHandle>, bool)> {
    let domain = state.domains.get(&req.domain_id)?.clone();
    Uuid::parse_str(&req.flow_id).map_err(|_| {
        ApiError::bad_request(
            "invalid-id",
            format!("'{}' is not a flow UUID", req.flow_id),
        )
    })?;
    let key = initiator_key(&domain.id, &req.flow_id, &req.interface);
    if let Some(existing) = state.initiators.read().unwrap().values().find(|i| {
        i.key == key && !matches!(i.stats.state(), WorkerState::Failed | WorkerState::Stopped)
    }) {
        return Ok((existing.clone(), false));
    }

    let summary = domain.summary(&req.flow_id)?;
    let format = summary.format.clone().unwrap_or_default();
    if !is_replicable_format(Some(&format)) {
        return Err(ApiError::unprocessable(
            "unsupported-format",
            format!(
                "format '{format}' cannot be replicated over MXL Fabrics (video, audio and data only)"
            ),
        ));
    }
    if summary.active == Some(false) {
        tracing::warn!(flow = %req.flow_id, "source flow has no active writer; the initiator will wait for grains");
    }

    let id = Uuid::new_v4();
    let stats = Arc::new(WorkerStats::default());
    let attached = Arc::new(Mutex::new(Vec::<AttachedTargetView>::new()));
    let (cmd_tx, cmd_rx) = mpsc::channel::<Command>();
    let (tx, rx) = oneshot::channel::<ApiResult<SetupOk>>();

    let w = Worker {
        id,
        state: state.clone(),
        domain: domain.clone(),
        fabrics_api: state.fabrics_api.clone(),
        flow_id: req.flow_id.clone(),
        iface: req.interface.clone(),
        stats: stats.clone(),
        attached: attached.clone(),
        commands: cmd_rx,
        connect_timeout: Duration::from_millis(state.config.connect_timeout_ms),
    };
    let join = thread::Builder::new()
        .name(format!("initiator-{}", &id.to_string()[..8]))
        .spawn(move || w.run(tx))
        .map_err(|e| ApiError::internal("worker-spawn", e.to_string()))?;

    let setup = match rx.await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            let _ = join.join();
            return Err(e);
        }
        Err(_) => {
            let _ = join.join();
            return Err(ApiError::internal(
                "initiator-setup-failed",
                "initiator worker exited during setup",
            ));
        }
    };

    let handle = Arc::new(InitiatorHandle {
        id,
        domain_id: domain.id,
        flow_id: req.flow_id,
        flow_label: summary.label,
        format,
        discrete: setup.discrete,
        rate: setup.rate,
        interface: setup.interface,
        key,
        created_at: Utc::now(),
        stats,
        attached,
        commands: Mutex::new(cmd_tx),
        thread: Mutex::new(Some(join)),
    });
    state.initiators.write().unwrap().insert(id, handle.clone());
    state.emit("initiator", id, "READY", None);
    Ok((handle, true))
}

pub async fn destroy(state: SharedState, handle: Arc<InitiatorHandle>) {
    handle.stats.set_state(WorkerState::Stopping);
    handle.stats.stop.store(true, Ordering::SeqCst);
    let join = handle.thread.lock().unwrap().take();
    if let Some(j) = join {
        let _ = tokio::task::spawn_blocking(move || j.join()).await;
    }
    handle.stats.set_state(WorkerState::Stopped);
    state.emit("initiator", handle.id, "STOPPED", None);
}

struct Attached {
    info: TargetInfo,
    since: Instant,
}

struct Worker {
    id: Uuid,
    state: SharedState,
    domain: Domain,
    fabrics_api: FabricsApi,
    flow_id: String,
    iface: InterfaceRequest,
    stats: Arc<WorkerStats>,
    attached: Arc<Mutex<Vec<AttachedTargetView>>>,
    commands: mpsc::Receiver<Command>,
    connect_timeout: Duration,
}

impl Worker {
    fn run(self, reply: oneshot::Sender<ApiResult<SetupOk>>) {
        let cfg = self.state.config.clone();
        let setup = (|| -> ApiResult<(mxl::FlowReader, mxl::FlowInfo, FabricsInstance, InitiatorFlavor, SetupOk)> {
            let reader = self
                .domain
                .instance
                .create_flow_reader(&self.flow_id)
                .map_err(|e| ApiError::from_mxl("initiator-setup-failed", "open source flow reader", &e))?;
            let info = reader
                .get_info()
                .map_err(|e| ApiError::from_mxl("initiator-setup-failed", "read source flow info", &e))?;
            let fabrics = self
                .domain
                .instance
                .create_fabrics_instance(&self.fabrics_api)
                .map_err(|e| ApiError::from_mxl("initiator-setup-failed", "create fabrics instance", &e))?;
            let (iface_cfg, selected) = interfaces::select(
                &fabrics,
                &self.iface,
                &cfg.default_provider,
                cfg.fabric_node.as_deref(),
                &cfg.interface_allowlist,
            )?;
            let init_cfg = initiator::Config::new(iface_cfg, &reader);
            let flavor = fabrics
                .create_initiator()
                .and_then(|i| i.setup(&init_cfg))
                .map_err(|e| ApiError::from_mxl("initiator-setup-failed", "initiator setup", &e))?;
            let ok = SetupOk {
                interface: selected,
                discrete: info.config.is_discrete_flow(),
                rate: info.config.common().grain_or_sample_rate().into(),
            };
            Ok((reader, info, fabrics, flavor, ok))
        })();

        let (reader, info, fabrics, flavor) = match setup {
            Ok((r, i, f, fl, ok)) => {
                if reply.send(Ok(ok)).is_err() {
                    return;
                }
                (r, i, f, fl)
            }
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };
        self.stats.set_state(WorkerState::Ready);

        let result = match flavor {
            InitiatorFlavor::Grain(init) => match reader.to_grain_reader() {
                Ok(r) => self.run_discrete(&fabrics, init, r, &info),
                Err(e) => Err(e),
            },
            InitiatorFlavor::Samples(init) => match reader.to_samples_reader() {
                Ok(r) => self.run_continuous(&fabrics, init, r, &info),
                Err(e) => Err(e),
            },
        };
        if let Err(e) = result {
            self.stats.set_error(format!("transfer loop stopped: {e}"));
            self.stats.set_state(WorkerState::Failed);
            self.state
                .emit("initiator", self.id, "FAILED", Some(e.to_string()));
        }
    }

    fn set_attach_state(&self, target_ref: &str, s: AttachState, err: Option<String>) {
        let mut list = self.attached.lock().unwrap();
        if let Some(v) = list.iter_mut().find(|v| v.target_ref == target_ref) {
            let changed = v.state != s;
            v.state = s;
            if s == AttachState::Attached && v.attached_at.is_none() {
                v.attached_at = Some(Utc::now());
            }
            if err.is_some() {
                v.last_error = err.clone();
            }
            if changed {
                self.state.emit(
                    "initiator-target",
                    self.id,
                    &format!("{s:?}").to_uppercase(),
                    Some(format!(
                        "targetRef={target_ref}{}",
                        err.map(|e| format!(": {e}")).unwrap_or_default()
                    )),
                );
            }
        }
    }

    /// Handles queued attach/detach commands. Returns true when the target set changed.
    fn process_commands<S: initiator::states::InitiatorOperational>(
        &self,
        fabrics: &FabricsInstance,
        init: &Initiator<S>,
        targets: &mut HashMap<String, Attached>,
    ) -> bool {
        let mut changed = false;
        while let Ok(cmd) = self.commands.try_recv() {
            match cmd {
                Command::Attach {
                    target_ref,
                    target_info,
                    reply,
                } => {
                    if targets.contains_key(&target_ref) {
                        let _ = reply.send(Err(ApiError::conflict(
                            "target-already-attached",
                            format!("targetRef {target_ref} is already attached"),
                        )));
                        continue;
                    }
                    let res = fabrics
                        .target_info_from_str(&target_info)
                        .map_err(|e| {
                            ApiError::from_mxl("invalid-target-info", "parse targetInfo", &e)
                        })
                        .and_then(|info| {
                            init.add_target(&info).map_err(|e| {
                                ApiError::from_mxl("attach-failed", "add target", &e)
                            })?;
                            Ok(info)
                        });
                    match res {
                        Ok(info) => {
                            targets.insert(
                                target_ref.clone(),
                                Attached {
                                    info,
                                    since: Instant::now(),
                                },
                            );
                            changed = true;
                            let _ = reply.send(Ok(()));
                        }
                        Err(e) => {
                            self.set_attach_state(
                                &target_ref,
                                AttachState::Failed,
                                Some(e.detail.clone()),
                            );
                            let _ = reply.send(Err(e));
                        }
                    }
                }
                Command::Detach { target_ref, reply } => match targets.remove(&target_ref) {
                    Some(a) => {
                        self.set_attach_state(&target_ref, AttachState::Removing, None);
                        let res = init
                            .remove_target(&a.info)
                            .map_err(|e| ApiError::from_mxl("detach-failed", "remove target", &e));
                        // Let the graceful shutdown finish (bounded).
                        let deadline = Instant::now() + Duration::from_secs(2);
                        while Instant::now() < deadline {
                            match init.make_progress(Duration::from_millis(50)) {
                                Err(mxl::Error::NotReady) => continue,
                                _ => break,
                            }
                        }
                        self.attached
                            .lock()
                            .unwrap()
                            .retain(|v| v.target_ref != target_ref);
                        changed = true;
                        let _ = reply.send(res);
                    }
                    None => {
                        let _ = reply.send(Err(ApiError::not_found(
                            "target-not-attached",
                            format!("targetRef {target_ref} is not attached"),
                        )));
                    }
                },
            }
        }
        changed
    }

    /// Bounded progress after a transfer: wait until the queued writes complete, but never longer
    /// than `budget`, so a destination that is still connecting cannot hold up the others.
    fn progress<S: initiator::states::InitiatorOperational>(
        &self,
        init: &Initiator<S>,
        targets: &HashMap<String, Attached>,
        budget: Duration,
    ) {
        let deadline = Instant::now() + budget;
        loop {
            let step = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(5));
            let res = if step.is_zero() {
                init.make_progress_non_blocking()
            } else {
                init.make_progress(step.max(Duration::from_millis(1)))
            };
            match res {
                Ok(()) => {
                    // No pending work: every target is set up (connected, or idle and retried by MXL on the next transfer).
                    for r in targets.keys() {
                        self.set_attach_state(r, AttachState::Attached, None);
                    }
                    return;
                }
                Err(mxl::Error::NotReady) | Err(mxl::Error::Timeout) => {}
                Err(mxl::Error::Interrupted) => return,
                Err(e) => {
                    self.stats.set_error(format!("make progress: {e}"));
                    if self.stats.set_state(WorkerState::Degraded) {
                        self.state
                            .emit("initiator", self.id, "DEGRADED", Some(e.to_string()));
                    }
                    std::thread::sleep(Duration::from_millis(5));
                    return;
                }
            }
            if Instant::now() >= deadline {
                return;
            }
        }
    }

    /// Marks connections that exceeded the timeout as failed and updates the worker state.
    fn housekeeping<S: initiator::states::InitiatorOperational>(
        &self,
        init: &Initiator<S>,
        targets: &mut HashMap<String, Attached>,
    ) {
        let timed_out: Vec<String> = {
            let views = self.attached.lock().unwrap();
            views
                .iter()
                .filter(|v| v.state == AttachState::Attaching)
                .filter(|v| {
                    targets
                        .get(&v.target_ref)
                        .is_some_and(|a| a.since.elapsed() > self.connect_timeout)
                })
                .map(|v| v.target_ref.clone())
                .collect()
        };
        for r in timed_out {
            if let Some(a) = targets.remove(&r) {
                let _ = init.remove_target(&a.info);
            }
            self.set_attach_state(
                &r,
                AttachState::Failed,
                Some(format!(
                    "not connected within {} ms",
                    self.connect_timeout.as_millis()
                )),
            );
        }
        let any_connecting = self
            .attached
            .lock()
            .unwrap()
            .iter()
            .any(|v| v.state == AttachState::Attaching);
        let new_state = if targets.is_empty() {
            WorkerState::Ready
        } else if any_connecting {
            WorkerState::Connecting
        } else if self.stats.state() == WorkerState::Degraded
            && crate::state::now_ms()
                .saturating_sub(self.stats.last_activity_ms.load(Ordering::Relaxed))
                > 1000
        {
            WorkerState::Degraded
        } else {
            WorkerState::Active
        };
        if self.stats.set_state(new_state) {
            self.state
                .emit("initiator", self.id, new_state.as_str(), None);
        }
    }

    fn idle_wait(&self) {
        // Nothing to send: sleep briefly; commands are picked up on the next pass.
        std::thread::sleep(Duration::from_millis(20));
    }

    fn run_discrete(
        &self,
        fabrics: &FabricsInstance,
        init: Initiator<initiator::states::Grain>,
        reader: mxl::GrainReader,
        info: &mxl::FlowInfo,
    ) -> mxl::Result<()> {
        let rate = info.config.common().grain_rate()?;
        let period =
            Duration::from_secs_f64(rate.denominator as f64 / rate.numerator.max(1) as f64);
        let mut targets: HashMap<String, Attached> = HashMap::new();
        let mut index = self.domain.instance.get_current_index(&rate);
        let mut last_housekeeping = Instant::now();

        while !self.stats.should_stop() {
            if self.process_commands(fabrics, &init, &mut targets) {
                index = self.domain.instance.get_current_index(&rate);
            }
            if last_housekeeping.elapsed() > Duration::from_millis(250) {
                self.housekeeping(&init, &mut targets);
                last_housekeeping = Instant::now();
            }
            if targets.is_empty() {
                self.idle_wait();
                index = self.domain.instance.get_current_index(&rate);
                continue;
            }
            match reader.get_complete_grain(index, period.min(Duration::from_millis(40))) {
                Ok(grain) => {
                    let invalid = grain.flags & 1 != 0;
                    let (start, end) = if invalid {
                        (0, 0)
                    } else {
                        (0, grain.total_slices)
                    };
                    loop {
                        match init.transfer(index, start, end) {
                            Err(mxl::Error::NotReady) => {
                                let _ = init.make_progress_non_blocking();
                                if self.stats.should_stop() {
                                    return Ok(());
                                }
                            }
                            Err(e) => return Err(e),
                            Ok(()) => break,
                        }
                    }
                    self.progress(&init, &targets, period);
                    self.stats.units.fetch_add(1, Ordering::Relaxed);
                    self.stats.batches.fetch_add(1, Ordering::Relaxed);
                    if invalid {
                        self.stats.invalid.fetch_add(1, Ordering::Relaxed);
                    } else {
                        self.stats
                            .bytes
                            .fetch_add(grain.total_size as u64, Ordering::Relaxed);
                    }
                    self.stats.last_index.store(index, Ordering::Relaxed);
                    let now = self.domain.instance.get_current_index(&rate);
                    self.stats
                        .latency_units
                        .store(now.saturating_sub(index) as i64, Ordering::Relaxed);
                    self.stats.touch();
                    index += 1;
                }
                Err(mxl::Error::OutOfRangeTooLate) => {
                    let now = self.domain.instance.get_current_index(&rate);
                    self.stats
                        .skipped
                        .fetch_add(now.saturating_sub(index), Ordering::Relaxed);
                    index = now;
                }
                Err(mxl::Error::OutOfRangeTooEarly)
                | Err(mxl::Error::Timeout)
                | Err(mxl::Error::NotReady) => {
                    let _ = init.make_progress_non_blocking();
                }
                Err(e) => {
                    self.stats.set_error(format!("read grain {index}: {e}"));
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
        for (_, a) in targets.drain() {
            let _ = init.remove_target(&a.info);
        }
        let _ = init.make_progress(Duration::from_millis(500));
        Ok(())
    }

    fn run_continuous(
        &self,
        fabrics: &FabricsInstance,
        init: Initiator<initiator::states::Samples>,
        reader: mxl::SamplesReader,
        info: &mxl::FlowInfo,
    ) -> mxl::Result<()> {
        let rate = info.config.common().sample_rate()?;
        let count = (info.config.common().max_sync_batch_size_hint() as usize).max(1);
        let batch_time = Duration::from_secs_f64(
            count as f64 * rate.denominator as f64 / rate.numerator.max(1) as f64,
        );
        let mut targets: HashMap<String, Attached> = HashMap::new();
        let mut index = self.domain.instance.get_current_index(&rate);
        let mut last_housekeeping = Instant::now();

        while !self.stats.should_stop() {
            if self.process_commands(fabrics, &init, &mut targets) {
                index = self.domain.instance.get_current_index(&rate);
            }
            if last_housekeeping.elapsed() > Duration::from_millis(250) {
                self.housekeeping(&init, &mut targets);
                last_housekeeping = Instant::now();
            }
            if targets.is_empty() {
                self.idle_wait();
                index = self.domain.instance.get_current_index(&rate);
                continue;
            }
            match reader.get_samples(index, count, batch_time.max(Duration::from_millis(2)) * 2) {
                Ok(_) => {
                    loop {
                        match init.transfer(index, count) {
                            Err(mxl::Error::NotReady) => {
                                let _ = init.make_progress_non_blocking();
                                if self.stats.should_stop() {
                                    return Ok(());
                                }
                            }
                            Err(e) => return Err(e),
                            Ok(()) => break,
                        }
                    }
                    self.progress(&init, &targets, batch_time.max(Duration::from_millis(1)));
                    self.stats.units.fetch_add(count as u64, Ordering::Relaxed);
                    self.stats.batches.fetch_add(1, Ordering::Relaxed);
                    self.stats.last_index.store(index, Ordering::Relaxed);
                    let now = self.domain.instance.get_current_index(&rate);
                    self.stats
                        .latency_units
                        .store(now.saturating_sub(index) as i64, Ordering::Relaxed);
                    self.stats.touch();
                    index += count as u64;
                }
                Err(mxl::Error::OutOfRangeTooLate) => {
                    let now = self.domain.instance.get_current_index(&rate);
                    self.stats
                        .skipped
                        .fetch_add(now.saturating_sub(index), Ordering::Relaxed);
                    index = now;
                }
                Err(mxl::Error::OutOfRangeTooEarly)
                | Err(mxl::Error::Timeout)
                | Err(mxl::Error::NotReady) => {
                    let _ = init.make_progress_non_blocking();
                }
                Err(e) => {
                    self.stats.set_error(format!("read samples {index}: {e}"));
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
        for (_, a) in targets.drain() {
            let _ = init.remove_target(&a.info);
        }
        let _ = init.make_progress(Duration::from_millis(500));
        Ok(())
    }
}
