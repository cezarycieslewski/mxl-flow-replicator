//! Shared agent state: loaded MXL libraries, domains, workers and the event bus.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
    },
};

use chrono::{DateTime, Utc};
use serde::Serialize;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::{
    config::Config, domains::DomainRegistry, generator::GeneratorHandle,
    initiator::InitiatorHandle, target::TargetHandle,
};

pub type MxlApi = Arc<mxl::MxlApi>;
pub type FabricsApi = Arc<mxl::MxlFabricsApi>;

pub struct AppState {
    pub config: Config,
    pub node_id: String,
    pub started_at: DateTime<Utc>,
    pub mxl_version: String,
    pub fabrics_api: FabricsApi,
    pub domains: DomainRegistry,
    pub targets: RwLock<HashMap<Uuid, Arc<TargetHandle>>>,
    pub initiators: RwLock<HashMap<Uuid, Arc<InitiatorHandle>>>,
    pub generators: RwLock<HashMap<Uuid, Arc<GeneratorHandle>>>,
    pub ports: PortPool,
    pub events: broadcast::Sender<Event>,
}

pub type SharedState = Arc<AppState>;

impl AppState {
    pub fn emit(&self, kind: &str, object_id: Uuid, state: &str, detail: Option<String>) {
        let ev = Event {
            kind: kind.to_string(),
            object_id,
            state: state.to_string(),
            detail,
            node_id: self.node_id.clone(),
            timestamp: Utc::now(),
        };
        tracing::info!(kind = %ev.kind, id = %ev.object_id, state = %ev.state, detail = ?ev.detail, "event");
        let _ = self.events.send(ev);
    }
}

/// State-change event, streamed to the controller over `GET /agent/v1/events`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    /// `target`, `initiator`, `initiator-target` or `test-source`.
    pub kind: String,
    pub object_id: Uuid,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub node_id: String,
    pub timestamp: DateTime<Utc>,
}

/// Lifecycle of a target, initiator or test source worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkerState {
    /// Worker thread is setting up MXL and Fabrics objects.
    Starting,
    /// Set up and waiting: a target waiting for the first grain, an initiator without targets.
    Ready,
    /// Initiator has targets that have not finished connecting.
    Connecting,
    /// Data is moving.
    Active,
    /// Data stopped arriving (target) or progress keeps failing (initiator).
    Degraded,
    /// The worker stopped because of an error; see `lastError`.
    Failed,
    Stopping,
    Stopped,
}

impl WorkerState {
    pub fn as_str(&self) -> &'static str {
        match self {
            WorkerState::Starting => "STARTING",
            WorkerState::Ready => "READY",
            WorkerState::Connecting => "CONNECTING",
            WorkerState::Active => "ACTIVE",
            WorkerState::Degraded => "DEGRADED",
            WorkerState::Failed => "FAILED",
            WorkerState::Stopping => "STOPPING",
            WorkerState::Stopped => "STOPPED",
        }
    }
}

/// Counters and status shared between a worker thread and the API.
#[derive(Debug)]
pub struct WorkerStats {
    pub state: Mutex<WorkerState>,
    pub last_error: Mutex<Option<String>>,
    /// Grains (discrete) or samples (continuous) moved.
    pub units: AtomicU64,
    /// Transfer or commit operations.
    pub batches: AtomicU64,
    pub bytes: AtomicU64,
    pub last_index: AtomicU64,
    /// Wall-clock time of the last grain or batch, ms since the Unix epoch (0 = never).
    pub last_activity_ms: AtomicU64,
    /// `current index - last index`, in grains or samples (-1 = unknown).
    pub latency_units: AtomicI64,
    pub errors: AtomicU64,
    /// Grains or samples skipped because the reader fell behind (TOO_LATE).
    pub skipped: AtomicU64,
    /// Grains sent header-only because the writer marked them invalid.
    pub invalid: AtomicU64,
    pub stop: AtomicBool,
}

impl Default for WorkerStats {
    fn default() -> Self {
        Self {
            state: Mutex::new(WorkerState::Starting),
            last_error: Mutex::new(None),
            units: AtomicU64::new(0),
            batches: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            last_index: AtomicU64::new(0),
            last_activity_ms: AtomicU64::new(0),
            latency_units: AtomicI64::new(-1),
            errors: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
            invalid: AtomicU64::new(0),
            stop: AtomicBool::new(false),
        }
    }
}

impl WorkerStats {
    pub fn state(&self) -> WorkerState {
        *self.state.lock().unwrap()
    }
    /// Sets the state and returns true when it changed.
    pub fn set_state(&self, s: WorkerState) -> bool {
        let mut g = self.state.lock().unwrap();
        let changed = *g != s;
        *g = s;
        changed
    }
    pub fn set_error(&self, e: impl Into<String>) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        *self.last_error.lock().unwrap() = Some(e.into());
    }
    pub fn should_stop(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }
    pub fn touch(&self) {
        self.last_activity_ms.store(now_ms(), Ordering::Relaxed);
    }
    pub fn view(&self) -> StatsView {
        let last = self.last_activity_ms.load(Ordering::Relaxed);
        StatsView {
            units: self.units.load(Ordering::Relaxed),
            batches: self.batches.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            last_index: self.last_index.load(Ordering::Relaxed),
            last_activity: (last > 0)
                .then(|| DateTime::<Utc>::from_timestamp_millis(last as i64).unwrap_or_default()),
            idle_ms: (last > 0).then(|| now_ms().saturating_sub(last)),
            latency: {
                let l = self.latency_units.load(Ordering::Relaxed);
                (l >= 0).then_some(l)
            },
            errors: self.errors.load(Ordering::Relaxed),
            skipped: self.skipped.load(Ordering::Relaxed),
            invalid: self.invalid.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatsView {
    /// Grains (video/data) or samples (audio) moved.
    pub units: u64,
    pub batches: u64,
    pub bytes: u64,
    pub last_index: u64,
    pub last_activity: Option<DateTime<Utc>>,
    pub idle_ms: Option<u64>,
    /// Distance between the current TAI index and the last moved index, in grains or samples.
    pub latency: Option<i64>,
    pub errors: u64,
    pub skipped: u64,
    pub invalid: u64,
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Hands out fabric service ports to targets.
pub struct PortPool {
    range: (u16, u16),
    used: Mutex<std::collections::HashSet<u16>>,
}

impl PortPool {
    pub fn new(range: (u16, u16)) -> Self {
        Self {
            range,
            used: Mutex::new(Default::default()),
        }
    }
    pub fn allocate(&self) -> Option<u16> {
        let mut used = self.used.lock().unwrap();
        (self.range.0..=self.range.1).find(|p| used.insert(*p))
    }
    /// Marks a caller-chosen port as used; false when it was already taken.
    pub fn reserve(&self, port: u16) -> bool {
        self.used.lock().unwrap().insert(port)
    }
    pub fn release(&self, port: u16) {
        self.used.lock().unwrap().remove(&port);
    }
    pub fn in_use(&self) -> usize {
        self.used.lock().unwrap().len()
    }
}
