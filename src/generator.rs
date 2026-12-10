//! Test sources: synthetic flows written into a local domain, so a replication can be tested
//! end to end without a real media function. Enabled with AGENT_ENABLE_TEST_SOURCES=true.

use std::{
    sync::{Arc, Mutex, atomic::Ordering},
    thread,
    time::Duration,
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use uuid::Uuid;

use crate::{
    domains::Domain,
    error::{ApiError, ApiResult},
    state::{SharedState, StatsView, WorkerState, WorkerStats},
};

/// `POST /agent/v1/test-sources`
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateGeneratorRequest {
    pub domain_id: String,
    /// `video` (1080p v210), `audio` (float32) or `data` (ST 291). Ignored when `flowDef` is given.
    #[serde(default)]
    pub kind: Option<String>,
    /// Full flow definition to write. Takes precedence over `kind`.
    #[serde(default)]
    pub flow_def: Option<Value>,
    /// Flow id for a template flow. Random when empty.
    #[serde(default)]
    pub flow_id: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    /// Video/data grain rate, e.g. `{"numerator": 50, "denominator": 1}`. Default 50/1.
    #[serde(default)]
    pub grain_rate: Option<Value>,
    /// Audio channel count. Default 2.
    #[serde(default)]
    pub channel_count: Option<u32>,
    #[serde(default)]
    pub flow_options: Option<Value>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneratorView {
    pub id: Uuid,
    pub domain_id: Uuid,
    pub flow_id: String,
    pub kind: String,
    pub state: WorkerState,
    pub last_error: Option<String>,
    pub flow_def: Value,
    pub created_at: DateTime<Utc>,
    pub stats: StatsView,
}

pub struct GeneratorHandle {
    pub id: Uuid,
    pub domain_id: Uuid,
    pub flow_id: String,
    pub kind: String,
    pub flow_def: Value,
    pub created_at: DateTime<Utc>,
    pub stats: Arc<WorkerStats>,
    pub thread: Mutex<Option<thread::JoinHandle<()>>>,
}

impl GeneratorHandle {
    pub fn view(&self) -> GeneratorView {
        GeneratorView {
            id: self.id,
            domain_id: self.domain_id,
            flow_id: self.flow_id.clone(),
            kind: self.kind.clone(),
            state: self.stats.state(),
            last_error: self.stats.last_error.lock().unwrap().clone(),
            flow_def: self.flow_def.clone(),
            created_at: self.created_at,
            stats: self.stats.view(),
        }
    }
}

fn template(kind: &str, id: &str, label: &str, rate: Value, channels: u32) -> ApiResult<Value> {
    let role = match kind {
        "audio" => "Audio",
        "data" => "Data",
        _ => "Video",
    };
    // MXL requires an NMOS group hint ("<group-name>:<role>") on every flow.
    let group = label.replace(':', "-");
    let common = json!({
        "id": id,
        "label": label,
        "description": "Synthetic test source written by mxl-flow-replicator",
        "tags": { "urn:x-nmos:tag:grouphint/v1.0": [format!("{group}:{role}")] },
        "parents": [],
    });
    let mut v = match kind {
        "video" => json!({
            "format": "urn:x-nmos:format:video",
            "media_type": "video/v210",
            "grain_rate": rate,
            "frame_width": 1920,
            "frame_height": 1080,
            "interlace_mode": "progressive",
            "colorspace": "BT709",
            "components": [
                {"name": "Y", "width": 1920, "height": 1080, "bit_depth": 10},
                {"name": "Cb", "width": 960, "height": 1080, "bit_depth": 10},
                {"name": "Cr", "width": 960, "height": 1080, "bit_depth": 10}
            ]
        }),
        "audio" => json!({
            "format": "urn:x-nmos:format:audio",
            "media_type": "audio/float32",
            "sample_rate": {"numerator": 48000},
            "channel_count": channels,
            "bit_depth": 32
        }),
        "data" => json!({
            "format": "urn:x-nmos:format:data",
            "media_type": "video/smpte291",
            "grain_rate": rate
        }),
        other => {
            return Err(ApiError::bad_request(
                "invalid-kind",
                format!("unknown test source kind '{other}', expected video, audio or data"),
            ));
        }
    };
    let obj = v.as_object_mut().unwrap();
    for (k, val) in common.as_object().unwrap() {
        obj.insert(k.clone(), val.clone());
    }
    Ok(v)
}

pub async fn create(
    state: SharedState,
    req: CreateGeneratorRequest,
) -> ApiResult<Arc<GeneratorHandle>> {
    let domain = state.domains.get(&req.domain_id)?.clone();
    let flow_def = match &req.flow_def {
        Some(Value::String(s)) => serde_json::from_str(s)
            .map_err(|e| ApiError::bad_request("invalid-flow-definition", e.to_string()))?,
        Some(v @ Value::Object(_)) => v.clone(),
        Some(_) => {
            return Err(ApiError::bad_request(
                "invalid-flow-definition",
                "flowDef must be an object",
            ));
        }
        None => {
            let kind = req.kind.clone().unwrap_or_else(|| "video".into());
            let id = req
                .flow_id
                .clone()
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let label = req
                .label
                .clone()
                .unwrap_or_else(|| format!("Test {kind} source"));
            let rate = req
                .grain_rate
                .clone()
                .unwrap_or(json!({"numerator": 50, "denominator": 1}));
            template(&kind, &id, &label, rate, req.channel_count.unwrap_or(2))?
        }
    };
    let flow_id = flow_def
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::bad_request("invalid-flow-definition", "flowDef has no 'id'"))?
        .to_string();
    let kind = flow_def
        .get("format")
        .and_then(Value::as_str)
        .and_then(|f| f.rsplit(':').next())
        .unwrap_or("unknown")
        .to_string();

    let id = Uuid::new_v4();
    let stats = Arc::new(WorkerStats::default());
    let (tx, rx) = oneshot::channel::<ApiResult<()>>();
    let text = flow_def.to_string();
    let options = req.flow_options.as_ref().map(|o| o.to_string());
    let s2 = stats.clone();
    let d2 = domain.clone();
    let join = thread::Builder::new()
        .name(format!("testsrc-{}", &id.to_string()[..8]))
        .spawn(move || run(d2, text, options, s2, tx))
        .map_err(|e| ApiError::internal("worker-spawn", e.to_string()))?;
    match rx.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            let _ = join.join();
            return Err(e);
        }
        Err(_) => {
            let _ = join.join();
            return Err(ApiError::internal(
                "test-source-failed",
                "test source exited during setup",
            ));
        }
    }
    let handle = Arc::new(GeneratorHandle {
        id,
        domain_id: domain.id,
        flow_id,
        kind,
        flow_def,
        created_at: Utc::now(),
        stats,
        thread: Mutex::new(Some(join)),
    });
    state.generators.write().unwrap().insert(id, handle.clone());
    state.emit("test-source", id, "ACTIVE", None);
    Ok(handle)
}

pub async fn destroy(state: SharedState, handle: Arc<GeneratorHandle>) {
    handle.stats.stop.store(true, Ordering::SeqCst);
    let join = handle.thread.lock().unwrap().take();
    if let Some(j) = join {
        let _ = tokio::task::spawn_blocking(move || j.join()).await;
    }
    handle.stats.set_state(WorkerState::Stopped);
    state.emit("test-source", handle.id, "STOPPED", None);
}

fn run(
    domain: Domain,
    flow_def: String,
    options: Option<String>,
    stats: Arc<WorkerStats>,
    reply: oneshot::Sender<ApiResult<()>>,
) {
    let (writer, info, _) = match domain
        .instance
        .create_flow_writer(&flow_def, options.as_deref())
    {
        Ok(x) => x,
        Err(e) => {
            let _ = reply.send(Err(crate::error::flow_writer_error(&e)));
            return;
        }
    };
    if reply.send(Ok(())).is_err() {
        return;
    }
    stats.set_state(WorkerState::Active);
    let inst = &domain.instance;
    let res = if info.is_discrete_flow() {
        writer.to_grain_writer().and_then(|w| {
            let rate = info.common().grain_rate()?;
            let mut idx = inst.get_current_index(&rate);
            while !stats.should_stop() {
                let mut g = w.open_grain(idx)?;
                let slices = g.total_slices();
                let p = g.payload_mut();
                // Moving ramp, so a reader can see the content change per grain.
                let shift = (idx % 256) as u8;
                for (i, b) in p.iter_mut().enumerate() {
                    *b = (i as u8).wrapping_add(shift);
                }
                let len = p.len() as u64;
                g.commit(slices)?;
                stats.units.fetch_add(1, Ordering::Relaxed);
                stats.batches.fetch_add(1, Ordering::Relaxed);
                stats.bytes.fetch_add(len, Ordering::Relaxed);
                stats.last_index.store(idx, Ordering::Relaxed);
                stats.touch();
                idx += 1;
                let wait = inst
                    .get_duration_until_index(idx, &rate)
                    .unwrap_or(Duration::from_millis(20));
                inst.sleep_for(wait);
            }
            Ok(())
        })
    } else {
        writer.to_samples_writer().and_then(|w| {
            let rate = info.common().sample_rate()?;
            // 1 ms batches at 48 kHz.
            let batch = ((rate.numerator as u64) / (1000 * rate.denominator.max(1) as u64)).max(1);
            let mut idx = inst.get_current_index(&rate);
            let mut phase = 0f32;
            let step = 2.0 * std::f32::consts::PI * 1000.0
                / (rate.numerator as f32 / rate.denominator.max(1) as f32);
            while !stats.should_stop() {
                let mut s = w.open_samples(idx, batch as usize)?;
                for ch in 0..s.channels() {
                    let (a, b) = s.channel_data_mut(ch)?;
                    let mut ph = phase;
                    for buf in [a, b] {
                        for chunk in buf.chunks_exact_mut(4) {
                            chunk.copy_from_slice(&(0.25 * ph.sin()).to_le_bytes());
                            ph += step;
                        }
                    }
                }
                phase = (phase + step * batch as f32) % (2.0 * std::f32::consts::PI);
                s.commit()?;
                stats.units.fetch_add(batch, Ordering::Relaxed);
                stats.batches.fetch_add(1, Ordering::Relaxed);
                stats.last_index.store(idx, Ordering::Relaxed);
                stats.touch();
                idx += batch;
                let wait = inst
                    .get_duration_until_index(idx, &rate)
                    .unwrap_or(Duration::from_millis(1));
                inst.sleep_for(wait);
            }
            Ok(())
        })
    };
    if let Err(e) = res {
        stats.set_error(e.to_string());
        stats.set_state(WorkerState::Failed);
    }
}
