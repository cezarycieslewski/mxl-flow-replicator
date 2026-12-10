//! MXL domain registry and flow inventory.
//!
//! A domain is identified by the `id` in its `domain_def.json` (AMWA BCP-007-03). The agent
//! creates that file, with a new id, for a configured domain directory that has none.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use crate::{
    error::{ApiError, ApiResult},
    state::MxlApi,
};

#[derive(Clone)]
pub struct Domain {
    pub id: Uuid,
    pub label: String,
    pub path: PathBuf,
    pub instance: mxl::MxlInstance,
    pub is_tmpfs: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DomainView {
    pub id: Uuid,
    pub label: String,
    pub path: String,
    pub is_tmpfs: bool,
    pub flow_count: usize,
}

pub struct DomainRegistry {
    domains: BTreeMap<Uuid, Domain>,
}

impl DomainRegistry {
    pub fn load(api: &MxlApi, entries: &[String]) -> anyhow::Result<Self> {
        let mut domains = BTreeMap::new();
        for entry in entries.iter().map(|e| e.trim()).filter(|e| !e.is_empty()) {
            let (label, path) = match entry.split_once('=') {
                Some((l, p)) => (Some(l.trim().to_string()), PathBuf::from(p.trim())),
                None => (None, PathBuf::from(entry)),
            };
            std::fs::create_dir_all(&path).map_err(|e| {
                anyhow::anyhow!("cannot create domain directory {}: {e}", path.display())
            })?;
            let (id, def_label) = read_or_create_domain_def(&path, label.as_deref())?;
            let path_str = path.to_string_lossy().to_string();
            let instance = mxl::MxlInstance::new(api.clone(), &path_str, "")
                .map_err(|e| anyhow::anyhow!("cannot open MXL domain {path_str}: {e}"))?;
            let is_tmpfs = mxl::is_tmp_fs(api, &path_str).unwrap_or(false);
            if !is_tmpfs {
                tracing::warn!(domain = %path_str, "domain is not on tmpfs; MXL expects a tmpfs mount");
            }
            tracing::info!(domain_id = %id, path = %path_str, "domain loaded");
            anyhow::ensure!(
                !domains.contains_key(&id),
                "two configured domains share the id {id}"
            );
            domains.insert(
                id,
                Domain {
                    id,
                    label: label.unwrap_or(def_label),
                    path,
                    instance,
                    is_tmpfs,
                },
            );
        }
        anyhow::ensure!(
            !domains.is_empty(),
            "no MXL domain configured (MXL_DOMAINS)"
        );
        Ok(Self { domains })
    }

    pub fn get(&self, id: &str) -> ApiResult<&Domain> {
        let uuid = Uuid::parse_str(id).map_err(|_| {
            ApiError::bad_request("invalid-id", format!("'{id}' is not a domain UUID"))
        })?;
        self.domains.get(&uuid).ok_or_else(|| {
            ApiError::not_found(
                "domain-not-found",
                format!("domain {id} is not served by this agent"),
            )
        })
    }

    pub fn all(&self) -> impl Iterator<Item = &Domain> {
        self.domains.values()
    }

    pub fn len(&self) -> usize {
        self.domains.len()
    }
}

fn read_or_create_domain_def(path: &Path, label: Option<&str>) -> anyhow::Result<(Uuid, String)> {
    let def_path = path.join("domain_def.json");
    if let Ok(text) = std::fs::read_to_string(&def_path) {
        let v: Value = serde_json::from_str(&text)
            .map_err(|e| anyhow::anyhow!("{} is not valid JSON: {e}", def_path.display()))?;
        let id = v
            .get("id")
            .and_then(Value::as_str)
            .and_then(|s| Uuid::parse_str(s).ok())
            .ok_or_else(|| anyhow::anyhow!("{} has no valid 'id'", def_path.display()))?;
        let l = v
            .get("label")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        return Ok((id, l));
    }
    let id = Uuid::new_v4();
    let l = label.map(str::to_string).unwrap_or_else(|| {
        path.file_name()
            .map(|f| f.to_string_lossy().to_string())
            .unwrap_or_default()
    });
    let def = serde_json::json!({
        "id": id,
        "label": l,
        "description": "Created by mxl-flow-replicator",
        "tags": {}
    });
    std::fs::write(&def_path, serde_json::to_string_pretty(&def)?)?;
    tracing::info!(path = %def_path.display(), %id, "created domain_def.json");
    Ok((id, l))
}

/// Summary of one flow, from its `flow_def.json` and writer state.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FlowSummary {
    pub id: String,
    pub label: Option<String>,
    pub format: Option<String>,
    pub media_type: Option<String>,
    /// True when a writer currently holds the flow.
    pub active: Option<bool>,
    pub replicable: bool,
    pub uri: String,
}

/// Detail of one flow, including ring geometry and the current head index.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FlowDetail {
    #[serde(flatten)]
    pub summary: FlowSummary,
    pub definition: Value,
    pub discrete: bool,
    pub rate: Rational,
    pub head_index: Option<u64>,
    /// Current TAI index at the flow's rate, for comparison with `headIndex`.
    pub current_index: Option<u64>,
    pub grain_count: Option<u32>,
    pub slice_sizes: Option<Vec<u32>>,
    pub channel_count: Option<u32>,
    pub buffer_length: Option<u32>,
    pub max_sync_batch_size_hint: u32,
    pub last_write_time: Option<u64>,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct Rational {
    pub numerator: i64,
    pub denominator: i64,
}

impl From<mxl::Rational> for Rational {
    fn from(r: mxl::Rational) -> Self {
        Self {
            numerator: r.numerator,
            denominator: r.denominator,
        }
    }
}

pub const REPLICABLE_FORMATS: [&str; 3] = [
    "urn:x-nmos:format:video",
    "urn:x-nmos:format:audio",
    "urn:x-nmos:format:data",
];

pub fn is_replicable_format(format: Option<&str>) -> bool {
    format.is_some_and(|f| REPLICABLE_FORMATS.contains(&f))
}

impl Domain {
    pub fn view(&self) -> DomainView {
        DomainView {
            id: self.id,
            label: self.label.clone(),
            path: self.path.to_string_lossy().to_string(),
            is_tmpfs: self.is_tmpfs,
            flow_count: self.flow_ids().len(),
        }
    }

    /// Flow ids found as `<id>.mxl-flow` directories.
    pub fn flow_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = std::fs::read_dir(&self.path)
            .map(|rd| {
                rd.filter_map(Result::ok)
                    .filter_map(|e| {
                        let name = e.file_name().to_string_lossy().to_string();
                        name.strip_suffix(".mxl-flow")
                            .filter(|id| Uuid::parse_str(id).is_ok())
                            .map(str::to_string)
                    })
                    .collect()
            })
            .unwrap_or_default();
        ids.sort();
        ids
    }

    pub fn uri(&self, flow_id: &str) -> String {
        format!("mxl://{}?id={}", self.path.to_string_lossy(), flow_id)
    }

    pub fn flow_def(&self, flow_id: &str) -> ApiResult<Value> {
        let text = self
            .instance
            .get_flow_def(flow_id)
            .map_err(|e| ApiError::from_mxl("flow-not-found", &format!("flow {flow_id}"), &e))?;
        serde_json::from_str(&text).map_err(|e| {
            ApiError::internal("invalid-flow-definition", format!("flow {flow_id}: {e}"))
        })
    }

    pub fn summary(&self, flow_id: &str) -> ApiResult<FlowSummary> {
        let def = self.flow_def(flow_id)?;
        let format = def
            .get("format")
            .and_then(Value::as_str)
            .map(str::to_string);
        Ok(FlowSummary {
            id: flow_id.to_string(),
            label: def.get("label").and_then(Value::as_str).map(str::to_string),
            media_type: def
                .get("media_type")
                .and_then(Value::as_str)
                .map(str::to_string),
            active: self.instance.is_flow_active(flow_id).ok(),
            replicable: is_replicable_format(format.as_deref()),
            format,
            uri: self.uri(flow_id),
        })
    }

    pub fn list_flows(&self) -> Vec<FlowSummary> {
        self.flow_ids()
            .iter()
            .filter_map(|id| match self.summary(id) {
                Ok(s) => Some(s),
                Err(e) => {
                    tracing::debug!(flow = %id, error = %e, "skipping unreadable flow");
                    None
                }
            })
            .collect()
    }

    pub fn detail(&self, flow_id: &str) -> ApiResult<FlowDetail> {
        let summary = self.summary(flow_id)?;
        let definition = self.flow_def(flow_id)?;
        let reader = self.instance.create_flow_reader(flow_id).map_err(|e| {
            ApiError::from_mxl("flow-not-found", &format!("open reader for {flow_id}"), &e)
        })?;
        let info = reader
            .get_info()
            .map_err(|e| ApiError::from_mxl("flow-info", &format!("read info of {flow_id}"), &e))?;
        let common = info.config.common();
        let rate = common.grain_or_sample_rate();
        let discrete = info.config.is_discrete_flow();
        let (grain_count, slice_sizes, channel_count, buffer_length) = if discrete {
            let d = info.config.discrete().ok();
            (
                d.map(|d| d.grainCount),
                d.map(|d| d.sliceSizes.iter().copied().filter(|s| *s > 0).collect()),
                None,
                None,
            )
        } else {
            let c = info.config.continuous().ok();
            (
                None,
                None,
                c.map(|c| c.channelCount),
                c.map(|c| c.bufferLength),
            )
        };
        Ok(FlowDetail {
            summary,
            definition,
            discrete,
            rate: rate.into(),
            head_index: Some(info.runtime.head_index()),
            current_index: (rate.denominator != 0).then(|| self.instance.get_current_index(&rate)),
            grain_count,
            slice_sizes,
            channel_count,
            buffer_length,
            max_sync_batch_size_hint: common.max_sync_batch_size_hint(),
            last_write_time: Some(info.runtime.last_write_time()),
        })
    }
}
