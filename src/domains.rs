//! MXL domain registry and flow inventory.
//!
//! A domain is identified by the `id` in its `domain_def.json` (AMWA BCP-007-03). The agent
//! creates that file, with a new id, for a configured domain directory that has none.
//! Discovered domains are never written to: one without `domain_def.json` gets an id derived
//! from its path.

use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
    sync::RwLock,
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
    pub source: DomainSource,
}

/// How the agent knows a domain: listed in `MXL_DOMAINS`, or found under a
/// `MXL_DOMAIN_DISCOVERY` root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DomainSource {
    Configured,
    Discovered,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DomainView {
    pub id: Uuid,
    pub label: String,
    pub path: String,
    pub is_tmpfs: bool,
    pub flow_count: usize,
    pub source: DomainSource,
}

/// The domains this agent serves: the configured ones, plus every MXL domain found one
/// level below the discovery roots (e.g. `/dev/shm/mxl2`). Discovery runs at start-up, on
/// every domain listing and whenever an unknown domain id is requested, so domains created
/// later appear without a restart and removed ones disappear.
pub struct DomainRegistry {
    api: MxlApi,
    roots: Vec<PathBuf>,
    name_patterns: Vec<String>,
    domains: RwLock<BTreeMap<Uuid, Domain>>,
}

impl DomainRegistry {
    pub fn load(
        api: &MxlApi,
        entries: &[String],
        roots: &[String],
        name_patterns: &[String],
    ) -> anyhow::Result<Self> {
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
            let domain = open_domain(
                api,
                &path,
                id,
                label.unwrap_or(def_label),
                DomainSource::Configured,
            )?;
            anyhow::ensure!(
                !domains.contains_key(&id),
                "two configured domains share the id {id}"
            );
            domains.insert(id, domain);
        }
        let registry = Self {
            api: api.clone(),
            roots: roots
                .iter()
                .map(|r| r.trim())
                .filter(|r| !r.is_empty())
                .map(PathBuf::from)
                .collect(),
            name_patterns: name_patterns
                .iter()
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty())
                .collect(),
            domains: RwLock::new(domains),
        };
        registry.refresh();
        anyhow::ensure!(
            registry.len() > 0,
            "no MXL domain configured (MXL_DOMAINS) or found (MXL_DOMAIN_DISCOVERY)"
        );
        Ok(registry)
    }

    /// Re-scans the discovery roots: adds new domains, drops discovered ones that are gone.
    pub fn refresh(&self) {
        if self.roots.is_empty() {
            return;
        }
        let found = discover(&self.roots, &self.name_patterns);
        let mut map = self.domains.write().expect("domain registry lock");
        let known: HashSet<PathBuf> = map.values().map(|d| canonical(&d.path)).collect();
        for path in found {
            if known.contains(&path) {
                continue;
            }
            let (id, label) = discovered_identity(&path);
            if let Some(other) = map.get(&id) {
                tracing::warn!(path = %path.display(), other = %other.path.display(), %id,
                    "skipping discovered domain: its id is already served");
                continue;
            }
            match open_domain(&self.api, &path, id, label, DomainSource::Discovered) {
                Ok(d) => {
                    map.insert(id, d);
                }
                Err(e) => {
                    tracing::warn!(path = %path.display(), error = %e, "cannot open discovered domain")
                }
            }
        }
        map.retain(|id, d| {
            let keep = d.source == DomainSource::Configured || d.path.is_dir();
            if !keep {
                tracing::info!(domain_id = %id, path = %d.path.display(), "discovered domain removed");
            }
            keep
        });
    }

    pub fn get(&self, id: &str) -> ApiResult<Domain> {
        let uuid = Uuid::parse_str(id).map_err(|_| {
            ApiError::bad_request("invalid-id", format!("'{id}' is not a domain UUID"))
        })?;
        if let Some(d) = self
            .domains
            .read()
            .expect("domain registry lock")
            .get(&uuid)
        {
            return Ok(d.clone());
        }
        self.refresh();
        self.domains
            .read()
            .expect("domain registry lock")
            .get(&uuid)
            .cloned()
            .ok_or_else(|| {
                ApiError::not_found(
                    "domain-not-found",
                    format!("domain {id} is not served by this agent"),
                )
            })
    }

    /// All domains, after a discovery scan.
    pub fn all(&self) -> Vec<Domain> {
        self.refresh();
        self.domains
            .read()
            .expect("domain registry lock")
            .values()
            .cloned()
            .collect()
    }

    pub fn len(&self) -> usize {
        self.domains.read().expect("domain registry lock").len()
    }

    pub fn roots(&self) -> Vec<String> {
        self.roots
            .iter()
            .map(|r| r.to_string_lossy().to_string())
            .collect()
    }
}

fn open_domain(
    api: &MxlApi,
    path: &Path,
    id: Uuid,
    label: String,
    source: DomainSource,
) -> anyhow::Result<Domain> {
    let path_str = path.to_string_lossy().to_string();
    let instance = mxl::MxlInstance::new(api.clone(), &path_str, "")
        .map_err(|e| anyhow::anyhow!("cannot open MXL domain {path_str}: {e}"))?;
    let is_tmpfs = mxl::is_tmp_fs(api, &path_str).unwrap_or(false);
    if !is_tmpfs {
        tracing::warn!(domain = %path_str, "domain is not on tmpfs; MXL expects a tmpfs mount");
    }
    tracing::info!(domain_id = %id, path = %path_str, ?source, "domain loaded");
    Ok(Domain {
        id,
        label,
        path: path.to_path_buf(),
        instance,
        is_tmpfs,
        source,
    })
}

fn canonical(p: &Path) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

/// Directories one level below each root that hold an MXL domain: a `domain_def.json`, at
/// least one `<uuid>.mxl-flow` directory, or a name matching one of `name_patterns` (so an
/// empty domain such as `/dev/shm/mxl-domain-B` is served before any flow exists). Other
/// directories (for example EC2 Instance Connect's `eic-hostkey-*`) are only listed, never
/// opened or written to.
fn discover(roots: &[PathBuf], name_patterns: &[String]) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for root in roots {
        let Ok(rd) = std::fs::read_dir(root) else {
            continue;
        };
        for entry in rd.filter_map(Result::ok) {
            let name = entry.file_name().to_string_lossy().to_string();
            let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
            if name.starts_with('.') || !is_dir {
                continue;
            }
            let path = entry.path();
            if name_patterns.iter().any(|p| glob_match(p, &name)) || is_mxl_domain(&path) {
                out.push(canonical(&path));
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Minimal glob: `*` matches any run of characters, everything else matches literally.
fn glob_match(pattern: &str, name: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == name;
    }
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    if !name.starts_with(first) || name.len() < first.len() + last.len() || !name.ends_with(last) {
        return false;
    }
    let mut rest = &name[first.len()..name.len() - last.len()];
    for mid in &parts[1..parts.len() - 1] {
        match rest.find(mid) {
            Some(i) => rest = &rest[i + mid.len()..],
            None => return false,
        }
    }
    true
}

fn is_mxl_domain(path: &Path) -> bool {
    if path.join("domain_def.json").is_file() {
        return true;
    }
    std::fs::read_dir(path)
        .map(|rd| {
            rd.filter_map(Result::ok).any(|e| {
                e.file_name()
                    .to_string_lossy()
                    .strip_suffix(".mxl-flow")
                    .is_some_and(|id| Uuid::parse_str(id).is_ok())
            })
        })
        .unwrap_or(false)
}

/// Id and label of a discovered domain, without writing to it: from its `domain_def.json`
/// when that is valid, otherwise an id derived from the path (stable across restarts) and
/// the directory name.
fn discovered_identity(path: &Path) -> (Uuid, String) {
    let dir_name = path
        .file_name()
        .map(|f| f.to_string_lossy().to_string())
        .unwrap_or_default();
    if let Some(v) = std::fs::read_to_string(path.join("domain_def.json"))
        .ok()
        .and_then(|t| serde_json::from_str::<Value>(&t).ok())
    {
        if let Some(id) = v
            .get("id")
            .and_then(Value::as_str)
            .and_then(|s| Uuid::parse_str(s).ok())
        {
            let label = v
                .get("label")
                .and_then(Value::as_str)
                .filter(|l| !l.is_empty())
                .map(str::to_string)
                .unwrap_or(dir_name);
            return (id, label);
        }
    }
    let id = Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!("mxl-domain:{}", path.to_string_lossy()).as_bytes(),
    );
    (id, dir_name)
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
            source: self.source,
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

#[cfg(test)]
mod tests {
    use super::glob_match;

    #[test]
    fn glob() {
        assert!(glob_match("mxl*", "mxl"));
        assert!(glob_match("mxl*", "mxl-domain-B"));
        assert!(glob_match("mxl*", "mxl2"));
        assert!(!glob_match("mxl*", "eic-hostkey-xJyWzLMq"));
        assert!(glob_match("*-domain-*", "mxl-domain-C"));
        assert!(glob_match("studio", "studio"));
        assert!(!glob_match("studio", "studio2"));
        assert!(!glob_match("a*b*c", "acb"));
    }
}
