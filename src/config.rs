//! Agent configuration: command-line flags, each also settable through an environment variable.

use clap::Parser;

#[derive(Debug, Clone, Parser)]
#[command(
    name = "mxl-replicator-agent",
    version,
    about = "MXL Flow Replicator node agent: replicates MXL flows between hosts over MXL Fabrics"
)]
pub struct Config {
    /// Address and port of the Agent API.
    #[arg(long, env = "AGENT_LISTEN", default_value = "0.0.0.0:8080")]
    pub listen: String,

    /// Identity of this node as reported to the controller. Defaults to the host name.
    #[arg(long, env = "AGENT_NODE_ID")]
    pub node_id: Option<String>,

    /// MXL domains served by this agent, comma separated. Each entry is `path` or `label=path`.
    /// A domain directory without `domain_def.json` gets one with a new id (BCP-007-03).
    #[arg(
        long,
        env = "MXL_DOMAINS",
        default_value = "/dev/shm/mxl",
        value_delimiter = ','
    )]
    pub domains: Vec<String>,

    /// Directories scanned for further MXL domains, comma separated: every sub-directory
    /// holding a `domain_def.json` or `*.mxl-flow` flows is served too. Empty disables it.
    #[arg(
        long,
        env = "MXL_DOMAIN_DISCOVERY",
        default_value = "/dev/shm",
        value_delimiter = ','
    )]
    pub domain_discovery: Vec<String>,

    /// Directory names under the discovery roots that are served as MXL domains even while
    /// empty (no flow, no `domain_def.json`), comma separated globs. Empty disables it.
    #[arg(
        long,
        env = "MXL_DOMAIN_NAME_PATTERN",
        default_value = "mxl*",
        value_delimiter = ','
    )]
    pub domain_name_pattern: Vec<String>,

    /// Path or file name of the MXL core library, loaded at runtime.
    #[arg(long, env = "MXL_LIB", default_value = "libmxl.so")]
    pub mxl_lib: String,

    /// Path or file name of the MXL Fabrics (libfabric) library, loaded at runtime.
    #[arg(long, env = "MXL_FABRICS_LIB", default_value = "libmxl-fabrics.so")]
    pub mxl_fabrics_lib: String,

    /// Provider used when a request does not name one: auto (best RDMA interface, efa > verbs,
    /// never tcp/shm), efa (AWS), verbs (on-premises RDMA NICs, RoCE or InfiniBand), or
    /// tcp/shm for testing only.
    #[arg(long, env = "FABRICS_PROVIDER", default_value = "auto")]
    pub default_provider: String,

    /// Default local fabric address (node) for targets and initiators, e.g. the RDMA NIC's IP.
    #[arg(long, env = "FABRICS_NODE")]
    pub fabric_node: Option<String>,

    /// Port range handed out to targets that do not request a service, e.g. `23500-23599`.
    #[arg(long, env = "FABRICS_TARGET_PORTS", default_value = "23500-23599")]
    pub target_ports: String,

    /// Comma-separated list of local fabric addresses the agent may bind. Empty allows all.
    #[arg(long, env = "FABRICS_INTERFACE_ALLOWLIST", value_delimiter = ',')]
    pub interface_allowlist: Vec<String>,

    /// Time an attached target may stay in CONNECTING before it is marked FAILED.
    #[arg(long, env = "AGENT_CONNECT_TIMEOUT_MS", default_value_t = 15000)]
    pub connect_timeout_ms: u64,

    /// Optional bearer token. When set, every /agent/v1 call must send `Authorization: Bearer <token>`.
    #[arg(long, env = "AGENT_API_TOKEN")]
    pub api_token: Option<String>,

    /// Enables /agent/v1/test-sources, which writes synthetic video, audio or data flows for testing.
    #[arg(long, env = "AGENT_ENABLE_TEST_SOURCES", default_value_t = false)]
    pub enable_test_sources: bool,

    /// Log format: text or json.
    #[arg(long, env = "LOG_FORMAT", default_value = "text")]
    pub log_format: String,
}

impl Config {
    pub fn node_id(&self) -> String {
        self.node_id
            .clone()
            .unwrap_or_else(|| gethostname::gethostname().to_string_lossy().into_owned())
    }

    pub fn port_range(&self) -> anyhow::Result<(u16, u16)> {
        let (a, b) = self
            .target_ports
            .split_once('-')
            .ok_or_else(|| anyhow::anyhow!("FABRICS_TARGET_PORTS must look like 23500-23599"))?;
        let (a, b): (u16, u16) = (a.trim().parse()?, b.trim().parse()?);
        anyhow::ensure!(a <= b, "FABRICS_TARGET_PORTS: start must not exceed end");
        Ok((a, b))
    }
}
