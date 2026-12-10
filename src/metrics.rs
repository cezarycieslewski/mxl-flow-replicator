//! Prometheus text exposition, no external dependency.

use std::fmt::Write;

use crate::state::{AppState, WorkerState};

fn esc(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', " ")
}

fn state_value(s: WorkerState) -> u8 {
    match s {
        WorkerState::Starting => 0,
        WorkerState::Ready => 1,
        WorkerState::Connecting => 2,
        WorkerState::Active => 3,
        WorkerState::Degraded => 4,
        WorkerState::Failed => 5,
        WorkerState::Stopping => 6,
        WorkerState::Stopped => 7,
    }
}

pub fn render(s: &AppState) -> String {
    let mut o = String::new();
    let node = esc(&s.node_id);
    let _ = writeln!(o, "# HELP mxl_replicator_info Agent build and MXL version.");
    let _ = writeln!(o, "# TYPE mxl_replicator_info gauge");
    let _ = writeln!(
        o,
        "mxl_replicator_info{{node=\"{node}\",version=\"{}\",mxl_version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION"),
        esc(&s.mxl_version)
    );

    let _ = writeln!(
        o,
        "# HELP mxl_replicator_worker_state 0 starting, 1 ready, 2 connecting, 3 active, 4 degraded, 5 failed, 6 stopping, 7 stopped."
    );
    let _ = writeln!(o, "# TYPE mxl_replicator_worker_state gauge");
    let counters = [
        (
            "units_total",
            "Grains (video/data) or samples (audio) moved.",
            "counter",
        ),
        ("bytes_total", "Payload bytes moved.", "counter"),
        ("batches_total", "Transfers or commits.", "counter"),
        ("errors_total", "Errors seen by the worker.", "counter"),
        (
            "skipped_total",
            "Grains or samples skipped because the reader was too late.",
            "counter",
        ),
        (
            "invalid_total",
            "Grains marked invalid by the writer, sent header-only.",
            "counter",
        ),
        (
            "latency_units",
            "Current index minus last moved index (grains or samples).",
            "gauge",
        ),
        (
            "idle_seconds",
            "Seconds since the last moved grain or batch.",
            "gauge",
        ),
    ];

    struct Row {
        labels: String,
        state: WorkerState,
        v: crate::state::StatsView,
    }
    let mut rows: Vec<Row> = vec![];
    for t in s.targets.read().unwrap().values() {
        rows.push(Row {
            labels: format!(
                "node=\"{node}\",role=\"target\",id=\"{}\",flow_id=\"{}\",flow_label=\"{}\",provider=\"{}\"",
                t.id,
                t.flow_id,
                esc(t.flow_label.as_deref().unwrap_or("")),
                t.interface.provider
            ),
            state: t.stats.state(),
            v: t.stats.view(),
        });
    }
    for i in s.initiators.read().unwrap().values() {
        rows.push(Row {
            labels: format!(
                "node=\"{node}\",role=\"initiator\",id=\"{}\",flow_id=\"{}\",flow_label=\"{}\",provider=\"{}\",targets=\"{}\"",
                i.id,
                i.flow_id,
                esc(i.flow_label.as_deref().unwrap_or("")),
                i.interface.provider,
                i.attached.lock().unwrap().len()
            ),
            state: i.stats.state(),
            v: i.stats.view(),
        });
    }
    for r in &rows {
        let _ = writeln!(
            o,
            "mxl_replicator_worker_state{{{}}} {}",
            r.labels,
            state_value(r.state)
        );
    }
    for (name, help, ty) in counters {
        let _ = writeln!(o, "# HELP mxl_replicator_{name} {help}");
        let _ = writeln!(o, "# TYPE mxl_replicator_{name} {ty}");
        for r in &rows {
            let val: f64 = match name {
                "units_total" => r.v.units as f64,
                "bytes_total" => r.v.bytes as f64,
                "batches_total" => r.v.batches as f64,
                "errors_total" => r.v.errors as f64,
                "skipped_total" => r.v.skipped as f64,
                "invalid_total" => r.v.invalid as f64,
                "latency_units" => r.v.latency.unwrap_or(-1) as f64,
                "idle_seconds" => r.v.idle_ms.map(|m| m as f64 / 1000.0).unwrap_or(-1.0),
                _ => 0.0,
            };
            let _ = writeln!(o, "mxl_replicator_{name}{{{}}} {val}", r.labels);
        }
    }
    let _ = writeln!(
        o,
        "# HELP mxl_replicator_target_ports_in_use Fabric service ports allocated to targets."
    );
    let _ = writeln!(o, "# TYPE mxl_replicator_target_ports_in_use gauge");
    let _ = writeln!(
        o,
        "mxl_replicator_target_ports_in_use{{node=\"{node}\"}} {}",
        s.ports.in_use()
    );
    o
}
