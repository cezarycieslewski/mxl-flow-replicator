//! Agent API (southbound, `/agent/v1`), plus `/healthz` and `/metrics`.

use std::{convert::Infallible, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, Query, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{
        IntoResponse, Response,
        sse::{Event as SseEvent, KeepAlive, Sse},
    },
    routing::get,
};
use futures::Stream;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};
use uuid::Uuid;

use crate::{
    error::{ApiError, ApiResult},
    generator::{self, CreateGeneratorRequest},
    initiator::{
        self, AttachState, AttachTargetRequest, AttachedTargetView, Command, CreateInitiatorRequest,
    },
    interfaces, metrics,
    state::SharedState,
    target::{self, CreateTargetRequest},
};

pub fn router(state: SharedState) -> Router {
    let mut v1 = Router::new()
        .route("/info", get(info))
        .route("/interfaces", get(list_interfaces))
        .route("/domains", get(list_domains))
        .route("/domains/{domain_id}", get(get_domain))
        .route("/domains/{domain_id}/flows", get(list_flows))
        .route("/domains/{domain_id}/flows/{flow_id}", get(get_flow))
        .route(
            "/domains/{domain_id}/flows/{flow_id}/definition",
            get(get_flow_definition),
        )
        .route("/targets", get(list_targets).post(create_target))
        .route("/targets/{id}", get(get_target).delete(delete_target))
        .route("/initiators", get(list_initiators).post(create_initiator))
        .route(
            "/initiators/{id}",
            get(get_initiator).delete(delete_initiator),
        )
        .route(
            "/initiators/{id}/targets",
            get(list_attached).post(attach_target),
        )
        .route(
            "/initiators/{id}/targets/{target_ref}",
            get(get_attached).delete(detach_target),
        )
        .route("/events", get(events));
    if state.config.enable_test_sources {
        v1 = v1
            .route("/test-sources", get(list_generators).post(create_generator))
            .route(
                "/test-sources/{id}",
                get(get_generator).delete(delete_generator),
            );
    }
    let v1 = v1.layer(middleware::from_fn_with_state(state.clone(), auth));

    Router::new()
        .route("/", get(root))
        .route("/healthz", get(healthz))
        .route("/metrics", get(metrics_handler))
        .nest("/agent/v1", v1)
        .fallback(|| async { ApiError::not_found("not-found", "no such endpoint") })
        .with_state(state)
}

async fn auth(
    State(state): State<SharedState>,
    headers: HeaderMap,
    req: Request,
    next: Next,
) -> Response {
    if let Some(token) = &state.config.api_token {
        let ok = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .is_some_and(|t| t == token);
        if !ok {
            return ApiError::new(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "missing or wrong bearer token",
            )
            .into_response();
        }
    }
    next.run(req).await
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> ApiResult<T> + Send + 'static,
) -> ApiResult<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ApiError::internal("internal", e.to_string()))?
}

fn parse_id(s: &str) -> ApiResult<Uuid> {
    Uuid::parse_str(s)
        .map_err(|_| ApiError::bad_request("invalid-id", format!("'{s}' is not a UUID")))
}

// ---- general ------------------------------------------------------------------------------

async fn root() -> Json<Value> {
    Json(json!({
        "service": "mxl-flow-replicator agent",
        "api": "/agent/v1",
        "health": "/healthz",
        "metrics": "/metrics"
    }))
}

async fn healthz(State(s): State<SharedState>) -> Json<Value> {
    Json(json!({
        "status": "ok",
        "nodeId": s.node_id,
        "uptimeSeconds": (chrono::Utc::now() - s.started_at).num_seconds(),
        "domains": s.domains.len(),
        "targets": s.targets.read().unwrap().len(),
        "initiators": s.initiators.read().unwrap().len(),
    }))
}

async fn metrics_handler(State(s): State<SharedState>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        metrics::render(&s),
    )
}

async fn info(State(s): State<SharedState>) -> Json<Value> {
    Json(json!({
        "nodeId": s.node_id,
        "agentVersion": env!("CARGO_PKG_VERSION"),
        "mxlVersion": s.mxl_version,
        "startedAt": s.started_at,
        "defaultProvider": s.config.default_provider,
        "domainDiscovery": s.domains.roots(),
        "fabricNode": s.config.fabric_node,
        "targetPorts": s.config.target_ports,
        "targetPortsInUse": s.ports.in_use(),
        "testSourcesEnabled": s.config.enable_test_sources,
        "authRequired": s.config.api_token.is_some(),
    }))
}

#[derive(Deserialize)]
struct InterfaceQuery {
    provider: Option<String>,
    node: Option<String>,
}

async fn list_interfaces(
    State(s): State<SharedState>,
    Query(q): Query<InterfaceQuery>,
) -> ApiResult<Json<Value>> {
    let list = blocking(move || {
        let domain = s
            .domains
            .all()
            .into_iter()
            .next()
            .ok_or_else(|| ApiError::internal("no-domain", "no MXL domain is served"))?;
        let fabrics = domain
            .instance
            .create_fabrics_instance(&s.fabrics_api)
            .map_err(|e| ApiError::from_mxl("interface-query", "create fabrics instance", &e))?;
        interfaces::list(&fabrics, q.provider.as_deref(), q.node.as_deref())
    })
    .await?;
    Ok(Json(json!({ "interfaces": list })))
}

// ---- domains and flows --------------------------------------------------------------------

async fn list_domains(State(s): State<SharedState>) -> ApiResult<Json<Value>> {
    let list =
        blocking(move || Ok(s.domains.all().iter().map(|d| d.view()).collect::<Vec<_>>())).await?;
    Ok(Json(json!({ "domains": list })))
}

async fn get_domain(
    State(s): State<SharedState>,
    Path(domain_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let v = blocking(move || Ok(s.domains.get(&domain_id)?.view())).await?;
    Ok(Json(serde_json::to_value(v).unwrap()))
}

async fn list_flows(
    State(s): State<SharedState>,
    Path(domain_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let flows = blocking(move || Ok(s.domains.get(&domain_id)?.list_flows())).await?;
    Ok(Json(json!({ "flows": flows })))
}

async fn get_flow(
    State(s): State<SharedState>,
    Path((domain_id, flow_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let d = blocking(move || s.domains.get(&domain_id)?.detail(&flow_id)).await?;
    Ok(Json(serde_json::to_value(d).unwrap()))
}

async fn get_flow_definition(
    State(s): State<SharedState>,
    Path((domain_id, flow_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let d = blocking(move || s.domains.get(&domain_id)?.flow_def(&flow_id)).await?;
    Ok(Json(d))
}

// ---- targets ------------------------------------------------------------------------------

async fn create_target(
    State(s): State<SharedState>,
    Json(req): Json<CreateTargetRequest>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let h = target::create(s, req).await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(h.view()).unwrap()),
    ))
}

async fn list_targets(State(s): State<SharedState>) -> Json<Value> {
    let list: Vec<_> = s
        .targets
        .read()
        .unwrap()
        .values()
        .map(|t| t.view())
        .collect();
    Json(json!({ "targets": list }))
}

async fn get_target(
    State(s): State<SharedState>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let id = parse_id(&id)?;
    let h = s
        .targets
        .read()
        .unwrap()
        .get(&id)
        .cloned()
        .ok_or_else(|| ApiError::not_found("target-not-found", format!("target {id}")))?;
    Ok(Json(serde_json::to_value(h.view()).unwrap()))
}

async fn delete_target(
    State(s): State<SharedState>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    let id = parse_id(&id)?;
    let h = s
        .targets
        .write()
        .unwrap()
        .remove(&id)
        .ok_or_else(|| ApiError::not_found("target-not-found", format!("target {id}")))?;
    target::destroy(s, h).await;
    Ok(StatusCode::NO_CONTENT)
}

// ---- initiators ---------------------------------------------------------------------------

async fn create_initiator(
    State(s): State<SharedState>,
    Json(req): Json<CreateInitiatorRequest>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let (h, created) = initiator::create(s, req).await?;
    let code = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((code, Json(serde_json::to_value(h.view()).unwrap())))
}

async fn list_initiators(State(s): State<SharedState>) -> Json<Value> {
    let list: Vec<_> = s
        .initiators
        .read()
        .unwrap()
        .values()
        .map(|i| i.view())
        .collect();
    Json(json!({ "initiators": list }))
}

fn find_initiator(s: &SharedState, id: &str) -> ApiResult<Arc<initiator::InitiatorHandle>> {
    let id = parse_id(id)?;
    s.initiators
        .read()
        .unwrap()
        .get(&id)
        .cloned()
        .ok_or_else(|| ApiError::not_found("initiator-not-found", format!("initiator {id}")))
}

async fn get_initiator(
    State(s): State<SharedState>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    Ok(Json(
        serde_json::to_value(find_initiator(&s, &id)?.view()).unwrap(),
    ))
}

#[derive(Deserialize)]
struct ForceQuery {
    #[serde(default)]
    force: bool,
}

async fn delete_initiator(
    State(s): State<SharedState>,
    Path(id): Path<String>,
    Query(q): Query<ForceQuery>,
) -> ApiResult<StatusCode> {
    let h = find_initiator(&s, &id)?;
    let attached = h.attached.lock().unwrap().len();
    if attached > 0 && !q.force {
        return Err(ApiError::conflict(
            "initiator-has-targets",
            format!("{attached} target(s) still attached; detach them first or use ?force=true"),
        ));
    }
    s.initiators.write().unwrap().remove(&h.id);
    initiator::destroy(s, h).await;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_attached(
    State(s): State<SharedState>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let h = find_initiator(&s, &id)?;
    let list = h.attached.lock().unwrap().clone();
    Ok(Json(json!({ "targets": list })))
}

async fn get_attached(
    State(s): State<SharedState>,
    Path((id, target_ref)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let h = find_initiator(&s, &id)?;
    let v = h
        .attached
        .lock()
        .unwrap()
        .iter()
        .find(|v| v.target_ref == target_ref)
        .cloned()
        .ok_or_else(|| {
            ApiError::not_found("target-not-attached", format!("targetRef {target_ref}"))
        })?;
    Ok(Json(serde_json::to_value(v).unwrap()))
}

async fn attach_target(
    State(s): State<SharedState>,
    Path(id): Path<String>,
    Json(req): Json<AttachTargetRequest>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let h = find_initiator(&s, &id)?;
    if req.target_info.trim().is_empty() {
        return Err(ApiError::bad_request(
            "invalid-target-info",
            "targetInfo is empty",
        ));
    }
    let target_ref = req
        .target_ref
        .clone()
        .filter(|r| !r.is_empty())
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    {
        let mut list = h.attached.lock().unwrap();
        if let Some(existing) = list.iter().find(|v| v.target_ref == target_ref) {
            if existing.state != AttachState::Failed {
                return Err(ApiError::conflict(
                    "target-already-attached",
                    format!("targetRef {target_ref} is already attached"),
                ));
            }
        }
        list.retain(|v| v.target_ref != target_ref);
        list.push(AttachedTargetView {
            target_ref: target_ref.clone(),
            label: req.label.clone(),
            state: AttachState::Attaching,
            added_at: chrono::Utc::now(),
            attached_at: None,
            last_error: None,
        });
    }
    let info = req.target_info.clone();
    let r2 = target_ref.clone();
    let res = h
        .send(move |reply| Command::Attach {
            target_ref: r2,
            target_info: info,
            reply,
        })
        .await;
    if let Err(e) = res {
        h.attached
            .lock()
            .unwrap()
            .retain(|v| v.target_ref != target_ref);
        return Err(e);
    }
    s.emit(
        "initiator-target",
        h.id,
        "ATTACHING",
        Some(format!("targetRef={target_ref}")),
    );
    let view = h
        .attached
        .lock()
        .unwrap()
        .iter()
        .find(|v| v.target_ref == target_ref)
        .cloned();
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::to_value(view).unwrap()),
    ))
}

async fn detach_target(
    State(s): State<SharedState>,
    Path((id, target_ref)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    let h = find_initiator(&s, &id)?;
    let known = h
        .attached
        .lock()
        .unwrap()
        .iter()
        .any(|v| v.target_ref == target_ref);
    if !known {
        return Err(ApiError::not_found(
            "target-not-attached",
            format!("targetRef {target_ref}"),
        ));
    }
    let r2 = target_ref.clone();
    match h
        .send(move |reply| Command::Detach {
            target_ref: r2,
            reply,
        })
        .await
    {
        Ok(()) => {}
        // A target that failed to connect was already removed from the initiator.
        Err(e) if e.kind == "target-not-attached" => {
            h.attached
                .lock()
                .unwrap()
                .retain(|v| v.target_ref != target_ref);
        }
        Err(e) => return Err(e),
    }
    s.emit(
        "initiator-target",
        h.id,
        "REMOVED",
        Some(format!("targetRef={target_ref}")),
    );
    Ok(StatusCode::NO_CONTENT)
}

// ---- test sources -------------------------------------------------------------------------

async fn create_generator(
    State(s): State<SharedState>,
    Json(req): Json<CreateGeneratorRequest>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let h = generator::create(s, req).await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(h.view()).unwrap()),
    ))
}

async fn list_generators(State(s): State<SharedState>) -> Json<Value> {
    let list: Vec<_> = s
        .generators
        .read()
        .unwrap()
        .values()
        .map(|g| g.view())
        .collect();
    Json(json!({ "testSources": list }))
}

async fn get_generator(
    State(s): State<SharedState>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let id = parse_id(&id)?;
    let h = s
        .generators
        .read()
        .unwrap()
        .get(&id)
        .cloned()
        .ok_or_else(|| ApiError::not_found("test-source-not-found", format!("test source {id}")))?;
    Ok(Json(serde_json::to_value(h.view()).unwrap()))
}

async fn delete_generator(
    State(s): State<SharedState>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    let id = parse_id(&id)?;
    let h =
        s.generators.write().unwrap().remove(&id).ok_or_else(|| {
            ApiError::not_found("test-source-not-found", format!("test source {id}"))
        })?;
    generator::destroy(s, h).await;
    Ok(StatusCode::NO_CONTENT)
}

// ---- events -------------------------------------------------------------------------------

async fn events(
    State(s): State<SharedState>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    let rx = s.events.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|ev| {
        ev.ok().map(|ev| {
            Ok(SseEvent::default()
                .event(ev.kind.clone())
                .json_data(&ev)
                .unwrap_or_else(|_| SseEvent::default()))
        })
    });
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}
