# MXL Flow Replication Control API — Specification

Dec 8, 2026

## Summary

To copy a flow from a domain on server A to a domain on server B under API control, build two components: a **Node Agent** on every server that owns the MXL Fabrics objects and runs the transfer loops, and a **Replication Controller** that exposes a facility-wide REST API and drives both agents. The MXL SDK supplies only the data plane; everything that decides what to copy, where and when is missing and must be built.

What the SDK provides (MXL 1.2.0, `lib/fabrics/include/mxl/fabrics.h`, analysed at commit `816486b`, 7 Dec 2026):

- A **target** wraps a local `mxlFlowWriter` and exposes the flow's ring buffer to the network. Its setup returns a `TargetInfo` (JSON: fabric address, memory region addresses, remote keys).
- An **initiator** wraps a local `mxlFlowReader` and RDMA-writes grains (video, data) or samples (audio) into every target added to it.
- Providers: libfabric `verbs` (RDMA/RoCE), `efa` (AWS), `tcp` and `shm`. Only the Remote Write path is implemented.

What it leaves to the application, and what this specification adds:

- Moving the `TargetInfo` from destination to source ("out-of-band" in the SDK docs).
- Creating the destination flow with a definition identical to the source flow.
- Choosing a provider and interface pair on both hosts; the SDK does no negotiation.
- Running the poll loops (read, transfer, make progress, commit) that move data and drive connection state.
- Lifecycle, recovery, monitoring and access control.

Recommended scope for version 1: unicast and fan-out replication of video, data and audio flows between hosts over RDMA: the `efa` provider on AWS, the cloud's own RDMA provider on other clouds, and `verbs` (RoCE or InfiniBand) for on-premises COTS deployments. The `tcp` provider is kept for test set-ups only. Replication is controlled through REST, with Prometheus metrics. Event flows and GPU-memory flows are excluded because the Fabrics implementation does not support them yet.

## MXL SDK analysis

MXL shares media between processes through memory-mapped ring buffers on tmpfs. A **domain** is a directory such as `/dev/shm/mxl`; each flow lives in `${domain}/${flowId}.mxl-flow/` with a header file (`data`), the NMOS IS-04 flow definition (`flow_def.json`), an `access` file and one file per grain under `grains/`. Several domains can exist on one host, and UNIX permissions apply per domain and per flow ([Architecture.md](https://github.com/dmf-mxl/mxl/blob/main/docs/Architecture.md)).

### Building blocks relevant to replication

| Element | API | Role in replication |
| --- | --- | --- |
| Instance | `mxlCreateInstance(domainPath, opts)` | One per domain the agent serves |
| Flow writer | `mxlCreateFlowWriter(inst, flowDef, options, …, &created)` | Creates the replica flow on the destination; only one writer per flow |
| Flow reader | `mxlCreateFlowReader(inst, flowId, …)` | Reads the source flow; read-only mmap |
| Flow metadata | `mxlGetFlowDef`, `mxlIsFlowActive`, `mxlFlowReaderGetInfo` | Copies the definition to the destination; health of the source |
| Fabrics instance | `mxlFabricsCreateInstance(inst, …)` | Wraps one MXL instance; shared by its targets and initiators |
| Interface query | `mxlFabricsGetInterfaces` | Lists provider × address × capability per host |
| Target | `mxlFabricsCreateTarget`, `mxlFabricsTargetSetup` | Receiver side; returns `TargetInfo` |
| Target receive | `mxlFabricsTargetReadGrain[NonBlocking]`, `…ReadSamples[NonBlocking]` | Returns the index written by the peer; also advances connection state |
| Initiator | `mxlFabricsCreateInitiator`, `mxlFabricsInitiatorSetup` | Sender side |
| Target attach | `mxlFabricsInitiatorAddTarget`, `…RemoveTarget` | Non-blocking; one initiator can feed many targets |
| Transfer | `mxlFabricsInitiatorTransferGrain(idx, startSlice, endSlice)`, `…TransferSamples(head, count)` | Enqueues a write to all attached targets |
| Progress | `mxlFabricsInitiatorMakeProgress[Non]Blocking` | Completes writes, connects, disconnects |
| Serialisation | `mxlFabricsTargetInfoToString` / `FromString` | JSON string to carry over the control API |

### Flow types and transfer paths

| Flow type | Format | Fabrics path | Status |
| --- | --- | --- | --- |
| Discrete | video, data | Remote Write with immediate data straight into the target grain; slices sent in batches of `maxSyncBatchSizeHint` | Implemented |
| Continuous | audio (float32, planar) | Remote Write with source scatter-gather into a target bounce buffer, then unpacked into channels | Implemented |
| Event | event | — | Not supported (`Region.cpp` rejects other formats) |
| Any | GPU / device memory | — | Not supported (host memory only) |
| Any | Send/Receive fallback | Bounce buffer, extra copy | Designed, not implemented |

Provider to endpoint mapping: `verbs` and `tcp` use connected MSG endpoints; `efa` and `shm` use connectionless RDM endpoints. The API hides the difference, but error reporting differs ([FabricsGettingStarted.md](https://github.com/dmf-mxl/mxl/blob/main/docs/FabricsGettingStarted.md)).

### Existing tools

- `mxl-fabrics-info` lists interfaces (for example `verbs-0 node 10.130.40.12 dev mlx5_0`).
- `mxl-fabrics-demo` runs one target or one initiator per process, takes a flow JSON on the target and a flow UUID on the initiator, and passes `TargetInfo` via a file (`-t @path`) or a base64 string. It picks a provider by priority EFA > Verbs > TCP > SHM. It is a reference for the agent's loops, not a control plane.
- `mxl-info` lists flows of a domain and prints MXL URIs (`mxl:///dev/shm/mxl/?id=…`). Rust bindings for Fabrics exist in `rust/mxl/src/fabrics`.

## How replication over libfabric works

A replica is made by creating a flow with the same definition in the destination domain, wrapping its writer in a target, and attaching that target to an initiator that wraps a reader of the source flow. The order is fixed: the destination must exist before the source can send, because only target setup produces the `TargetInfo`.

![Replication set-up sequence](images/control-api-sequence.png)

Steps 1 to 5 are control plane and happen once per replication; step 6 runs for every grain or audio batch. In the SDK's own demo, steps 1 to 5 are done by hand: the operator starts `mxl-fabrics-demo` with a flow JSON on server B, copies the printed `TargetInfo` (base64 or file) to server A, and starts the initiator there.

### What happens on the wire

- **Video and data:** the initiator RDMA-writes the 8 KiB grain header plus payload straight into the matching grain slot of the destination ring. Immediate data carries the slot and slice count. Grains larger than the NIC's max message size are split, with immediate data on the last write; a flow with an alpha plane takes two writes per slice range.
- **Audio:** samples are gathered from the planar channel buffers into one write that lands in a bounce buffer on the target, which then unpacks them into the channel rings.
- **Destination commit:** the peer has already written payload and grain info, so the target worker only calls `OpenGrain` and `CommitGrain` (or `OpenSamples` and `CommitSamples`) to make the data visible to local readers.

### Facts that shape the control plane

- One initiator sends each transfer to all its attached targets, so fan-out to several servers needs no extra reads.
- `AddTarget` and `RemoveTarget` are non-blocking; connection set-up and teardown only advance inside `MakeProgress*` and `ReadGrain*` calls.
- If a target is destroyed and re-created it gets new keys and possibly a new port. The initiator will not find it; the old target must be removed and the new `TargetInfo` added.
- Plain connection failures are retried by the initiator itself during progress calls; the control plane does not need to re-attach for those.
- The destination ring may be sized independently: each side indexes its own ring modulo its length (`ProtocolEgressRMA.cpp`). Media parameters (format, frame size, slice sizes, channel count) must match exactly, and nothing in the SDK checks them.

## Gaps the control plane must fill

Every item below is either stated in the SDK docs as the application's job or follows from the code; each becomes a requirement on the agent or controller.

| # | Gap in the SDK | Evidence | Requirement |
| --- | --- | --- | --- |
| G1 | No signalling channel for `TargetInfo` | "shared with the initiator through any out-of-band mechanism" | Controller carries `TargetInfo` from destination agent to source agent |
| G2 | No capability negotiation | Developer guide: both sides must use the same capabilities and max message size; "there is no internal negotiation" | Controller picks one provider and a compatible interface on each host |
| G3 | No media-format check | `TargetInfo` holds addresses, lengths and keys only, no format | Controller copies the exact source `flow_def.json` to the destination and verifies grain size, slices or channel count |
| G4 | No discovery of flows | No list API; `mxl-info` scans `*.mxl-flow` directories | Agent enumerates domains and flows |
| G5 | No discovery of hosts or domains | Addressability.md leaves domain path translation out of scope | Agent registers with the controller; domains identified by `domain_def.json` id (BCP-007-03) |
| G6 | No background threads | State changes only inside `ReadGrain*` and `MakeProgress*` calls | Agent runs a dedicated loop per target and per initiator |
| G7 | No data pump | The application reads, transfers and commits through the flow API | Agent implements the read → transfer → progress and read → open → commit loops |
| G8 | Re-created target needs a new `TargetInfo` | Initiator does not reconnect to a new target; old one must be removed and new one added | Controller re-runs the attach step whenever a target is re-created |
| G9 | Completion queue overflow kills `verbs` connections | Fabrics.md section 11 | Agent uses two-phase drain and exposes `cqDepth` |
| G10 | No access protection | Remote key "is not a security mechanism"; media is unencrypted | Authenticated control API; fabric network isolated by ACLs |
| G11 | No metrics or events | — | Agent exports metrics and state-change events |

Prior art: [mxl-fabrics-proxy](https://github.com/jonasohland/mxl-fabrics-proxy) (experimental, used at the AWS MXL interop at NAB 2026) already fills G1 to G7 with a pull model. A receiving proxy fetches the remote flow definition from `GET /v1/flows/{domain}?id=`, creates a target, then posts its `TargetInfo` to the sending proxy at `POST /v1/subscriptions`. It refreshes with `PATCH` every 9 s, and the sender drops subscriptions idle for 20 s. Configuration is a YAML file reloaded with `POST /v1/reload`; there is no per-replication REST resource. Its README says it will be aligned with a standard discovery and connection API once one matures. [AMWA BCP-007-03](https://specs.amwa.tv/bcp-007-03/v1.0.x/NMOS-With-MXL/) defines IS-04/IS-05 for MXL (`urn:x-nmos:transport:mxl`, `mxl_domain_id`, `mxl_flow_id`) but does not cover transfer between hosts.

## Proposed architecture

A central Replication Controller holds desired state and talks REST to a Node Agent on each server; the agents own all MXL and Fabrics objects, and media moves directly between them over libfabric.

![Control and data planes](images/control-api-architecture.png)

The controller never touches media. It creates the target on the destination first (step 1), receives the `TargetInfo` in the response, and hands it to the source agent (step 2), which attaches it to an initiator reading the source flow.

| Component | Runs on | Responsibilities |
| --- | --- | --- |
| Replication Controller | 1 per facility, 2+ replicas for HA | Controller API, node registry, replication resources and state machine, transport selection, `TargetInfo` relay, reconciliation, persistence, events |
| Node Agent supervisor | Every MXL host (systemd service or Kubernetes DaemonSet) | Agent API, domain and flow inventory, interface inventory, worker lifecycle, metrics, heartbeats |
| Initiator worker | Source host, 1 per (source flow, interface) | `mxlFlowReader` + `mxlFabricsInitiator`, read-transfer-progress loop, attaching and detaching targets |
| Target worker | Destination host, 1 per replica flow | `mxlFlowWriter` + `mxlFabricsTarget`, receive-commit loop, two-phase CQ drain |

The central model suits a facility that wants one API and one view of all copies. A pull model, where each destination agent subscribes to a source agent (as mxl-fabrics-proxy does), needs no controller but spreads desired state across hosts; the Agent API above supports both, so the choice can be deferred.

## Control API specification

Two REST APIs, both JSON over HTTPS with OpenAPI 3.1 descriptions: the **Controller API** that operators and automation call, and the **Agent API** that only the controller calls. All ids are UUIDs; all long operations return `202 Accepted` with the resource in its current state, and progress is observed through `GET` or the event stream.

### Controller API (northbound, `/api/v1`)

| Method and path | Purpose |
| --- | --- |
| `GET /nodes` | Registered agents, health, last heartbeat |
| `GET /nodes/{nodeId}` | Host detail: versions, interfaces, domains |
| `GET /nodes/{nodeId}/domains/{domainId}/flows` | Flows on a node (proxied from the agent) |
| `POST /replications` | Create a replication of one source flow to one or more destinations |
| `GET /replications` | List; filter by `state`, `sourceFlowId`, `node` |
| `GET /replications/{id}` | Full state, per-destination status, selected transport |
| `PATCH /replications/{id}` | `enabled: true/false`, add or remove destinations, change label |
| `DELETE /replications/{id}` | Stop and tear down; `?keepDestinationFlow=true` keeps the replica flow files |
| `GET /events` | Server-sent events: state changes, errors, metric thresholds |

Create request:

```json
{
  "label": "CAM1 video to production host",
  "source": { "uri": "mxl://host-a/dev/shm/mxl?id=5fbec3b1-1b0f-417d-9059-8b94a47197ed" },
  "destinations": [
    { "nodeId": "node-b", "domainId": "d1c0…", "flowId": null }
  ],
  "transport": {
    "provider": "auto",
    "sourceInterface": null,
    "destinationInterface": null,
    "service": null
  },
  "options": {
    "enabled": true,
    "targetCqDepth": null,
    "initiatorCqDepth": null,
    "destinationFlowOptions": { "urn:x-mxl:option:history_duration/v1.0": 200000000 }
  }
}
```

Rules:

- `source` accepts an MXL URI or `{nodeId, domainId, flowId}`.
- `flowId: null` keeps the source flow id on the destination, so the replica is the same flow in another domain. A different id is allowed; the controller rewrites `id` in the copied definition.
- `provider: "auto"` picks the best RDMA provider present on both hosts with `REMOTE_WRITE`, `efa` before `verbs`, on addresses in the same subnet or a configured route list. It never falls back to `tcp`: without RDMA on both hosts the request fails with `no-common-provider`, and `tcp` must be named explicitly (test set-ups only). `shm` is chosen only when source and destination are the same node.
- Every destination of one replication uses the same provider, because one initiator feeds all its targets.

### Replication resource

```json
{
  "id": "7d0e…",
  "state": "ACTIVE",
  "source": { "nodeId": "node-a", "domainId": "a3f1…", "flowId": "5fbec3b1…", "format": "urn:x-nmos:format:video" },
  "transport": { "provider": "verbs", "sourceNode": "10.130.40.12", "initiatorId": "i-91…" },
  "destinations": [
    { "nodeId": "node-b", "domainId": "d1c0…", "flowId": "5fbec3b1…", "targetId": "t-42…",
      "state": "ACTIVE", "interface": "10.130.40.21", "lastGrainIndex": 51203384410,
      "latencyGrains": 1, "error": null }
  ],
  "createdAt": "2026-12-08T10:00:00Z"
}
```

### Replication states

![Replication state machine](images/control-api-state-machine.png)

Each destination also carries its own state from the same set, and the replication's state is the worst of them, except that one failed destination among healthy ones shows as `DEGRADED`.

### Agent API (southbound, `/agent/v1`)

| Method and path | Maps to | Notes |
| --- | --- | --- |
| `GET /info` | `mxlGetVersion`, libfabric version | Host name, agent version |
| `GET /interfaces` | `mxlFabricsGetInterfaces` | Provider, node, caps flags, `maxMessageSize`, device |
| `GET /domains` | Configured domain paths + `domain_def.json` | Domain id, label, path |
| `GET /domains/{domainId}/flows` | Directory scan, `mxlGetFlowDef`, `mxlIsFlowActive` | Flow id, format, label, active |
| `GET /domains/{domainId}/flows/{flowId}` | `mxlFlowReaderGetInfo` | Definition, config, `headIndex` |
| `POST /targets` | `mxlCreateFlowWriter`, `mxlFabricsCreateTarget`, `mxlFabricsTargetSetup` | Body: domainId, flowDef, flowOptions, interface, cqDepth. Returns targetId and `targetInfo` string |
| `GET /targets/{id}` | — | State, counters |
| `DELETE /targets/{id}` | `mxlFabricsDestroyTarget`, `mxlReleaseFlowWriter` | Stops the receive loop first |
| `POST /initiators` | `mxlCreateFlowReader`, `mxlFabricsCreateInitiator`, `mxlFabricsInitiatorSetup` | Body: domainId, flowId, interface, cqDepth. Idempotent per (flow, interface) |
| `POST /initiators/{id}/targets` | `mxlFabricsTargetInfoFromString`, `mxlFabricsInitiatorAddTarget` | Body: `targetInfo`, controller target ref |
| `DELETE /initiators/{id}/targets/{ref}` | `mxlFabricsInitiatorRemoveTarget` | Completes when progress returns OK |
| `DELETE /initiators/{id}` | `mxlFabricsDestroyInitiator`, `mxlReleaseFlowReader` | Only when no targets remain |
| `GET /events` | — | SSE stream of target and initiator state changes |
| `GET /metrics`, `GET /healthz` | — | Prometheus and liveness |

The agent also calls the controller: `POST /internal/v1/nodes/{nodeId}/heartbeat` every 5 s with its interface and domain inventory. A node missing three heartbeats is marked `UNREACHABLE` and its replications `DEGRADED`.

### Error model

Errors use RFC 9457 problem details. `type` values: `flow-not-found`, `flow-inactive`, `flow-definition-mismatch`, `destination-flow-has-writer`, `no-common-provider`, `interface-not-found`, `unsupported-format` (event or GPU flows), `target-setup-failed`, `connect-timeout`, `node-unreachable`. Each carries the underlying `mxlStatus` code when one exists.

## Node Agent internals

The agent is a supervisor process with one worker per target or initiator, the same split mxl-fabrics-proxy uses. A crash, a CQ error or a stuck provider then takes down one replication, not the host's whole set. Workers are written in C++ or Rust (the repo ships Rust Fabrics bindings); the supervisor and REST layer can be in any language.

### Object ownership

- One `mxlInstance` and one `mxlFabricsInstance` per (worker, domain). The flow reader or writer must belong to the instance the fabrics instance wraps.
- One initiator per (source flow, provider, local interface). Further destinations of the same flow are added to it with `AddTarget`, which gives fan-out without extra reads of the source.
- One target per destination flow. Its `mxlFlowWriter` is the only writer of that flow; `POST /targets` fails with `destination-flow-has-writer` if `mxlIsFlowActive` is already true.

### Target worker loop (destination)

1. `mxlCreateFlowWriter(inst, flowDef, flowOptions)`; if `created` is false, compare `mxlGetFlowDef` with the request and fail on any difference in format, media type, frame size, rate or channel count.
2. `mxlFabricsCreateTarget`, then `mxlFabricsTargetSetup` with the chosen interface and `{"cqDepth": N}`; serialise the `TargetInfo` and return it.
3. Loop with two-phase drain: call `ReadGrainNonBlocking` (or `ReadSamplesNonBlocking`) until `MXL_ERR_NOT_READY`, queue the indices, then for each index call `mxlFlowWriterOpenGrain` + `mxlFlowWriterCommitGrain` (or `OpenSamples` + `CommitSamples`). Block with `ReadGrain(timeout 200 ms)` when idle.
4. On a fatal status, report `FAILED` with the code; the supervisor re-creates the target, which produces a new `TargetInfo` (new keys and port) that the controller must re-attach.

### Initiator worker loop (source)

1. `mxlCreateFlowReader`, `mxlFabricsCreateInitiator`, `mxlFabricsInitiatorSetup`.
2. On each attach request: `TargetInfoFromString`, `AddTarget`, then `MakeProgressBlocking(250 ms)` until `MXL_STATUS_OK`; report `CONNECTED` or `connect-timeout` after a configurable limit (default 10 s).
3. Discrete loop: start at `mxlGetCurrentIndex(grainRate)`; `mxlFlowReaderGetGrainSlice(index, endSlice, timeout)`; on `TOO_LATE` jump to the current index and count a skip; on `TOO_EARLY` retry; for grains flagged `MXL_GRAIN_FLAG_INVALID` call `TransferGrain(index, 0, 0)` (header only); otherwise `TransferGrain(index, start, validSlices)` and progress until complete.
4. Continuous loop: `mxlFlowReaderGetSamplesNonBlocking(head, count)`, `TransferSamples(head, count)`, progress, `head += count`; `count` defaults to `maxSyncBatchSizeHint`.
5. Detach: `RemoveTarget`, then progress until OK. Destroy the initiator when its last target is gone.

### Threading and real-time

- One OS thread per worker loop, optionally pinned to a core on the NIC's NUMA node and run under `SCHED_FIFO` (config `schedPriority`).
- Never call MXL or Fabrics functions for one object from two threads. REST requests reach a worker through a command queue drained between loop iterations.
- Huge pages and memory locking are deployment options, not API features.

### State reporting

Workers emit `{objectId, state, mxlStatus, timestamp}` events to the supervisor, which updates counters and forwards them to the controller. Counters per object: grains or samples transferred, slices, bytes, invalid grains, `TOO_LATE` skips, timeouts, reconnects, and latency as `mxlGetCurrentIndex - lastIndex` in grains.

## Non-functional requirements

### Security

- Controller and Agent APIs use mutual TLS; northbound callers also present an OAuth 2.0 bearer token with scopes `replications:read`, `replications:write`, `nodes:read`.
- `TargetInfo` is treated as a secret in transit and is never logged at info level: anyone who can reach the endpoint and holds the key can write into the destination ring buffer.
- The fabric network carries unencrypted media; it must be isolated by VLAN, VRF or security groups. The agent binds Fabrics only to interfaces on an allow-list.
- The agent runs with access to the configured domain directories only. Destination flows are created with the domain's group permissions so local readers can open them.

### Performance

- Data path adds no copies beyond the SDK's: zero for video and data, one bounce-buffer copy at the destination for audio.
- Target: replica grains committed within one grain period of the source under nominal load; measured by the `latencyGrains` counter. To be confirmed by test on the target hardware.
- Control operations: create-to-ACTIVE under 2 s on `verbs` within one site and on `efa` within one Availability Zone, excluding flow creation time.
- One agent supports at least 64 concurrent targets plus initiators; the limit depends on cores and NIC queue pairs and is configurable.

### Reliability

- Controller state (replications, desired state) is persisted (PostgreSQL or etcd) and reconciled on restart: the controller compares desired state with each agent's `GET /targets` and `GET /initiators` and repairs differences.
- Agents persist nothing about the data path; after an agent restart the controller re-issues setup and attach.
- Retry with exponential backoff, 1 s to 30 s, for target re-creation and re-attach. The source keeps sending to other destinations while one is down.

### NMOS integration (optional, phase 3)

- Expose each source flow as an IS-04 Sender and each replica as a Receiver using `urn:x-nmos:transport:mxl` and IS-05 `mxl_domain_id` / `mxl_flow_id` per BCP-007-03, so local MXL media functions see replicas as ordinary flows in their domain.
- Inter-host replication itself has no NMOS mapping today. Keep it in this API and track the AMWA and DMF work on a standard discovery and connection API, as mxl-fabrics-proxy does.

### Observability

- Prometheus metrics per replication and destination, labelled with flow id, flow label, source and destination node, provider.
- Structured logs (JSON) with replication id and flow id on every line.
- `GET /events` streams for UIs; webhooks optional.

## Implementation plan, open questions and risks

### Build or adopt

mxl-fabrics-proxy already implements the agent's data path and a peer-to-peer signalling protocol. Two viable routes:

- **Extend the proxy:** add per-replication REST resources (`POST /targets`, `POST /initiators/{id}/targets`) beside its YAML model, and put the controller on top. Fastest to a demo; inherits its experimental API, which its author says will change.
- **Build the agent on the SDK directly:** use `mxl-fabrics-demo` and the proxy as references. More work, full control of the API contract. Recommended if the API must be stable for other teams.

### Phases

1. Agent core: domain and flow inventory, interface listing, target and initiator workers for video and data, Agent API, metrics. Exit: one video flow copied between two hosts over `efa` (AWS) and over `verbs` (on premises) through API calls only; `tcp` covers CI and laptop tests. Status: done on AWS over `efa`; `verbs` still to be run on the first on-premises pair.
2. **Controller:** node registry, replication resource and state machine, transport selection, reconciliation, Controller API, event stream. Exit: create, disable, re-enable and delete a replication with one call each; recovery after killing either worker.
3. **Audio and fan-out:** continuous flows, multiple destinations per initiator, `cqDepth` tuning, load tests at the target flow count. Exit: 1080p50 video plus 16-channel audio to three destinations with no `TOO_LATE` skips over 24 h (thresholds to be agreed).
4. **Production hardening:** mTLS, OAuth, persistence, EFA testing on AWS, Kubernetes deployment (DaemonSet agent, Deployment controller), optional NMOS IS-04/IS-05 exposure.

### Open questions

- [ ] Does a destination with a different ring length (another `history_duration`) work in every case? The code indexes each side modulo its own ring (`ProtocolEgressRMA.cpp`), but the SDK documents no guarantee; confirm by test.
- [ ] Should the replica keep the source flow id (default here) or get a new id per destination? Same id simplifies media functions; new ids allow two replicas in one domain.
- [ ] Is a central controller wanted, or a peer-to-peer pull model like the proxy, where each destination agent subscribes itself?
- [ ] Providers in scope (decided): `efa` on AWS, the cloud's own RDMA provider on other clouds, and `verbs` on ConnectX-class RoCEv2 or InfiniBand NICs for on-premises COTS deployments; `tcp` only for test set-ups. Still open: the RoCE QoS set-up (DSCP, PFC, ECN) per site, which drives the on-premises test matrix.
- [ ] How are domain ids assigned: `domain_def.json` per BCP-007-03, or agent configuration?
- [ ] Will slice-level (sub-frame) transfer be exposed as an option for low latency, or is full-grain transfer enough?

### Risks

| Risk | Effect | Mitigation |
| --- | --- | --- |
| Fabrics API changes (`MXL_FABRICS_API_VERSION` is 0) | Worker code breaks on upgrade | Pin the SDK version; keep MXL calls inside the worker layer |
| Definition drift on the source | Destination writes into a ring with the wrong layout | Agent re-checks the source definition every 10 s and fails the replication on change, as the proxy does |
| CQ overflow on `verbs` | Connection torn down, frames lost | Two-phase drain, `cqDepth` sized from frame rate and destinations, alert on reconnects |
| No security in the data plane | Rogue writes into replicas | Isolated fabric network, interface allow-list, short-lived targets |
| Event and GPU flows unsupported | Some flows cannot be replicated | Return `unsupported-format`; revisit when the SDK adds them |

## Sources

- [dmf-mxl/mxl repository](https://github.com/dmf-mxl/mxl), commit `816486b`: `lib/fabrics/include/mxl/fabrics.h`, `docs/Fabrics.md`, `docs/FabricsGettingStarted.md`, `docs/FabricsDeveloperGuide.md`, `docs/Architecture.md`, `docs/Addressability.md`, `docs/Configuration.md`, `tools/mxl-fabrics-demo/demo.cpp`, `lib/fabrics/ofi/src/internal/`
- [jonasohland/mxl-fabrics-proxy](https://github.com/jonasohland/mxl-fabrics-proxy): README and `go/pkg/target`, `go/pkg/initiator`
- [AMWA BCP-007-03: NMOS With MXL](https://specs.amwa.tv/bcp-007-03/v1.0.x/NMOS-With-MXL/)
