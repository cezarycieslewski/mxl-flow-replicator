# MXL orchestration simulator

![MXL orchestration simulator](screenshot.png)

A small orchestration system in one container: a web UI and a REST API that drive the MXL Flow Replicator agents through exactly the Agent API calls of the [integration specification](../docs/integration-spec.md). Use it to operate replications by hand, and as a readable reference implementation when you build the same logic into your own orchestrator.

- Lists every host, its MXL domains and the flows in each domain (live, replica, not replicable).
- Pick a source flow, a destination host and a destination domain, press **Connect**: the replication starts.
- **Disconnect** tears down that replication only. Other destinations of the same flow keep running.
- A replications table shows state, units, rate and latency, read from the destination agent.
- An activity panel shows every Agent API call the orchestrator makes, with the workflow step it belongs to.

## Run

```bash
docker run -d --name mxl-orchestrator --restart unless-stopped -p 8090:8090 \
  -v mxl-orchestrator:/data \
  -e AGENTS="node-a=http://10.0.1.185:8080,node-b=http://10.0.11.82:8080,node-c=http://10.0.12.40:8080" \
  -e FABRICS_PROVIDER=efa \
  ghcr.io/cezarycieslewski/mxl-flow-orchestrator:latest
```

Open `http://<host>:8090`. Or use [`docker-compose.yml`](docker-compose.yml) in this folder.

| Variable | Default | Meaning |
| --- | --- | --- |
| `AGENTS` | — | `name=url` pairs, comma separated. Each name is a host in the UI |
| `AGENTS_FILE` | — | Alternative: JSON file `[{"name": "node-a", "url": "http://…:8080", "token": "…"}]` |
| `AGENT_API_TOKEN` | — | Bearer token for agents started with `AGENT_API_TOKEN` (per-agent tokens: `AGENTS_FILE`) |
| `FABRICS_PROVIDER` | `efa` | Provider requested for every replication: `efa` on AWS, `verbs` on premises |
| `POLL_INTERVAL_S` | `2` | How often replications are checked and repaired |
| `DELIVERY_TIMEOUT_S` | `15` | How long Connect waits for the first grains before reporting `NO_DATA` |
| `AGENT_TIMEOUT_S` | `5` | Timeout of one Agent API call |
| `REPLICA_HISTORY_NS` | `200000000` | `history_duration` of replica flows (200 ms) |
| `UI_USER`, `UI_PASSWORD` | — | Enable HTTP basic auth on the UI and API (recommended on any shared network) |
| `STATE_FILE` | `/data/replications.json` | Replication records; mount `/data` to keep them across restarts |
| `PORT` | `8090` | Listen port |

## On AWS

Run the container on one of the MXL hosts (or any instance in the VPC) and give it the agents' **private** IPs, as above. Two security-group rules are needed:

- The agents' API port (TCP 8080) must accept the orchestrator host: add an inbound rule on the hosts' primary security group for TCP 8080 from that security group itself (or from the VPC CIDR). The existing rule for your own IP stays for Postman.
- The UI port (TCP 8090) on the orchestrator host, from your IP only. Set `UI_USER`/`UI_PASSWORD` too: anyone who reaches the UI can start and stop replications.

## What Connect and Disconnect do

Connect (`POST /api/replications`):

1. Check the source flow on the source agent (`GET …/flows/{flowId}`: must be `active` and `replicable`) and both domains.
2. `GET …/flows/{flowId}/definition` on the source.
3. `POST /agent/v1/targets` on the destination → `targetId`, `targetInfo`.
4. `POST /agent/v1/initiators` on the source (201 new, 200 reused: a second destination of the same flow shares the initiator).
5. `POST /agent/v1/initiators/{id}/targets` on the source with the `targetInfo`.
6. Poll `GET /agent/v1/targets/{id}` on the destination until it is `ACTIVE` with units > 0 → `ACTIVE`, or `NO_DATA` after `DELIVERY_TIMEOUT_S`.

If a step fails, everything created so far is removed and the replication shows `FAILED` with the agent's error; **Retry** runs Connect again.

Disconnect (`DELETE /api/replications/{id}`): detach on the source, delete the initiator if no other destination uses it, delete the target on the destination. If the detach call hangs (a known agent limitation while a destination is unreachable), the initiator is force-deleted and the remaining destinations are re-attached automatically.

Every `POLL_INTERVAL_S` the orchestrator compares each replication with the agents and repairs it: a lost target (destination agent restarted) is re-created and re-attached; a lost initiator (source agent restarted) is re-created and every destination of the flow is re-attached; a missing attachment is re-attached.

## States

| State | Meaning |
| --- | --- |
| `CONNECTING`, `VERIFYING` | Connect in progress; waiting for the first grains |
| `ACTIVE` | The destination target commits grains |
| `NO_DATA` | Attached, but nothing has arrived: check the fabric path (provider on both hosts, EFA security group self rules) |
| `DEGRADED` | Data stopped for more than 2 s, or a repair failed (retried every poll) |
| `RECOVERING` | Re-creating a lost target or initiator |
| `UNKNOWN` | An agent does not answer |
| `FAILED` | Connect failed; nothing is left on the agents |
| `DISCONNECTING` | Teardown in progress |

## REST API

| Method | Path | |
| --- | --- | --- |
| GET | `/api/inventory` | Hosts, domains and flows from every agent |
| GET | `/api/replications` | Replications with state and stats |
| POST | `/api/replications` | `{"sourceHost", "sourceDomainId", "flowId", "destHost", "destDomainId", "provider"?}` → 202 |
| DELETE | `/api/replications/{id}` | Disconnect → 202 |
| POST | `/api/replications/{id}/retry` | Retry a `FAILED`, `NO_DATA` or `DEGRADED` replication |
| GET | `/api/activity?since=0&polling=false` | Agent API calls and workflow messages |
| GET | `/api/config`, `/healthz` | Configuration (no tokens), liveness |

`targetInfo` and flow definitions are kept server-side and never sent to the browser.

## Develop

```bash
cd orchestrator
pip install -r requirements.txt
AGENTS="node-a=http://127.0.0.1:8081,node-b=http://127.0.0.1:8082" STATE_FILE=./state.json uvicorn app.main:app --reload --port 8090
```

The code is in [`app/service.py`](app/service.py) (workflows and repair loop), [`app/agents.py`](app/agents.py) (Agent API client) and [`app/static/index.html`](app/static/index.html) (UI, no build step).
