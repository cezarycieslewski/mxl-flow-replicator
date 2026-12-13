#!/usr/bin/env bash
# End-to-end check against two running agents (default: localhost:8081 = source A,
# localhost:8082 = destination B). Plays the controller: test source on A, target on B,
# initiator on A, attach, verify grains arrive, tear down. Needs curl and python3.
#
#   AGENT_A=http://host-a:8080 AGENT_B=http://host-b:8080 KIND=audio scripts/e2e-local.sh
set -euo pipefail

A="${AGENT_A:-http://localhost:8081}/agent/v1"
B="${AGENT_B:-http://localhost:8082}/agent/v1"
KIND="${KIND:-video}"
# tcp for the local test set-up; set PROVIDER=efa or PROVIDER=verbs on real hosts.
PROVIDER="${PROVIDER:-tcp}"
WAIT="${WAIT:-3}"
AUTH=()
[ -n "${AGENT_API_TOKEN:-}" ] && AUTH=(-H "Authorization: Bearer ${AGENT_API_TOKEN}")

j() { python3 -c "import sys,json; d=json.load(sys.stdin); print($1)"; }
call() { curl -sS --fail-with-body "${AUTH[@]}" -H 'content-type: application/json' "$@"; }

echo "== domains"
DA=$(call "$A/domains" | j 'd["domains"][0]["id"]')
DB=$(call "$B/domains" | j 'd["domains"][0]["id"]')
echo "   A: $DA   B: $DB"

echo "== test source ($KIND) on A"
GEN=$(call -X POST "$A/test-sources" -d "{\"domainId\":\"$DA\",\"kind\":\"$KIND\",\"label\":\"e2e $KIND\"}")
GEN_ID=$(echo "$GEN" | j 'd["id"]'); FLOW=$(echo "$GEN" | j 'd["flowId"]')
echo "   flow $FLOW"

echo "== flow definition from A"
DEF=$(call "$A/domains/$DA/flows/$FLOW/definition")

echo "== create target on B"
TREQ=$(python3 -c "import json,sys; print(json.dumps({'domainId':'$DB','flowDef':json.loads(sys.argv[1]),'interface':{'provider':'$PROVIDER'},'label':'e2e'}))" "$DEF")
TGT=$(call -X POST "$B/targets" -d "$TREQ")
TID=$(echo "$TGT" | j 'd["id"]'); TINFO=$(echo "$TGT" | j 'd["targetInfo"]')
echo "   target $TID on $(echo "$TGT" | j 'd["interface"]')"

echo "== create initiator on A"
INI=$(call -X POST "$A/initiators" -d "{\"domainId\":\"$DA\",\"flowId\":\"$FLOW\",\"interface\":{\"provider\":\"$PROVIDER\"}}")
IID=$(echo "$INI" | j 'd["id"]')
echo "   initiator $IID"

echo "== attach target to initiator"
AREQ=$(python3 -c "import json,sys; print(json.dumps({'targetInfo':sys.argv[1],'targetRef':'$TID','label':'node-b'}))" "$TINFO")
call -X POST "$A/initiators/$IID/targets" -d "$AREQ" | j 'd["state"]'

sleep "$WAIT"
echo "== status after ${WAIT}s"
call "$A/initiators/$IID" | j '"initiator", d["state"], [t["state"] for t in d["targets"]], d["stats"]["units"], "units"'
TS=$(call "$B/targets/$TID")
echo "$TS" | j '"target   ", d["state"], d["stats"]["units"], "units, latency", d["stats"]["latency"]'
UNITS=$(echo "$TS" | j 'd["stats"]["units"]')
call "$B/domains/$DB/flows/$FLOW" | j '"replica  ", d["label"], "head", d["headIndex"], "now", d["currentIndex"]'

echo "== teardown"
call -X DELETE "$A/initiators/$IID/targets/$TID" -o /dev/null -w "   detach %{http_code}\n"
call -X DELETE "$A/initiators/$IID" -o /dev/null -w "   initiator %{http_code}\n"
call -X DELETE "$B/targets/$TID" -o /dev/null -w "   target %{http_code}\n"
call -X DELETE "$A/test-sources/$GEN_ID" -o /dev/null -w "   test source %{http_code}\n"

if [ "$UNITS" -gt 0 ]; then echo "PASS: $UNITS units replicated"; else echo "FAIL: nothing arrived"; exit 1; fi
