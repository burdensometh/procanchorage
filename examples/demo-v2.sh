#!/bin/sh
# End-to-end demonstration of the domain-aware (version 2) supervisor and the
# native v1 -> v2 state migration. Uses only private temporary state and the
# repository's own loopback fixture.
set -eu
root=$(mktemp -d /tmp/procanchorage2-demo.XXXXXX)
cleanup() {
    if [ -n "${v2pid:-}" ]; then kill -TERM "$v2pid" 2>/dev/null || true; wait "$v2pid" 2>/dev/null || true; fi
    if [ -n "${v1pid:-}" ]; then kill -TERM "$v1pid" 2>/dev/null || true; wait "$v1pid" 2>/dev/null || true; fi
    rm -rf -- "$root"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

repo=$(pwd)
app2=$repo/bin/procanchorage2
app1=$repo/bin/procanchorage
fixture=$repo/bin/fixture
for binary in "$app2" "$app1" "$fixture"; do
    if [ ! -x "$binary" ]; then
        printf '%s\n' 'Build the commands first: go build ./...' >&2
        exit 1
    fi
done

# --- A version 2 manifest with two domains and a same-named service ---------
cat > "$root/v2.json" <<JSON
{
  "version": 2, "revision": 1, "domains": ["billing"],
  "services": {
    "api":        {"command": ["$fixture"]},
    "billing/api": {"command": ["$fixture"]},
    "billing/worker": {"command": ["$fixture"], "after": ["default/api"]}
  }
}
JSON

"$app2" serve --state "$root/v2state" --manifest "$root/v2.json" &
v2pid=$!
"$app2" wait --state "$root/v2state" --timeout 10s > "$root/status.json"
echo "== two-domain services ready =="
python3 - "$root/status.json" <<'PY'
import json, sys
view = json.load(open(sys.argv[1]))
names = {s["name"]: s for s in view["services"]}
assert set(names) == {"default/api", "billing/api", "billing/worker"}, names
assert all(s["phase"] == "ready" and s["endpoint"] for s in view["services"])
assert names["default/api"]["endpoint"] != names["billing/api"]["endpoint"]
print("ready:", sorted(names))
PY

# Cross-domain pause: pausing the default-domain api must stop its billing
# consumer. The independent billing/api service stays running.
"$app2" pause --state "$root/v2state" --service api > "$root/pause.json"
"$app2" wait --state "$root/v2state" --phase stopped --service api --service billing/worker --timeout 10s > "$root/stopped.json"
"$app2" resume --state "$root/v2state" --service api > "$root/resume.json"
"$app2" wait --state "$root/v2state" --timeout 10s > "$root/again.json"
echo "== pause/resume across domains =="
python3 - "$root/pause.json" <<'PY'
import json, sys
result = json.load(open(sys.argv[1]))
assert result["service"] == "default/api"
affected = set(result["affected"])
# The same-domain worker depends on default/api, so it is in the stop closure.
assert "billing/worker" in affected, affected
print("pause affected:", sorted(affected))
PY

# A revision with a broken dependency must be refused before anything starts.
cat > "$root/broken.json" <<JSON
{
  "version": 2, "revision": 2, "domains": ["billing"],
  "services": {
    "api": {"command": ["$fixture"]},
    "billing/worker": {"command": ["$fixture"], "after": ["default/ghost"]}
  }
}
JSON
echo "== broken revision rejected =="
if "$app2" apply --state "$root/v2state" --manifest "$root/broken.json" > "$root/reject.json" 2>&1; then
    echo "supervisor accepted an undeclared dependency" >&2
    exit 1
fi
grep -q "undeclared service" "$root/reject.json"
cat "$root/reject.json"

kill -TERM "$v2pid"
wait "$v2pid"
v2pid=
echo "== v2 on-disk document =="
"$app2" read-state --state "$root/v2state" > "$root/v2read.json"
python3 - "$root/v2read.json" <<'PY'
import json, sys
doc = json.load(open(sys.argv[1]))
assert doc["version"] == 2
assert doc["receipts"][-1]["kind"] == "supervisor-closed"
print("v2 receipts:", doc["last_sequence"], "final kind:", doc["receipts"][-1]["kind"])
PY

# --- Native v1 state, then reopen under the v2 model ------------------------
cat > "$root/v1.json" <<JSON
{
  "version": 1, "revision": 1,
  "services": {
    "origin": {"command": ["$fixture"]},
    "client": {"command": ["$fixture"], "after": ["origin"]}
  }
}
JSON
"$app1" serve --state "$root/migstate" --manifest "$root/v1.json" &
v1pid=$!
"$app1" wait --state "$root/migstate" --timeout 10s > "$root/v1status.json"
kill -TERM "$v1pid"
wait "$v1pid"
v1pid=
echo "== native v1 document present =="
test -f "$root/migstate/state.v1.json"

# Reopen the same directory with the v2 supervisor and no manifest: it migrates.
"$app2" serve --state "$root/migstate" &
v2pid=$!
"$app2" wait --state "$root/migstate" --timeout 10s > "$root/migstatus.json"
echo "== reopened v1 state migrated into the default domain =="
python3 - "$root/migstatus.json" "$root/migstate" <<'PY'
import json, os, sys
view = json.load(open(sys.argv[1]))
names = {s["name"] for s in view["services"]}
assert names == {"default/origin", "default/client"}, names
assert all(s["phase"] == "ready" for s in view["services"])
doc = json.load(open(os.path.join(sys.argv[2], "state.v2.json")))
assert doc["version"] == 2 and doc["migrated_from_v1"] is True
# Historical receipts survived and still resolve to default-domain services.
assert any(r.get("service") == "default/origin" for r in doc["receipts"])
manifest = doc["launch_manifest"]
assert manifest["version"] == 2 and set(manifest["services"]) == {"origin", "client"}
print("migrated services:", sorted(names), "receipts:", doc["last_sequence"])
PY

# Reopen a second time: the v1 history must not be re-imported. The document
# keeps its migration marker and the original service declarations; only new
# live supervisor receipts are appended.
kill -TERM "$v2pid"; wait "$v2pid"; v2pid=
MIGSTATE="$root/migstate" python3 - <<'PY'
import json, os
doc = json.load(open(os.path.join(os.environ["MIGSTATE"], "state.v2.json")))
open(os.environ["MIGSTATE"] + "/first-receipts.json", "w").write(json.dumps(doc["receipts"]))
PY
"$app2" serve --state "$root/migstate" &
v2pid=$!
"$app2" wait --state "$root/migstate" --timeout 10s >/dev/null
kill -TERM "$v2pid"; wait "$v2pid"; v2pid=
echo "== idempotent reopen =="
MIGSTATE="$root/migstate" python3 - <<'PY'
import json, os
path = os.path.join(os.environ["MIGSTATE"], "state.v2.json")
doc = json.load(open(path))
first = json.load(open(os.environ["MIGSTATE"] + "/first-receipts.json"))
assert doc["migrated_from_v1"] is True
assert set(doc["launch_manifest"]["services"]) == {"origin", "client"}
# The receipt history from the first migrated document is an exact prefix of
# the second document's history: the migrated v1 receipts were never duplicated.
assert doc["receipts"][: len(first)] == first, "migrated history changed on reopen"
assert len(doc["receipts"]) >= len(first)
print("reopen preserved", len(first), "migrated receipts as a prefix; total now", doc["last_sequence"])
PY
echo "OK: v2 domains, cross-domain dependencies, rejection and v1 migration"
