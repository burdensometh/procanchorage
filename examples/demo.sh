#!/bin/sh
set -eu
root=$(mktemp -d /tmp/procanchorage-demo.XXXXXX)
supervisor=
cleanup() {
    if [ -n "$supervisor" ]; then
        kill -TERM "$supervisor" 2>/dev/null || true
        wait "$supervisor" || true
    fi
    if [ -n "$root" ] && [ -d "$root" ]; then
        rm -rf -- "$root"
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
repo=$(pwd)
app=$repo/bin/procanchorage
fixture=$repo/bin/fixture
if [ ! -x "$app" ] || [ ! -x "$fixture" ]; then
    printf '%s\n' 'Build both commands as described in README.md.' >&2
    exit 1
fi

python3 - "$root" "$fixture" <<'PY'
import json, pathlib, sys
root, worker = sys.argv[1:]
manifest = {
    "version": 1, "revision": 1,
    "services": {
        "origin": {
            "command": [worker, "--exit-file", root + "/exit"],
            "restart": {"base_ms": 550, "maximum_ms": 900},
        },
        "client": {"command": [worker], "after": ["origin"]},
        "edge": {
            "command": [worker],
            "after": ["origin"],
            "listen": "127.0.0.1:0",
            "listen_group": {
                "name": "edge",
                "endpoints": [
                    {"name": "primary", "listen": "127.0.0.1:0"},
                    {"name": "admin", "listen": "127.0.0.1:0"},
                ],
            },
        },
    },
}
pathlib.Path(root, "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
PY
ctl() {
    action=$1
    shift
    "$app" "$action" --state "$root/state" "$@"
}
"$app" serve --state "$root/state" --manifest "$root/manifest.json" &
supervisor=$!
ctl wait --timeout 8s > "$root/first.json"
touch "$root/exit"
ctl wait --service origin --phase backoff --timeout 8s > "$root/backoff.json"
ctl wait --timeout 8s > "$root/second.json"
ctl pause --service origin > "$root/paused.json"
ctl wait --phase stopped --timeout 8s > "$root/stopped.json"
ctl resume --service origin > "$root/resumed.json"
ctl wait --timeout 8s > "$root/third.json"
ctl audit > "$root/audit.json"
ctl listeners --service edge --group edge > "$root/edge-listeners.json"
ctl inspect --service edge > "$root/edge-inspect.json"
kill -TERM "$supervisor"
wait "$supervisor"
supervisor=
ctl read-state > "$root/readback.json"
ctl export-manifest > "$root/export.json"
ctl inspect --service edge --offline > "$root/edge-offline.json"

python3 - "$root" <<'PY'
import json, pathlib, sys

root = pathlib.Path(sys.argv[1])
def load(name):
    return json.loads((root / (name + ".json")).read_bytes())
def generations(name):
    return {v["name"]: v["instance"]["generation"] for v in load(name)["services"]}

first, second, third = (generations(stage) for stage in ("first", "second", "third"))
assert all(first[name] < second[name] < third[name] for name in first)
state = load("readback")
assert state["version"] == state["launch_manifest"]["version"] == 1
assert load("export") == state["launch_manifest"]
assert all("retired_at" in lease for lease in state["listeners"])
assert all(item["verdict"] == "live" for item in load("audit")["processes"])
edge = [lease for lease in state["listeners"] if lease["service"] == "edge"]
assert {lease["endpoint"] for lease in edge} == {"primary", "admin"}
assert [lease for lease in edge if lease.get("primary")][0]["endpoint"] == "primary"
offline = load("edge-offline")["generation_view"]["endpoints"]
assert {endpoint["name"] for endpoint in offline} == {"primary", "admin"}
details = {
    "initial_generations": first,
    "restarted_generations": second,
    "resumed_generations": third,
    "v1_receipts": state["last_sequence"],
    "retired_listener_leases": len(state["listeners"]),
    "edge_endpoints": sorted(endpoint["name"] for endpoint in offline),
    "controlled_exit_recorded": any(r.get("exit_code") == 42 for r in state["receipts"]),
}
assert details["controlled_exit_recorded"]
print(json.dumps(details, indent=2))
PY
