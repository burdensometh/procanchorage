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
            "restart": {
                "base_ms": 550, "maximum_ms": 900,
                # At most two abnormal-exit restarts inside any five-second
                # rolling window; further exits are held until a slot frees.
                "budget": {"limit": 2, "window_ms": 5000},
            },
        },
        "client": {"command": [worker], "after": ["origin"]},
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
kill -TERM "$supervisor"
wait "$supervisor"
supervisor=
ctl read-state > "$root/readback.json"
ctl export-manifest > "$root/export.json"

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
assert "restart_ledgers" in state and state["restart_ledgers"]["origin"]["limit"] == 2
assert any(r["kind"] == "restart-charged" for r in state["receipts"])
details = {
    "initial_generations": first,
    "restarted_generations": second,
    "resumed_generations": third,
    "v1_receipts": state["last_sequence"],
    "retired_listener_leases": len(state["listeners"]),
    "controlled_exit_recorded": any(r.get("exit_code") == 42 for r in state["receipts"]),
    "restart_budget": state["restart_ledgers"]["origin"],
}
assert details["controlled_exit_recorded"]
print(json.dumps(details, indent=2))
PY
