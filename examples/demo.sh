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
            "command": [worker, "--exit-file", root + "/exit",
                        "--health-file", root + "/origin.health"],
            "restart": {"base_ms": 550, "maximum_ms": 900},
            "probe": {"tolerance_ms": 1200},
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
# A short refusal inside the tolerance window degrades origin without
# replacing its process or disturbing its consumer; recovery restores ready.
origin_pid=$(python3 -c 'import json,sys; print([s["instance"]["identity"]["pid"] for s in json.load(open(sys.argv[1]))["services"] if s["name"]=="origin"][0])' "$root/first.json")
printf refuse > "$root/origin.health"
ctl wait --service origin --phase degraded --timeout 8s > "$root/degraded.json"
rm -f "$root/origin.health"
ctl wait --service origin --phase ready --timeout 8s > "$root/recovered.json"
python3 - "$root" "$origin_pid" <<'PY'
import json, pathlib, sys
root, pid = pathlib.Path(sys.argv[1]), sys.argv[2]
recovered = json.loads((root / "recovered.json").read_bytes())
origin = next(s for s in recovered["services"] if s["name"] == "origin")
client = next(s for s in recovered["services"] if s["name"] == "client")
assert str(origin["instance"]["identity"]["pid"]) == pid, "tolerance replaced the process"
assert origin["phase"] == client["phase"] == "ready", "consumer did not stay ready"
degraded = json.loads((root / "degraded.json").read_bytes())
assert next(s for s in degraded["services"] if s["name"] == "origin")["endpoint"]
print("tolerance window preserved pid", pid, "through a short health interruption")
PY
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
details = {
    "initial_generations": first,
    "restarted_generations": second,
    "resumed_generations": third,
    "v1_receipts": state["last_sequence"],
    "retired_listener_leases": len(state["listeners"]),
    "controlled_exit_recorded": any(r.get("exit_code") == 42 for r in state["receipts"]),
}
assert details["controlled_exit_recorded"]
print(json.dumps(details, indent=2))
PY
