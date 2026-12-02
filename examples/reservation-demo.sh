#!/bin/sh
# Reservation scenario for ProcAnchorage.
#
# Exercises the fixed-port retention feature end to end:
#   1. start a service on a fixed loopback port and pause it with --keep-port
#   2. observe the distinct "reserved" state (port held by the supervisor,
#      no serving endpoint)
#   3. reject manifests that remove the service or reassign its port
#      (both the CLI and the HTTP API, which answers 409)
#   4. restart the supervisor normally and confirm the reservation rebuilds
#   5. occupy the port during the downtime gap, restart again and confirm a
#      conflict is reported while the service stays paused
#   6. release the reservation, free the external occupant, and apply a new
#      revision that hands the original port to another service
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo=$(dirname "$script_dir")
app=$repo/bin/procanchorage
fixture=$repo/bin/fixture

if [ ! -x "$app" ] || [ ! -x "$fixture" ]; then
    echo "Building ProcAnchorage binaries..." >&2
    (cd "$repo" && go build -o bin/procanchorage ./cmd/procanchorage && go build -o bin/fixture ./examples/fixture)
fi

root=$(mktemp -d /tmp/procanchorage-reservation.XXXXXX)
state=$root/state
supervisor=
occupier=
cleanup() {
    if [ -n "$supervisor" ]; then
        kill -TERM "$supervisor" 2>/dev/null || true
        wait "$supervisor" 2>/dev/null || true
    fi
    if [ -n "$occupier" ]; then
        kill "$occupier" 2>/dev/null || true
        wait "$occupier" 2>/dev/null || true
    fi
    if [ "${KEEP:-0}" != "1" ] && [ -d "$root" ]; then
        rm -rf -- "$root"
    else
        echo "Kept scenario state at $root" >&2
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "Scenario root: $root"

# Allocate two free fixed ports and write the scenario manifests.
python3 - "$root" "$fixture" <<'PY'
import json, pathlib, socket, sys
root = pathlib.Path(sys.argv[1]); fixture = sys.argv[2]
def free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port
p1 = free_port()
p2 = free_port()
(root / "ports").write_text(f"{p1}\n{p2}\n")
(root / "manifest.json").write_text(json.dumps({
    "version": 1, "revision": 1,
    "services": {"anchor": {"command": [fixture], "listen": f"127.0.0.1:{p1}"}},
}), encoding="utf-8")
# Revision 2: anchor removed, taker takes the reserved port.
(root / "remove.json").write_text(json.dumps({
    "version": 1, "revision": 2,
    "services": {"taker": {"command": [fixture], "listen": f"127.0.0.1:{p1}"}},
}), encoding="utf-8")
# Revision 3: anchor moves to a second port while taker takes the first.
(root / "move.json").write_text(json.dumps({
    "version": 1, "revision": 3,
    "services": {
        "anchor": {"command": [fixture], "listen": f"127.0.0.1:{p2}"},
        "taker": {"command": [fixture], "listen": f"127.0.0.1:{p1}"},
    },
}), encoding="utf-8")
# Revision 2 (after release): the handover manifest.
(root / "handover.json").write_text(json.dumps({
    "version": 1, "revision": 2,
    "services": {"taker": {"command": [fixture], "listen": f"127.0.0.1:{p1}"}},
}), encoding="utf-8")
PY

p1=$(sed -n '1p' "$root/ports")
echo "Using fixed loopback port $p1"

ctl() {
    action=$1
    shift
    "$app" "$action" --state "$state" "$@"
}

start_supervisor() {
    if [ -n "$1" ]; then
        "$app" serve --state "$state" --manifest "$1" >"$root/serve.log" 2>&1 &
    else
        "$app" serve --state "$state" >"$root/serve.log" 2>&1 &
    fi
    supervisor=$!
}

stop_supervisor() {
    kill -TERM "$supervisor" 2>/dev/null || true
    wait "$supervisor" || true
    supervisor=
}

# 1. Start and wait for anchor ready.
start_supervisor "$root/manifest.json"
ctl wait --service anchor --phase ready --timeout 10s >"$root/ready.json"

# 2. Pause with explicit port retention, then wait for the held reservation.
ctl pause --service anchor --keep-port >"$root/paused.json"
ctl wait --service anchor --phase reserved --timeout 10s >"$root/reserved.json"
ctl reservations >"$root/reservations-held.json"

python3 - "$root" "$p1" <<'PY'
import json, pathlib, socket, sys
root = pathlib.Path(sys.argv[1]); port = int(sys.argv[2])
def load(name): return json.loads((root / name).read_text())
paused = load("paused.json")
assert paused["changed"] is True, paused
assert paused["reservation"]["status"] == "requested", paused
view = load("reserved.json")
anchor = next(s for s in view["services"] if s["name"] == "anchor")
assert anchor["phase"] == "reserved", anchor
assert anchor.get("endpoint", "") == "", anchor
resv = anchor["reservation"]
assert resv["status"] == "reserved" and resv["address"] == f"127.0.0.1:{port}", resv
held = load("reservations-held.json")
assert len(held) == 1 and held[0]["status"] == "reserved", held
# The supervisor holds a real socket: TCP connect succeeds while no child
# serves HTTP through the endpoint.
with socket.create_connection(("127.0.0.1", port), timeout=2):
    pass
print("phase distinction and held reservation OK")
PY

# 3a. CLI plan of the removal manifest must be rejected.
if ctl plan --manifest "$root/remove.json" >"$root/plan-remove.out" 2>"$root/plan-remove.err"; then
    echo "ERROR: plan accepted the removal manifest" >&2; exit 1
fi
grep -qi "reservation" "$root/plan-remove.err" || { echo "missing reservation error:" >&2; cat "$root/plan-remove.err" >&2; exit 1; }

# 3b. HTTP apply of removal and reassignment returns 409.
code=$(curl -s -o "$root/apply-remove.json" -w "%{http_code}" \
    --unix-socket "$state/control.sock" -X POST -H 'Content-Type: application/json' \
    --data @"$root/remove.json" http://localhost/v1/apply)
[ "$code" = "409" ] || { echo "expected 409 for removal, got $code"; cat "$root/apply-remove.json" >&2; exit 1; }
python3 - "$root" <<'PY'
import json, pathlib, sys
problem = json.loads((pathlib.Path(sys.argv[1]) / "apply-remove.json").read_text())
assert problem["kind"] == "reservation-conflict", problem
print("HTTP removal rejection 409 OK:", problem["message"][:96])
PY

code=$(curl -s -o "$root/apply-move.json" -w "%{http_code}" \
    --unix-socket "$state/control.sock" -X POST -H 'Content-Type: application/json' \
    --data @"$root/move.json" http://localhost/v1/apply)
[ "$code" = "409" ] || { echo "expected 409 for reassignment, got $code"; cat "$root/apply-move.json" >&2; exit 1; }
python3 - "$root" <<'PY'
import json, pathlib, sys
problem = json.loads((pathlib.Path(sys.argv[1]) / "apply-move.json").read_text())
assert problem["kind"] == "reservation-conflict", problem
print("HTTP reassignment rejection 409 OK")
PY

# Rejected revisions must not have advanced the committed revision.
ctl status >"$root/status-guarded.json"
python3 - "$root" <<'PY'
import json, pathlib, sys
view = json.loads((pathlib.Path(sys.argv[1]) / "status-guarded.json").read_text())
assert view["revision"] == 1, view["revision"]
print("committed revision stays at 1 after rejected manifests")
PY

# 4. Normal supervisor reopen rebuilds the reservation.
stop_supervisor
start_supervisor ""
ctl wait --service anchor --phase reserved --timeout 10s >"$root/rebuilt.json"
ctl read-state >"$root/readback-rebuilt.json"
python3 - "$root" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
view = json.loads((root / "rebuilt.json").read_text())
anchor = next(s for s in view["services"] if s["name"] == "anchor")
assert anchor["phase"] == "reserved" and anchor["reservation"]["status"] == "reserved", anchor
state = json.loads((root / "readback-rebuilt.json").read_text())
assert len(state["reservations"]) == 1 and state["reservations"][0]["status"] == "reserved", state["reservations"]
kinds = [r["kind"] for r in state["receipts"] if r.get("reservation")]
assert "reservation-held" in kinds, kinds
print("reservation rebuilt across normal reopen OK")
PY

# 5. Downtime gap: an external process occupies the port before reopen.
stop_supervisor
python3 - "$p1" "$root/occupied.ready" <<'PY' &
import pathlib, socket, sys, time
port = int(sys.argv[1]); ready = pathlib.Path(sys.argv[2])
sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
sock.bind(("127.0.0.1", port)); sock.listen(16)
ready.write_text("occupied\n")
while True:
    time.sleep(3600)
PY
occupier=$!
i=0
while [ ! -f "$root/occupied.ready" ] && [ "$i" -lt 50 ]; do
    sleep 0.1
    i=$((i + 1))
done
[ -f "$root/occupied.ready" ] || { echo "external occupant failed to bind" >&2; exit 1; }

start_supervisor ""
ctl wait --service anchor --phase reservation-conflict --timeout 10s >"$root/conflict.json"
ctl reservations >"$root/reservations-conflict.json"
ctl read-state >"$root/readback-conflict.json"
python3 - "$root" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
view = json.loads((root / "conflict.json").read_text())
anchor = next(s for s in view["services"] if s["name"] == "anchor")
assert anchor["phase"] == "reservation-conflict", anchor
assert "address already in use" in anchor["reservation"]["conflict"], anchor["reservation"]
held = json.loads((root / "reservations-conflict.json").read_text())
assert held[0]["status"] == "conflict" and held[0]["conflict"], held
state = json.loads((root / "readback-conflict.json").read_text())
assert state["paused"].get("anchor") is True, state["paused"]
assert not any(n == "anchor" and i["phase"] in ("starting", "ready", "stopping")
               for n, i in state["instances"].items()), state["instances"]
assert any(r["kind"] == "reservation-conflict" for r in state["receipts"])
print("downtime occupation conflict reported; anchor stays paused OK")
PY

# 6. Operator releases the reservation; the service remains paused.
ctl release-reservation --service anchor >"$root/released.json"
ctl reservations >"$root/reservations-after-release.json"
python3 - "$root" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
result = json.loads((root / "released.json").read_text())
assert result["changed"] is True and result["paused"] is True, result
assert json.loads((root / "reservations-after-release.json").read_text()) == []
print("reservation released; anchor remains paused OK")
PY

# Remove the external occupant so the port is truly free for the new service.
kill "$occupier" 2>/dev/null || true
wait "$occupier" 2>/dev/null || true
occupier=

# 7. A new revision assigns the original port to another service.
ctl apply --manifest "$root/handover.json" >"$root/handover-apply.json"
ctl wait --service taker --phase ready --timeout 10s >"$root/taker-ready.json"
code=$(curl -s -o "$root/taker-ready-body.txt" -w "%{http_code}" "http://127.0.0.1:$p1/ready")
[ "$code" = "204" ] || { echo "taker /ready returned $code"; cat "$root/taker-ready-body.txt" >&2; exit 1; }
python3 - "$root" "$p1" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1]); port = int(sys.argv[2])
view = json.loads((root / "taker-ready.json").read_text())
taker = next(s for s in view["services"] if s["name"] == "taker")
assert taker["phase"] == "ready" and taker["endpoint"] == f"127.0.0.1:{port}", taker
assert all(s["name"] != "anchor" for s in view["services"]), view["services"]
print("another service now serves the original reserved port OK")
PY

stop_supervisor
echo
echo "Reservation scenario completed successfully."
