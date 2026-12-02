# ProcAnchorage

ProcAnchorage supervises trusted Linux HTTP services. It starts real child processes in dependency order, checks instance-bound readiness, applies manifest revisions, and gracefully stops consumers before their dependencies. A private Unix socket exposes desired and observed state. A versioned on-disk document preserves the launch manifest, process births, listener leases and recent receipts across restarts.

## Quick start

Use Linux, procfs and Go 1.24.2 or later. The project uses the Go standard library.

    go build -o bin/procanchorage ./cmd/procanchorage
    go build -o bin/fixture ./examples/fixture
    sh examples/demo.sh

For a long-running instance, use the commands below after creating a manifest. All commands accepting a directory use the same `--state` value. A fresh state directory is created with mode 0700. Keep the path short enough for the Unix socket.

    bin/procanchorage validate --manifest config.json
    bin/procanchorage serve --state ./var/supervisor --manifest config.json
    bin/procanchorage wait --state ./var/supervisor --timeout 6s
    bin/procanchorage status --state ./var/supervisor
    bin/procanchorage events --state ./var/supervisor --limit 20
    bin/procanchorage read-state --state ./var/supervisor

The built-in help lists every command and option. The HTTP API on `control.sock` uses the `/v1` prefix. For example, `curl --unix-socket ./var/supervisor/control.sock http://localhost/v1/status` returns the online status.

## Manifest and managed child contract

Set the top-level `version` to 1, give each changed declaration a higher positive `revision`, and provide the named `services` object. Each service requires `command` with a clean absolute executable path. Optional `after` entries name readiness dependencies, `listen` selects a numeric loopback address (default `127.0.0.1:0`), and `env` supplies explicit child environment values. A service with a **fixed nonzero** `listen` may set `reserve_on_pause: true` so an operator pause retains that endpoint as a reservation; the same retention can be requested per pause with `pause --keep-port`. The child receives a minimal environment. Optional `probe`, `restart`, and `stop_ms` fields configure timing. See the generated manifest in the demo or send a manifest to `validate --manifest -`.

The supervisor hands the child a listening TCP socket at FD 3 and a start gate at FD 4. The child waits for a single byte with value 1 before accepting requests. This gate follows the persisted starting receipt. A child built in Go can call `runtime.AcceptInherited` to perform that handoff. A successful readiness response on `/ready` (configurable) requires the `X-ProcAnchorage-Generation` and `X-ProcAnchorage-Pid` headers. The supervisor checks the Linux boot ID, PID and start ticks before and after measuring HTTP readiness. The child handles SIGTERM for graceful shutdown. ProcAnchorage sends SIGKILL if the process exceeds its stop deadline.

Use binaries and configurations you trust. The service is a direct child in the supervisor's PID namespace. Application-defined descendants and external services have separate lifecycles.

## Operation and recovery

`plan` previews a new revision. `apply` commits it, then reconciles asynchronously. Reapplying an identical current revision is idempotent. `pause` persists operator intent for one service and stops its downstream consumers. After `resume`, dependencies must be ready again before consumers start. Use `wait --service NAME` to wait for a particular result.

### Port reservations while paused

A service that declares a fixed loopback port (a nonzero port in `listen`, not the ephemeral `127.0.0.1:0`) can keep that port while it is manually stopped. Request it for one pause with `procanchorage pause --service NAME --keep-port` (the HTTP endpoint accepts `POST /v1/services/NAME/pause?keep_port=true` or a `{"keep_port":true}` body), or declare `"reserve_on_pause": true` in the manifest so every pause of that service retains the endpoint. The reservation is a real TCP listener held by the supervisor (not by any child), so the port stays occupied and is not serviceable: `status`/`wait --phase reserved` show phase `reserved` with a `reservation` object whose `status` is `requested` (the previous child is still draining), `reserved` (the socket is held), or `conflict` (a rebuild bind failed). This is distinct from `ready`, where the child owns a live listener lease and reports an `endpoint`. `reservations` lists the durable reservation records; the v1 document stores them in `reservations` with a monotonic `last_reservation` counter and emits `reservation-requested`, `reservation-held`, `reservation-conflict` and `reservation-released` receipts.

While a reservation exists, the pinned `(service, address)` pair is protected: `plan` and `apply` reject (HTTP 409, problem kind `reservation-conflict`) any revision that removes that service or changes its listener so the address is moved to another service. The guard runs before the revision is committed, so rejected manifests leave the active revision untouched.

On a normal `serve --state DIR` reopen the supervisor rebuilds every reservation by binding its endpoint again. If an external process occupied the port during the downtime gap, the rebuild records a `conflict` with the bind error, emits a `reservation-conflict` receipt and the service remains paused (`wait --service NAME --phase reservation-conflict`); the supervisor keeps running and retries the bind on later ticks. `release-reservation --service NAME` (or `POST /v1/services/NAME/release-reservation`, also available as `/v1/services/NAME/unreserve` and `POST /v1/reservations/ID/release`) drops the reservation and closes the held socket while leaving the service paused. Once released, a new revision may remove the service or assign the original port to another service; `resume` instead consumes the reservation by adopting its held socket into the new generation's listener lease and starts the service again on the same address. `examples/reservation-demo.sh` walks through the whole sequence, including a restart with an externally occupied port and the handover to a replacement service.

On clean shutdown, the supervisor reaps its children and writes terminal receipts. After a sudden shutdown, Linux terminates direct children through the parent-death signal. Use `serve --state DIR` to reopen the persisted manifest. If an earlier recorded birth is still live, v1 waits for it to exit before starting its replacement. `audit` compares durable identities with procfs without signaling them.

The v1 document is `DIR/state.v1.json`. It is written with an exclusive directory writer lock, temporary file synchronization, atomic rename and directory synchronization. `read-state` parses and validates the actual file, and `export-manifest` emits its normalized launch declaration. `events` exposes an ordered, bounded history and signals when a cursor predates retained receipts. The listener query can include retired leases. Use `inspect --service NAME --generation N` to correlate a retained generation with its receipts and listener, or add `--offline` to read the v1 file directly. `watch --service NAME --after SEQ` follows persisted receipts and emits a retention-gap record when the cursor is too old. The volatile child log buffer retains recent output and offsets independently for each active generation.

## Native verification

    go test ./...
    go test -run '^$' -bench . -benchtime=200ms ./graph ./state ./socketset
    sh examples/demo.sh
    sh examples/reservation-demo.sh

The demo creates private temporary state and uses only its own loopback services. It demonstrates a controlled child exit, dependency recovery, pause/resume, and v1 readback. The reservation demo additionally demonstrates `--keep-port`, the `reserved` versus `ready` state distinction, manifest rejection (CLI and HTTP 409), reservation rebuild across restart, the downtime occupation conflict, operator release and port handover to another service.
