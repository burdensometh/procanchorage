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

Set the top-level `version` to 1, give each changed declaration a higher positive `revision`, and provide the named `services` object. Each service requires `command` with a clean absolute executable path. Optional `after` entries name readiness dependencies, `listen` selects a numeric loopback address (default `127.0.0.1:0`), and `env` supplies explicit child environment values. The child receives a minimal environment. Optional `probe`, `restart`, and `stop_ms` fields configure timing. See the generated manifest in the demo or send a manifest to `validate --manifest -`.

The supervisor hands the child a listening TCP socket at FD 3 and a start gate at FD 4. The child waits for a single byte with value 1 before accepting requests. This gate follows the persisted starting receipt. A child built in Go can call `runtime.AcceptInherited` to perform that handoff. A successful readiness response on `/ready` (configurable) requires the `X-ProcAnchorage-Generation` and `X-ProcAnchorage-Pid` headers. The supervisor checks the Linux boot ID, PID and start ticks before and after measuring HTTP readiness. The child handles SIGTERM for graceful shutdown. ProcAnchorage sends SIGKILL if the process exceeds its stop deadline.

Use binaries and configurations you trust. The service is a direct child in the supervisor's PID namespace. Application-defined descendants and external services have separate lifecycles.

## Domain-aware version 2 manifests

The `procanchorage2` command and the `graph2`, `state2`, `socketset2`, `runtime2`, `health2`, and `lifecycle2` packages implement an opt-in version 2 model. A service is identified by a **ref**: a domain plus a bare name, written `domain/name`. Two domains may each declare a service with the same bare name; the ref keeps them distinct.

Set top-level `version` to 2, list non-default domains in `domains`, and key `services` by bare name (for the implicit `default` domain) or `domain/name`. Dependency resolution follows two rules:

- a **bare** `after` entry resolves to the declaring service's own domain, so local dependencies stay short;
- a **cross-domain** dependency must be explicit, e.g. `default/api` from inside `billing`.

An undeclared dependency, unknown domain, repeated edge, or dependency cycle fails `validate`, `plan`, and `apply` before any child starts. The normalized manifest keeps same-domain dependencies bare and stores cross-domain entries with their explicit `domain/name` qualification. On the wire, refs always serialize fully qualified so a text round trip never loses the domain; the CLI still accepts bare names and binds them to `default`.

Build and demo it with:

    go build -o bin/procanchorage2 ./cmd/procanchorage2
    sh examples/demo-v2.sh

The version 2 supervisor writes `state.v2.json` and listens on `control.v2.sock`, exposing a `/v2` HTTP API, so it can share a state directory with a native version 1 document without colliding.

### Reopening native version 1 state

Reopening a directory that contains `state.v1.json` with `procanchorage2 serve` performs a one-time, crash-safe migration into `state.v2.json`. Every native service and dependency is bound to the `default` domain, preserving the bare identifiers historical receipts use, so later queries still interpret old receipts, instances, and listener leases. Sequence numbers, generations, and lease IDs are unchanged.

The migration is idempotent and reentrant. Once `state.v2.json` exists it is authoritative; the v1 file is retained as an audit record and never imported again, so accepted declarations and historical receipts cannot be migrated twice. A crash that leaves only the v1 file (or a complete v2 file) reopens deterministically: the same translation is either performed once or skipped. A `migrated_from_v1` marker records the provenance on the v2 document.

## Operation and recovery

`plan` previews a new revision. `apply` commits it, then reconciles asynchronously. Reapplying an identical current revision is idempotent. `pause` persists operator intent for one service and stops its downstream consumers. After `resume`, dependencies must be ready again before consumers start. Use `wait --service NAME` to wait for a particular result.

On clean shutdown, the supervisor reaps its children and writes terminal receipts. After a sudden shutdown, Linux terminates direct children through the parent-death signal. Use `serve --state DIR` to reopen the persisted manifest. If an earlier recorded birth is still live, v1 waits for it to exit before starting its replacement. `audit` compares durable identities with procfs without signaling them.

The v1 document is `DIR/state.v1.json`. It is written with an exclusive directory writer lock, temporary file synchronization, atomic rename and directory synchronization. `read-state` parses and validates the actual file, and `export-manifest` emits its normalized launch declaration. `events` exposes an ordered, bounded history and signals when a cursor predates retained receipts. The listener query can include retired leases. Use `inspect --service NAME --generation N` to correlate a retained generation with its receipts and listener, or add `--offline` to read the v1 file directly. `watch --service NAME --after SEQ` follows persisted receipts and emits a retention-gap record when the cursor is too old. The volatile child log buffer retains recent output and offsets independently for each active generation.

## Native verification

    go test ./...
    go test -run '^$' -bench . -benchtime=200ms ./graph ./state ./socketset
    sh examples/demo.sh

The demo creates private temporary state and uses only its own loopback services. It demonstrates a controlled child exit, dependency recovery, pause/resume, and v1 readback.

## Version 2 verification

    go test ./...
    go test -race ./graph2 ./state2 ./socketset2 ./lifecycle2
    sh examples/demo-v2.sh

The version 2 demo runs two domains with same-named services, resolves a cross-domain dependency, pauses a default-domain service and stops its billing consumer, rejects a revision with an undeclared dependency, and reopens a native v1 state directory to prove the default-domain migration and idempotent, non-duplicating receipt history.
