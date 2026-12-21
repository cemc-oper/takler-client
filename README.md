# takler-client

![Maturity-Sandbox](https://img.shields.io/badge/Maturity-Sandbox-F9D71C)
![ci](https://github.com/cemc-oper/takler-client/actions/workflows/ci.yml/badge.svg)

A command line client tool for [takler](https://github.com/cemc-oper/takler).

`takler_client` talks to a running `takler-server`: it reports job lifecycle
events from inside job scripts (the *child* commands), runs operator actions
against the node tree (the *control* commands) and queries the server (the
*query* commands). It speaks both transports takler serves — gRPC (the
default) and HTTP — with identical exit codes and stderr wording on either.

# Install

Build from source (Go >= 1.23):

```bash
make            # builds bin/takler_client
```

Copy `bin/takler_client` anywhere on the `PATH` of the accounts that run job
scripts or operate the server. The binary has no runtime dependencies.

# Commands

Every command accepts `--host` / `--port`; child commands additionally take
`--node-path` (defaults to `$TAKLER_NAME`, which the server injects into job
scripts).

## Child commands (inside job scripts)

| Command | Purpose |
| --- | --- |
| `init --task-id ID` | report job start; `ID` is the job ID (`TAKLER_RID`, such as a scheduler job id or PID), separate from the attempt UUID |
| `complete` | report successful completion |
| `abort [--reason TEXT]` | report failure |
| `event --event-name NAME` | set an event |
| `meter --meter-name NAME --meter-value VALUE` | update a meter |

## Control commands (operations)

| Command | Purpose |
| --- | --- |
| `requeue PATH...` | requeue nodes |
| `suspend PATH...` / `resume PATH...` | suspend / resume nodes |
| `run [--force] PATH...` | submit tasks manually |
| `force STATE PATH...` | force a state (`unknown`..`aborted`) or set/clear an event (`PATH:EVENT` with `set`/`clear`); `--recursive` defaults to true |
| `free-dep [--dep-type all\|time\|trigger] PATH...` | release dependencies |
| `load [--flow-type json] FLOW_FILE` | load a new single Flow DefinitionDocument v1; rejects existing names; requires explicit begin |
| `begin [FLOW_NAME]` | start the calendar (all flows when no name is given) |
| `server-halt` / `server-resume` | halt new service execution or explicitly resume after approval |
| `recovery` | reconcile a protected session, request cancellation or look up one operation |

## Query commands

| Command | Purpose |
| --- | --- |
| `show` | print a paged workflow summary; select a subtree with `--scope` or `--flow`, limit depth with `--depth`, and request details with `--show-trigger`, `--show-parameter`, `--show-all`, ... |
| `sync` | read a summary, poll `since` with `--polls`, rebuild on reset or structural invalidation, then print the final view |
| `snapshot` | read one fixed public detail version; choose `--scope`, `--depth`, `--fields`, and `--stream` for JSON lines with a completion proof |
| `ping` | health check; needs no credentials |
| `coroutine` | list the coroutines on the server's event loop |
| `server-status` | show service status, halt causes, and checkpoint recovery summary |

`show` uses QueryDocument v1 on both HTTP and gRPC. For example:

```bash
takler_client show --scope /forecast --depth 2
takler_client show --scope /forecast/prepare --show-parameter --show-trigger
takler_client sync --scope /forecast --depth 2 --polls 5 --interval 1s
takler_client snapshot --scope /forecast --fields summary,parameters,runtime --stream
```

The first command reads a complete paged summary; the second requests live
details for the selected scope. Detail flags over more than 4096 selected
nodes fail with `resource_exhausted`; select a smaller scope. A failed page
read prints no partial tree. Fixed summary capture runs on a pinned state
version, so later writes do not invalidate its pages. Resource limits can still
return `resource_exhausted`; narrow the scope or retry the read. Current clients
do not automatically retry that semantic failure. Summary and live detail have
different sampling times. QueryDocument v1
supports summary `since` batches. The `sync` command keeps a process local
cache, advances revision only after a full batch, and rebuilds after reset or
structural, definition, or parameter invalidation. It prints only after all polls succeed. Detail groups
remain live samples and are not subscribed to deltas. The cache is not a recovery
source. The [query guide](https://takler.readthedocs.io/zh_CN/latest/guide/query.html)
documents limits and error handling.
Upgrade the server and Python/Go clients as a matched QueryDocument v1 set.
The old full-tree `RunRequestShow` RPC and HTTP `show` endpoint have been
removed; the CLI `show`, `sync`, and `snapshot` commands use QueryDocument v1.

`snapshot` selects all public groups by default and returns a structured JSON
object from one state version. `--stream` emits one JSON line per node and a final
`complete` line after all pages, large fields, and SHA-256 totals validate. A
consumer must require that final line; a broken stream is incomplete. The
server advertises `full_snapshot_v1` and rejects unsupported plugin details.
Snapshots contain public data and file references, never checkpoint secrets or
file contents, and cannot be used for recovery.

`server-halt` blocks both automatic work and manual `run --force`. Restored
services start halted. Check `server-status` and `show`, then reconcile the
independent submission history and confirm the current inventory. An early
`server-resume` returns flag 33 and retains the recovery hold. Ordinary control
responses describe an in-memory change that may still need a checkpoint.
The service keeps deployment settings separately from its checkpointed
running/halted state; restoring a checkpoint does not replace the current
server address.

Run `takler_client <command> --help` for the full option list of a command.

## Recovery operations

Use an authenticated operator with a trusted receipt source configured on the
server. Keep all other submitters fenced. The same commands work over gRPC and
HTTP. Use TLS for remote connections.

```bash
takler_client recovery capabilities
takler_client recovery inspect
takler_client recovery inspect --cursor "$NEXT_CURSOR"
takler_client recovery resolve --session "$SESSION" --revision "$REVISION" \
    --item "$ITEM" --action "$ACTION" --proof "$PROOF" --operation "$REQUEST"
takler_client recovery operation --operation "$REQUEST"
takler_client recovery inspect
takler_client recovery confirm --session "$SESSION" --revision "$REVISION" \
    --manifest "$MANIFEST" --evidence "$EVIDENCE" --operation "$APPROVAL"
takler_client recovery inspect
takler_client server-resume
```

Read each page until `next_cursor` is empty. Verify the same session, revision,
offsets, scope and complete coverage. Resolve only a verified difference using
its item, advertised action and evidence as proof. Read the inventory again
after each change. Confirm only when `unresolved` is zero, using the current
top-level manifest and evidence. Check `approved` before explicitly resuming.
Changing identity, receipts or relevant state requires a fresh inspection.

Give each write a fresh UUID or let the client create one before sending. Keep
the original ID and use `operation` after a lost reply. The command never
retries a write, forces state or resumes automatically. An old server reports
`unsupported`. A refusal returns exit 1, an unusable response returns 3, and
an unavailable transport returns 4. Use `common.NewRecoveryRequest` and
`client.Recovery(ctx, request)` from Go. Check both the error and `reply.Flag()`.

The CLI checks capabilities before sending a recovery command. Each exchange
has its own ten-second deadline. If a write exits with code 4, use the
operation ID in stderr or your request log to check its outcome. While the
lookup reports `pending` (flag 33, exit 1), keep submission paused and
query the same ID again. Read the JSON response even on exit 1.
If the server has no record of the operation, check the independent executor
history before deciding what to do. A timeout leaves the outcome uncertain.

### Verify an installed client

Run from the Go checkout with the paired Python checkout alongside it on
Linux. Install into a new private prefix and run both transports against
disposable loopback services.

```bash
umask 077
prefix=$(mktemp -d)
make
install -m 700 bin/takler_client "$prefix/takler_client"
cmp bin/takler_client "$prefix/takler_client"
"$prefix/takler_client" --version
contract="$PWD/scripts/recovery_contract.py"
(
    cd ../takler
    uv run --locked --all-groups --extra http python -B "$contract" "$prefix/takler_client"
)
```

The probe checks a refusal (exit 1), a delayed save (exit 4), lookups by the
original ID while pending (exit 1) and after publication (exit 0), and
accepted and rejected cancellation. It verifies a single resolve and save,
checks the published file against the returned digest and confirms that
submission remains paused. Use `make recovery-contract` to check the build tree.

### Cancel one controlled attempt

Check `backend` is `local` and `operations` includes `cancel`. Take the service
instance from the capability reply. Verify the task path, definition generation
and attempt UUID against the current view and the original executor receipt.
Keep a unique operation UUID. The reason must be printable and free of secrets.

```bash
takler_client recovery capabilities
takler_client recovery cancel --instance "$INSTANCE" --path "$TASK_PATH" \
    --generation "$GENERATION" --attempt "$ATTEMPT" --reason "withdraw forecast" \
    --operation "$REQUEST"
takler_client recovery operation --operation "$REQUEST"
```

A zero exit can mean registration only. Check `phase`, `backend`, `state`,
`verified` and `code`. A response of `accepted` leaves the original job and its
reservation in place until the executor proves the whole group has exited.
For `unknown` or a transport error, query the original ID. A verified `settled`
result can report `terminated`, `not_started` or a natural `exited` outcome.
A rejection or conflicting evidence requires a separate check of the original
execution. Closing a monitor or cancelling the local Go context sends no job
cancellation and cannot withdraw a request already delivered.

In Go, construct `common.NewCancellationRequest(target, reason)` with a
`common.CancellationTarget` and retain `request["operation"].(string)` before
calling `client.Recovery(ctx, request)`. Read the saved result using
`client.RecoveryOperation(ctx, id)` with a fresh context. After checking the
error and business flag, `reply.TerminationConfirmed()` identifies a verified
termination. The controlled executor requires the original Linux process
handle. Orvix and arbitrary wrappers do not provide this capability.

## Continuous public monitoring

The [monitor example](examples/monitor/main.go) prints the installed tree and
observation versions as they change. Press Ctrl+C to stop.

```bash
go run ./examples/monitor --scope /forecast --transport grpc
go run ./examples/monitor --scope / --transport http
```

Call `client.OpenMonitor(ctx, common.MonitorOptions{})` and defer
`reader.Close()`. The reader owns a separate connection. It selects all six
public groups by default. Use `MonitorOptions.Selection` to restrict the
scope, depth or field groups. The first group must be `summary`. A nil depth
includes all descendants. A pointer to zero selects the root alone.

- `WaitReady(ctx)` waits for a verified installation. `WaitNext(ctx, old)`
  waits for a new installation. `WaitUntil(ctx, sessionID, position)` also
  waits for server confirmation and checks the service instance.
- `Snapshot()` returns the matching status and immutable view. Inspect
  `Stale`, `Reason`, `Target`, `InstalledAt` and `CheckedAt` before using it.
  Keep `OnUpdate` brief. It runs on the reader goroutine.
- `Node(path)`, `Parameters(path)`, `Service()` and `Record()` return
  detached data from that version. Numbers in records are `json.Number`.
  `WriteTo(w)` emits public NDJSON in preorder. Protect any saved records.
- `RequestRefresh()` coalesces checks. `Refresh(ctx)` waits for a check.
  `Pause()` releases the lease and marks the view stale. A paused refresh
  opens a one-shot reader. `Resume()` reacquires a baseline.
- A transport interruption retries the same monitor operation. History
  loss permits two consecutive rebuilds by default. A changed credential
  or access denial withdraws the cached view. Drop all saved references and
  derived data on denial, closure or a change of identity. Never operate on a
  stale target. Only a missing endpoint followed by a valid v1 capabilities
  reply sets `Legacy`. Choose a limited legacy read explicitly if desired.

The existing commands, job reports, finite sync and snapshot APIs require
no monitor session. Run `make monitor-contract` against the paired Python
checkout to regenerate the seeded installation comparisons. The Linux
[integration probe](internal/monitorprobe/main_linux.go) accepts `status`,
`refresh`, `pause`, `resume`, `ping`, `arm`, `dump` and `close` lines on stdin.
Keep its JSON output private. It uses CLOCK_MONOTONIC_RAW and writes records
only in an explicit owner-only directory. Use `--capture 1,2,3` to retain
selected installations, and reserve `--capture all` for small trees.

## Full snapshot API example and migration

The compilable [snapshot example](examples/snapshot/main.go) uses
`ReadFullSnapshot` for assembly and `IterFullSnapshot` for streaming. From this
repository, against an existing server and workflow (no jobs are created):

```bash
go run ./examples/snapshot --scope /forecast
go run ./examples/snapshot --scope / --stream --transport http
```

This example takes host/port/transport flags directly; it does not load the CLI's
`connect.yaml`. Configure security via the client environment, or use the normal
CLI for its configuration precedence. `FullSnapshotSelection.Depth == nil` means
all descendants; a pointer to zero selects only the scope root. Set
`FieldGroups` to `[]string{"summary", "parameters", "runtime"}` to limit fields;
an omitted list selects all public groups.

`ReadFullSnapshot` returns `NodesByPath` and `Complete`. Each node has `path`,
`parent_path`, `child_paths`, `summary` and selected `groups`. Old nested show JSON
is not the new API shape: definition attributes are in `groups.definition`, user
and generated parameters in `groups.parameters`, calendar/attempt/values in
`groups.runtime`, and file references in `groups.artifacts`. The completion holds
scope-external `AncestorContext` and selected root `Service` information. Passwords
and file contents are excluded. See the Python query guide for the full mapping.

Streaming callbacks may have received nodes before a later checksum or transport
failure. Only a non-nil completion with a nil error makes the whole read valid;
return an error from the callback to stop. Stage output until completion, and
discard it on failure. CLI consumers likewise require exit 0 and the final
`complete` line; redirect to a temporary file before replacing a previous result.
Idle/absolute leases are 300/900 seconds. The 640 MiB assembly accounting limit,
512 MiB encoded total and 16 MiB single-field limit are distinct; streaming does
not bypass server or field limits, and assembly accounting is not a process RSS
guarantee.

## Operational and support boundary (2026-11-03)

Documentation was checked against Python source
`ed1e0fd28934351cb7a909bda539c28731d2d09a` and Go source
`04272786c9f774cf936adeb39ed9a18a8728b564`. This is not a new release pairing or a
minimum-version compatibility promise. Require QueryDocument v1 and, for full
snapshots, `full_snapshot_v1`; upgrade clients and server together. Downstream
takflow/orvix capabilities and the historical tested pairing are recorded in the
[support guide](https://takler.readthedocs.io/zh_CN/latest/operation/support-boundaries.html)
(available after these documentation changes are published).

For `submitted; submission unknown`, inspect runtime and artifact details with
`show --scope /flow/task --show-all` and reconcile the current attempt with the
external scheduler. The attempt and limit reservation remain protected across
checkpoint recovery. Requeue, forced run and server resume do not clear this
isolation. During a recovery hold use `recovery resolve`. Outside recovery,
only after evidence of non-submission or termination may an operator
use single-task `force aborted /flow/task --recursive=false` (or confirmed
`complete`); this does not cancel an external job. Never force a known running job
terminal just to release capacity. Current automatic unknown-submit handling
recognizes direct `orvix submit`, not arbitrary shell wrappers.

Submission command limits are 128 pending/16 running per event loop, with 60-second
queue and command deadlines; these are not external job runtime limits (a directly
executed local script is itself the command). A timeout is not proof of external
termination. The checkpoint holds the saved tree. Recovery operations have a
separate private record for identity checks and duplicate suppression. Ordinary
writes have no WAL or automatic retries. Changes after the last saved snapshot
can be lost. `server-status` reports the saved snapshot time.

The existing standard-tree checkpoint archives passed save-content and six offline
restore/fallback checks, including halted state and 100101-node equality. The mixed
100k acceptance still failed on missing send slots and response limits. R3-14 and
R3-16 are paused and incomplete; full lifecycle, R3 and production capacity have
not passed. This documentation work neither reruns nor closes those gates. Target
HPC, shared storage, production RPO/RTO and long-running workloads require their
own evidence.

# Connecting to the server

Address resolution, highest precedence first: `--host` / `--port` > the
`connect.yaml` file named by `TAKLER_CONNECT_FILE` > `TAKLER_HOST` /
`TAKLER_PORT` > the built-in default `localhost:33083`.

The transport is selected by the `server.transport` field of `connect.yaml`
(`grpc` or `http`), falling back to the `TAKLER_TRANSPORT` environment
variable, then to gRPC. With `http` selected and a `server.http` section
present, the client dials `server.http.port` instead of `address.port`; an
explicit `--port` still wins. The retry window, backoff and exit codes are
identical on both transports, so job scripts do not need to know which one
carries them.

The three TLS/credential settings exist as persistent flags, environment
variables and `connect.yaml` `security` fields, resolved in that order:
`--tls-ca` / `TAKLER_TLS_CA_FILE` / `security.ca_file`,
`--tls-server-name` / `TAKLER_TLS_SERVER_NAME` / `security.server_name` and
`--secret-file` / `TAKLER_SECRET_FILE` / `security.operator_secret_file`.
Unlike on the Python client, `TAKLER_TLS_SERVER_NAME` also works over HTTP.

# Environment variables

| Variable | Meaning |
| --- | --- |
| `TAKLER_HOST` / `TAKLER_PORT` | server address (below the connect config in precedence) |
| `TAKLER_CONNECT_FILE` | path of the shared `connect.yaml` |
| `TAKLER_TRANSPORT` | `grpc` (default) or `http` |
| `TAKLER_NAME` | default node path of child commands; injected into job scripts |
| `TAKLER_ATTEMPT_ID` | current execution attempt UUID; required by every child command unless `--attempt-id` is given |
| `TAKLER_RID` | job ID reported by `init --task-id`; may be reused independently of the attempt UUID |
| `TAKLER_PASS` | one-time job password; injected into job scripts, sent by child commands |
| `TAKLER_SECRET_FILE` | operator shared-secret file (control and query commands) |
| `TAKLER_TLS_CA_FILE` | CA certificate to trust; unset means plaintext |
| `TAKLER_TLS_SERVER_NAME` | certificate host name override |
| `TAKLER_TIMEOUT` | read-only retry window in seconds (default 60); mutating commands, including child reports, send once |
| `NO_TAKLER` | when set (any value), child commands succeed without contacting the server — for debugging scripts stand-alone |

`TAKLER_ATTEMPT_ID` identifies one execution attempt, even when `try_no` resets
after `requeue`. `TAKLER_RID` names the external job reported by `init`;
`TAKLER_PASS` is the credential. The UUID alone does not authorize a report.

# Exit codes

`0` success, `1` the server refused the request (or a local TLS/secret file
problem), `2` command line usage error, `3` the server failed the command or
answered something unparseable, `4` the retry window was exhausted or another
transport failure. A failure prints exactly one line on stderr, so
`set -e` in a job script does the right thing.

# Job script integration

A task's job script reports its lifecycle with the child commands; the server
injects `TAKLER_HOST`, `TAKLER_PORT`, `TAKLER_NAME`, `TAKLER_ATTEMPT_ID` and `TAKLER_PASS` when it
generates the script. The canonical shape (see the takler tutorial's
`head.takler` / `tail.takler`):

```bash
#!/bin/bash
set -e

export TAKLER_HOST={{ TAKLER_HOST }}      # rendered by the server
export TAKLER_PORT={{ TAKLER_PORT }}
export TAKLER_NAME={{ TAKLER_NAME }}
export TAKLER_ATTEMPT_ID={{ TAKLER_ATTEMPT_ID }}
export TAKLER_PASS={{ TAKLER_PASS }}
export TAKLER_RID=${SLURM_JOB_ID:-$$}     # job instance id

takler_client init --task-id ${TAKLER_RID}

ERROR() {
    set +e
    wait
    takler_client abort
    trap 0
    exit 0
}
trap ERROR 0
trap '{ echo "Killed by a signal"; trap 0; ERROR; }' 1 2 3 4 5 6 7 8 10 12 13 15

# ... the real work; report progress along the way:
takler_client meter --meter-name step --meter-value 5
takler_client event --event-name half_done

wait
takler_client complete
trap 0
exit 0
```

To talk to the HTTP listener instead of gRPC, export `TAKLER_TRANSPORT=http`
and point `TAKLER_PORT` at the server's HTTP port (or use a `connect.yaml`
with `server.transport: http`); nothing else in the script changes.

# Development

```bash
make            # build bin/takler_client
make test       # go test ./...
make cover      # write coverage.out and print the total
make cover-check   # write coverage.out and enforce 70% per package for common and cmd
make check-fast    # run the checks used for pushes and pull requests
make check         # include proto and wire drift checks against the Python checkout
make check-paired  # run the full Python and Go contracts locally
```

## Release verification

`make VERSION=v1.2.3 COMMIT=<full-commit-sha>` embeds the source identity in
`bin/takler_client --version`. Before tagging a release, manually run **ci**
on `main` and wait for the Go and paired contract jobs to pass. The release
workflow checks the latest manual CI run for the tag's exact commit and
requires both jobs to succeed before building Linux amd64 and arm64 binaries.
It records the tag, commit, CI run, and SHA-256 hashes in
`release-manifest.json`; `SHA256SUMS` can be checked with `sha256sum -c` from
the downloaded artifact directory.

To validate a release without uploading anything, run the **release** workflow
manually with an existing remote tag and leave `dry_run` enabled. The build job
uploads only a GitHub Actions artifact. A tag push, or a manual run with
`dry_run` disabled, creates the GitHub Release after rechecking the tag and
downloaded checksums. A failed or missing exact-commit CI run blocks the build.

`takler_protocol` is generated code and is excluded from the coverage gate. The
threshold can be raised for a single run with `COVERAGE_THRESHOLD=80 make cover-check`.

# LICENSE

Copyright 2022-2024, developers at cemc-oper.

`takler` is licensed under [Apache License, Version 2.0](./LICENSE).

<span style="color:#01665e">t</span><span style="color:#5ab4ac">a</span><span style="color:#c7eae5">k</span><span style="color:#f6e8c3">l</span><span style="color:#d8b365">e</span><span style="color:#8c510a">r</span>

### Batch control results

`requeue`, `suspend`, `resume`, `run`, `force`, `free-dep`, and `begin` return
ordered best-effort results. Invalid targets and execution failures do not stop
remaining targets; successful operations are not rolled back. Duplicates and
overlapping parent/child targets execute in the supplied order. Each result
prints its index, target, error classification and effect (`none`, `applied`,
`partial`, or `unknown`), followed by a summary on stdout. Any failed item
produces `batch_failed` (16), an error summary on stderr, and exit code 1.
Both HTTP and gRPC make only one attempt for these mutations, regardless of
`TAKLER_TIMEOUT`. A lost response can mean the operation already took effect.

The load input is a single Flow `takler.definition` document with `schema_version: 1`,
exported using Python `takler.serialization.export_definition(flow).model_dump_json()`.
Load rejects existing names (`flow_state`, flag 14) and invalid or legacy documents
(`invalid_request`, flag 15); both failures exit 1 and preserve the existing tree.
Run `begin FLOW_NAME` explicitly after a successful load.

Run `TAKLER_REPO=../takler make load-contract` to validate Python and Go load CLIs
over both gRPC and HTTP against the paired Python checkout (including rejection
and exit codes). The Python checkout needs its locked development/HTTP dependencies.

### Replace a flow

```sh
takler_client replace /forecast forecast.json
make replace-contract
```

`replace TARGET_PATH FLOW_FILE` requires operator credentials and a UTF-8
DefinitionDocument containing one Flow with the matching name. Server state and
resource gates cannot be bypassed. Success says `flow replaced in memory;
checkpoint pending`: persistence is asynchronous; a crash before the next
checkpoint may lose the replacement. The target must be an existing Flow;
active/submitted state on the Flow or any descendant, outstanding resource
usage, or a changed target identity prevents replacement. Suspension does not
bypass these checks. Success begins the new Flow and preserves only the old
Flow's own suspended flag; descendant runtime progress is reset.

Takler provides neither cross-restart request deduplication nor exactly-once submission. Repeating
replace initializes the Flow again. YAML, legacy mixed trees, checkpoints,
query projections, Bunch roots and runtime fields are not accepted as load or
replace definitions. Custom types must be registered by trusted server startup
code; clients cannot request dynamic module imports.

Both gRPC and HTTP send all
mutation commands (including child commands, load and replace) once. Only ping,
show, sync and coroutine may retry transient failures. After an ambiguous mutation
failure, query server state before sending it again. TLS/configuration errors,
malformed responses and business failures are never retried.

HTTP requires complete typed envelopes and payloads, canonical base64 bytes and
signed int64 decimal strings for meters. Invalid HTTP requests exit 1; malformed
200 responses exit 3. `make check` also compares the shared wire schema and seed
vectors with the paired Python checkout. `make replace-contract` exercises both
CLIs and both transports against a real Python server.

### Safe show queries

`show` reads the QueryDocument v1 summary through bounded pages over HTTP or
gRPC and prints a compact tree. It publishes output only after the complete
snapshot succeeds. `--scope /flow/task`, `--flow flow`, and `--depth 1` select a
smaller view. Detail flags request live sampled fields after the summary;
request details on at most 4096 nodes per call. Large field values are read in
verified chunks. Unknown execution types require no local plugin. Parameters
matching built-in credential names or the server's
`security.query_redacted_parameters` list display `<redacted>`. The summary is
for inspection, not a definition or checkpoint document.

The former full JSON `show` response exceeded the default gRPC client's 4 MiB
receive limit at 10k tasks. The paged summary has been exercised at 100k tasks
over both transports. This single-run check is not a production latency SLO.

Run `UV_CACHE_DIR=/tmp/takler-uv-cache make show-contract` to exercise both CLIs
against the paired Python server over HTTP and gRPC, including unknown task types
and parameter redaction. `TAKLER_REPO` selects the Python checkout.

## Paired repository checks

Push and pull request CI runs the Go unit tests, vet, formatting and coverage
checks. To run the complete paired checks locally, place the Python and Go
checkouts next to each other with the Go checkout named `takler-client`.
Run this command from the Go checkout.

```sh
TAKLER_REPO=../takler make check-paired
```

The command uses the selected working trees. It installs the locked Python
dependencies and checks proto and wire drift, the HTTP command matrix, both
CLIs over gRPC and HTTP, child identity, service state and the 100k query cases.

The paired CI job runs on manual dispatch. For an unmerged protocol change,
dispatch **ci** on the candidate ref with `peer_sha` set to the Python
candidate's full commit SHA. An empty input selects Python's `main`. The job
records both actual SHAs in the log and summary. Use those SHAs to replay the
same pair.

For protocol changes, regenerate the Python bindings first. Then run
`make proto-sync` from Go against that Python checkout and commit the generated
files. Validate both candidates locally or with the manual SHA override.

## Job files and HPC execution

New job files inherit filesystem default ACL/umask behavior; takler only adds
owner execute. Existing files are written directly, and a failed write can leave
partial content. Operators manage the trusted job directories and permissions.
HPC scheduler interaction is provided by orvix through the configured submission
command. The local submission process does not restrict jobs to local execution.
`async_task` is explicitly rejected at definition and execution boundaries;
the full asynchronous task model is outside R1.
