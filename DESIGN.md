# exec-mcp design

## Goal

`exec-mcp` is a minimal, bounded SSH remote execution and file-transfer gateway for trusted MCP clients.

It intentionally does not implement GitOps, Kubernetes, Docker, or domain-specific APIs. Those capabilities remain ordinary commands on the configured remote host. The gateway focuses on validation, bounded resource use, lifecycle control, and predictable results.

## Architecture

```text
trusted MCP or HTTP client
        |
        | authenticated/private transport supplied by operator
        v
exec-mcp HTTP service / Job Manager
        |
        | one SSH session per running execution
        v
remote Python supervisor
        |
        | isolated process group
        v
non-interactive command via required explicit sh|bash interpreter
```

The implementation is written in strict TypeScript, compiles to JavaScript for Node.js, and uses Node.js core modules only at runtime. Runtime state is in memory and is lost on restart.

The source is split by responsibility without adding runtime frameworks:

- `server.ts` composes dependencies and owns HTTP/SSE startup, routing, and shutdown;
- `mcp-handler.ts` owns MCP request tracking and JSON-RPC method dispatch;
- `exec-runner.ts` owns validation, queue/admission, Job Manager orchestration, retained status, and shutdown;
- `remote-execution-session.ts` owns one running execution session and bridges Job Manager state to the remote supervisor protocol;
- `remote-supervisor.ts` defines the remote Python supervisor and framed control/output/result protocol;
- `ssh-transport.ts` owns the shared SSH spawn, local transport process-group termination, and close primitives used by execution and artifact transfer;
- `exec-registry.ts` owns bounded lifecycle records, terminal history, and the fail-safe circuit;
- `tool-schemas.ts` contains the stable MCP tool schema objects;
- `artifact-transfer.ts` owns ChatGPT file references, binary SSH transfer, SHA-256 verification, atomic commits, and short-lived export resources;
- `runtime-observer.ts` owns bounded lifecycle observations and trace metadata;
- `metrics.ts` renders Prometheus text from the existing runner and registry state.

`server.ts` is the composition root. Lower-level modules do not import initialized server state or import `server.ts`.

## Public interfaces

### HTTP/SSE

```http
POST /exec
Accept: text/event-stream
Content-Type: application/json
```

Example request:

```json
{
  "command": "git status --short",
  "shell": "sh",
  "cwd": "/workspace",
  "timeout_seconds": 120,
  "max_output_bytes": 5242880,
  "env": {
    "NO_COLOR": "1"
  },
  "label": "inspect repository status"
}
```

Representative events:

```json
{"type":"start","exec_id":"...","pid":123,"started_at":"...","cwd":"/workspace"}
{"type":"stdout","exec_id":"...","data":"...","seq":1}
{"type":"stderr","exec_id":"...","data":"...","seq":2}
{"type":"heartbeat","exec_id":"...","elapsed_ms":15000,"stdout_bytes":10,"stderr_bytes":0}
{"type":"truncated","exec_id":"...","stream":"combined","max_output_bytes":5242880}
{"type":"timeout","exec_id":"...","timeout_seconds":120,"action":"sigterm","reason":"exec_timeout"}
{"type":"exit","exec_id":"...","code":0,"signal":null,"duration_ms":1234,"stdout_bytes":10,"stderr_bytes":0,"truncated":false,"timed_out":false,"stdout_tail":"...","stderr_tail":"..."}
```

### MCP Streamable HTTP

```http
POST /mcp
Content-Type: application/json
```

Exposed tools:

- `exec`
- `list_active_execs`
- `get_exec_status`
- `cancel_exec`
- `import_chatgpt_file`
- `export_remote_file`

MCP `tools/call` returns bounded final text and structured content. Live streaming is available only through `/exec`.

## Execution lifecycle

All commands share one internal lifecycle: `ExecutionSpec -> JobManager.submit() -> runner`.

- `exec()` submits with execution class `sync`, waits directly on the job completion promise, and returns the existing synchronous summary.
- `start_exec()` submits with execution class `async` and returns once the job has been registered and assigned an `exec_id`.
- Registration happens before queue admission or process spawn, so every returned `exec_id` remains queryable for the lifetime of that server instance.

Lifecycle steps:

1. Validate command shape, limits, environment keys, label, and absolute `cwd`.
2. Resolve the remote working directory and verify its real path remains inside `ALLOWED_CWDS`.
3. Register the Job Manager record in `queued` state.
4. Admit the job only when its sync/async class limit and the global running limit both permit it. Queued jobs do not consume a running slot.
5. Enter `running`, record a later local safety-reap threshold for recovery, start one SSH transport, and launch the remote Python supervisor. The supervisor starts the user command in an isolated process group and is the only authority that enforces the requested business timeout.
6. Exchange framed control, stdout, stderr, start metadata, and the authoritative final result over that same SSH session. Output forwarding and retained logs remain bounded, while remote control remains responsive under output backpressure.
7. React to normal exit, remote timeout, HTTP disconnect, MCP cancellation, `cancel_exec`, service shutdown, or transport loss. Cancellation requests travel to the supervisor on the existing session; the supervisor owns SIGTERM-to-SIGKILL escalation and reaping.
8. Persist the supervisor's final result to a small secret-free remote journal before sending it. The normal path ACKs and removes the journal; if the primary transport is lost, exec-mcp performs bounded reconciliation to recover the same authoritative fact.
9. Finalize exactly once into an immutable terminal state, release running capacity, and retain sanitized bounded history.

Terminal states never transition again. Cancelling a queued job terminalizes it without spawning a process. `remote_exit_confirmed=true` is recorded only from a supervisor result or recovered result journal. If neither can prove the remote final state, the execution fails as unconfirmed and the circuit blocks new work rather than treating a local SSH close as proof of remote termination.

## Bounds

Default configuration:

- allowed remote directories: `/workspace`, `/tmp`
- default timeout: 120 seconds; hard timeout ceiling: 600 seconds
- default forwarded output: 5 MiB; hard forwarded-output ceiling: 20 MiB
- legacy/default concurrency value: 2
- sync running limit: `MAX_CONCURRENT_EXECS` unless overridden
- async running limit: `MAX_CONCURRENT_EXECS` unless overridden
- global running limit: `MAX_CONCURRENT_EXECS` unless overridden
- queued job limit: 20
- retained Job Manager output: 1 MiB per stdout stream and 1 MiB per stderr stream
- status page: 32 KiB default, 256 KiB hard ceiling
- status long-poll ceiling: 30 seconds
- finalized Job Manager output retention: 3600 seconds
- synchronous retained tail: 64 KiB per stream
- termination grace: 5 seconds
- recent execution history: 100 records

## Control plane and history

`list_active_execs`, `get_exec_status`, and `cancel_exec` are operator-wide tools for a trusted single tenant and do not consume execution slots.

`list_active_execs` includes queued and running jobs, queue position, execution class, and sync/async/global capacity. `get_exec_status` combines lifecycle state with incremental retained output plus lightweight `timings` and `diagnostics`. Those diagnostics are pure query-time derivations from timestamps already captured by the Runtime Observer; no extra execution-state machine, worker, timer, telemetry backend, or database is introduced. Stdout and stderr use independent absolute cursors. `has_more_*` means another retained page exists; `*_log_truncated` means earlier bytes have already been permanently discarded by the bounded log buffer. `wait_seconds` is a bounded long-poll and never exceeds 30 seconds.

Status records contain sanitized operational metadata rather than full commands or environment mappings. Raw environment values are not stored in job metadata, history, list output, or lifecycle logs. Retained Job Manager output additionally masks submitted environment values if a command prints them.

V1 Job Manager metadata and retained logs are process-local. Service restart does not recover queued/running jobs or prior in-memory status records; graceful shutdown first requests termination of current jobs.


## Runtime observability

The Runtime Console is a separate read-only observation plane on the main HTTP listener. It does not reuse MCP mutation tools and defines no runtime write endpoint. `POST`, `PUT`, `PATCH`, and `DELETE` requests under `/runtime` are rejected; the optional metrics listener does not serve the console.

The primary runtime objects are an explicit Task Context and its Executions, never a guessed transport session. `begin_task` mints an opaque `task_handle`; MCP `exec` and `start_exec` require a currently known server-issued handle and persist it into active/history metadata and Runtime origin. Each execution still owns its own generated `trace_id`, bounded lifecycle events, last runtime activity, first/last output timestamps, byte counters, safe execution metadata, and origin record. MCP transport session and typed JSON-RPC request id remain observable diagnostics only and are not interpreted as ChatGPT conversation identity.

`last_activity_at` is refreshed by lifecycle transitions, output, and the existing runner heartbeat. `last_output_at` changes only when stdout/stderr bytes are observed. This distinction lets the UI state that an execution is still active while also showing a long quiet period without claiming that the workload is stuck.

Trace events are metadata-only and bounded. They intentionally avoid raw request arguments, environment values, and output payloads. Retained output shown by the console comes from the same bounded, environment-aware redacted Job Manager buffers used by `get_exec_status`. Derived timing/diagnostic fields intentionally remain conservative: `quiet`/`long_quiet` describe observed output activity rather than claiming a hang, failure phase is a coarse lifecycle location rather than root-cause analysis, and local transport launch does not imply SSH handshake or remote-process confirmation.

`task_handle` is now the explicit cross-call grouping contract. The server issues it through `begin_task`; callers must reuse it across `exec`/`start_exec` calls in the same logical task. Unknown handles are rejected rather than silently trusted. The Runtime Console groups executions by task context and shows both the human-readable task label and opaque handle. This handle is correlation state, not authorization, and task contexts remain bounded/process-local.

## Circuit breaker

The remote supervisor owns the requested command deadline. The local registry records that deadline only as a safety/recovery reference. If an execution remains unresolved beyond the remote deadline plus the reaper grace period, the local reaper requests supervisor termination and eventually releases a stale local slot only under an explicit unconfirmed terminal record.

If the primary SSH transport closes without an authoritative result, the execution is quarantined immediately while bounded result-journal reconciliation runs. Any terminal record with `remote_exit_confirmed=false` keeps the execution circuit open.

While the circuit is open:

- new `exec` and `start_exec` calls are rejected;
- control-plane tools remain available;
- the unresolved diagnostic is retained even if normal history entries are evicted;
- a later authoritative remote confirmation can clear the circuit;
- an operator may deliberately restart the service after investigation.

This avoids claiming safe capacity when the service cannot prove the remote process lifecycle. A local SSH transport close by itself is never treated as remote-exit proof.

## File transfer

Two transfer classes are intentionally separated.

Artifact tools keep file bytes out of model-authored arguments and ordinary text fields. Remote exports use a protocol-level MCP embedded resource that the host can ingest directly without model copying:

- `import_chatgpt_file` receives a ChatGPT-authorized temporary file reference, downloads to a bounded local spool, computes SHA-256, streams raw bytes through SSH stdin, writes a same-directory temporary file remotely, fsyncs it, and atomically commits it.
- A retry to an existing destination succeeds only when size and SHA-256 are identical; different content requires explicit `overwrite=true`.
- `export_remote_file` streams raw remote bytes through SSH stdout into a private temporary directory, verifies size and SHA-256 locally, converts the verified file to one MCP embedded `blob`, and removes the spool before returning.
- Successful exports always return `embedded=true` and `delivery_mode=embedded_resource`. Remote exports are hard-capped at 1.45 MB (1,450,000 bytes); `ARTIFACT_EMBED_MAX_BYTES` may lower but cannot raise this ceiling. Larger files return `file_too_large` rather than being downgraded to a URL-based mode.
- Relative remote paths resolve from `DEFAULT_CWD`; real paths and parents must remain inside `ALLOWED_CWDS`; symlinks and non-regular files are rejected.
- Artifact size, concurrency, and end-to-end duration are bounded independently from command execution. Base64 and JSON framing expand the response; the current hard export ceiling is 1.45 MB (1,450,000 bytes).

Secure MCP Tunnel carries the complete embedded resource inside MCP JSON-RPC. No public artifact data plane or export ingress is required; command, MCP, metrics, and health routes remain private.

## Security boundaries

The command is intentionally arbitrary shell text. The gateway does not attempt to classify commands as safe, and directory allowlisting is not a sandbox. The remote SSH account and its operating-system permissions are the primary authorization boundary.

The service does not provide built-in client authentication or TLS. Operators must supply those controls externally and keep the service on a trusted network. See [docs/THREAT_MODEL.md](docs/THREAT_MODEL.md).

## Important residual limits

- Remote cancellation confirmation covers descendants that remain in the isolated command process group. A command that deliberately daemonizes into a new session/process group can still escape that boundary and must be constrained by remote-host policy.
- Output redaction is defense in depth, not a guarantee that every secret format is recognized.
- State, history, and cancellation metadata are process-local and disappear after restart.
- There is no persistent queue or multi-tenant isolation.
- The gateway cannot make a broadly privileged remote account safe.

## Validation matrix

| Case | Expected result |
|---|---|
| normal stdout | stdout event and exit code 0 |
| stderr warning | stderr event and exit code 0 |
| invalid or escaped cwd | validation rejection before useful command execution |
| large output | output drains, `truncated=true`, tails remain bounded |
| timeout | remote process group termination requested, remote cleanup confirmed when possible, and active slot finalized |
| client disconnect | matching execution cancelled and request mapping removed |
| MCP cancellation | only the matching session request is cancelled |
| manual cancellation | idempotent cancellation result |
| concurrent overload | excess jobs queue up to `MAX_QUEUED_EXECS`; further submissions return `exec_queue_full` |
| stale transport | circuit opens after unconfirmed emergency reap |
| secret-like output | redacted in forwarded chunks and retained tails |
| file symlink escape | rejected after realpath validation |

## Local validation

```bash
npm test
npm run build
npm run validate
```

The validation suite covers execution lifecycle races, remote timeout/cancellation, transport-loss reconciliation, bounded output, Runtime/HTTP/MCP contracts, and random-binary bidirectional artifact transfer.

## Optional operation receipts

Each configured ExecRunner owns and closes its own ledger. The service remains
single tenant: network admission is the security boundary, not a task handle.
An operation stores its UUID, execution ID, effective request digest, registration
time, state and nullable exit code. No plaintext command, label, environment or
output is persisted by the ledger. Protect the DB: low-entropy request digests
may still be guessable. Only work submitted through keyed start_exec participates.

A read-only hit checks the effective digest, bypasses capacity checks and returns
the current receipt and any retained local queue metadata. On a miss, normal
admission verifies capacity, then the registration hook binds the generated ID
under BEGIN IMMEDIATE before dispatch. A concurrent winner is returned instead.
The ledger remains authoritative after job history expires. The digest covers
the tool, shell, normalized command, sanitized label, cwd, timeout, effective
output limit when applicable, and sorted filtered environment, not task handles.

Queued cancellation is final without a remote exit. For started tasks, only a
confirmed local transport exit plus confirmed supervisor result or a provable
transport spawn failure yields a terminal receipt. A confirmed spawn failure is
reported as failed. Unconfirmed outcomes, or durable pending rows without a live
job after a crash, map to unknown. A crash between claim and actual dispatch
may suppress an operation that never started. No automatic replay or automatic
expiry is provided.
