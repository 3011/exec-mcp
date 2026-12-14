# Changelog

All notable changes are documented here. The project follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.10.0] - 2026-12-14

- Add optional tenant-scoped SQLite receipts for keyed async submissions. Validate configuration and ledger integrity before listening. Preserve the original no-key tool list by default.
- Persist queued cancellations and confirmed spawn failures. Preserve uncertainty on lost transport or interrupted finalization. Avoid write transactions on matched replay.
- Support explicit 2025 negotiation, ping, empty standard notification acknowledgments and HTTP fallback for unsupported protocol versions.
- Add receipt schema fixtures, regression tests, dropped-response and restart smoke tests. No increase to embedded export limits.

## [0.9.1] - 2026-09-01

### Changed

- Removed `max_output_bytes` from the `start_exec` input contract; asynchronous retained output is controlled by Job Manager retention and bounded per-read through `get_exec_status.max_output_bytes`. Direct `start_exec` calls that still provide the removed argument are rejected.
- Clarified environment-variable secrecy boundaries: raw values are omitted from metadata/lifecycle records and redacted from retained Job Manager logs, while synchronous command output can still contain values intentionally emitted by the command.
- Reworded task-context, execution-count, command-fingerprint, timestamp-alias, and artifact-transfer descriptions to match actual process-local and validation semantics.

## [0.9.0] - 2026-09-01

### Changed

- **Breaking:** `exec` and `start_exec` now require an explicit `shell` value on every execution request. Only `sh` and `bash` are accepted; omitted or unsupported values are rejected before spawn.
- `shell: "sh"` executes the submitted command with `/bin/sh -c`; `shell: "bash"` executes it with `/bin/bash -c`. No login shell, interactive shell, automatic shell detection, arbitrary interpreter path, or default shell is used.
- Runtime execution details now expose the selected shell as an observable execution fact.
- `command_sha256` remains a fingerprint of the command text only; selecting a different shell does not change its existing semantics.


## [0.8.1] - 2026-08-31

### Changed

- Remote command business deadlines now have one authority: the remote supervisor. The local registry keeps only a later safety-reap threshold for transport/recovery failure instead of running a duplicate command-timeout timer.
- Split Job Manager orchestration from one running remote session via `RemoteExecutionSession`, and moved shared SSH spawn/termination/close primitives into `ssh-transport.ts` for both execution and artifact transfer.
- Artifact transfers now use one end-to-end deadline signal; SSH TERM-to-KILL escalation remains a separate grace mechanism rather than a second transfer-deadline timer.

### Added

- Added an authoritative remote decision frame so timeout/cancellation lifecycle state can become visible before final process-group cleanup completes, without reintroducing a local timeout authority.
- Added regression coverage for live remote timeout decisions, local safety-reap timing, and single-deadline artifact-transfer cancellation.

### Documentation

- Updated the architecture and cancellation documentation to match the single-supervisor, single-session execution model and result-journal recovery path.

## [0.8.0] - 2026-08-31

### Changed

- Replaced the remote shell plus timeout/cancel watcher model with one Python remote supervisor that owns command launch, process-group lifecycle, deadlines, cancellation, TERM-to-KILL escalation, reaping, and the authoritative final execution result.
- Execution stdout/stderr and control messages now share one framed SSH session; bounded non-blocking backpressure keeps the supervisor control loop responsive even when the client temporarily stops consuming output.
- Remote termination outcomes now come from explicit supervisor result frames instead of being inferred from SSH exit codes or local timer timing.

### Added

- Added an atomic, secret-free remote result journal with ACK cleanup and exceptional-path reconciliation so a lost SSH transport can recover the supervisor's final result without changing the normal single-SSH path.
- Added regression coverage for local event-loop stalls, stdout backpressure, exit-code 143 ambiguity, result-journal cleanup, and SSH transport loss with process-group cleanup.

### Fixed

- Remote deadlines remain authoritative when the local Node event loop is stalled or SSH output is backpressured.
- Remote state that cannot be authoritatively confirmed now opens the execution circuit and blocks new work instead of being finalized as an ordinary failure.

## [0.7.3] - 2026-08-31

### Fixed

- Remote timeout and cancellation watchers now coordinate normal completion through a control-file stop signal instead of a racy one-shot process signal, preventing completed commands from being held open until their timeout and falsely reported as timed out or remotely unconfirmed.

## [0.7.2] - 2026-08-31

### Fixed

- Runtime Console `Follow latest` now follows terminal-style scroll intent: scrolling away from the bottom disables following, returning to the bottom re-enables it, and switching executions starts with following enabled.

## [0.7.1] - 2026-08-31

### Added

- Runtime Console retained output now renders ANSI SGR color and emphasis safely in the browser without using `innerHTML` or changing retained log data.

### Fixed

- Manual scrolling away from the bottom of retained output now disables `Follow latest` and preserves the user's scroll position across automatic Runtime refreshes instead of snapping back to the newest line.
- Runtime summary cards now use exact current slot/queue counts and since-restart terminal totals instead of presenting a fixed 20-entry recent-history window as cumulative results.

## [0.7.0] - 2026-08-30

### Added

- Added the dependency-free, read-only Runtime Console at `/runtime` with live execution state, retained stdout/stderr, activity/output timestamps, bounded lifecycle traces, responsive dark/light UI, and task-aware execution grouping.
- Added `begin_task`, which mints a server-issued opaque `task_handle` for explicit cross-call task/conversation correlation.
- Added task context metadata to active executions, recent history, synchronous/asynchronous execution results, Runtime observations, and Runtime detail views.
- Added lightweight query-time execution timings (`queue_ms`, `transport_startup_ms`, `time_to_first_output_ms`, `runtime_ms`, `termination_ms`, and `total_ms`) to Runtime views and `get_exec_status`.
- Added deterministic diagnostic fields for coarse lifecycle phase, activity state, conservative failure phase, and last activity/output age.

### Changed

- MCP `exec` and `start_exec` now require the exact `task_handle` returned by `begin_task`; unknown or forged handles are rejected instead of silently accepted.
- Runtime Console now groups executions by explicit Task Context rather than attempting to infer ChatGPT conversations from MCP transport sessions.
- Tool descriptions explicitly instruct agents to call `begin_task` once for a new ChatGPT conversation or logical task and reuse the handle for subsequent execution calls.
- Runtime Console execution details now show the derived stage timings without adding a telemetry backend or persistent diagnostic state.
- Diagnostic labels remain evidence-based: quiet output is not treated as a hang, and local transport launch is not treated as proof of SSH handshake or remote process startup.

### Security

- Runtime Console remains server-side read-only: non-GET `/runtime` requests return `405`, and no run/retry/cancel/kill browser endpoint exists.
- Task handles are correlation metadata only and do not grant authorization; they remain bounded and process-local.
- Production container files are explicitly made readable by non-root runtime UIDs while remaining non-writable, preventing checkout file modes from breaking UID/GID 1000 deployments.

## [0.6.2] - 2026-08-14

### Changed

- Clarified MCP tool-selection guidance so agents use synchronous `exec` for short, result-dependent commands and asynchronous `start_exec` for long, uncertain, or parallelizable work.
- `start_exec` now explicitly guides agents to continue independent work and defer `get_exec_status` polling until a synchronization point.
- Documented the same `exec` versus `start_exec` selection rules in the public README and clarified immutable versus moving container tags.
- Added tag-driven GitHub Release automation with changelog-derived notes plus an idempotent historical-release reconciliation path.

## [0.6.1] - 2026-08-14

### Fixed

- Fixed running cancellation so it terminates the remote command process group instead of relying on local SSH transport teardown.
- Replaced shell-builtin negative-PID process-group signalling with explicit `python3 os.killpg()` calls to avoid `/bin/sh` portability ambiguity.
- Added a per-job remote `/tmp/exec-mcp-runtime/<exec_id>` cancellation handshake and `remote_exit_confirmed` reporting; unconfirmed remote termination now finalizes as `failed` with `failure_reason=remote_termination_unconfirmed`.
- Updated the fake SSH harness to isolate the simulated remote shell from the local transport process group, preventing false-positive cancellation tests.
- Added a regression test matching the live failure mode where a cancelled background `(sleep; touch marker)` process previously survived.

## [0.6.0] - 2026-08-13

### Added

- Added `start_exec` for asynchronous background execution through a unified in-process Exec Job Manager.
- Added queued admission with independent sync, async, and global running-slot limits plus a bounded queue.
- Added incremental `get_exec_status` stdout/stderr reads with independent cursors, bounded long-polling, pagination indicators, and permanent-log-truncation indicators.
- Added bounded per-job retained logs, job retention/GC controls, queue/admission metrics, and graceful shutdown of active background jobs.

### Changed

- Refactored `exec` to submit through the same `ExecutionSpec` and runner lifecycle as `start_exec`, then wait internally for terminal completion while preserving the synchronous public result.
- Runtime timeout now starts when a queued job enters execution rather than while it waits for admission.
- `list_active_execs` now reports queued and running jobs together with sync/async/global capacity and queue position.
- `cancel_exec` terminalizes queued jobs immediately and preserves immutable terminal states; running cancellation continues to terminate the full process group.
- Job metadata, history, list output, and lifecycle logs never retain raw environment values; retained Job Manager output additionally redacts submitted environment values.

### Security

- Preserved bounded process-group termination and added explicit regression coverage for manual cancellation of asynchronous commands with background children.
- Added hard limits for queue length, retained job logs, status output pages, and `wait_seconds` (maximum 30 seconds).


## [0.5.1] - 2026-08-05

### Changed

- Hard-capped embedded remote exports at 1.45 MB (1,450,000 bytes); `ARTIFACT_EMBED_MAX_BYTES` may lower but cannot raise the ceiling.
- Updated the MCP tool description and project documentation to expose the 1.45 MB limit and `file_too_large` behavior explicitly.
- Set the operational embedded-resource ceiling to 1.45 MB to keep a conservative margin below the platform-sensitive range observed during ChatGPT ingestion/materialization.
- Updated boundary tests so exactly 1,450,000 bytes succeeds and 1,450,001 bytes is rejected, even when configuration attempts to request a higher value.

## [0.5.0] - 2026-08-05

### Removed

- Removed the legacy `download_file` and `upload_file` MCP tools and their JSON `data_base64` transport path.
- Removed remote-export `resource_link` delivery, public artifact GET/HEAD endpoints, capability tokens, fixed tool-container bridge URLs, and their TTL/download-count configuration.

### Changed

- Refined MCP titles and selection-oriented descriptions while preserving all six public tool names and the configured test-environment wording.
- Added strict active/history status schemas, cancellation outcome descriptions, and `delivery_mode` for exported files while retaining `embedded` for compatibility.
- Changed `export_remote_file` to return exactly one embedded MCP resource; files above the configured ceiling now fail instead of falling back to an external URL.
- Raised the default embedded-resource ceiling to 16 MiB and added exact-boundary backend tests for 16 MiB success and 16 MiB plus one byte rejection.
- Tightened titles, descriptions, annotations, and output schemas for all remaining MCP tools.
- Clarified import-host suffix matching and the security scope of broad rules such as `.blob.core.windows.net`.

## [0.4.0] - 2026-08-04

### Added

- `import_chatgpt_file` with ChatGPT `openai/fileParams` binding, bounded HTTPS download, SHA-256 verification, binary SSH streaming, and atomic remote commit.
- `export_remote_file` with raw SSH streaming, verified local spool, ChatGPT tool-result file references, and MCP HTTPS resource links.
- Short-lived 256-bit artifact capability URLs with download-count limits, HEAD, byte ranges, digest headers, and immutable file metadata.
- Artifact size, concurrency, timeout, host-allowlist, spool, and public-origin configuration.
- Random-binary end-to-end tests for both directions, idempotent retries, conflicting content, checksum rejection, and HTTP download behavior.
- Prometheus execution-duration histogram grouped by final state.
- Maximum-concurrency gauge and lifecycle-log duration metadata for operational dashboards.

### Changed

- Retained base64 `upload_file` and `download_file` as small-file compatibility tools rather than the primary artifact path.
- Generalized SSH process spawning so binary stdin/stdout transfers preserve backpressure.

### Security

- Remote artifact writes now use same-directory temporary files, fsync, SHA-256 validation, and atomic commit.
- Identical retries are idempotent; existing files with different content require explicit overwrite.
- Documented the separate public `/artifacts/` data-plane boundary required when Secure MCP Tunnel keeps MCP JSON-RPC private.

## [0.3.0] - 2026-07-18

### Added

- Operator-wide `list_active_execs`, `get_exec_status`, and idempotent `cancel_exec` MCP tools.
- MCP cancellation notification and HTTP disconnect propagation.
- Bounded recent execution history with command fingerprints and sanitized metadata.
- Emergency execution circuit breaker for unconfirmed transport cleanup.
- Structured MCP output schemas for command and file tools.
- Binary-safe base64 file upload and download with realpath and size validation.
- Lifecycle, cancellation, history, and circuit-breaker metrics.
- Security policy, threat model, contribution guide, CodeQL, Dependabot, and branch protection.

### Changed

- Unified all public project identifiers on Semantic Version `0.3.0`; removed internal architecture labels from the public interface and documentation.
- Replaced deployment-specific hostnames, paths, defaults, and SSH host keys with neutral examples.
- Expanded documentation for security boundaries, cancellation limits, release operations, and failure recovery.
- Updated CI to current supported GitHub Action major versions.

### Security

- Documented the mandatory external authentication/TLS boundary and trusted single-tenant model.
- Defaulted SSH host-key checking to strict mode and neutral secret paths.
- Removed a tracked deployment-specific `known_hosts` file.

[Unreleased]: https://github.com/3011/exec-mcp/compare/v0.7.0...HEAD
[0.7.0]: https://github.com/3011/exec-mcp/compare/v0.6.2...v0.7.0
[0.6.2]: https://github.com/3011/exec-mcp/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/3011/exec-mcp/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/3011/exec-mcp/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/3011/exec-mcp/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/3011/exec-mcp/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/3011/exec-mcp/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/3011/exec-mcp/releases/tag/v0.3.0
