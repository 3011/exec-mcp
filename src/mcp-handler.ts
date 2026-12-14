import { readFileSync } from 'node:fs';
import { ExecRejectedError, ExecRunner } from './exec-runner.js';
import type { ExecEvent, ExecSummary } from './exec-runner.js';
import type { ExecutionRecord } from './exec-registry.js';
import { toolSchemas } from './tool-schemas.js';
import { ArtifactTransferError, ArtifactTransferManager } from './artifact-transfer.js';

const PACKAGE_VERSION = (JSON.parse(readFileSync(new URL('../../package.json', import.meta.url), 'utf8')) as { version: string }).version;

type UnknownRecord = Record<string, unknown>;
// Only revisions that use the initialize handshake belong here. Newest first.
const LATEST_HANDSHAKE = '2025-11-25';
const HANDSHAKE_VERSIONS = new Set([LATEST_HANDSHAKE, '2025-06-18', '2025-03-26']);

export function isHandshakeVersion(value: unknown): value is string {
  return typeof value === 'string' && HANDSHAKE_VERSIONS.has(value);
}

type McpCancelSource = 'mcp_notification';

interface McpRequestRecord {
  requestId: unknown;
  typedRequestId: string;
  abortController: AbortController;
  execId: string | null;
  createdAt: number;
  cancelSource: McpCancelSource | null;
  completed: boolean;
}

interface McpContext {
  sessionId: string;
  signal: AbortSignal;
  mcpRequests: McpRequestRegistry;
  isBatch: boolean;
}

type ToolContent =
  | { type: 'text'; text: string }
  | { type: 'resource'; resource: { uri: string; mimeType?: string; blob: string }; annotations?: { audience?: string[]; priority?: number } };

interface ToolResultEnvelope {
  jsonrpc: '2.0';
  id: unknown;
  result: {
    content: ToolContent[];
    isError: boolean;
    structuredContent?: unknown;
  };
}

class CodedError extends Error {
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.name = 'CodedError';
    this.code = code;
  }
}

export class McpRequestRegistry {
  private readonly sessions = new Map<string, Map<string, McpRequestRecord>>();

  register(sessionId: string, requestId: unknown): McpRequestRecord {
    let session = this.sessions.get(sessionId);
    if (!session) {
      session = new Map<string, McpRequestRecord>();
      this.sessions.set(sessionId, session);
    }
    const key = typedRequestKey(requestId);
    if (session.has(key)) {
      throw new CodedError('duplicate_request_id', 'duplicate in-flight MCP request id');
    }
    const record = {
      requestId,
      typedRequestId: key,
      abortController: new AbortController(),
      execId: null,
      createdAt: Date.now(),
      cancelSource: null,
      completed: false
    };
    session.set(record.typedRequestId, record);
    return record;
  }
  get(sessionId: string, requestId: unknown): McpRequestRecord | null { return this.sessions.get(sessionId)?.get(typedRequestKey(requestId)) || null; }
  remove(sessionId: string, requestId: unknown): boolean {
    const session = this.sessions.get(sessionId);
    if (!session) return false;
    const removed = session.delete(typedRequestKey(requestId));
    if (session.size === 0) this.sessions.delete(sessionId);
    return removed;
  }
  get size(): number {
    let size = 0;
    for (const session of this.sessions.values()) size += session.size;
    return size;
  }
}

function typedRequestKey(requestId: unknown): string {
  if (typeof requestId === 'number') return `number:${requestId}`;
  if (typeof requestId === 'string') return `string:${requestId}`;
  return `${typeof requestId}:${JSON.stringify(requestId)}`;
}

export async function handleMcpMessage(msg: unknown, runner: ExecRunner, artifacts: ArtifactTransferManager, context: McpContext): Promise<unknown | null> {
  if (!isRecord(msg)) return jsonError(null, -32600, 'Invalid Request');
  const id = msg.id ?? null;
  const method = msg.method;
  const params = isRecord(msg.params) ? msg.params : {};

  if (method === 'initialize') {
    return {
      jsonrpc: '2.0',
      id,
      result: {
        protocolVersion: isHandshakeVersion(params.protocolVersion) ? params.protocolVersion : LATEST_HANDSHAKE,
        capabilities: { tools: {} },
        serverInfo: { name: 'exec-mcp', version: PACKAGE_VERSION }
      }
    };
  }

  if (method === 'ping') return { jsonrpc: '2.0', id, result: {} };

  if (method === 'notifications/initialized') {
    return null;
  }

  if (method === 'notifications/cancelled') {
    const record = context.mcpRequests.get(context.sessionId, params.requestId);
    if (record) {
      record.cancelSource = 'mcp_notification';
      record.abortController.abort(new Error('mcp_notification_cancel'));
      if (record.execId) runner.abortForMcp(record.execId, 'mcp_notification_cancel', 'mcp_notification');
    }
    return null;
  }

  if (method === 'tools/list') {
    return { jsonrpc: '2.0', id, result: { tools: toolSchemas(runner.config.receipts != null) } };
  }

  if (method === 'tools/call') {
    const requestReceivedAt = Date.now();
    const name = params.name;
    const args: UnknownRecord = isRecord(params.arguments) ? params.arguments : {};
    try {
      if (name === 'begin_task') {
        const result = runner.beginTask(args);
        return toolResult(id, JSON.stringify(result, null, 2), false, result);
      }
      if (name === 'exec') {
        if (context.isBatch) return toolResult(id, 'exec_not_supported_in_batch: Send exec as a standalone JSON-RPC request.', true);
        const events: ExecEvent[] = [];
        const requestRecord = context.mcpRequests.register(context.sessionId, id);
        const abortFromHttp = () => requestRecord.abortController.abort(new Error('http_disconnect'));
        context.signal?.addEventListener('abort', abortFromHttp, { once: true });
        if (context.signal?.aborted) abortFromHttp();
        try {
          const taskContext = runner.requireTaskContext(args.task_handle);
          const summary = await runner.run(args, (event) => events.push(event), {
            taskContext,
            abortSignal: requestRecord.abortController.signal,
            abortReason: requestRecord.cancelSource === 'mcp_notification' ? 'mcp_notification_cancel' : 'http_disconnect',
            abortSource: requestRecord.cancelSource || 'http',
            onAcquire: (rec: ExecutionRecord) => { requestRecord.execId = rec.id; },
            traceId: runner.runtimeObserver.newTraceId(),
            requestReceivedAt,
            origin: {
              kind: 'mcp',
              tool: 'exec',
              transport_session_id: context.sessionId,
              request_id: typedRequestKey(id)
            }
          });
          const text = renderToolText(summary);
          return toolResult(id, text, summary.code !== 0 || summary.timed_out === true, execStructuredContent(summary));
        } finally {
          requestRecord.completed = true;
          context.signal?.removeEventListener('abort', abortFromHttp);
          context.mcpRequests.remove(context.sessionId, id);
        }
      }
      if (name === 'start_exec') {
        if (context.isBatch) return toolResult(id, 'start_exec_not_supported_in_batch: Send start_exec as a standalone JSON-RPC request.', true);
        const taskContext = runner.requireTaskContext(args.task_handle);
        const result = runner.start(args, {
          taskContext,
          traceId: runner.runtimeObserver.newTraceId(),
          requestReceivedAt,
          origin: {
            kind: 'mcp',
            tool: 'start_exec',
            transport_session_id: context.sessionId,
            request_id: typedRequestKey(id)
          }
        });
        return toolResult(id, JSON.stringify(result, null, 2), false, result);
      }
      if (name === 'get_exec_receipt') {
        const result = runner.getReceipt(args.operation_id);
        return toolResult(id, JSON.stringify(result), false, result);
      }
      if (name === 'list_active_execs') {
        const result = runner.listActive();
        return toolResult(id, JSON.stringify(result, null, 2), false, result);
      }
      if (name === 'get_exec_status') {
        const statusOptions: { stdoutCursor?: number; stderrCursor?: number; maxOutputBytes?: number; waitSeconds?: number } = {};
        const stdoutCursor = optionalNonNegativeInt(args.stdout_cursor, 'stdout_cursor');
        const stderrCursor = optionalNonNegativeInt(args.stderr_cursor, 'stderr_cursor');
        const maxOutputBytes = optionalNonNegativeInt(args.max_output_bytes, 'max_output_bytes');
        const waitSeconds = optionalNonNegativeInt(args.wait_seconds, 'wait_seconds');
        if (stdoutCursor !== undefined) statusOptions.stdoutCursor = stdoutCursor;
        if (stderrCursor !== undefined) statusOptions.stderrCursor = stderrCursor;
        if (maxOutputBytes !== undefined) statusOptions.maxOutputBytes = maxOutputBytes;
        if (waitSeconds !== undefined) statusOptions.waitSeconds = waitSeconds;
        const result = await runner.getStatus(requireExecId(args), statusOptions);
        return toolResult(id, JSON.stringify(result, null, 2), !result.found, result);
      }
      if (name === 'cancel_exec') {
        const result = runner.cancel(requireExecId(args));
        return toolResult(id, JSON.stringify(result, null, 2), result.result === 'exec_not_found', result);
      }
      if (name === 'import_chatgpt_file') {
        const result = await artifacts.importChatgptFile(args, context.signal);
        return toolResult(id, JSON.stringify(result, null, 2), false, result);
      }
      if (name === 'export_remote_file') {
        const exported = await artifacts.exportRemoteFile(args, context.signal);
        const content: ToolContent[] = [
          { type: 'text', text: JSON.stringify(exported.result, null, 2) },
          {
            type: 'resource',
            resource: exported.resource,
            annotations: { audience: ['assistant'], priority: 1 }
          }
        ];
        return toolResultWithContent(id, content, false, exported.result);
      }
      return jsonError(id, -32602, `Unknown tool: ${name}`);
    } catch (err) {
      const code = err instanceof ExecRejectedError || err instanceof ArtifactTransferError || errorCode(err) === 'duplicate_request_id'
        ? errorCode(err) || 'internal_error'
        : 'internal_error';
      const details = { code, ...errorDetails(err) };
      return toolResult(id, `${code}: ${errorMessage(err)}`, true, details);
    }
  }

  return jsonError(id, -32601, `Method not found: ${method}`);
}

function toolResult(id: unknown, text: string, isError: boolean, structuredContent?: unknown): ToolResultEnvelope {
  return toolResultWithContent(id, [{ type: 'text', text }], isError, structuredContent);
}

function toolResultWithContent(id: unknown, content: ToolContent[], isError: boolean, structuredContent?: unknown): ToolResultEnvelope {
  const result: ToolResultEnvelope = {
    jsonrpc: '2.0',
    id,
    result: { content, isError }
  };
  if (structuredContent !== undefined) {
    result.result.structuredContent = structuredContent;
  }
  return result;
}

function requireExecId(args: UnknownRecord): string {
  const execId = typeof args?.exec_id === 'string' ? args.exec_id.trim() : '';
  if (!execId) throw new ExecRejectedError('invalid_exec_id', 'exec_id must be a non-empty string');
  return execId;
}


function optionalNonNegativeInt(value: unknown, name: string): number | undefined {
  if (value === undefined || value === null) return undefined;
  if (!Number.isInteger(value) || Number(value) < 0) throw new ExecRejectedError(`invalid_${name}`, `${name} must be a non-negative integer`);
  return Number(value);
}

function execStructuredContent(summary: ExecSummary): ExecSummary {
  return {
    exec_id: summary.exec_id,
    type: summary.type,
    code: summary.code,
    signal: summary.signal || null,
    duration_ms: summary.duration_ms,
    stdout_bytes: summary.stdout_bytes,
    stderr_bytes: summary.stderr_bytes,
    truncated: summary.truncated,
    timed_out: summary.timed_out,
    stdout_tail: summary.stdout_tail,
    stderr_tail: summary.stderr_tail,
    task_handle: summary.task_handle
  };
}

function renderToolText(summary: ExecSummary): string {
  let text = '';
  if (summary.stdout_tail) text += summary.stdout_tail;
  if (summary.stderr_tail) {
    if (text && !text.endsWith('\n')) text += '\n';
    text += summary.stderr_tail;
  }
  const meta = `\n[exec summary] exit=${summary.code} signal=${summary.signal || 'null'} duration_ms=${summary.duration_ms} stdout_bytes=${summary.stdout_bytes} stderr_bytes=${summary.stderr_bytes} truncated=${summary.truncated} timed_out=${summary.timed_out}`;
  return text ? text + meta : meta.trimStart();
}

function jsonError(id: unknown, code: number, message: string): { jsonrpc: '2.0'; id: unknown; error: { code: number; message: string } } {
  return { jsonrpc: '2.0', id, error: { code, message } };
}

function isRecord(value: unknown): value is UnknownRecord {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function errorCode(error: unknown): string | undefined {
  if (!isRecord(error)) return undefined;
  return typeof error.code === 'string' ? error.code : undefined;
}

function errorDetails(error: unknown): Record<string, unknown> {
  if (error instanceof ExecRejectedError && error.details) return error.details;
  if (error instanceof ArtifactTransferError && error.details) return error.details;
  return {};
}
