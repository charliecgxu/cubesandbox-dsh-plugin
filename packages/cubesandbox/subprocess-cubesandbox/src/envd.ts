/**
 * Direct envd `process.Process` client for the CubeSandbox subprocess adapter.
 *
 * The `@cubesandbox/sdk` `Commands` class only exposes a blocking `run`, so a
 * managed background process (live pid, separated stdout/stderr, stdin writes,
 * and signal-based termination) is spoken directly to envd's Connect-JSON RPC.
 * The wire format mirrors the SDK's own `commands.ts`/`pty.ts`: streaming
 * `Start` uses framed `application/connect+json`; the `SendInput`/`SendSignal`
 * selector calls use unary `application/json`. protobuf `bytes` fields are
 * base64 strings on the JSON side.
 *
 * The connection primitives (`dataUrl`, `dataDispatcher`, `envdAccessToken`,
 * `trafficTokenHeaders`, `config`) are stable public members of the SDK
 * `Sandbox`; the Connect envelope framing is reproduced here so the adapter
 * does not depend on symbols the SDK package does not export.
 * @module @deepseek-ai/dsh-subprocess-cubesandbox/envd
 */

import { Buffer } from 'node:buffer'
import { fetch } from 'undici'
import type { Dispatcher } from 'undici'
import type { Sandbox } from '@deepseek-ai/dsh-cubesandbox'

/** envd process port, shared with the CubeSandbox SDK. */
export const ENVD_PORT = 49983
const CONNECT_PROTOCOL_VERSION = '1'
const CONNECT_CONTENT_TYPE = 'application/connect+json'
const CONNECT_END_STREAM_FLAG = 0x02
const CONNECT_COMPRESSED_FLAG = 0x01
const MAX_CONNECT_ENVELOPE_SIZE = 64 * 1024 * 1024
const DEFAULT_ENVD_USER = 'root'

/** envd signal enum names (see envd `process.proto` `Signal`). */
export const SIGNAL_SIGTERM = 'SIGNAL_SIGTERM'
export const SIGNAL_SIGKILL = 'SIGNAL_SIGKILL'

/** One decoded envd process event (`{ start | data | end | keepalive }`). */
export interface ProcessEvent {
  start?: { pid?: number | string }
  data?: { stdout?: string; stderr?: string; pty?: string }
  end?: {
    exitCode?: number | string
    exit_code?: number | string
    status?: string
    error?: string
    exited?: boolean
  }
  keepalive?: unknown
}

/**
 * A started envd command. The request has been sent and the response stream is
 * live, but no frame has been read yet: the caller must drive `events` to pump
 * the stream. `pid` resolves when the first `start` frame is observed by that
 * consumer — never block on it before consuming, or the gateway may buffer the
 * first frame until the read deadline and surface HTTP 504.
 */
export interface StartedProcess {
  /** Resolves with the remote pid once the `start` frame arrives. */
  pid: Promise<number>
  /** The live process event stream; the caller is its sole consumer. */
  events: AsyncGenerator<ProcessEvent>
}

/** `Authorization: Basic base64(user:)` header for envd. */
function basicAuthUser(user: string): string {
  return `Basic ${Buffer.from(`${user}:`).toString('base64')}`
}

/**
 * Fetch-options fragment carrying the data-plane dispatcher, omitted entirely
 * when the SDK has none (so `exactOptionalPropertyTypes` never sees `undefined`).
 * @param sandbox - Live SDK handle.
 * @returns `{ dispatcher }` or `{}`.
 */
function dispatcherOption(sandbox: Sandbox): { dispatcher?: Dispatcher } {
  const dispatcher = sandbox.dataDispatcher
  return dispatcher === undefined ? {} : { dispatcher }
}

/** Encode one Connect envelope: `[flags:1][len:4 BE][payload]`. */
function encodeConnectEnvelope(data: Buffer, flags = 0): Buffer {
  const header = Buffer.alloc(5)
  header.writeUInt8(flags, 0)
  header.writeUInt32BE(data.length, 1)
  return Buffer.concat([header, data])
}

/**
 * Yield each complete Connect frame from a byte stream. Each received byte is
 * copied at most once, avoiding quadratic concatenation when one frame spans
 * many chunks.
 * @param body - Web ReadableStream of Connect-framed bytes.
 * @returns async frames of `{ flags, payload }`.
 */
async function* readConnectFrames(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<{ flags: number; payload: Buffer }> {
  const reader = body.getReader()
  const chunks: Buffer[] = []
  let buffered = 0

  const peekHeader = (): { flags: number; size: number } => {
    const first = chunks[0] as Buffer
    if (first.length >= 5) return { flags: first.readUInt8(0), size: first.readUInt32BE(1) }
    const head = Buffer.allocUnsafe(5)
    let filled = 0
    for (const chunk of chunks) {
      const copyLen = Math.min(chunk.length, 5 - filled)
      chunk.copy(head, filled, 0, copyLen)
      filled += copyLen
      if (filled === 5) break
    }
    return { flags: head.readUInt8(0), size: head.readUInt32BE(1) }
  }

  const take = (n: number): Buffer => {
    const first = chunks[0] as Buffer
    if (first.length >= n) {
      buffered -= n
      if (first.length === n) {
        chunks.shift()
        return first
      }
      chunks[0] = first.subarray(n)
      return first.subarray(0, n)
    }
    const out = Buffer.allocUnsafe(n)
    let filled = 0
    while (filled < n) {
      const chunk = chunks[0] as Buffer
      const need = n - filled
      if (chunk.length <= need) {
        chunk.copy(out, filled)
        filled += chunk.length
        chunks.shift()
      } else {
        chunk.copy(out, filled, 0, need)
        chunks[0] = chunk.subarray(need)
        filled = n
      }
    }
    buffered -= n
    return out
  }

  try {
    for (;;) {
      while (buffered >= 5) {
        const { flags, size } = peekHeader()
        if (size > MAX_CONNECT_ENVELOPE_SIZE) {
          throw new Error(`subprocess-cubesandbox: Connect stream message too large: ${size} bytes`)
        }
        if (buffered < 5 + size) break
        const frame = take(5 + size)
        yield { flags, payload: frame.subarray(5, 5 + size) }
      }
      const { done, value } = await reader.read()
      if (done) break
      if (value && value.length > 0) {
        const chunk = Buffer.from(value)
        chunks.push(chunk)
        buffered += chunk.length
      }
    }
  } finally {
    reader.releaseLock()
  }
  if (buffered > 0) throw new Error('subprocess-cubesandbox: Connect stream ended with a partial message')
}

/** Throw if an end-stream trailer carries a Connect error. */
function raiseConnectEndStream(payload: Buffer): void {
  if (payload.length === 0) return
  let data: { error?: { message?: string; code?: string } }
  try {
    data = JSON.parse(payload.toString('utf-8')) as typeof data
  } catch {
    return
  }
  const error = data.error
  if (!error) return
  const message = String(error.message ?? 'Connect stream error').trim()
  throw new Error(error.code ? `${error.code}: ${message}` : message)
}

/** Parse an exit code out of envd's free-form `status` string. */
export function exitCodeFromStatus(status: unknown): number | null {
  if (typeof status !== 'string') return null
  const exitMatch = status.match(/(?:exit status|exited with code)\s+(-?\d+)/)
  if (exitMatch) return Number.parseInt(exitMatch[1] as string, 10)
  const signalMatch = status.match(/(?:signal|terminated by signal)\s+(\d+)/)
  if (signalMatch) return 128 + Number.parseInt(signalMatch[1] as string, 10)
  if (status === 'exited') return 0
  return null
}

/** Best-effort exit-code extraction from an envd end event. */
export function extractExitCode(end: NonNullable<ProcessEvent['end']>): number | null {
  if (end.exitCode !== undefined && end.exitCode !== null) return Number(end.exitCode)
  if (end.exit_code !== undefined && end.exit_code !== null) return Number(end.exit_code)
  const parsed = exitCodeFromStatus(end.status)
  if (parsed !== null) return parsed
  if (end.exited === true) return 0
  return null
}

function streamingHeaders(sandbox: Sandbox, user: string, timeoutMs?: number): Record<string, string> {
  const headers: Record<string, string> = {
    'Content-Type': CONNECT_CONTENT_TYPE,
    'Connect-Protocol-Version': CONNECT_PROTOCOL_VERSION,
    'Connect-Content-Encoding': 'identity',
    ...sandbox.trafficTokenHeaders(),
    Authorization: basicAuthUser(user),
  }
  if (timeoutMs !== undefined && timeoutMs > 0) headers['Connect-Timeout-Ms'] = String(Math.trunc(timeoutMs))
  const accessToken = sandbox.envdAccessToken
  if (accessToken) headers['X-Access-Token'] = accessToken
  return headers
}

function unaryHeaders(sandbox: Sandbox, user: string): Record<string, string> {
  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
    'Connect-Protocol-Version': CONNECT_PROTOCOL_VERSION,
    ...sandbox.trafficTokenHeaders(),
    Authorization: basicAuthUser(user),
  }
  const accessToken = sandbox.envdAccessToken
  if (accessToken) headers['X-Access-Token'] = accessToken
  return headers
}

/** Options for {@link startCommandProcess}. */
export interface StartCommandOptions {
  argv: readonly string[]
  cwd: string
  envs: Record<string, string>
  /** Open the process stdin channel so {@link sendProcessInput} can write. */
  stdin: boolean
  user?: string
  /** Idle abort signal for the streaming request. */
  signal?: AbortSignal
}

/**
 * Start one command on envd via `Start`. The request is sent and the response
 * stream returned WITHOUT reading any frame: the caller must consume `events`
 * to pump the stream, and `pid` resolves when that consumer reaches the first
 * `start` frame. This non-blocking shape is deliberate — awaiting the first
 * frame here lets CubeProxy buffer it until the read deadline (HTTP 504) for
 * commands whose first output is not instantaneous.
 * @param sandbox - Live CubeSandbox SDK handle.
 * @param options - Fully specified command, environment, and stdin disposition.
 * @returns the pending remote pid and the live process event generator.
 */
export async function startCommandProcess(
  sandbox: Sandbox,
  options: StartCommandOptions,
): Promise<StartedProcess> {
  const user = options.user ?? DEFAULT_ENVD_USER
  const process: Record<string, unknown> = {
    cmd: options.argv[0],
    args: options.argv.slice(1),
    envs: options.envs,
  }
  if (options.cwd) process.cwd = options.cwd
  const payload = { process, stdin: options.stdin }
  const body = encodeConnectEnvelope(Buffer.from(JSON.stringify(payload), 'utf-8'))

  const resp = await fetch(sandbox.dataUrl(ENVD_PORT, '/process.Process/Start'), {
    method: 'POST',
    headers: streamingHeaders(sandbox, user),
    body,
    ...dispatcherOption(sandbox),
    ...(options.signal !== undefined ? { signal: options.signal } : {}),
  })
  if (resp.status >= 400) {
    const detail = (await resp.text().catch(() => '')).trim()
    throw new Error(`subprocess-cubesandbox: Start failed: HTTP ${resp.status}${detail ? `: ${detail}` : ''}`)
  }
  if (!resp.body) throw new Error('subprocess-cubesandbox: Start stream closed before any frame')

  const pidState = withResolvers<number>()
  // The consumer must observe pid rejection even if it never awaits it.
  void pidState.promise.catch(() => undefined)
  const raw = iterProcessEvents(resp.body as ReadableStream<Uint8Array>)
  const events = withStartPid(raw, pidState)
  return { pid: pidState.promise, events }
}

/** Minimal `Promise.withResolvers` shim for older lib targets. */
function withResolvers<T>(): { promise: Promise<T>; resolve: (value: T) => void; reject: (reason: unknown) => void } {
  let resolve!: (value: T) => void
  let reject!: (reason: unknown) => void
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej })
  return { promise, resolve, reject }
}

/**
 * Wrap the raw event stream so the first `start` frame resolves the pid (and is
 * not yielded, having no output), every other frame passes through, and any
 * stream error or a start-less end rejects the pending pid.
 */
async function* withStartPid(
  raw: AsyncGenerator<ProcessEvent>,
  pidState: { resolve: (value: number) => void; reject: (reason: unknown) => void },
): AsyncGenerator<ProcessEvent> {
  let pidSeen = false
  try {
    for await (const event of raw) {
      if (!pidSeen && event.start && event.start.pid !== undefined && event.start.pid !== null) {
        const pid = Number(event.start.pid)
        if (!Number.isSafeInteger(pid) || pid <= 0) {
          const error = new Error(`subprocess-cubesandbox: envd returned invalid command pid ${String(event.start.pid)}`)
          pidState.reject(error)
          throw error
        }
        pidSeen = true
        pidState.resolve(pid)
        continue
      }
      yield event
    }
    if (!pidSeen) {
      pidState.reject(new Error('subprocess-cubesandbox: Start stream ended before a start event'))
    }
  } catch (error: unknown) {
    if (!pidSeen) pidState.reject(error)
    throw error
  }
}

/**
 * Reattach nothing — parse the `event` field of each ProcessEvent frame,
 * stopping (and raising) at the end-of-stream trailer.
 */
async function* iterProcessEvents(body: ReadableStream<Uint8Array>): AsyncGenerator<ProcessEvent> {
  for await (const { flags, payload } of readConnectFrames(body)) {
    if (flags & CONNECT_COMPRESSED_FLAG) {
      throw new Error('subprocess-cubesandbox: unsupported compressed Connect stream message')
    }
    if (flags & CONNECT_END_STREAM_FLAG) {
      raiseConnectEndStream(payload)
      return
    }
    const message = JSON.parse(payload.toString('utf-8')) as { event?: ProcessEvent }
    const event = message.event
    if (event !== undefined && event !== null) yield event
  }
}

/**
 * Write stdin bytes to a running command process (`SendInput`, `input.stdin`).
 * @param sandbox - Live SDK handle.
 * @param pid - Target process id.
 * @param data - Raw stdin bytes.
 * @param user - envd process auth user.
 */
export async function sendProcessInput(
  sandbox: Sandbox,
  pid: number,
  data: Uint8Array,
  user = DEFAULT_ENVD_USER,
): Promise<void> {
  await unary(sandbox, 'SendInput', {
    process: { pid },
    input: { stdin: Buffer.from(data).toString('base64') },
  }, user)
}

/**
 * Deliver a signal to a running process (`SendSignal`). A missing process is
 * tolerated (already exited).
 * @param sandbox - Live SDK handle.
 * @param pid - Target process id.
 * @param signal - envd signal enum name.
 * @param user - envd process auth user.
 */
export async function sendProcessSignal(
  sandbox: Sandbox,
  pid: number,
  signal: string,
  user = DEFAULT_ENVD_USER,
): Promise<void> {
  await unary(sandbox, 'SendSignal', { process: { pid }, signal }, user, true)
}

async function unary(
  sandbox: Sandbox,
  method: string,
  payload: Record<string, unknown>,
  user: string,
  allowNotFound = false,
): Promise<void> {
  const timeoutMs = sandbox.config.requestTimeoutMs
  const resp = await fetch(sandbox.dataUrl(ENVD_PORT, `/process.Process/${method}`), {
    method: 'POST',
    headers: unaryHeaders(sandbox, user),
    body: JSON.stringify(payload),
    ...dispatcherOption(sandbox),
    ...(Number.isFinite(timeoutMs) && timeoutMs > 0 ? { signal: AbortSignal.timeout(timeoutMs) } : {}),
  })
  if (resp.status >= 400) {
    const detail = (await resp.text().catch(() => '')).trim()
    if (allowNotFound && (resp.status === 404 || isNotFoundBody(detail))) return
    throw new Error(`subprocess-cubesandbox: ${method} failed: HTTP ${resp.status}${detail ? `: ${detail}` : ''}`)
  }
  await resp.text().catch(() => undefined)
}

function isNotFoundBody(body: string): boolean {
  if (!body) return false
  try {
    const parsed = JSON.parse(body) as { code?: string }
    return typeof parsed.code === 'string' && parsed.code.toLowerCase() === 'not_found'
  } catch {
    return false
  }
}
