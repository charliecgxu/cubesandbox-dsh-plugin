/**
 * One envd-backed command projected onto the subprocess seam. envd exposes a
 * live pid, separated stdout/stderr frames, stdin via `SendInput`, and
 * `SendSignal`, so the managed process needs none of the E2B adapter's remote
 * state files or process-group shell wrappers: termination signals the pid
 * (SIGTERM → grace → SIGKILL) and the `end` event proves exit.
 *
 * Termination is pid-scoped, not process-group-scoped: envd's `SendSignal`
 * targets a single pid, so a descendant that escapes its parent's signal
 * handling is not independently reaped here. This is a documented provider
 * difference from `subprocess-local`/`subprocess-e2b` (which own the tree via
 * OS process groups).
 * @module @deepseek-ai/dsh-subprocess-cubesandbox/process
 */

import { Buffer } from 'node:buffer'
import { randomUUID } from 'node:crypto'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { PassThrough, Writable } from 'node:stream'
import type { CubeSandboxRuntime } from '@deepseek-ai/dsh-cubesandbox'
import type { Sandbox } from '@deepseek-ai/dsh-cubesandbox'
import type {
  SubprocessCollect,
  SubprocessHandle,
  SubprocessOutcome,
  SubprocessOutputMode,
  SubprocessSpawnSpec,
} from '@deepseek-ai/dsh-subprocess'
import { CubeSandboxOutputReader } from './output.ts'
import {
  SIGNAL_SIGKILL,
  SIGNAL_SIGTERM,
  extractExitCode,
  sendProcessInput,
  sendProcessSignal,
  startCommandProcess,
} from './envd.ts'
import type { ProcessEvent, StartedProcess } from './envd.ts'

function isCollect(mode: SubprocessOutputMode): mode is SubprocessCollect {
  return mode !== 'pipe' && mode !== 'inherit'
}

function hasSpill(mode: SubprocessOutputMode): mode is SubprocessCollect & { spill: { maxBytes: number } } {
  return isCollect(mode) && mode.spill !== undefined
}

function delay(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

/** Writable that forwards to envd stdin once the process pid is known. */
class DeferredStdin extends Writable {
  constructor(private readonly ready: Promise<{ sandbox: Sandbox; pid: number }>) {
    super({ decodeStrings: true })
  }

  override _write(chunk: Buffer, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void {
    void this.ready.then(({ sandbox, pid }) => sendProcessInput(sandbox, pid, chunk)).then(
      () => { callback() },
      (error: unknown) => { callback(error instanceof Error ? error : new Error(String(error))) },
    )
  }
}

/**
 * A managed CubeSandbox command handle. Streams begin flowing as soon as envd
 * publishes the pid; collected readers stay queryable after exit.
 */
export class CubeSandboxSubprocessHandle implements SubprocessHandle {
  readonly stdin: Writable | undefined
  readonly stdout: PassThrough | undefined
  readonly stderr: PassThrough | undefined
  readonly collected: SubprocessHandle['collected']
  readonly done: Promise<SubprocessOutcome>

  private readonly stdoutReader: CubeSandboxOutputReader | undefined
  private readonly stderrReader: CubeSandboxOutputReader | undefined
  private readonly readyState = Promise.withResolvers<{ sandbox: Sandbox; pid: number }>()
  private remotePid = -1
  private remoteSandbox: Sandbox | undefined
  private terminationSignal: NodeJS.Signals | null = null
  private terminateRequested = false
  private exited = false
  private started: StartedProcess | undefined

  /**
   * @param runtime - Shared CubeSandbox sandbox owner.
   * @param spec - Fully resolved subprocess request.
   */
  constructor(
    private readonly runtime: CubeSandboxRuntime,
    private readonly spec: SubprocessSpawnSpec,
  ) {
    const outMode = spec.stdio.stdout
    const errMode = spec.stdio.stderr
    this.stdout = outMode === 'pipe' ? new PassThrough() : undefined
    this.stderr = errMode === 'pipe' ? new PassThrough() : undefined
    this.stdoutReader = isCollect(outMode) ? this.makeReader(outMode) : undefined
    this.stderrReader = isCollect(errMode) ? this.makeReader(errMode) : undefined
    this.collected = {
      ...(this.stdoutReader !== undefined ? { stdout: this.stdoutReader } : {}),
      ...(this.stderrReader !== undefined ? { stderr: this.stderrReader } : {}),
    }
    this.stdin = spec.stdio.stdin === 'pipe' ? new DeferredStdin(this.readyState.promise) : undefined
    void this.readyState.promise.catch(() => {})
    spec.signal?.addEventListener('abort', this.onAbort, { once: true })
    this.done = this.run()
    void this.done.catch(() => {})
    if (spec.signal?.aborted === true) this.terminate()
  }

  /** Remote process id; `-1` before publication or after a spawn failure. */
  get pid(): number {
    return this.remotePid
  }

  /** @inheritdoc */
  terminate(): void {
    if (this.terminateRequested || this.exited) return
    this.terminateRequested = true
    this.terminationSignal = 'SIGTERM'
    void this.escalate()
  }

  /** @inheritdoc */
  async waitForExit(signal?: AbortSignal): Promise<boolean> {
    if (this.exited) return true
    if (signal?.aborted === true) return false
    return new Promise<boolean>((resolve) => {
      const onAbort = (): void => { cleanup(); resolve(false) }
      const cleanup = (): void => { signal?.removeEventListener('abort', onAbort) }
      signal?.addEventListener('abort', onAbort, { once: true })
      void this.done.then(
        () => { cleanup(); resolve(true) },
        () => { cleanup(); resolve(true) },
      )
    })
  }

  private readonly onAbort = (): void => { this.terminate() }

  private makeReader(mode: SubprocessCollect): CubeSandboxOutputReader {
    const spillPath = hasSpill(mode)
      ? join(tmpdir(), `dsh-cubesandbox-${randomUUID()}.spill`)
      : undefined
    return new CubeSandboxOutputReader(mode.maxBytes, mode.spill?.maxBytes, spillPath)
  }

  private async run(): Promise<SubprocessOutcome> {
    let sandbox: Sandbox
    try {
      sandbox = await this.runtime.getSandbox()
    } catch (error: unknown) {
      this.readyState.reject(error instanceof Error ? error : new Error(String(error)))
      this.finalizeStreams()
      throw error
    }
    this.remoteSandbox = sandbox
    try {
      // The spec's abort signal is handled via terminate() (graceful
      // SIGTERM→grace→SIGKILL through envd), not by aborting the HTTP stream,
      // so it is deliberately not forwarded to the Start request.
      const started = await startCommandProcess(sandbox, {
        argv: this.spec.argv,
        cwd: this.spec.cwd,
        envs: this.mergedEnv(),
        stdin: this.spec.stdio.stdin !== 'ignore',
      })
      this.started = started
      // pid resolves once the consume loop below reaches the start frame; wire
      // readyState and batch stdin to it WITHOUT awaiting here, so the stream is
      // pumped immediately (an early await would let the gateway buffer the
      // first frame to the read deadline — the HTTP 504 this design avoids).
      void started.pid.then(
        (pid) => {
          this.remotePid = pid
          this.readyState.resolve({ sandbox, pid })
          void this.writeBatchStdin(sandbox, pid)
        },
        () => undefined,
      )
      const outcome = await this.consume(started)
      return outcome
    } catch (error: unknown) {
      this.readyState.reject(error instanceof Error ? error : new Error(String(error)))
      // A termination request that raced startup is a normal SIGTERM outcome.
      if (this.terminateRequested) return { exitCode: null, signal: this.terminationSignal ?? 'SIGTERM' }
      throw error
    } finally {
      this.exited = true
      this.spec.signal?.removeEventListener('abort', this.onAbort)
      this.finalizeStreams()
    }
  }

  private async consume(started: StartedProcess): Promise<SubprocessOutcome> {
    let end: NonNullable<ProcessEvent['end']> | undefined
    for await (const event of started.events) {
      const data = event.data
      if (data?.stdout) this.emit('stdout', Buffer.from(data.stdout, 'base64'))
      if (data?.stderr) this.emit('stderr', Buffer.from(data.stderr, 'base64'))
      if (event.end !== undefined && event.end !== null) end = event.end
    }
    if (end === undefined) {
      if (this.terminateRequested) return { exitCode: null, signal: this.terminationSignal ?? 'SIGTERM' }
      throw new Error('subprocess-cubesandbox: process stream ended without an end event')
    }
    if (end.error && extractExitCode(end) === null) {
      // envd reports signal-kills as `error: "signal: killed"` with no code.
      if (this.terminationSignal !== null) return { exitCode: null, signal: this.terminationSignal }
      throw new Error(`subprocess-cubesandbox: process failed: ${end.error}`)
    }
    const exitCode = extractExitCode(end)
    if (this.terminationSignal !== null && exitCode === null) {
      return { exitCode: null, signal: this.terminationSignal }
    }
    return { exitCode: exitCode ?? 0, signal: null }
  }

  private emit(stream: 'stdout' | 'stderr', bytes: Buffer): void {
    const reader = stream === 'stdout' ? this.stdoutReader : this.stderrReader
    reader?.push(bytes)
    const mode = stream === 'stdout' ? this.spec.stdio.stdout : this.spec.stdio.stderr
    const pipe = stream === 'stdout' ? this.stdout : this.stderr
    if (pipe !== undefined && !pipe.destroyed) pipe.write(bytes)
    else if (mode === 'inherit') (stream === 'stdout' ? process.stdout : process.stderr).write(bytes)
  }

  private mergedEnv(): Record<string, string> {
    // envd starts `/bin/bash -l -c`, whose login profile provides PATH/HOME.
    // Explicit spec entries layer on top; an `undefined` tombstone is dropped.
    const env: Record<string, string> = {}
    for (const [key, value] of Object.entries(this.spec.env ?? {})) {
      if (value !== undefined) env[key] = value
    }
    return env
  }

  private async writeBatchStdin(sandbox: Sandbox, pid: number): Promise<void> {
    const stdin = this.spec.stdio.stdin
    if (typeof stdin !== 'object') return
    try {
      await sendProcessInput(sandbox, pid, Buffer.from(stdin.data, 'utf8'))
    } catch {
      // Batch stdin is best-effort; exit and output remain authoritative.
    }
  }

  private async escalate(): Promise<void> {
    // pid may still be pending (it resolves on the start frame). Wait briefly
    // for it so a fast terminate() does not silently skip signalling; if the
    // process never started, readyState rejects and there is nothing to signal.
    if (this.remotePid <= 0 && !this.exited) {
      const ready = await Promise.race([
        this.readyState.promise.then(v => v, () => undefined),
        delay(Math.min(2000, Math.max(1, this.spec.graceMs))).then(() => undefined),
      ])
      if (ready !== undefined) this.remotePid = ready.pid
    }
    const sandbox = this.remoteSandbox
    const pid = this.remotePid
    if (sandbox === undefined || pid <= 0) return
    this.stdout?.destroy()
    this.stderr?.destroy()
    try {
      await sendProcessSignal(sandbox, pid, SIGNAL_SIGTERM)
    } catch {
      // Delivery failure cannot prove exit; the SIGKILL below still owns it.
    }
    const deadline = Date.now() + this.spec.graceMs
    while (!this.exited && Date.now() < deadline) {
      await delay(Math.min(50, Math.max(1, deadline - Date.now())))
    }
    if (this.exited) return
    this.terminationSignal = 'SIGKILL'
    try {
      await sendProcessSignal(sandbox, pid, SIGNAL_SIGKILL)
    } catch {
      // The end event, not the signal self-report, proves cleanup.
    }
  }

  private finalizeStreams(): void {
    this.stdoutReader?.finish()
    this.stderrReader?.finish()
    if (this.stdout !== undefined && !this.stdout.destroyed) this.stdout.end()
    if (this.stderr !== undefined && !this.stderr.destroyed) this.stderr.end()
    void this.started?.events.return(undefined).catch(() => undefined)
  }
}
