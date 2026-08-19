/**
 * CubeSandbox PTY allocation for the subprocess terminal primitive. envd's PTY
 * runs a fixed interactive login `bash`, so the requested argv is launched by
 * writing an `exec` line after a private output marker delimits the bootstrap
 * banner from the child's own output.
 *
 * The PtyHandle async-iterates its output stream exactly once: a single
 * background reader is the sole consumer, publishing bootstrap readiness and
 * the exit outcome through resolvers so nothing else re-consumes the stream.
 *
 * Foreground-group inspection and signalling run ordinary `ps`/`kill` control
 * commands through the shared sandbox `commands.run`. As with the ordinary
 * process handle, cleanup is best-effort tree-wide: envd exposes pid-scoped
 * control, so surviving descendants are documented provider limits.
 * @module @deepseek-ai/dsh-subprocess-cubesandbox/terminal
 */

import { Buffer } from 'node:buffer'
import { randomUUID } from 'node:crypto'
import { PassThrough } from 'node:stream'
import {
  cubeControlEnvs,
  quoteCubeShellArg,
} from '@deepseek-ai/dsh-cubesandbox'
import type { PtyHandle, Sandbox } from '@deepseek-ai/dsh-cubesandbox'
import type {
  SubprocessOutcome,
  SubprocessTerminalForeground,
  SubprocessTerminalHandle,
  SubprocessTerminalSignal,
  SubprocessTerminalSpawnSpec,
} from '@deepseek-ai/dsh-subprocess'

const SIGNAL_NUMBER: Record<SubprocessTerminalSignal, number> = {
  SIGHUP: 1,
  SIGINT: 2,
  SIGKILL: 9,
  SIGTERM: 15,
  SIGTSTP: 20,
}

function delay(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

function parsePositiveId(value: string, message: string): number {
  const raw = value.trim()
  const id = Number(raw)
  if (!/^[1-9][0-9]*$/.test(raw) || !Number.isSafeInteger(id)) throw new Error(message)
  return id
}

/**
 * Sole consumer of one PtyHandle stream. Delimits the bootstrap banner at a
 * private marker, forwards subsequent output to `output`, and resolves
 * `ready`/`exit` for the handle to await.
 */
class PtyReader {
  readonly ready: Promise<void>
  readonly exit: Promise<number>

  private readonly readyState = Promise.withResolvers<void>()
  private readonly exitState = Promise.withResolvers<number>()
  private pending = Buffer.alloc(0)
  private published = false

  constructor(
    private readonly marker: Buffer,
    private readonly handle: PtyHandle,
    private readonly output: PassThrough,
  ) {
    this.ready = this.readyState.promise
    this.exit = this.exitState.promise
    void this.exit.catch(() => {})
    void this.run()
  }

  private async run(): Promise<void> {
    try {
      for await (const chunk of this.handle) this.push(chunk)
      const exitCode = this.handle.exitCode
      const error = this.handle.error
      this.readyState.reject(new Error('subprocess-cubesandbox: terminal exited before publishing its output boundary'))
      if (error) this.exitState.reject(new Error(`subprocess-cubesandbox: terminal error: ${error}`))
      else this.exitState.resolve(exitCode ?? 0)
    } catch (error: unknown) {
      const wrapped = error instanceof Error ? error : new Error(String(error))
      this.readyState.reject(wrapped)
      this.exitState.reject(wrapped)
    } finally {
      if (!this.output.destroyed) this.output.end()
    }
  }

  private push(data: Uint8Array): void {
    if (this.published) {
      this.write(data)
      return
    }
    const combined = Buffer.concat([this.pending, Buffer.from(data)])
    const markerOffset = combined.indexOf(this.marker)
    if (markerOffset < 0) {
      const retained = Math.min(combined.length, this.marker.length - 1)
      this.pending = Buffer.from(combined.subarray(combined.length - retained))
      return
    }
    this.published = true
    this.pending = Buffer.alloc(0)
    this.readyState.resolve()
    this.write(combined.subarray(markerOffset + this.marker.length))
  }

  private write(data: Uint8Array): void {
    if (data.length > 0 && !this.output.destroyed) this.output.write(data)
  }
}

/** One CubeSandbox PTY session projected onto the subprocess terminal seam. */
export class CubeSandboxTerminalHandle implements SubprocessTerminalHandle {
  readonly pid: number
  readonly done: Promise<SubprocessOutcome>

  private exited = false
  private cleanup: Promise<void> | undefined
  private terminationSignal: NodeJS.Signals | null = null

  constructor(
    private readonly sandbox: Sandbox,
    private readonly handle: PtyHandle,
    readonly output: PassThrough,
    exit: Promise<number>,
    private readonly graceMs: number,
  ) {
    this.pid = handle.pid
    this.done = this.settle(exit)
  }

  /** @inheritdoc */
  async write(data: string): Promise<void> {
    if (this.exited) throw new Error('subprocess-cubesandbox: terminal process has exited')
    await this.handle.sendStdin(Buffer.from(data, 'utf8'))
  }

  /** @inheritdoc */
  async inspectForeground(): Promise<SubprocessTerminalForeground | undefined> {
    try {
      const result = await this.sandbox.commands.run(
        `ps -o tpgid= -p ${this.pid}`,
        { envs: cubeControlEnvs() },
      )
      if (result.exitCode !== 0) return undefined
      return {
        processGroupId: parsePositiveId(
          result.stdout,
          `subprocess-cubesandbox: cannot resolve foreground process group for terminal ${this.pid}`,
        ),
        // envd exposes the process table but not the /proc access needed to
        // prove a specific syscall is blocked on fd 0.
        inputWaiting: false,
      }
    } catch {
      if (this.exited) return undefined
      throw new Error(`subprocess-cubesandbox: cannot inspect foreground for terminal ${this.pid}`)
    }
  }

  /** @inheritdoc */
  async signalForeground(signal: SubprocessTerminalSignal): Promise<number> {
    const foreground = await this.inspectForeground()
    if (foreground === undefined) {
      throw new Error(`subprocess-cubesandbox: cannot resolve foreground process group for terminal ${this.pid}`)
    }
    if (signal === 'SIGKILL' && foreground.processGroupId === this.pid) {
      throw new Error('subprocess-cubesandbox: refusing to SIGKILL the terminal shell; terminate the terminal session instead')
    }
    const result = await this.sandbox.commands.run(
      `kill -${SIGNAL_NUMBER[signal]} -- -${foreground.processGroupId}`,
      { envs: cubeControlEnvs() },
    )
    if (result.exitCode !== 0) {
      throw new Error(result.stderr || `subprocess-cubesandbox: kill failed with exit ${result.exitCode}`)
    }
    return foreground.processGroupId
  }

  /** @inheritdoc */
  terminate(): Promise<void> {
    if (this.cleanup !== undefined) return this.cleanup
    const cleanup = this.closeOnce()
    this.cleanup = cleanup
    void cleanup.catch(() => { this.cleanup = undefined })
    return cleanup
  }

  private async settle(exit: Promise<number>): Promise<SubprocessOutcome> {
    try {
      const exitCode = await exit
      if (this.terminationSignal !== null) return { exitCode: null, signal: this.terminationSignal }
      return { exitCode, signal: null }
    } catch (error: unknown) {
      if (this.terminationSignal !== null) return { exitCode: null, signal: this.terminationSignal }
      throw error instanceof Error ? error : new Error(String(error))
    } finally {
      this.exited = true
    }
  }

  private async closeOnce(): Promise<void> {
    if (this.exited) return
    this.terminationSignal = 'SIGTERM'
    // envd's PtyHandle.kill sends SIGKILL to the shell; deliver a graceful
    // SIGTERM to the session first, then let kill() force the rest.
    try {
      await this.sandbox.commands.run(
        `kill -${SIGNAL_NUMBER.SIGTERM} -- -${this.pid}`,
        { envs: cubeControlEnvs() },
      )
    } catch {
      // A failed TERM cannot prove exit; the forced kill below still owns it.
    }
    const deadline = Date.now() + this.graceMs
    while (!this.exited && Date.now() < deadline) {
      await delay(Math.min(50, Math.max(1, deadline - Date.now())))
    }
    if (!this.exited) {
      this.terminationSignal = 'SIGKILL'
      try {
        await this.handle.kill()
      } catch {
        // The done outcome, not the kill self-report, proves quiescence.
      }
      await Promise.race([this.done.catch(() => undefined), delay(this.graceMs)])
    }
  }
}

/**
 * Allocate a CubeSandbox PTY, launch the requested argv inside it, and return
 * only after the private runner has published readiness.
 * @param sandbox - Live CubeSandbox SDK handle.
 * @param spec - Fully specified terminal-process request.
 * @returns the live terminal handle.
 */
export async function spawnCubeSandboxTerminal(
  sandbox: Sandbox,
  spec: SubprocessTerminalSpawnSpec,
): Promise<CubeSandboxTerminalHandle> {
  spec.signal?.throwIfAborted()
  const program = spec.argv[0]
  if (program === undefined || program.length === 0) {
    throw new Error('subprocess-cubesandbox: terminal argv must contain a program')
  }
  const marker = Buffer.from(`dsh-cubesandbox-bootstrap:${randomUUID()}`)
  const output = new PassThrough()

  const envs: Record<string, string> = {}
  for (const [key, value] of Object.entries(spec.env ?? {})) {
    if (value !== undefined) envs[key] = value
  }

  const handle = await sandbox.pty.create(
    { rows: spec.rows, cols: spec.cols },
    { cwd: spec.cwd, envs, timeoutMs: 0 },
  )
  try {
    spec.signal?.throwIfAborted()
    if (!Number.isSafeInteger(handle.pid) || handle.pid <= 0) {
      throw new Error(`subprocess-cubesandbox: envd returned invalid terminal pid ${handle.pid}`)
    }
    const reader = new PtyReader(marker, handle, output)
    // Print the marker, then exec the requested program in place of the shell.
    const argv = spec.argv.map(quoteCubeShellArg).join(' ')
    const command = `printf %s ${quoteCubeShellArg(marker.toString('utf8'))}; exec ${argv}\r`
    await handle.sendStdin(command)
    await reader.ready
    return new CubeSandboxTerminalHandle(sandbox, handle, output, reader.exit, spec.graceMs)
  } catch (error: unknown) {
    output.destroy()
    try {
      await handle.kill()
    } catch {
      // Best-effort rollback; sandbox expiry is the final guarantee.
    }
    throw error
  }
}
