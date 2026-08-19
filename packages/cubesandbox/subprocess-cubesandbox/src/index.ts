/**
 * CubeSandbox Service Provider for the subprocess capability seam. Executables are resolved,
 * commands are streamed, and terminals are allocated inside the shared sandbox
 * owned by `ctx.cubesandbox`, so process and filesystem operations inhabit one
 * remote Linux world.
 *
 * Unlike `@deepseek-ai/dsh-subprocess-e2b`, which reconstructs background
 * processes from remote state files, this provider speaks envd's
 * `process.Process` RPC directly (live pid, separated stdio, `SendInput`,
 * `SendSignal`). Termination is pid-scoped rather than process-group-scoped:
 * envd signals a single pid, so a descendant that escapes its parent's signal
 * handling is a documented provider limit.
 * @module @deepseek-ai/dsh-subprocess-cubesandbox
 */

import { posix } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import { SubprocessRuntime } from '@deepseek-ai/dsh-subprocess'
import { MAX_TIMER_DELAY_MS } from '@deepseek-ai/dsh-timeout'
import type {
  SubprocessHandle,
  SubprocessSpawnSpec,
  SubprocessTerminalHandle,
  SubprocessTerminalSpawnSpec,
} from '@deepseek-ai/dsh-subprocess'
import { cubeControlEnvs, quoteCubeShellArg } from '@deepseek-ai/dsh-cubesandbox'
import { CubeSandboxSubprocessHandle } from './process.ts'
import { spawnCubeSandboxTerminal } from './terminal.ts'

/**
 * Enforce the seam's documented grace bound (positive, finite, one Node timer).
 * @param graceMs - The spec's cleanup grace in milliseconds.
 */
function requireRepresentableGrace(graceMs: number): void {
  if (!Number.isFinite(graceMs) || graceMs <= 0 || graceMs > MAX_TIMER_DELAY_MS) {
    throw new Error(`subprocess graceMs must be a positive finite number no greater than ${MAX_TIMER_DELAY_MS}`)
  }
}

/** CubeSandbox command manager registered as `ctx.subprocess`. */
export class CubeSandboxSubprocessRuntime extends SubprocessRuntime {
  static inject = ['cubesandbox']

  private readonly live = new Set<CubeSandboxSubprocessHandle>()
  private readonly terminals = new Set<SubprocessTerminalHandle>()
  private disposing = false

  /** Create the CubeSandbox subprocess service and bind its disposal policy. */
  constructor(ctx: Context) {
    super(ctx)
    ctx.effect(() => async () => {
      this.disposing = true
      const pending: Promise<unknown>[] = []
      for (const handle of this.live) {
        handle.terminate()
        pending.push(handle.waitForExit().then(async () => {
          await handle.done.catch(() => undefined)
          this.live.delete(handle)
        }))
      }
      for (const terminal of this.terminals) {
        pending.push(terminal.terminate().then(() => { this.terminals.delete(terminal) }))
      }
      const outcomes = await Promise.allSettled(pending)
      const failures = outcomes.flatMap<unknown>(outcome =>
        outcome.status === 'rejected' ? [outcome.reason as unknown] : [])
      if (failures.length === 1) throw asError(failures[0])
      if (failures.length > 1) throw new AggregateError(failures, 'subprocess-cubesandbox: teardown failed')
    }, 'cubesandbox subprocess teardown')
  }

  /** @inheritdoc */
  async resolveExecutable(
    command: string,
    env?: Readonly<Record<string, string>>,
    signal?: AbortSignal,
  ): Promise<string> {
    if (command.length === 0) throw new Error('subprocess-cubesandbox: executable name must be non-empty')
    signal?.throwIfAborted()
    const sandbox = await this.ctx.cubesandbox.getSandbox()
    if (posix.isAbsolute(command)) {
      const probe = await sandbox.commands.run(
        `test -f ${quoteCubeShellArg(command)} -a -x ${quoteCubeShellArg(command)}`,
        { envs: cubeControlEnvs() },
      )
      signal?.throwIfAborted()
      if (probe.exitCode !== 0) {
        throw new Error(`subprocess-cubesandbox: ${JSON.stringify(command)} is not an executable file`)
      }
      return command
    }
    if (command.includes('/')) {
      throw new Error(
        `subprocess-cubesandbox: command ${JSON.stringify(command)} is a relative path; use an absolute path or a bare PATH name`,
      )
    }
    const path = env?.PATH
    const prefix = path === undefined ? '' : `PATH=${quoteCubeShellArg(path)} `
    const result = await sandbox.commands.run(
      `${prefix}command -v -- ${quoteCubeShellArg(command)}`,
      { envs: cubeControlEnvs(), cwd: this.ctx.cubesandbox.cwd },
    )
    signal?.throwIfAborted()
    if (result.exitCode !== 0) {
      throw new Error(`subprocess-cubesandbox: executable ${JSON.stringify(command)} was not found on PATH`)
    }
    const executable = result.stdout.trim()
    if (executable.includes('\n') || (!posix.isAbsolute(executable) && !executable.includes('/'))) {
      throw new Error(`subprocess-cubesandbox: executable ${JSON.stringify(command)} did not resolve to one absolute path`)
    }
    return posix.resolve(this.ctx.cubesandbox.cwd, executable)
  }

  /** @inheritdoc */
  spawn(spec: SubprocessSpawnSpec): SubprocessHandle {
    if (this.disposing) throw new Error('subprocess-cubesandbox: service is disposing')
    const program = spec.argv[0]
    if (program === undefined || program.length === 0) {
      throw new Error('invalid argv: expected a non-empty program name at argv[0]')
    }
    requireRepresentableGrace(spec.graceMs)
    if (spec.signal?.aborted === true) {
      throw new Error(`aborted before spawn: ${String(spec.signal.reason)}`)
    }
    const handle = new CubeSandboxSubprocessHandle(this.ctx.cubesandbox, spec)
    this.live.add(handle)
    const release = async (): Promise<void> => {
      await handle.waitForExit()
      this.live.delete(handle)
    }
    void handle.done.then(release, release).catch((_automaticReleaseFailure: unknown) => {
      // Retain the handle so service disposal can retry its cleanup transaction.
    })
    return handle
  }

  /** @inheritdoc */
  async spawnTerminal(spec: SubprocessTerminalSpawnSpec): Promise<SubprocessTerminalHandle> {
    if (this.disposing) throw new Error('subprocess-cubesandbox: service is disposing')
    const program = spec.argv[0]
    if (program === undefined || program.length === 0) {
      throw new Error('subprocess-cubesandbox: terminal argv must contain a program')
    }
    requireRepresentableGrace(spec.graceMs)
    spec.signal?.throwIfAborted()
    const sandbox = await this.ctx.cubesandbox.getSandbox()
    const terminal = await spawnCubeSandboxTerminal(sandbox, spec)
    if (this.disposing) {
      await terminal.terminate()
      throw new Error('subprocess-cubesandbox: service disposed during terminal setup')
    }
    this.terminals.add(terminal)
    const release = async (): Promise<void> => {
      await terminal.terminate()
      this.terminals.delete(terminal)
    }
    void terminal.done.then(release, release).catch((_automaticReleaseFailure: unknown) => {
      // Retain the terminal so service disposal can retry its cleanup transaction.
    })
    return terminal
  }
}

/**
 * Normalize an unknown rejection into an Error.
 * @param error - Any thrown or rejected value.
 * @returns the value itself when already an Error, else a stringified wrapper.
 */
function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error))
}

export default CubeSandboxSubprocessRuntime
