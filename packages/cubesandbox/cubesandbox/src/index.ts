/**
 * Shared ownership of one CubeSandbox sandbox. Capability adapters await the
 * same SDK handle, so filesystem and process operations inhabit one remote
 * Linux world.
 *
 * CubeSandbox's `@cubesandbox/sdk` is API-compatible with the E2B SDK on the
 * surface (Sandbox / files / commands / pty), which lets this owner mirror
 * `@deepseek-ai/dsh-e2b` while pointing the SDK at a CubeSandbox deployment.
 * @module @deepseek-ai/dsh-cubesandbox
 */

import { randomUUID } from 'node:crypto'
import { posix } from 'node:path'
import { Context, Service } from '@deepseek-ai/cordis'
import z from '@deepseek-ai/schemastery'
import { Sandbox, SandboxNotFoundError } from '@cubesandbox/sdk'

export { Sandbox, SandboxNotFoundError, FilesystemNotFoundError } from '@cubesandbox/sdk'
export type { CommandResult, FileEntry, PtyHandle } from '@cubesandbox/sdk'

/**
 * Quote one opaque argument for the SDK's unavoidable `/bin/bash -l -c` layer.
 * @param value - Exact argument value to preserve.
 * @returns A single shell word with no interpolation.
 */
export function quoteCubeShellArg(value: string): string {
  return `'${value.replaceAll('\'', "'\"'\"'")}'`
}

/**
 * Isolate CubeSandbox's hard-coded login shell behind a fresh randomized home
 * path, mirroring {@link @deepseek-ai/dsh-e2b!e2bControlEnvs}.
 * @param overrides - Additional environment entries for the internal command.
 * @returns A fresh mutable map that the SDK may extend.
 */
export function cubeControlEnvs(
  overrides: Readonly<Record<string, string>> = {},
): Record<string, string> {
  return { ...overrides, HOME: `/.dsh-cube-control-${randomUUID()}` }
}

/** Configuration for the shared CubeSandbox sandbox owner. */
export interface Config {
  /** Sandbox template id; omission reads `CUBE_TEMPLATE_ID`. */
  templateId?: string
  /** CubeSandbox API base URL; omission reads `CUBE_API_URL`. */
  apiUrl?: string
  /** Shared remote working directory, created before adapters receive the sandbox. */
  cwd?: string
  /** Sandbox lifetime in milliseconds; expiry deletes the sandbox. */
  timeoutMs?: number
  /** HTTP request timeout in milliseconds for SDK control-plane calls. */
  requestTimeoutMs?: number
}

interface ResolvedConfig {
  templateId: string
  apiUrl: string | undefined
  cwd: string
  timeoutMs: number
  requestTimeoutMs: number | undefined
}

interface SchemaResolvedConfig extends Config {
  cwd: string
  timeoutMs: number
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    cubesandbox: CubeSandboxRuntime
  }
}

/**
 * Creates one lazily consumable CubeSandbox SDK handle and deletes the sandbox
 * at timeout or disposal. Creation begins at plugin construction; adapters
 * await {@link getSandbox} before their first operation.
 */
export class CubeSandboxRuntime extends Service {
  static Config: z<Config> = z.object({
    templateId: z.string(),
    apiUrl: z.string(),
    cwd: z.string().default('/home/user/workspace'),
    timeoutMs: z.number().default(300_000),
    requestTimeoutMs: z.number(),
  })

  /** Validated remote working directory shared by provider adapters. */
  readonly cwd: string
  /** Remote directory reserved for adapter-owned process and terminal state. */
  readonly runtimeRoot: string

  private readonly config: ResolvedConfig
  private readonly ready: Promise<Sandbox>
  private disposed = false

  constructor(ctx: Context, config: Config) {
    super(ctx, 'cubesandbox')
    // Schemastery fills defaulted fields before construction; the type does not encode that step.
    const resolved = config as SchemaResolvedConfig
    const templateId = config.templateId ?? process.env.CUBE_TEMPLATE_ID
    this.config = {
      templateId: templateId ?? '',
      apiUrl: config.apiUrl ?? process.env.CUBE_API_URL,
      cwd: resolved.cwd,
      timeoutMs: resolved.timeoutMs,
      requestTimeoutMs: config.requestTimeoutMs,
    }
    this.validate()
    this.cwd = this.config.cwd
    this.runtimeRoot = posix.join(this.cwd, '.dsh-cubesandbox')
    this.ready = this.open()
    // Keep a failed eager connection observed; getSandbox() still returns the error.
    void this.ready.catch(() => {})

    ctx.effect(() => async () => {
      this.disposed = true
      let sandbox: Sandbox
      try {
        sandbox = await this.ready
      } catch (_sandboxSetupFailure) {
        // open() either acquired no sandbox or already made its one rollback attempt.
        return
      }
      try {
        await sandbox.kill()
      } catch (error: unknown) {
        if (!(error instanceof SandboxNotFoundError)) throw error
      }
    }, 'cubesandbox sandbox teardown')
  }

  /**
   * Return the shared live SDK handle.
   * @returns the created sandbox after the configured cwd exists.
   * @throws when CubeSandbox rejects creation or the service is disposing.
   */
  async getSandbox(): Promise<Sandbox> {
    if (this.disposed) throw new Error('CubeSandbox sandbox service is disposing')
    const sandbox = await this.ready
    // Disposal can race the awaited sandbox readiness despite the synchronous precheck.
    // oxlint-disable-next-line typescript/no-unnecessary-condition -- Awaiting readiness yields to disposal.
    if (this.disposed) throw new Error('CubeSandbox sandbox service is disposing')
    return sandbox
  }

  private validate(): void {
    if (this.config.templateId.length === 0) {
      throw new Error('dsh-cubesandbox: configure templateId or set CUBE_TEMPLATE_ID')
    }
    if (!posix.isAbsolute(this.config.cwd)) {
      throw new Error(`dsh-cubesandbox: cwd must be an absolute Linux path: ${this.config.cwd}`)
    }
    if (!Number.isFinite(this.config.timeoutMs) || this.config.timeoutMs <= 0) {
      throw new Error('dsh-cubesandbox: timeoutMs must be a positive finite number')
    }
  }

  private async open(): Promise<Sandbox> {
    const sandbox = await Sandbox.create({
      template: this.config.templateId,
      timeout: Math.max(1, Math.round(this.config.timeoutMs / 1000)),
      ...(this.config.apiUrl !== undefined ? { apiUrl: this.config.apiUrl } : {}),
      ...(this.config.requestTimeoutMs !== undefined ? { requestTimeoutMs: this.config.requestTimeoutMs } : {}),
    })
    try {
      await this.ensureDir(sandbox, this.cwd)
      await this.ensureDir(sandbox, this.runtimeRoot)
      const runtimeRoot = await sandbox.files.stat(this.runtimeRoot)
      const type = String(runtimeRoot.type ?? '').toLowerCase()
      if (!type.includes('dir')) {
        throw new Error(`dsh-cubesandbox: runtime root must be a real directory: ${this.runtimeRoot}`)
      }
      const { exitCode } = await sandbox.commands.run(
        `chmod 700 -- ${quoteCubeShellArg(this.runtimeRoot)}`,
        { envs: cubeControlEnvs() },
      )
      if (exitCode !== 0) {
        throw new Error(`dsh-cubesandbox: chmod 700 failed with exit ${exitCode}`)
      }
      return sandbox
    } catch (error: unknown) {
      try {
        await sandbox.kill()
      } catch (_sandboxSetupRollbackFailure) {
        // Best-effort rollback; the sandbox expiry is the final guarantee.
      }
      throw error
    }
  }

  private async ensureDir(sandbox: Sandbox, path: string): Promise<void> {
    if (await sandbox.files.exists(path)) return
    await sandbox.files.makeDir(path)
  }
}

export default CubeSandboxRuntime
