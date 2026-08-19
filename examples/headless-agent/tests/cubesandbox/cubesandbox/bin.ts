import { resolve } from 'node:path'
import { boot } from '@deepseek-ai/dsh-app-boot'
import type {} from '@deepseek-ai/dsh-subprocess'
import type {} from '@deepseek-ai/dsh-cubesandbox'
import type {} from '@deepseek-ai/dsh-fs-cubesandbox'
import type {} from '@deepseek-ai/dsh-subprocess-cubesandbox'

const configPath = process.argv[2]
if (configPath === undefined) throw new Error('usage: bin.ts <cordis.yml>')

const ctx = await boot('cubesandbox-composition', resolve(configPath))
try {
  const sandbox = await ctx.cubesandbox.getSandbox()

  const target = await ctx.fs.resolve('verify-from-fs.txt')
  const written = await ctx.fs.writeText(target, 'written-by-fs\n', { kind: 'createIfAbsent' })
  const observed = await ctx.fs.stat(target)
  if (observed === undefined) {
    throw new Error('CubeSandbox FS stat returned undefined after a successful write')
  }
  if (observed.version !== written.version) {
    throw new Error(`CubeSandbox FS dropped its version: ${JSON.stringify({ written, observed })}`)
  }
  await ctx.fs.editText(
    target,
    { oldString: 'written-by-fs', newString: 'versioned-by-fs', replaceAll: false },
    { version: observed.version },
  )
  const fsRead = await ctx.fs.readText(target)
  const list = await ctx.fs.listDir(await ctx.fs.resolve('.'))

  // Baseline: read the file back through the SDK directly.
  const remoteCat = await sandbox.commands.run(`cat -- ${ctx.cubesandbox.cwd}/verify-from-fs.txt`)

  // Subprocess seam: resolve `cat` on PATH, then spawn it in collect mode and
  // read its stdout back through the offset reader after exit. This exercises
  // resolveExecutable + spawn + collected output + the exit outcome.
  const catPath = await ctx.subprocess.resolveExecutable('cat')
  const filePath = `${ctx.cubesandbox.cwd}/verify-from-fs.txt`
  const handle = ctx.subprocess.spawn({
    argv: [catPath, filePath],
    cwd: ctx.cubesandbox.cwd,
    stdio: {
      stdin: 'ignore',
      stdout: { maxBytes: 64 * 1024 },
      stderr: { maxBytes: 64 * 1024 },
    },
    graceMs: 5_000,
  })
  const outcome = await handle.done
  const subprocessCat = handle.collected.stdout?.readFrom(0).text ?? ''

  process.stdout.write(JSON.stringify({
    sandboxId: sandbox.sandboxId,
    fsRead,
    remoteCat: remoteCat.stdout,
    remoteExitCode: remoteCat.exitCode,
    subprocessCat,
    subprocessExitCode: outcome.exitCode,
    subprocessPid: handle.pid,
    entries: list.map(entry => entry.name),
  }) + '\n')
} finally {
  await ctx.fiber.dispose()
}
