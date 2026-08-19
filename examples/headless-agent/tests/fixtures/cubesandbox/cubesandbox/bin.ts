import { resolve } from 'node:path'
import { boot } from '@deepseek-ai/dsh-app-boot'
import type {} from '@deepseek-ai/dsh-cubesandbox'
import type {} from '@deepseek-ai/dsh-fs-cubesandbox'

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

  const remoteCat = await sandbox.commands.run(`cat -- ${ctx.cubesandbox.cwd}/verify-from-fs.txt`)

  process.stdout.write(JSON.stringify({
    sandboxId: sandbox.sandboxId,
    fsRead,
    remoteCat: remoteCat.stdout,
    remoteExitCode: remoteCat.exitCode,
    entries: list.map(entry => entry.name),
  }) + '\n')
} finally {
  await ctx.fiber.dispose()
}
