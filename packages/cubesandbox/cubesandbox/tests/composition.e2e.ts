import { access } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { describe, expect, it } from 'vitest'
import { runLoaderSmoke } from '@deepseek-ai/dsh-loader-smoke'

const fixtureRoot = fileURLToPath(new URL('../../../../examples/headless-agent/tests/fixtures/cubesandbox/cubesandbox/', import.meta.url))
const binScript = join(fixtureRoot, 'bin.ts')
const configPath = join(fixtureRoot, 'cordis.yml')
const tsconfigPath = fileURLToPath(new URL('../../../../tsconfig.json', import.meta.url))

describe.skipIf(!process.env.CUBE_TEMPLATE_ID)('CubeSandbox live Loader composition', () => {
  it('writes/edits/reads via the filesystem seam and runs a command via the subprocess seam inside one sandbox', async () => {
    const { stdout, stderr } = await runLoaderSmoke({
      label: 'CubeSandbox composition',
      tempDirPrefix: 'dsh-cubesandbox-composition-',
      binScript,
      libBinScript: binScript,
      configPath,
      tsconfigPath,
      env: {
        NODE_OPTIONS: [process.env.NODE_OPTIONS, '--disable-warning=ExperimentalWarning'].filter(Boolean).join(' '),
      },
      processTimeoutMs: 180_000,
      inspect: async (cwd) => {
        await expect(access(join(cwd, 'verify-from-fs.txt'))).rejects.toMatchObject({ code: 'ENOENT' })
      },
    })

    expect(stderr).toBe('')
    const output = JSON.parse(stdout) as {
      sandboxId: string
      fsRead: string
      remoteCat: string
      remoteExitCode: number
      subprocessCat: string
      subprocessExitCode: number | null
      subprocessPid: number
      entries: string[]
    }
    expect(output).toMatchObject({
      fsRead: 'versioned-by-fs\n',
      remoteCat: 'versioned-by-fs\n',
      remoteExitCode: 0,
      subprocessCat: 'versioned-by-fs\n',
      subprocessExitCode: 0,
    })
    expect(output.entries).toContain('verify-from-fs.txt')
    expect(output.sandboxId).not.toBe('')
    expect(output.subprocessPid).toBeGreaterThan(0)
  }, 195_000)
})
