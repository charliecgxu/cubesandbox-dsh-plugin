/**
 * Standalone probe to diagnose the "subprocess-cubesandbox: Start failed:
 * HTTP 504" issue. Run it on the Linux box that can reach CubeAPI/CubeProxy.
 *
 * It opens ONE real sandbox, then exercises the envd `/process.Process/Start`
 * endpoint two ways against the SAME sandbox:
 *
 *   [A] SDK blocking `commands.run(...)`  — reads the whole stream to `end`.
 *   [B] background Start + await FIRST frame — the adapter's code path that 504s.
 *
 * Comparing the two isolates the fault:
 *   - If [A] works and [B] 504s  → the first `start` frame is being buffered by
 *     the gateway (immediate-return semantics broken for our path).
 *   - If both 504                → sandbox/network/token problem, not the adapter.
 *   - If both work               → the bug is elsewhere in the adapter wiring.
 *
 * Usage (on Linux, inside the repo):
 *   export CUBE_API_URL=http://<CubeAPI-IP>:3000
 *   export CUBE_TEMPLATE_ID=<templateId>
 *   # export CUBE_API_KEY=... / CUBE_PROXY_NODE_IP=... if your deployment needs them
 *   pnpm exec tsx packages/cubesandbox/subprocess-cubesandbox/scripts/probe-envd-start.ts
 */

import { Buffer } from 'node:buffer'
import { fetch } from 'undici'
import { Sandbox } from '@deepseek-ai/dsh-cubesandbox'

const ENVD_PORT = 49983
const CONNECT_CONTENT_TYPE = 'application/connect+json'

function encodeConnectEnvelope(data: Buffer, flags = 0): Buffer {
  const header = Buffer.alloc(5)
  header.writeUInt8(flags, 0)
  header.writeUInt32BE(data.length, 1)
  return Buffer.concat([header, data])
}

function line(label: string, value: unknown): void {
  console.log(`  ${label.padEnd(22)} ${String(value)}`)
}

async function main(): Promise<void> {
  const templateId = process.env.CUBE_TEMPLATE_ID
  if (!templateId) throw new Error('set CUBE_TEMPLATE_ID')

  console.log('== opening sandbox ==')
  const sandbox = await Sandbox.create({ config: { templateId } })
  const anySb = sandbox as unknown as {
    sandboxId: string
    dataUrl(port: number, path: string): string
    dataDispatcher: unknown
    envdAccessToken?: string
    trafficTokenHeaders(): Record<string, string>
    config: { requestTimeoutMs?: number }
  }
  line('sandboxId', anySb.sandboxId)
  line('Start URL', anySb.dataUrl(ENVD_PORT, '/process.Process/Start'))
  line('hasDispatcher', anySb.dataDispatcher !== undefined)
  line('hasEnvdToken', Boolean(anySb.envdAccessToken))
  line('trafficHeaders', JSON.stringify(anySb.trafficTokenHeaders()))

  try {
    // ── [A] SDK blocking run ────────────────────────────────────────────────
    console.log('\n== [A] SDK commands.run("echo hi") ==')
    const t0 = Date.now()
    try {
      const r = await sandbox.commands.run('echo hi', { timeoutMs: 15000 })
      line('elapsedMs', Date.now() - t0)
      line('exitCode', r.exitCode)
      line('stdout', JSON.stringify(r.stdout))
      console.log('  [A] OK')
    } catch (err) {
      line('elapsedMs', Date.now() - t0)
      console.log('  [A] FAILED:', (err as Error).message)
    }

    // ── [B] background Start, await FIRST frame (the adapter path) ───────────
    console.log('\n== [B] background Start + await first frame ==')
    const headers: Record<string, string> = {
      'Content-Type': CONNECT_CONTENT_TYPE,
      'Connect-Protocol-Version': '1',
      'Connect-Content-Encoding': 'identity',
      ...anySb.trafficTokenHeaders(),
      Authorization: `Basic ${Buffer.from('root:').toString('base64')}`,
    }
    if (anySb.envdAccessToken) headers['X-Access-Token'] = anySb.envdAccessToken

    const payload = { process: { cmd: '/bin/bash', args: ['-l', '-c', 'echo hi; sleep 1'], envs: {} }, stdin: false }
    const body = encodeConnectEnvelope(Buffer.from(JSON.stringify(payload), 'utf-8'))
    const t1 = Date.now()
    const fetchInit: Record<string, unknown> = { method: 'POST', headers, body }
    if (anySb.dataDispatcher !== undefined) fetchInit.dispatcher = anySb.dataDispatcher
    try {
      const resp = await fetch(anySb.dataUrl(ENVD_PORT, '/process.Process/Start'), fetchInit)
      line('http status', resp.status)
      if (resp.status >= 400) {
        line('body head', (await resp.text().catch(() => '')).slice(0, 200))
        console.log('  [B] FAILED at HTTP layer')
      } else if (!resp.body) {
        console.log('  [B] no body')
      } else {
        const reader = (resp.body as ReadableStream<Uint8Array>).getReader()
        const first = await reader.read()
        line('firstFrameMs', Date.now() - t1)
        line('firstChunkBytes', first.value ? first.value.length : 0)
        if (first.value) {
          // Skip the 5-byte envelope header, print the JSON frame.
          const buf = Buffer.from(first.value)
          line('firstFrame', buf.subarray(5).toString('utf-8').slice(0, 200))
        }
        await reader.cancel().catch(() => undefined)
        console.log('  [B] first frame arrived — immediate-return works')
      }
    } catch (err) {
      line('elapsedMs', Date.now() - t1)
      console.log('  [B] FAILED:', (err as Error).message)
    }
  } finally {
    console.log('\n== killing sandbox ==')
    await sandbox.kill().catch(() => undefined)
  }
}

main().catch((err) => {
  console.error(err)
  process.exitCode = 1
})
