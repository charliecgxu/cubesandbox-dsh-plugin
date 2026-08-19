/**
 * Bounded host-side projection of one collected output stream, with an optional
 * full-stream spill file. Unlike the E2B adapter (whose spill lives in the
 * remote sandbox), envd streams raw bytes straight to the host, so the complete
 * stream is spilled to a host-local temporary file when requested.
 * @module @deepseek-ai/dsh-subprocess-cubesandbox/output
 */

import { Buffer } from 'node:buffer'
import { closeSync, openSync, writeSync } from 'node:fs'
import type { SubprocessOutputRead, SubprocessOutputReader } from '@deepseek-ai/dsh-subprocess'

/**
 * Offset reader over one collect-mode stream: a bounded in-memory tail plus an
 * optional host-local spill file holding the complete stream up to its cap.
 */
export class CubeSandboxOutputReader implements SubprocessOutputReader {
  private chunks: Buffer[] = []
  private retainedBytes = 0
  private totalBytes = 0
  private spillFd: number | undefined
  private spillValid: boolean
  private spillClosed = false

  /**
   * @param maxBytes - In-memory tail cap in bytes; overflow keeps the tail.
   * @param maxSpillBytes - Whole-stream spill cap; `undefined` disables spilling.
   * @param spillPath - Host-local path for the complete stream, when spilling.
   */
  constructor(
    private readonly maxBytes: number,
    private readonly maxSpillBytes: number | undefined,
    private readonly spillPath: string | undefined,
  ) {
    this.spillValid = maxSpillBytes !== undefined && spillPath !== undefined
    if (this.spillValid && spillPath !== undefined) {
      try {
        this.spillFd = openSync(spillPath, 'w')
      } catch {
        this.spillValid = false
      }
    }
  }

  /** Total bytes observed from the stream. */
  get size(): number {
    return this.totalBytes
  }

  /** Stop advertising the spill (e.g. drain grace expired or cap exceeded). */
  invalidateSpill(): void {
    this.spillValid = false
    this.closeSpill()
  }

  /**
   * Append one decoded output chunk to the tail and spill file.
   * @param bytes - Raw stream bytes.
   */
  push(bytes: Uint8Array): void {
    if (bytes.length === 0) return
    const chunk = Buffer.from(bytes)
    this.totalBytes += chunk.length
    if (this.spillValid && this.spillFd !== undefined) {
      if (this.maxSpillBytes !== undefined && this.totalBytes > this.maxSpillBytes) {
        // The complete stream no longer fits; the spill is now incomplete.
        this.invalidateSpill()
      } else {
        try {
          writeSync(this.spillFd, chunk)
        } catch {
          this.invalidateSpill()
        }
      }
    }
    this.chunks.push(chunk)
    this.retainedBytes += chunk.length
    while (this.retainedBytes > this.maxBytes) {
      const head = this.chunks[0] as Buffer
      const excess = this.retainedBytes - this.maxBytes
      if (head.length <= excess) {
        this.chunks.shift()
        this.retainedBytes -= head.length
      } else {
        this.chunks[0] = head.subarray(excess)
        this.retainedBytes -= excess
      }
    }
  }

  /** Flush and close the spill file descriptor once the stream ends. */
  finish(): void {
    this.closeSpill()
  }

  /** @inheritdoc */
  readFrom(fromByte: number): SubprocessOutputRead {
    const retained = Buffer.concat(this.chunks, this.retainedBytes)
    const firstRetained = this.totalBytes - this.retainedBytes
    const lossy = fromByte < firstRetained
    const start = lossy ? 0 : Math.min(retained.length, Math.max(0, fromByte - firstRetained))
    return {
      text: retained.subarray(start).toString('utf8'),
      nextOffset: this.totalBytes,
      lossy,
      ...(lossy && this.spillValid && this.spillPath !== undefined
        ? { spillPath: this.spillPath }
        : {}),
    }
  }

  private closeSpill(): void {
    if (this.spillClosed) return
    this.spillClosed = true
    if (this.spillFd !== undefined) {
      try {
        closeSync(this.spillFd)
      } catch {
        // Best-effort close; the spill contents are already flushed per write.
      }
      this.spillFd = undefined
    }
  }
}
