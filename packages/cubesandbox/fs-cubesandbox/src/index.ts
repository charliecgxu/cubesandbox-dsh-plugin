/**
 * CubeSandbox provider for the filesystem capability seam. Paths, contents, and
 * atomic staging files remain inside the shared remote sandbox.
 *
 * CubeSandbox's SDK is E2B-shaped but narrower: `files.read` returns decoded
 * text (not raw bytes), `files.stat`/`files.list`/`files.makeDir` return a
 * loosely-typed `FileEntry` without mode/mtime/symlink metadata, and `files`
 * commands reject `AbortSignal`. Binary reads therefore flow through a
 * `base64` transport, and versions degrade to path/type/size facts.
 * @module @deepseek-ai/dsh-fs-cubesandbox
 */

import { createHash, randomUUID } from 'node:crypto'
import { Buffer } from 'node:buffer'
import { posix } from 'node:path'
import { FileSystem, FsError, FsTargetKey, FsVersion } from '@deepseek-ai/dsh-fs'
import type {
  FsDirEntry,
  FsEditOutcome,
  FsEditRequest,
  FsInfo,
  FsPathInfo,
  FsTarget,
  FsWriteIntent,
  FsWriteOutcome,
} from '@deepseek-ai/dsh-fs'
import {
  cubeControlEnvs,
  FilesystemNotFoundError,
  quoteCubeShellArg,
} from '@deepseek-ai/dsh-cubesandbox'
import type { FileEntry, Sandbox } from '@deepseek-ai/dsh-cubesandbox'

const BASE64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/

function assertNotAborted(signal: AbortSignal | undefined, operation: string): void {
  if (signal?.aborted === true) throw new FsError(`${operation} aborted`, 'FS_ABORTED')
}

function normalizeLineEndings(value: string): string {
  return value.replaceAll('\r\n', '\n')
}

function detectsCrlf(value: string): boolean {
  const sample = value.slice(0, 4096)
  const crlf = sample.split('\r\n').length - 1
  const lf = sample.split('\n').length - 1 - crlf
  return crlf > lf
}

function restoreLineEndings(value: string, crlf: boolean): string {
  return crlf ? normalizeLineEndings(value).replaceAll('\n', '\r\n') : value
}

/** The SDK already UTF-8-decodes; only NUL bytes reliably flag binary content. */
function decodeTextString(text: string, displayPath: string): string {
  if (text.includes('\0')) {
    throw new FsError(`cannot read "${displayPath}": binary file`, 'FS_NOT_TEXT')
  }
  return text
}

function decodeCanonicalPath(encoded: string): string {
  if (encoded.length === 0 || !BASE64.test(encoded)) {
    throw new Error('fs-cubesandbox: canonical path transport returned invalid base64')
  }
  const framed = Buffer.from(encoded, 'base64')
  if (framed.toString('base64') !== encoded
    || framed.length < 2
    || framed.at(-1) !== 0
    || framed.subarray(0, -1).includes(0)) {
    throw new Error('fs-cubesandbox: canonical path transport returned invalid NUL framing')
  }
  let path: string
  try {
    path = new TextDecoder('utf-8', { fatal: true }).decode(framed.subarray(0, -1))
  } catch (error: unknown) {
    throw new Error('fs-cubesandbox: canonical path is not valid UTF-8', { cause: error })
  }
  if (!posix.isAbsolute(path)) throw new Error('fs-cubesandbox: canonical path is not absolute')
  return path
}

/** CubeSandbox filesystem/command calls reject AbortSignal; only boundaries can cancel. */
function commandOpts(_signal: AbortSignal | undefined): { envs: Record<string, string> } {
  return { envs: cubeControlEnvs() }
}

function entryType(entry: FileEntry): FsInfo['type'] {
  const type = String(entry.type ?? '').toUpperCase()
  if (type.includes('DIR')) return 'directory'
  if (type.includes('FILE')) return 'file'
  return 'other'
}

function lstatType(entry: FileEntry): FsPathInfo['type'] {
  const type = String(entry.type ?? '').toUpperCase()
  if (type.includes('SYMLINK') || type.includes('LINK')) return 'symlink'
  if (type.includes('DIR')) return 'directory'
  if (type.includes('FILE')) return 'file'
  return 'other'
}

function entrySize(entry: FileEntry): number | undefined {
  if (entry.size === undefined || entry.size === null) return undefined
  const value = Number(entry.size)
  return Number.isFinite(value) ? value : undefined
}

/**
 * CubeSandbox exposes no mtime/mode/metadata, so versions collapse to
 * path/type/size facts. Same-size content edits are not detected as stale.
 */
function entryVersion(path: string, entry: FileEntry): ReturnType<typeof FsVersion> {
  const facts = JSON.stringify([path, entry.type, entry.size, entry.path, entry.name])
  return FsVersion(`cubesandbox:${createHash('sha256').update(facts).digest('hex')}`)
}

function mapError(error: unknown, operation: string, displayPath: string, signal?: AbortSignal): FsError {
  if (error instanceof FsError) return error
  if (signal?.aborted === true || (error instanceof DOMException && error.name === 'AbortError')) {
    return new FsError(`${operation} aborted`, 'FS_ABORTED', { cause: error })
  }
  if (error instanceof FilesystemNotFoundError) {
    return new FsError(`cannot ${operation} "${displayPath}": not found`, 'FS_NOT_FOUND', { cause: error })
  }
  const message = String(error)
  if (/permission denied|operation not permitted/i.test(message)) {
    return new FsError(`cannot ${operation} "${displayPath}": permission denied`, 'FS_PERMISSION_DENIED', { cause: error })
  }
  // files.read surfaces 404 as a plain SDK Error rather than FilesystemNotFoundError.
  if (/failed to read|no such file|not found|does not exist/i.test(message)) {
    return new FsError(`cannot ${operation} "${displayPath}": not found`, 'FS_NOT_FOUND', { cause: error })
  }
  return new FsError(`cannot ${operation} "${displayPath}": ${message}`, 'FS_IO_ERROR', { cause: error })
}

function literalEdit(content: string, request: FsEditRequest, displayPath: string): string {
  const oldString = normalizeLineEndings(request.oldString)
  const newString = normalizeLineEndings(request.newString)
  if (oldString.length === 0) {
    throw new FsError(`cannot edit "${displayPath}": old_string must be non-empty`, 'FS_EDIT_NOT_FOUND')
  }
  let matches = 0
  let offset = 0
  while (true) {
    const found = content.indexOf(oldString, offset)
    if (found < 0) break
    matches += 1
    offset = found + oldString.length
  }
  if (matches === 0) throw new FsError(`cannot edit "${displayPath}": old_string was not found`, 'FS_EDIT_NOT_FOUND')
  if (!request.replaceAll && matches !== 1) {
    throw new FsError(`cannot edit "${displayPath}": old_string matched ${matches} times`, 'FS_AMBIGUOUS_EDIT')
  }
  return request.replaceAll ? content.split(oldString).join(newString) : content.replace(oldString, newString)
}

/** Remote filesystem backend sharing the sandbox owned by `ctx.cubesandbox`. */
export class CubeSandboxFileSystem extends FileSystem {
  static inject = ['cubesandbox']

  private readonly locks = new Map<string, Promise<unknown>>()

  override async resolve(path: string, opts?: { cwd?: string; signal?: AbortSignal }): Promise<FsTarget> {
    assertNotAborted(opts?.signal, 'resolve')
    if (path.trim().length === 0) throw new FsError('file_path must be a non-empty string', 'FS_NOT_FOUND')
    const displayPath = posix.resolve(opts?.cwd ?? this.ctx.cubesandbox.cwd, path)
    try {
      const sandbox = await this.ctx.cubesandbox.getSandbox()
      const targetKey = await this.canonicalPath(sandbox, displayPath, opts?.signal)
      assertNotAborted(opts?.signal, 'resolve')
      return { targetKey: FsTargetKey(targetKey), displayPath }
    } catch (error: unknown) {
      throw mapError(error, 'resolve', displayPath, opts?.signal)
    }
  }

  override processPath(target: FsTarget): string {
    return String(target.targetKey)
  }

  override fileUrl(target: FsTarget): string {
    const path = this.processPath(target)
    if (!posix.isAbsolute(path)) throw new Error(`fs-cubesandbox: expected an absolute process path: ${JSON.stringify(path)}`)
    return `file://${path.split('/').map(segment => encodeURIComponent(segment)).join('/')}`
  }

  override contains(parent: FsTarget, child: FsTarget): boolean {
    const relative = posix.relative(this.processPath(parent), this.processPath(child))
    return relative === '' || (relative !== '..' && !relative.startsWith('../') && !posix.isAbsolute(relative))
  }

  override async stat(target: FsTarget, signal?: AbortSignal): Promise<FsInfo | undefined> {
    assertNotAborted(signal, 'stat')
    const entry = await this.probe(String(target.targetKey), target.displayPath, signal)
    if (entry === undefined) return undefined
    const type = entryType(entry)
    const size = type === 'file' ? entrySize(entry) : undefined
    return {
      version: entryVersion(String(target.targetKey), entry),
      type,
      ...(size !== undefined ? { size } : {}),
    }
  }

  override async lstat(path: string, opts?: { cwd?: string }, signal?: AbortSignal): Promise<FsPathInfo | undefined> {
    assertNotAborted(signal, 'lstat')
    if (path.trim().length === 0) throw new FsError('file_path must be a non-empty string', 'FS_NOT_FOUND')
    const displayPath = posix.resolve(opts?.cwd ?? this.ctx.cubesandbox.cwd, path)
    const entry = await this.probe(displayPath, displayPath, signal)
    if (entry === undefined) return undefined
    const type = lstatType(entry)
    const size = type === 'file' ? entrySize(entry) : undefined
    return {
      version: entryVersion(displayPath, entry),
      type,
      ...(size !== undefined ? { size } : {}),
    }
  }

  override async readText(target: FsTarget, signal?: AbortSignal): Promise<string> {
    await this.requireRegular(target, signal)
    return this.readTextString(target, signal)
  }

  override async readBytes(target: FsTarget, signal: AbortSignal | undefined, maxBytes: number): Promise<Uint8Array> {
    const info = await this.requireRegular(target, signal)
    if (info.size !== undefined && info.size > maxBytes) {
      throw new FsError(`cannot read "${target.displayPath}": ${info.size} bytes exceeds the ${maxBytes}-byte limit`, 'FS_TOO_LARGE')
    }
    const bytes = await this.readRawBytes(String(target.targetKey), target.displayPath, signal)
    if (bytes.byteLength > maxBytes) {
      throw new FsError(`cannot read "${target.displayPath}": content exceeds the ${maxBytes}-byte limit`, 'FS_TOO_LARGE')
    }
    return bytes
  }

  override async streamText(target: FsTarget, signal?: AbortSignal): Promise<AsyncIterable<string>> {
    await this.requireRegular(target, signal)
    const readText = (): Promise<string> => this.readTextString(target, signal)
    return {
      async *[Symbol.asyncIterator](): AsyncGenerator<string> {
        // CubeSandbox offers no streaming read; yield the decoded content once.
        const text = await readText()
        if (text.length > 0) yield text
      },
    }
  }

  override async listDir(target: FsTarget, signal?: AbortSignal): Promise<FsDirEntry[]> {
    const info = await this.stat(target, signal)
    if (info === undefined) throw new FsError(`cannot list "${target.displayPath}": not found`, 'FS_NOT_FOUND')
    if (info.type !== 'directory') throw new FsError(`cannot list "${target.displayPath}": not a directory`, 'FS_NOT_DIRECTORY')
    try {
      const sandbox = await this.ctx.cubesandbox.getSandbox()
      const listed = await sandbox.files.list(String(target.targetKey))
      const entries: FsDirEntry[] = []
      for (const entry of listed) {
        const name = String(entry.name ?? '')
        const displayPath = posix.join(target.displayPath, name)
        const canonical = typeof entry.path === 'string' ? entry.path : posix.join(String(target.targetKey), name)
        const resolved = await this.probe(canonical, displayPath, signal)
        const type = resolved === undefined ? 'other' : entryType(resolved)
        const size = type === 'file' && resolved !== undefined ? entrySize(resolved) : undefined
        entries.push({
          name,
          type,
          target: { targetKey: FsTargetKey(canonical), displayPath },
          ...(resolved !== undefined ? { version: entryVersion(canonical, resolved) } : {}),
          ...(size !== undefined ? { size } : {}),
        })
      }
      return entries.sort((left, right) => left.name.localeCompare(right.name))
    } catch (error: unknown) {
      throw mapError(error, 'list', target.displayPath, signal)
    }
  }

  override async writeText(
    target: FsTarget,
    content: string,
    expected?: FsWriteIntent,
    signal?: AbortSignal,
  ): Promise<FsWriteOutcome> {
    return this.withLock(String(target.targetKey), async () => {
      const existing = await this.probe(String(target.targetKey), target.displayPath, signal)
      if (existing !== undefined && entryType(existing) !== 'file') {
        throw new FsError(`cannot write "${target.displayPath}": not a regular file`, 'FS_NOT_REGULAR_FILE')
      }
      this.checkWriteIntent(existing, expected, target)
      const before = existing === undefined ? null : await this.readForDiff(target, signal)
      const version = await this.writeAtomic(
        target,
        content,
        existing,
        expected?.kind === 'createIfAbsent',
        signal,
      )
      return {
        operation: existing === undefined ? 'create' : 'update',
        version,
        before,
        after: normalizeLineEndings(content),
      }
    })
  }

  override async editText(
    target: FsTarget,
    edit: FsEditRequest,
    expected?: { version: ReturnType<typeof FsVersion> },
    signal?: AbortSignal,
  ): Promise<FsEditOutcome> {
    return this.withLock(String(target.targetKey), async () => {
      const existing = await this.probe(String(target.targetKey), target.displayPath, signal)
      if (existing === undefined) {
        throw new FsError(`cannot edit "${target.displayPath}": file changed since it was read`, 'FS_STALE_VERSION')
      }
      if (entryType(existing) !== 'file') {
        throw new FsError(`cannot edit "${target.displayPath}": not a regular file`, 'FS_NOT_REGULAR_FILE')
      }
      if (expected !== undefined && entryVersion(String(target.targetKey), existing) !== expected.version) {
        throw new FsError(`cannot edit "${target.displayPath}": file changed since it was read`, 'FS_STALE_VERSION')
      }
      const raw = await this.readForEdit(target, signal)
      const before = normalizeLineEndings(raw)
      const after = literalEdit(before, edit, target.displayPath)
      const storage = restoreLineEndings(after, detectsCrlf(raw))
      const version = await this.writeAtomic(target, storage, existing, false, signal)
      return { version, before, after }
    })
  }

  private async withLock<T>(targetKey: string, operation: () => Promise<T>): Promise<T> {
    const prior = this.locks.get(targetKey) ?? Promise.resolve()
    const run = prior.then(operation, operation)
    const tail = run.then(() => undefined, () => undefined)
    this.locks.set(targetKey, tail)
    try {
      return await run
    } finally {
      if (this.locks.get(targetKey) === tail) this.locks.delete(targetKey)
    }
  }

  private async canonicalPath(sandbox: Sandbox, path: string, signal?: AbortSignal): Promise<string> {
    const result = await sandbox.commands.run(
      `set -o pipefail; realpath -mz -- ${quoteCubeShellArg(path)} | base64 -w0`,
      commandOpts(signal),
    )
    if (result.exitCode !== 0) {
      throw new Error(result.stderr || `canonical path command failed with exit ${result.exitCode}`)
    }
    return decodeCanonicalPath(result.stdout.trim())
  }

  private async probe(path: string, displayPath: string, signal?: AbortSignal): Promise<FileEntry | undefined> {
    assertNotAborted(signal, 'stat')
    try {
      const sandbox = await this.ctx.cubesandbox.getSandbox()
      const entry = await sandbox.files.stat(path)
      assertNotAborted(signal, 'stat')
      return entry
    } catch (error: unknown) {
      if (error instanceof FilesystemNotFoundError) return undefined
      throw mapError(error, 'stat', displayPath, signal)
    }
  }

  private async requireRegular(target: FsTarget, signal?: AbortSignal): Promise<FsInfo> {
    const info = await this.stat(target, signal)
    if (info === undefined) throw new FsError(`cannot read "${target.displayPath}": not found`, 'FS_NOT_FOUND')
    if (info.type !== 'file') throw new FsError(`cannot read "${target.displayPath}": not a regular file`, 'FS_NOT_REGULAR_FILE')
    return info
  }

  private checkWriteIntent(existing: FileEntry | undefined, expected: FsWriteIntent | undefined, target: FsTarget): void {
    if (expected?.kind === 'createIfAbsent' && existing !== undefined) {
      throw new FsError(`cannot overwrite existing "${target.displayPath}" without reading it first`, 'FS_NOT_OBSERVED')
    }
    if (expected?.kind === 'replaceIfVersion') {
      if (existing === undefined || entryVersion(String(target.targetKey), existing) !== expected.version) {
        throw new FsError(`cannot write "${target.displayPath}": file changed since it was read`, 'FS_STALE_VERSION')
      }
    }
  }

  private async readTextString(target: FsTarget, signal?: AbortSignal): Promise<string> {
    try {
      const sandbox = await this.ctx.cubesandbox.getSandbox()
      const text = await sandbox.files.read(String(target.targetKey))
      assertNotAborted(signal, 'read')
      return decodeTextString(text, target.displayPath)
    } catch (error: unknown) {
      throw mapError(error, 'read', target.displayPath, signal)
    }
  }

  /**
   * `files.read` returns UTF-8-decoded text, which corrupts binary payloads.
   * Raw bytes round-trip through base64 inside the sandbox instead.
   */
  private async readRawBytes(path: string, displayPath: string, signal?: AbortSignal): Promise<Uint8Array> {
    try {
      const sandbox = await this.ctx.cubesandbox.getSandbox()
      const result = await sandbox.commands.run(
        `base64 -w0 -- ${quoteCubeShellArg(path)}`,
        commandOpts(signal),
      )
      assertNotAborted(signal, 'read')
      if (result.exitCode !== 0) {
        throw new Error(result.stderr || `base64 transport failed with exit ${result.exitCode}`)
      }
      const encoded = result.stdout.trim()
      if (encoded.length === 0) return new Uint8Array()
      if (!BASE64.test(encoded)) throw new Error('fs-cubesandbox: base64 transport returned invalid payload')
      return new Uint8Array(Buffer.from(encoded, 'base64'))
    } catch (error: unknown) {
      throw mapError(error, 'read', displayPath, signal)
    }
  }

  private async readForDiff(target: FsTarget, signal?: AbortSignal): Promise<string | null> {
    try {
      const text = await this.readTextString(target, signal)
      return normalizeLineEndings(text)
    } catch (error: unknown) {
      if (error instanceof FsError && error.code === 'FS_NOT_TEXT') return null
      throw error
    }
  }

  private async readForEdit(target: FsTarget, signal?: AbortSignal): Promise<string> {
    return this.readTextString(target, signal)
  }

  private async writeAtomic(
    target: FsTarget,
    content: string,
    _existing: FileEntry | undefined,
    createIfAbsent: boolean,
    signal?: AbortSignal,
  ): Promise<ReturnType<typeof FsVersion>> {
    assertNotAborted(signal, 'write')
    const sandbox = await this.ctx.cubesandbox.getSandbox()
    const targetPath = String(target.targetKey)
    const stagingDirectory = posix.join(posix.dirname(targetPath), `.dsh-${randomUUID()}.tmp`)
    const temporary = posix.join(stagingDirectory, 'content')
    let stagingDirectoryCreated = false
    try {
      await sandbox.files.makeDir(stagingDirectory)
      stagingDirectoryCreated = true
      const chmodDir = await sandbox.commands.run(
        `chmod 700 -- ${quoteCubeShellArg(stagingDirectory)}`,
        commandOpts(signal),
      )
      if (chmodDir.exitCode !== 0) throw new Error(chmodDir.stderr || `chmod staging directory failed with exit ${chmodDir.exitCode}`)
      assertNotAborted(signal, 'write')
      await sandbox.files.write(temporary, content)
      assertNotAborted(signal, 'write')
      const chmodFile = await sandbox.commands.run(
        `chmod 600 -- ${quoteCubeShellArg(temporary)}`,
        commandOpts(signal),
      )
      if (chmodFile.exitCode !== 0) throw new Error(chmodFile.stderr || `chmod temporary file failed with exit ${chmodFile.exitCode}`)
      assertNotAborted(signal, 'write')
      let committed: FileEntry
      if (createIfAbsent) {
        const staged = await sandbox.files.stat(temporary)
        assertNotAborted(signal, 'write')
        const targetArg = quoteCubeShellArg(targetPath)
        const publication = await sandbox.commands.run(
          `if ln -T -- ${quoteCubeShellArg(temporary)} ${targetArg}; then printf created; elif test -e ${targetArg} || test -L ${targetArg}; then printf exists; else exit 1; fi`,
          commandOpts(undefined),
        )
        if (publication.exitCode !== 0) {
          throw new Error(publication.stderr || `guarded create failed with exit ${publication.exitCode}`)
        }
        if (publication.stdout === 'exists') {
          throw new FsError(
            `cannot overwrite existing "${target.displayPath}" without reading it first`,
            'FS_NOT_OBSERVED',
          )
        }
        if (publication.stdout !== 'created') {
          throw new Error('guarded create returned an invalid publication result')
        }
        committed = { ...staged, name: posix.basename(targetPath), path: targetPath }
      } else {
        committed = await sandbox.files.rename(temporary, targetPath)
      }
      try {
        await sandbox.files.remove(stagingDirectory)
      } catch (_committedStagingCleanupFailure) {
        // The target is already committed; an empty private directory cannot turn that write into a failure.
      }
      return entryVersion(targetPath, committed)
    } catch (error: unknown) {
      if (stagingDirectoryCreated) {
        try {
          await sandbox.files.remove(stagingDirectory)
        } catch (_stagingDirectoryAlreadyAbsentOrCleanupFailed) {
          // Only the private staging directory is swallowed; the original failure owns the operation.
        }
      }
      throw mapError(error, 'write', target.displayPath, signal)
    }
  }
}

export default CubeSandboxFileSystem
