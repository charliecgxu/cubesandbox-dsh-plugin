# @deepseek-ai/dsh-fs-cubesandbox

`FileSystem` 抽象在 CubeSandbox 沙箱内的实现，向 `ctx.fs` 注册。依赖
`@deepseek-ai/dsh-cubesandbox` 提供的 `ctx.cubesandbox`。

## 已知限制

- **版本弱化**：CubeSandbox 的 `stat` 不返回 mtime/mode/metadata，`FsVersion` 退化为
  `path + type + size` 的哈希；同尺寸内容变更不会被 stale guard 检测到。
- **二进制读取**：`files.read` 仅返回 UTF-8 文本，`readBytes` 通过 `base64` 命令回传原始字节。
- **无流式读取**：`streamText` 一次性读取后单块产出。
- **无中止传播**：SDK 方法不接收 `AbortSignal`，取消只在操作边界检查。

## 使用

```ts
ctx.plugin(CubeSandboxFileSystem)
```
