# @deepseek-ai/dsh-subprocess-cubesandbox

`SubprocessRuntime` 抽象在 CubeSandbox 沙箱内的实现，向 `ctx.subprocess` 注册。依赖
`@deepseek-ai/dsh-cubesandbox` 提供的 `ctx.cubesandbox`，使命令执行与文件系统共享同一个远程 Linux 世界。

与 `@deepseek-ai/dsh-subprocess-e2b`（用远程状态文件重建后台进程）不同，本实现直接对接
envd 的 `process.Process` Connect-JSON RPC：

- `spawn` → `Start`（后台流式），拿到 `start.pid`、分离的 `data.stdout`/`data.stderr`、`end.exitCode`；
  stdin 走 `SendInput`（`input.stdin`），终止走 `SendSignal`（`SIGNAL_SIGTERM` → grace → `SIGNAL_SIGKILL`）。
- `spawnTerminal` → 复用 CubeSandbox SDK 的 `sandbox.pty`（`create`/`sendStdin`/`kill`）。
- `resolveExecutable` → 同步 `commands.run` 的 `command -v`。

## 已知限制

- **pid 级终止（非进程组）**：envd 的 `SendSignal` 针对单个 pid。逃逸出父进程信号处理的
  后代不会被独立回收——这是相对 `subprocess-local`/`subprocess-e2b`（用 OS 进程组管理整棵树）的
  已知 provider 差异。终端的 `signalForeground` 通过 `kill -N -- -<pgid>` 尽力覆盖前台进程组。
- **spill 落在 host 侧**：collect 模式的完整流溢写到 host 本地临时文件（envd 已把字节流到 host），
  而非远程沙箱。
- **协议假设**：`SIGNAL_SIGTERM` 枚举名与命令进程 stdin 的 `input.stdin` 字段名依据 envd
  `Signal`/`ProcessInput` 的命名对称推断（`SIGNAL_SIGKILL` 与 `input.pty` 在 SDK 中已验证）。
  首次对接新版 envd 时建议实测确认。

## 使用

```ts
ctx.plugin(CubeSandboxSubprocessRuntime)
```

无配置项。需与 `CubeSandboxRuntime` 一同加载（提供 `ctx.cubesandbox`）。
