# CubeSandbox providers

把 [CubeSandbox](https://github.com/TencentCloud/CubeSandbox) 沙箱接入 DeepSeek Harness 的插件家族，对标 `packages/e2b` 的 provider 结构：

| Package | Seam | 说明 |
| --- | --- | --- |
| [`@deepseek-ai/dsh-cubesandbox`](./cubesandbox) | `ctx.cubesandbox` | 共享的 CubeSandbox 沙箱生命周期 owner |
| [`@deepseek-ai/dsh-fs-cubesandbox`](./fs-cubesandbox) | `ctx.fs` | `FileSystem` 抽象实现，文件操作落在远程沙箱内 |

## 快速开始

> `@cubesandbox/sdk` 尚未发布到 npm，本插件暂以 `file:` 协议引用本地构建产物。

1. 构建本地 SDK（只需一次）：

   ```sh
   cd ../CubeSandbox/sdk/node   # 你的 CubeSandbox 克隆路径
   npm install
   npm run build
   ```

2. 安装依赖。`packages/cubesandbox/cubesandbox/package.json` 已声明
   `"@cubesandbox/sdk": "file:../../../../CubeSandbox/sdk/node"`：

   ```sh
   cd ../../deepseek-harness
   pnpm install
   ```

   待 SDK 发布到 npm 后，把该依赖改回 `"@cubesandbox/sdk": "^0.3.0"` 并 `pnpm add -w`。

3. 准备一个 CubeSandbox 部署，设置 `CUBE_API_URL` 和 `CUBE_TEMPLATE_ID`
   （或直接通过插件 Config 传入）。

4. 在 preset 中加载这两个插件替代 E2B 家族：

   ```ts
   import { CubeSandboxRuntime } from '@deepseek-ai/dsh-cubesandbox'
   import { CubeSandboxFileSystem } from '@deepseek-ai/dsh-fs-cubesandbox'

   ctx.plugin(CubeSandboxRuntime, {
     templateId: process.env.CUBE_TEMPLATE_ID,
     apiUrl: process.env.CUBE_API_URL,
     cwd: '/home/user/workspace',
     timeoutMs: 300_000,
   })
   ctx.plugin(CubeSandboxFileSystem)
   ```

## 与 E2B 的差异（CubeSandbox SDK 能力边界）

- `files.read` 只返回 UTF-8 文本，二进制读取经 `base64` 命令回传（`readBytes`）。
- `files.stat/list` 返回宽松的 `FileEntry`（无 mtime/mode/metadata），因此文件版本退化为
  path/type/size 的哈希；同尺寸内容变更不会触发 stale 检测。
- `files.*`/`commands.run` 不接受 `AbortSignal`，中止只在操作边界生效。
- **subprocess 尚未接入**：CubeSandbox 的 `commands.run` 是一次性 collect（无 background、
  无流式 stdin/stdout），无法满足 `SubprocessRuntime` 的 pipe/inherit 契约。待 SDK 提供
  background command 能力后可补 `@deepseek-ai/dsh-subprocess-cubesandbox`。
