# @deepseek-ai/dsh-cubesandbox

共享的 CubeSandbox 沙箱生命周期 owner，向 `ctx.cubesandbox` 注册一个懒创建的 SDK handle。

## Config

| Field | 默认 | 说明 |
| --- | --- | --- |
| `templateId` | `CUBE_TEMPLATE_ID` | 沙箱模板 id |
| `apiUrl` | `CUBE_API_URL` | CubeSandbox 控制面地址 |
| `cwd` | `/home/user/workspace` | 远程共享工作目录（自动创建） |
| `timeoutMs` | `300000` | 沙箱存活时长（到期删除） |
| `requestTimeoutMs` | SDK 默认 | 控制面请求超时 |

```ts
ctx.plugin(CubeSandboxRuntime, {
  templateId: process.env.CUBE_TEMPLATE_ID,
  apiUrl: process.env.CUBE_API_URL,
})
```

插件构造即开始创建沙箱；provider adapter 通过 `ctx.cubesandbox.getSandbox()` 等待同一个
handle。`ctx.effect` 在插件销毁时 `kill()` 沙箱。
