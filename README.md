# Silvermoon Runtime

独立的 Runtime 协议工程。当前只提供私有 workspace 包
[`@silvermoon-ai/runtime-protocol`](packages/runtime-protocol/README.md) 和
[`@silvermoon-ai/runtime-client`](docs/runtime-client.md)，不依赖旧 Silvermoon 主仓、Core 或 IPAB 的实现，也不部署 Runtime 服务。

使用 `.node-version` 指定的 Node.js **24.14.0** 和 `package.json` 指定的 npm **11.9.0**。用本机版本管理器切换到固定版本后，在干净工作树执行：

```sh
node --version
npm --version
npm ci
npm run check
```

`check` 依次运行以下六项，任一失败立即退出。GitHub Actions 在 PR 和推送 `main` 时运行同一入口；是否设为必需检查由仓库规则决定。

| 命令                   | 检查内容                                            |
| ---------------------- | --------------------------------------------------- |
| `npm run format:check` | Prettier；不重排设计原稿、锁文件和生成文件          |
| `npm run lint`         | ESLint；警告数必须为零                              |
| `npm run typecheck`    | TypeScript 严格检查源码、配置及测试                 |
| `npm run build`        | 重建 ESM 与声明，按包名加载实际出口并检查消费端类型 |
| `npm test`             | 运行独立动作矩阵、正反例和协议语义测试              |
| `npm run coverage`     | 全部协议源码；行、语句、函数各 ≥90%，分支 ≥85%      |

失败时先看输出中的脚本名和首个诊断；可单独重跑该脚本。若包名导入失败，先确认 `npm ci` 成功，再查 `dist` 和 `package.json` 出口；不要改用仓外链接。覆盖率摘要位于 `coverage/coverage-summary.json`。

设计参考：[Runtime Protocol](docs/silvermoon-runtime-protocol.md) · [ACP Profile](docs/silvermoon-acp-profile.md)。本仓只有 CLI / Widget 接入样例，没有产品 CLI、安装器、自动发布或标签操作流程。
