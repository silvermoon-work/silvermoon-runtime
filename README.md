# Silvermoon Runtime

独立的 Runtime 工程，提供协议包
[`@silvermoon-ai/runtime-protocol`](packages/runtime-protocol/README.md)、
客户端 SDK [`@silvermoon-ai/runtime-client`](docs/runtime-client.md)
、Daemon 宿主
[`@silvermoon-ai/runtime-daemon`](packages/runtime-daemon/README.md)
和本机命令行工具 [`silvermoon-cli`](docs/silvermoon-cli.md)。
workspace 包均为私有，不依赖旧 Silvermoon 主仓，也不提供包发布。

使用 `.node-version` 指定的 Node.js **24.14.0** 和 `package.json` 指定的 npm **11.9.0**。用本机版本管理器切换到固定版本后，在干净工作树执行：

```sh
node --version
npm --version
npm ci
npm run check
```

`check` 运行以下检查，任一失败立即退出。GitHub Actions 在 Windows 和 Ubuntu 的 PR 与 `main` 推送中运行同一入口；是否设为必需检查由仓库规则决定。Windows 构建使用系统 .NET Framework 4.x C# 编译器，Linux 构建需要 `cc` 和 Linux UAPI 头文件。

| 命令                   | 检查内容                                                                            |
| ---------------------- | ----------------------------------------------------------------------------------- |
| `npm run format:check` | Prettier；不重排设计原稿、锁文件和生成文件                                          |
| `npm run lint`         | ESLint；警告数必须为零                                                              |
| `npm run typecheck`    | TypeScript 严格检查源码、配置及测试                                                 |
| `npm run build`        | 重建 ESM 与声明，按包名加载实际出口并检查消费端类型                                 |
| `npm test`             | 协议、SDK、Daemon 与 CLI 回归，包括真实传输和进程                                   |
| `npm run coverage`     | workspace 均出报告；协议包单独及协议/SDK 合计均要求行、语句、函数各 ≥90%，分支 ≥85% |
| `npm run examples`     | 执行 CLI 和 Widget 接入样例                                                         |
| `npm run conformance`  | 执行独立 ACP/Checker 一致性测试                                                     |

失败时先看输出中的脚本名和首个诊断；可单独重跑该脚本。若包名导入失败，先确认 `npm ci` 成功，再查 `dist` 和 `package.json` 出口；不要改用仓外链接。覆盖率摘要位于 `coverage/coverage-summary.json`。

设计参考：[Runtime Protocol](docs/silvermoon-runtime-protocol.md) · [ACP Profile](docs/silvermoon-acp-profile.md)。CLI 与 Widget 接入样例不替代正式 CLI 的本机 IPC 联调。
