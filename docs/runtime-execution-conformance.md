# Adapter 与 Checker 接入实验

本文描述 `silvermoon-runtime#2` 的内部执行端口。公开投影复用 #1 的 `@silvermoon-ai/runtime-protocol`，不新增 RPC Schema。`AdapterDirectory.list/get` 和 `projectCheckResult` 对齐已有候选 Schema；尚未冻结的公开字段以协议包 `pendingDecisions` 为准。本实验不提供公开 RPC 路由、授权或资产存储。

| 模块                                   | 宿主提供                                                                       | 模块保证                                                                                                                                                                                       |
| -------------------------------------- | ------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/adapters.ts` · `AdapterDirectory` | 已选定的 Home、可信进程监管器、可选的指定模型部署清单                          | 只读读取 `adapters.json`，按 ID 排序并返回 `items` 和 `next`；配置变更使旧游标失效。`get` 调用 `probe`；`list` 不启动进程。不安装、不认证、不创建业务会话。未知模型目录或选项显式返回 `null`。 |
| `src/worker.ts` · `startWorker`        | 已记录且预占资源的执行意图、可信角色与业务输入、授权和回执端口、进程监管器     | 每轮新建 ACP v1 连接，核对追加角色指令、HTTP MCP、模型和选项；在相容的新进程中恢复会话；分开报告轮次、业务回执、撤权和终止证据。                                                               |
| `src/checker.ts` · `startCheck`        | 精确冻结包授权、冻结普通文件字节及其清单、可信 Submission 摘要校验和原绑定状态 | 独立固定 Host 执行无导入 WASM；正常退出且结果及绑定有效才返回候选判定。没有签收、业务端点或凭证端口。                                                                                          |

`adapters.json` 为 `{"version":1,"adapters":[{"id":"local.demo","name":"演示","command":"/opt/demo/agent","args":["--acp"],"startDir":"/srv/demo"}]}`。改名和移动程序不改变部署分配的 ID，重复 ID 拒绝整个配置。`session/options` 仅在声明相应能力时调用，不接收 `model` 参数。默认快照的模型值域只来自 model 类 select，选项只收录 `model_config`、`speed`、`thought_level` 类。非当前模型的清单须绑定本次精确配置摘要和可执行文件身份；没有可信清单则不能声称已核实。

分页接受公开协议的正整数 `limit`，单次最多返回 100 条；继续读取应以 `next` 为准。ACP 连接按报文顺序采用最新认证快照。认证失效时，探测报告 `unavailable`；Worker 同步关门，禁止开始业务或取消正在执行的轮次，并报告 `AUTH_REQUIRED`。

Worker 的 `Authority` 由可信侧实现：`prepare` 每次发放新授权（包括同一执行重做准备），准备期仅开放握手和工具发现；拒绝 `prepare` 时自行收回部分准备的授权。`confirm` 核对本轮身份的工具清单；`activate` 打开业务门，`close` 同步关门，`revoke` 向授权存储确认。关门和业务写入必须共用提交边界。`lookup` 只查询事实，不重试业务写入。`WorkerPlan.prompt` 是可信侧按批准引用装配的业务输入；会话重建时调用方也用同一端口传入权威状态、Directive 和有效笔记。仅恢复请求明确返回 `-32002` 且 `data.sessionId` 匹配时，才在未放行业务、原准备授权已关闭并确认撤销后重新准备并新建会话。未知恢复错误不自动重试。构造历史句柄需已证明执行结束；仍在途的资源、同任务停线与新派发封锁由上层协调。

Checker 冻结清单的项目形如 `{path,kind:"file",bytes,digest}`。上层在读取存储时负责识别链接和授权范围，不把用户声明的路径分类充当可信清单。机检包以 `checker.json` 选入口和定义参数，内部包引用为排序后 `[path,digest]` 列表的 JSON SHA-256；Submission 摘要算法由上层提供。Host 从 stdin 获得有界值副本；WASM 导出 `memory`、`alloc(i32)→i32`、`check(i32,i32)→i64`，结果高 32 位为偏移、低 32 位为长度。响应包含 `version:1`、原 `binding`、`verdict`、`reason`、`evidence`，证据只允许输入内路径及行号或全包规则。结果中的原因和证据是不可信内容，仅供可信侧核验和脱敏；Observer 不接收原文。只有 Runtime 能按原 `submissionId + gateId` 签收；`submissionId` 沿用权威协议的正整数，不转换为字符串。

Linux 进程组监管器仅供受控、合作式 Agent 与固定 Checker Host；它不是原生 Agent 的权限沙箱，也不保证宿主崩溃后的后代回收。生产 Worker 接入须提供满足部署隔离约束的监管器。`stop()` 只在确证退出或可信隔离后放行；无法取证时保留 `cancelling`，`done` 不完成。`observe` 是可信侧同步、不可抛错的观察端口，不接收 ACP 原始消息、授权、角色正文或原始 stderr。

## 离线复跑

Ubuntu 与 Windows x64 使用 `.node-version` 指定的 Node 和仓库指定的 npm：预置锁定依赖后执行 `npm run check`，与本仓 Runtime CI 共用入口。末尾的 `npm run conformance` 在不同临时 Home 下无凭证地启动两轮套件，只使用子进程和回环 HTTP，并比较去除耗时的结果。Linux 保留进程组监管与 `/proc` 检查；Windows 夹具在放行前加入 Job Object，确认整个 Job 已退出后才返回终止证明。Windows Checker 启动器通过 `PROC_THREAD_ATTRIBUTE_HANDLE_LIST` 仅继承三条标准管道，拒绝包含额外配置句柄或套接字的列表。`SystemRoot` 仅用于 Node 引导，加载 Checker 前必须清除并验证环境为空。该监管器仅供受控夹具，不是生产隔离端口。受控 Agent 用官方 ACP `schema-v1.39.1` 的报文定义验证实际交互，线协议版本为 `1`。用例不认证真实厂商、不会调用付费模型，也不证明 Runtime 存储或 Daemon 已实现。

Schema 源：[上游发布版本](https://github.com/agentclientprotocol/agent-client-protocol/tree/5ae7a2a51d74f0856c2d4264db21bd23ef3c93fd/schema/v1)，以 Apache-2.0 原样存放在 `test/vendor/acp-v1.39.1/`，SHA-256 为 `4bf14eeff3828526f8024a0eb6f008bda50133858bea238450102286d6a61c94`。
