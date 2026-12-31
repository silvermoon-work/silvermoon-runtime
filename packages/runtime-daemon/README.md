# Runtime Daemon（私有 workspace）

`startDaemon` 接收已存在且归属可信的本机 Home、应用端口、发布配置和恢复/停机回调。它不查找或启动业务 CLI，不以默认业务实现填补缺失端口。应用可用 `routeServices` 分离 Home 与按顶层 `squadId` 查找的 Squad 服务；`spawnSquad` 启动受信的独立队进程，`SquadRouter` 负责隔离、启动合并、退避与卸载。

- **发现与身份：** 从 Home 的 `run/endpoint.json` 读取当前 `bootId`、IPC 地址与回环 MCP 基址。该文件不含令牌。授予的凭证由可信宿主经私有通道分发，请求使用 `Authorization: Bearer …`。不能确认 Worker 与宿主的凭据、目录及进程已隔离时，宿主不得通过 `admitWorker` 放行派发。
- **IPC：** 在 Windows 受限命名管道或 Linux 私有 Unix socket 上使用 HTTP/1.1 POST。`/rpc` 返回 JSON；`/file` 返回四字节大端元数据长度、UTF-8 JSON 元数据及原始字节；`/events` 在建连后推送 `bundle`、`runtime` 两种版本，断开后重新读取发现记录并订阅，不续传历史。独立通道不把成功正文包装成 JSON-RPC `result`。
- **MCP：** 回环 `/mcp/assistant`、`/mcp/worker` 使用 Streamable HTTP `2025-11-25`。POST 的 `Accept` 同时声明 JSON 和 SSE；后续请求携带初始化所返回的会话 ID 和协商版本。工具每次重新判权。Worker 不可解除安灯；目录、会话和文件定位符不构成授权。
- **写入：** 正式存储须配置 `publication`。受信构建器只拿到临时根和已固定的输入，不持有正式发布客户端；`batch` 全部操作共用一次构建和发布。明确未送达与结果未明必须区别，后者阻止相关域后续写入。复合 Observer 视图必须走独立安全投影，在分页前过滤。旧 `receipts` 和应用 `prepare/commit` 端口保留供传输契约测试，不能作为正式发布配置。
- **进程与重启：** 受控执行用 Windows Job 或 Linux 专属受约束进程组。Windows 以标准输入的单字节 `C` 通知执行协作停止（不读取控制字节的程序会被强制终止）；Linux 以 `SIGTERM` 通知进程组。只有监护程序证明树已清空，`Executions` 才释放租约。队级失联关闭该队的 IPC 流、撤销 Worker 授权并回收执行；活动流或租约阻止空闲卸载。进程组和 Job 不提供文件系统或用户身份沙箱。
- **对账与停机：** 写入和派发共用回执域隔离；可信回执对账后恢复新调用，不重新执行旧请求。停机冻结入口、撤销授权，传输或排空失败仍尝试回收所有进程；未确认时报告失败并保持 Home 锁，已退出的执行仍按树空证据释放各自租约。可再次调用 `stop()` 完成先前超时但后来确认的排空。重启重新签发凭证及会话，真实回执和未决占用由 `recover` 重建。

## 正式存储与恢复

每个 Home 配置唯一且不变的 `publication.homeId`。宿主用固定源码构建的 IPAB 公开入口组装 `publication.host`：`managedHostFactories(await import("@ipab/host/managed-service"), await import("@ipab/host-client"))`。Runtime 通过本机唯一受管 Host 获取 Home 写权，不随 Runtime 启停 Host，也不从 Home 推导服务位置。私根、默认私根和 `main` 共享块库，但各自提交；裸 CID 可跨根读取，仍需按来源授权。CI 固定 IPAB `a80ebf7062e349ebab7e83f00b4ecc4d69657da1`（内核 ABI `2.0.0`）与 Core `69280b0aa8e378baddf9fafe8e0b5a7129323e16`（ABI `0.2.0`），不编译 Silvermoon 主仓。

全新 Home 首次显式设置 `initialize: true`，其余启动省略该选项。默认启动只接受现存事实库的 `canonical([homeId,{owner,homeId,deviceId,rootId}])` 和对应的持久绑定；根或映射缺失、错配或端点换轮均不创建替代库。初始化结果不明时保留 `publication-init.json`；仅在尚无事实库且人工核对后用 `initialize: true, recoverInitialization: true` 重试同一 `initId`。有库则只按已有绑定重连；残缺库保留现场核对，不手工删意图或重新初始化。

**旧事实库切换**：先停止旧 Runtime 写入，对账全部未决请求和清理，备份一致 SQLite、旧 Host 状态和旧二进制。由旧工具导出完整 CAR，在固定 H6 的共享块库中离线导入并准备目标持久 Home 根，核对源与目标整根 HEAD 相同。用独立交接清单调用 `migratePublicationBinding({ home, host, manifest })`：清单含 `homeId`、旧 `oldDeviceId`、`expectedIdentity`、`sourceHead`、`targetHead`、`scopes`（scope、generation、root、fence）和 `pins`（scope、attempt、candidate）。维护入口只重连目标、核对清单与历史，再原子更新身份一行；不自动导入、修复、删旧目录或强制迁移。失败保留旧库，结果不明先只读核对绑定。新库开放写入前可整体还原一致备份及旧运行环境；开放写入后须停写并对账增量或前滚，不得只改回身份。

- 正式私有树 `/homes/<homeId>/squads/<squadId>` 保存 `squad.json`、Core `tasks/` 及扩展资产、标签；只有此绑定的 CID 是 `bundleCid`。控制目录分开保存写入栅栏和候选 DAG 引用，不含业务回执。`runtime.sqlite` 以 WAL/FULL 保存 Home 绑定、请求、执行、策略、会话和笔记；备份须包含尚未 checkpoint 的 WAL，不能从业务树补造本机事实。`derived.sqlite` 可丢弃，启动时按各分区来源 CID 和校验摘要重建。
- SQLite 先持久写 `received`，固定请求身份、指纹和来源。候选闭包完整且保护引用确认后写 `prepared`；正式路径 `P` 和令牌 `F` 在同一次 Host 条件提交中更新。回执、事实 delta 与 SQLite 核对点同事务落盘后才成功应答。无变更及纯本机写不换根。
- 重启在持 `owner.sqlite` 独占锁时复验 Home、Host 绑定和私有临时根路由。仅丢 ACK 时可对账：证据齐备的 `(B,L)` 补记原计划，仍为 `(A,K)` 则用私有 HEAD 前置条件执行 `K→X`，确认 `(A,X)` 后才终止。已观察到的异常对、候选证据缺失或可信连续性中断，持久写入该队的 `squad_state.quarantine`，保留未决候选；即使 P/F 恢复原值也不自动解封或重放。先对账，再核对所有队的 P/F（含无未决时）、核实执行隔离、重建索引，最后开放入口。未决候选不随租约或回执过期删除；终态条件解绑，回执水位单调推进，回拨时不复活已清理 ID。
- 授权后的内部回滚从已发布历史根起草，以当前 P/F 提交合法 Core manifest 的新世代。隔离前到终态都禁止同队执行和 Worker 派发，撤销旧执行授权，不回滚本机策略、回执、执行历史、笔记或清理水位。

**隔离边界：** Worker/Checker 不获正式发布客户端。物理双内核和应用能力隔离不阻止能任意改写私有库的同用户全权客户端复原 P/F；若部署存在这样的旁路，不能使用自动对账证明提交。Windows 同用户 OS 级命名管道 ACL 加固及独立服务账号是后续 IPAB/部署加固项，不属于本交付。

## ACP 派发与停线

使用正式 `publication.core` 时，`publication.runner: true` 启用内部调度。可信宿主在 Home 中配置 `adapters.json`（`version: 1`；每项包含 `id`、`name`、绝对 `command`、`args` 和绝对 `startDir`），用 `validatePolicy` 核准模型绑定，并用 `admitWorker` 核准隔离后的派发。ACP 必须同时支持 `systemPrompt` append 和 HTTP MCP；缺一即 `APPEND_REQUIRED`，不发送业务提示。受控适配器的验证不能替代真实厂商兼容性或部署隔离核验。

提案 Worker 通过 `ipab.stage.put` 写本次派发的私有 IPAB 临时根，再用返回的 `Source` 提交；返工的初始根来自上次冻结提交。评审 Worker 不获暂存写权限。写入草稿、文本回复或 ACP 正常退出均不是提交凭据。正式结果以发布回执为准；撤权或进程退出不能覆盖已提交的回执。

任务停线后，Assistant 只能显式解除当前灯版本。若在途 Worker 已进入业务提示，宿主必须通过可信 `verifyWorkerEffects` 核验外部副作用；理由文本、授权撤销和 ACP 退出不能替代核验。缺少树空、资源可复用或副作用证据时拒绝复线。即使应用能力隔离通过，未核实实际部署的同用户隔离时，仍不宣称正式就绪。
