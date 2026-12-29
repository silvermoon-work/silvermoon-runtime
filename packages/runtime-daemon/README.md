# Runtime Daemon（私有 workspace）

`startDaemon` 接收已存在且归属可信的本机 Home、应用端口、回执端口和恢复/停机回调。它不查找或启动业务 CLI，不以默认业务实现填补缺失端口。应用可用 `routeServices` 分离 Home 与按顶层 `squadId` 查找的 Squad 服务；`spawnSquad` 启动受信的独立队进程，`SquadRouter` 负责隔离、启动合并、退避与卸载。

- **发现与身份：** 从 Home 的 `run/endpoint.json` 读取当前 `bootId`、IPC 地址与回环 MCP 基址。该文件不含令牌。授予的凭证由可信宿主经私有通道分发，请求使用 `Authorization: Bearer …`。不能确认 Worker 与宿主的凭据、目录及进程已隔离时，宿主不得通过 `admitWorker` 放行派发。
- **IPC：** 在 Windows 受限命名管道或 Linux 私有 Unix socket 上使用 HTTP/1.1 POST。`/rpc` 返回 JSON；`/file` 返回四字节大端元数据长度、UTF-8 JSON 元数据及原始字节；`/events` 在建连后推送 `bundle`、`runtime` 两种版本，断开后重新读取发现记录并订阅，不续传历史。独立通道不把成功正文包装成 JSON-RPC `result`。
- **MCP：** 回环 `/mcp/assistant`、`/mcp/worker` 使用 Streamable HTTP `2025-11-25`。POST 的 `Accept` 同时声明 JSON 和 SSE；后续请求携带初始化所返回的会话 ID 和协商版本。工具每次重新判权。Worker 不可解除安灯；目录、会话和文件定位符不构成授权。
- **写入：** 受信应用服务的 `prepare` 只构造候选（业务 `batch` 只调用一次）；`commit` 仅在最终授权通过后启动不可逆段。明确未送达与结果未明必须区别，后者阻止相关域后续写入。Observer 必须走单独的 `readObserver` 投影，在分页前按授权过滤；没有安全投影就拒绝。
- **进程与重启：** 受控执行用 Windows Job 或 Linux 专属受约束进程组。Windows 以标准输入的单字节 `C` 通知执行协作停止（不读取控制字节的程序会被强制终止）；Linux 以 `SIGTERM` 通知进程组。只有监护程序证明树已清空，`Executions` 才释放租约。队级失联关闭该队的 IPC 流、撤销 Worker 授权并回收执行；活动流或租约阻止空闲卸载。进程组和 Job 不提供文件系统或用户身份沙箱。
- **对账与停机：** 写入和派发共用回执域隔离；可信回执对账后恢复新调用，不重新执行旧请求。停机冻结入口、撤销授权，传输或排空失败仍尝试回收所有进程；未确认时报告失败并保持 Home 锁，已退出的执行仍按树空证据释放各自租约。可再次调用 `stop()` 完成先前超时但后来确认的排空。重启重新签发凭证及会话，真实回执和未决占用由 `recover` 重建。

本 Issue 的应用替身用于验证传输和提交边界。`#3` 提供持久回执、正式根交换和对账，`#5` 提供 Core 领域行为与投影，`#6` 接入调度、派发隔离和资源恢复；本仓不以测试替身宣称这些集成已经可用。
