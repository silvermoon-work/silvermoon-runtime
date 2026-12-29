# Runtime Client SDK：CLI / Widget 接入契约

`@silvermoon-ai/runtime-client` 是本仓库私有 ESM workspace。它消费
[`@silvermoon-ai/runtime-protocol`](../packages/runtime-protocol/README.md) 的
72 个动作，不增加 RPC，也不发现凭据、启动 Daemon/ACP、推导权限或操作服务端状态。
产品接入提供已认证的传输、明确的目标和业务决策；示例不依赖旧主仓、真实凭据或网络端口。

## 连接、类型与重试

使用 `createClient({ transport, maxRequestBytes })`。`transport.binding` 由可信连接
提供：Home 标识、稳定主体及 Worker 派发（非 Worker 为 `null`）。切换小队时
关闭旧观察会话；切换身份或 Home 时新建客户端。四个 Home 动作
`squad.list/create`、`adapter.list/get` 不传 `squadId`；其余顶层动作每次明确传入。
不自报 actor，不把 ACP 消息交给该客户端。

- `client.call(method, params, { signal })` 按方法关联参数与结果。具名字段和
  `null` 遵循协议，无隐式删改。JSON 返回保留版本的协议结果；文件返回
  `{meta, bytes, close}`，SSE 返回 `{events, close}`。文件成功必须读到声明字节数；
  提前退出会关闭，不表示完整下载。`batch` 使用单个外层信封，保留原结果位置。
- 适配器实现 `rpc(request, signal, serialized)`、`file(request, signal)` 和
  `subscribe(request, signal)`。JSON-RPC 适配器重用 SDK 提供的请求文本，不自行
  改 ID 或重试。文件/SSE 分别返回 `{kind:"file",meta,bytes,close}` /
  `{kind:"sse",events,close}`；流建立前的错误返回 `{kind:"rpc",response}`。
  适配器负责真实握手、关联请求、认证、大小限制、解帧和数据字节传递；
  SSE 注释在适配器解帧时忽略。订阅成功时监听必须已登记，流读取须可取消，
  `close` 须幂等并释放等待中的读取。
- 新请求用新 UUIDv7。需恢复时使用 `prepareWrite(method, params)`，持有其
  `send / retry / dispose` 句柄。`retry` 与首发字节一致，且 Home、主体、派发
  须一致。SDK 不自动重试。适配器仅在确认没发出时抛 `NotSentError`。
  `BUSY` 可显式同键重试；断连、取消、`UNAVAILABLE`、`COMMIT_UNKNOWN`
  或无法关联的响应须先核实，再决定是否 `retry({ verified: true, transport })`。
  `REQUEST_EXPIRED`、`STALE` 和明确拒绝封存原意图，过期不等于未写。
  不要替换 `generation`、`expectedRef` 或 ID 重放旧意图。
- `ClientError` 提供类别、可用的 `method/id`、`commit` 和校验位置。
  显式读取 `rpc` 可检查原 `code/message/data`（包括批次错误的零基位置），
  普通写失败可读取 `intent` 进行受控恢复。默认 JSON 不包含原错误详情、
  原因链、请求正文或确认。输出诊断时仍需按权限筛选，不能直接打印原始错误。

## 分页、观察和等待

`pages(method, query, {limit, maxPages, signal})` 返回 `{response,items,next}`。
`query` 无 `page`；首页从 `null` 开始，之后只传回服务端给出的游标。
`collect` 支持 `maxItems`，返回 `{items,truncated}`，不会提供跳过未消费数据的
续页点。`CURSOR_STALE` 抛错并标 `discardPages`：丢弃此前页面，需要时显式开启
新遍历。不要混合原数据和重启结果。

`observe({squadId, views, signal, initializationMs, reconnect})` 先订阅，
等视图所需的域初始化，再按需加载。`View<T>` 定义 `key`、`domains`、
`load(signal)`、`onValue(value)`、`onError(error, phase)`。视图键由宿主按身份、
小队、查询和 scope 隔离。业务树用 `bundle`，纯本机策略用 `runtime`，
概况和待办依赖两域。重连不依赖事件重放，同值也重新初始化；
使用执行修订而非 Core `rev`。同一视图一次只读一轮，只发布当前结果。
跨域视图不保证原子快照。临时错误按视图标记数据过期或不可用，其他视图刷新成功
不清除这一标记；撤权清除旧数据，
卸载和换队调用 `close()`。不要从 Observer 出错回退到 Assistant。

`wait` 按显式 `scope` 核实 `need-user`、`andon`、`task-terminal` 和
`squad-idle`。同轮共享待办分页，命中返回原事实。到期时，未被新版本或重连淘汰的
在途命中仍有效；未命中须经最后一轮有限核实才返回 `timeout`。
零等待也会订阅并读取。技术错误或取消会抛错，
不会停止任务。这里只等待当前事实，不保证捕获瞬时状态。

## Preset：只处理声明式数据

`exportPreset` 用首个选项的列表获取当前 CID/世代，随后用固定快照读取
选中项和必要闭包。模板按引用精确读取历史 Checker，不改用同名最新版本。
无法验证的附件须由已授权适配器将其映射到同一快照的文件清单；
不接受具体任务门禁，不回退 `latest`。SDK 验证全部内容后调用一次 `publish`。
宿主 sink 须支持失败不暴露半成品，并负责判断正文能否分发。

`Preset` 由 `manifest: {format: 1, entries}` 和可信宿主提供的文件清单组成。
条目键带 `role:`、`checker:`、`template:` 或 `wiki:` 前缀，文件用
条目内相对路径；模板阶段按键引用 Role、Checker，`user` 保留给人类评审。
适配器必须枚举实际文件、报告链接、拒绝越界和解包路径别名；若落盘，用生成的
物理目录名，不直接拼接条目键。SDK 验证结构、文件清单、依赖、目标映射和预算，
按声明字节读取，不安装或执行脚本、Skill 或 Checker。

`importPreset` 的 `prepareSource({entry, files}, signal)` 接收已改写的定义：
模板 proposer/reviewer/checker 已改成目标资产 ID，路径附件仍为同条目文件。
内容准备适配器把它们编码成该 Runtime 所需的 Source；Checker 定义由
Runtime 在同批中的操作位置冻结，不把包内键冒充 `CheckerRef`。优先使用不可变
CID；若用 IPAB 逻辑路径，必须固定至冻结，不能传本机文件路径。上传清理由宿主负责。

已有小队必须提供观测世代。新小队先完成校验与内容准备，再独立建队。
每次仅提交一个 `role.put → checker.put → template.put → wiki.put` 写批，
全部 `expectedRef:null`。失败检查 `error.preset`；确定未提交时保留新建空队，
提交不明须按已知队号与请求 ID 对账，不重建、不重传、不补偿删除。

## 在独立仓库运行示例

使用 Node `24.14.0` / npm `11.9.0`：`npm ci`、`npm run build`，再分别运行：

| 命令                       | 可观察结果                                                                                                                                       |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `node examples/cli.mts`    | 建队、单批导入、固定导出、创建及激活、组合等待、流式读交付物。不确认或提交 ID 不符时不提交评审；显式测试确认后按真实门禁写入，并用安灯修订处置。 |
| `node examples/widget.mts` | 只读白名单桥接输出脱敏状态和计数；纯运行变化不重读任务；同值重连重建。拒绝工作区筛选、策略、正文和写；撤权后清理旧视图，卸载释放监听。           |

示例确认仅用于替身，不是默认同意。真实 CLI 应按 `taskId/stageId/submissionId/gateId`
核对确认，并为拒绝传入原因；不把待办消失当共识。真实 Widget 要在可信桥接处
重新验权与脱敏，前端只消费获准投影。真实传输、持久去重、原子提交及恢复
须待 #4 / #5 联调；替身只验证客户端控制流和协议约束。
