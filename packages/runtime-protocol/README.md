# @silvermoon-ai/runtime-protocol

此私有 ESM 包提供 [Runtime Protocol](../../docs/silvermoon-runtime-protocol.md) §1 的 72 个动作：01–08 小队/公告、09 批次、10–26 资产/Wiki、27–45 标签/任务、46–58 阶段/提交/交付物、59–63 Worker 回路、64–69 Adapter/策略/执行、70–72 观测。注册表 `actions[method]` 提供编号、来源章节、作用域、读写属性、主体、入批域/级别、成功通道、Schema、适用错误和上下文限制。只有 `squad.list`、`squad.create`、`adapter.list`、`adapter.get` 是 Home 动作；其余强制顶层 `squadId`。

在仓库根执行 `npm ci`、`npm run build` 后，workspace 消费端可直接按包名导入（不需要源文件别名）：

```js
import { checkRequest, checkResponse } from "@silvermoon-ai/runtime-protocol";

const id = "01952cb3-4272-7fc2-8daa-45c5db338942";
const input = {
  jsonrpc: "2.0",
  id,
  method: "squad.list",
  params: { page: { limit: 20, cursor: null } },
};
const request = checkRequest(input); // ok: true
if (request.ok) {
  checkResponse(request.value, {
    jsonrpc: "2.0",
    id,
    result: { items: [], next: null },
  });
}
checkRequest({ ...input, params: { page: { limit: 20 } } });
// issue.rule: schema.required；issue.path: /params/page/cursor
```

检查器从 `unknown` 读取 JSON 数据，不补默认、不改输入；失败返回稳定的 `rule` 和 JSON Pointer，不自动生成 RPC 错误。`Params<M>`、`Request`、`Result<M>` 从动作 Schema 推导。网络入口还需在解析前限制大小、深度和频率，不传入 JS Proxy 或其他会执行代码的对象。

一致性测试使用[独立 72 动作向量](test/fixtures/actions.ts)和可供非 TypeScript 实现复用的[纯 JSON 线向量](test/fixtures/wire.json)。

1. `checkRequest` 校验信封和业务结构，接受 8-4-4-4-12、版本 7、RFC 变体的 UUID（大小写均可）。正常响应逐字回显请求 ID；无 ID 的通知不执行且不响应。`checkProtocolError` 校验标准错误及不可关联的 `id:null`。`checkResponse` 按原请求选择成功分支或业务错误。
2. `checkCaller` 单独消费**可信**认证与派发事实。由服务端提供 `authorize`，按方法、资源、过滤条件和数据投影返回准许/拒绝；没有事实返回 `context.required`，不是准许。它不负责认证、脱敏、检查用户确认真实性或持久化授权。`checkTagValue` 对照当前定义验证标签值；定义更新覆盖旧绑定、目标存在、所属快照及可见性由 Runtime 核实。
3. `checkTransport` 返回各输入请求的独立结果，不是事务；`matchResponses` 处理非空响应数组，输出请求顺序下的 `matched` 与独立的 `unassociated`。重复、陌生 ID 导致关联失败；未收到响应的请求以 `transport.missing` 标记。不假定数组能够复用独立流。
4. `batch` 只接收一个小队、一个域，Core/扩展分别允许 22/23 种子操作。子项不得重复指定路由、世代、快照或携带自己的信封。纯读 Core 仅 `latest`；扩展可 `fixed`。写批必须有写、分页从首项开始且不可续页。同一资产不能重复写删；如 `tag.create → tag.set → tag.get`，标签定义和目标关联是不同资产。`results` 按输入位置对应；明确错误不含部分结果，`COMMIT_UNKNOWN` 不代表回滚。真实临时视图、数据依赖和原子性由 Runtime 确保。
5. `responseChannel` 选择 JSON、文件或 SSE。文件只校验独立元数据 `path/size/offset/length`（Wiki 另有 `ref`），字节不进入 JSON。`bytes` 候选要求请求范围完整匹配，不自动截短；`all` 允许零字节。相对路径按 `/` 分段，不接受绝对、盘符、UNC、空段、反斜杠、`.`、`..` 或 NUL；不替代服务端链接、权限和真实大小检查。
6. `checkEvent` 校验已解帧的 `{event:"bundle",data:{cid}}` 或 `{event:"runtime",data:{runtimeId,rev}}`。`cid` 只比较相等；`rev` 对应同实例的 `executionRev`，换实例重新拉取。注释保活不产生事件；重连时两域各初始化一次；无跨域顺序、历史重放、订阅 ID 或 JSON 成功回执。`checkEvent` 不实现连接或重连。

成功响应与批槽都会核对请求和返回中可直接对应的目标 ID；例如同一阶段读取提交 1、2 的批次不能按 2、1 返回。已有小队的协作/扩展写入（含写批）成功时须保留请求世代；`STALE` 错误仍可披露当前世代。

## 写入时间与幂等

`uuidTime` 提取前 48 位 Unix 毫秒；`checkTime` 对写入使用调用方显式提供的 `nowMs/ttlMs/futureSkewMs`。未来差等于偏差可接受，年龄等于 TTL 即 `REQUEST_EXPIRED`；纯读忽略时效。无默认 TTL。以下是交由 Daemon 实现的状态契约，不是本包对持久状态的模拟：

| 已通过时效和权限复核的重试事实                                  | Daemon 行为                        |
| --------------------------------------------------------------- | ---------------------------------- |
| 相同 Home、稳定主体（Worker 加派发）、规范化 ID，方法或参数不同 | 拒绝，不另执行                     |
| 同键同参，在途 / 已完成 / 提交不明                              | `BUSY` / 原回执 / `COMMIT_UNKNOWN` |
| 同键同参但换连接                                                | 仍按同一持久键处理                 |
| 不同 Home、主体或 Worker 派发                                   | 不复用原主体的回执                 |
| 写批重试、超时或断连                                            | 整批只用一个原 ID；不改世代重放    |

## 未决清单（provisional，待评审确认）

与导出的 `pendingDecisions` 一一对应。候选字段必填；以下不代表与 Core、IPAB 或真实传输已互通。

| ID                  | 影响与当前候选                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | 确认方和退出条件                                                         |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------ |
| `wire-errors`       | P §2.4、§4；按 `businessCodes` 将业务名映射至 -32010…-32018。`details` 为空、`STALE` 的已披露版本/原因或批子项 `{index,code}`；未知 Core 码报未登记，不改写输入。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | 协议评审/Core 确认整数、详情和扩展码，更新成对向量。                     |
| `retry-and-limits`  | P §2.2–2.5、§4；规范化、TTL、偏差、批大小、分页和 Range 上限不写死；仅安全整数及结构下限。24 小时是建议而非默认。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Home/Runtime 确定策略、规范化与配额，并验证持久回执。                    |
| `read-and-slots`    | P §2.3、§4；Core 读取 `{generation,rev,value}`，扩展 `{generation,bundleCid,value}`，03 独立读已含版本；批内只返回业务值。无值 Core 写为 null，有值写可用同批查询值或 null。世代暂用 UUIDv7，修订用非负安全整数，提交 ID 用正整数。                                                                                                                                                                                                                                                                                                                                                                                                                                | 协议评审/Core 确认版本编码、包装、查询和值槽。                           |
| `core-views`        | P §2.3、§5–8、§10–11；Gate 用 `review:reviewer`、`check:checkerRef/params`、`dependency:taskId/statuses`。TaskSummary 用 `id/title/status/currentStageId/priority/tags/blockers`；StageView 含 `stageId/proposer/contractRev/currentSubmissionId/consensusRev/gates`；Submission 用 `submissionId/previousSubmissionId/summary/status/reviews`。Execution 用 `id/taskId/stageId/kind/status`，详情加时间、判别结果和诊断。FileEntry/Change 用 `path/kind`（Entry 加 `size`），blocker 用 `kind/summary`（70 用 `kind/count`），diagnostic 用 `code/message`。空修订、前驱、活动阶段或时间用 null，终态、评审、派发等候选枚举见 `src/schema.ts` 与 `src/views.ts`。 | Core/Runtime 逐字段核对 DTO、未开始/空态与诊断投影，更新 Schema 和测试。 |
| `assets`            | P §2.3、§2.7、§4；RoleInfo 是 `id/title/description/promptPath/skills/files`，TemplateInfo 是 `id/title/stages/files`，CheckerInfo 是 `id/title/entry/parameters/files`。冻结引用暂用 `role:`、`template:`、`checker:`、`wiki:` 区分，CID 是非空不透明值。                                                                                                                                                                                                                                                                                                                                                                                                         | IPAB/Runtime 确认存储编码、路径授权和资源清单。                          |
| `adapter-discovery` | P §3、§9 与 ACP Profile；发现状态 `unprobed/available/unavailable`，小队列表运行状态另可 `unloaded`；模型列表为 `id/name`，选项为字符串/布尔分支，无法发现时 null。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Runtime 用真实 Adapter 验证投影，不推断 ACP 模型目录。                   |
| `channels`          | P §2.2–2.3、§11；按上文验证文件元数据与范围，不定义 SSE/文件握手或流复用。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | 协议评审/Runtime 确认握手、关联及字节边界。                              |
| `integration`       | P §2.6–2.7、§4、§13 与 ACP Profile；IPAB 私有路径、冻结、CAS、真正原子发布、隔离/恢复和 Observer 正文属于后续；立即执行、复合编排、线程/进程、卸载策略未开放。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | IPAB/Core/Runtime 另审并验证真实副作用与恢复。                           |

不实现 Daemon、Core、Runner、Checker、数据库、IPC/HTTP/MCP、流服务、ACP Client、SDK/Preset/wait、Widget、CLI、安装升级卸载或发布。
[ACP Profile](../../docs/silvermoon-acp-profile.md) 采用官方 ACP v1 字段和消息顺序；
Runtime 的必填、UUIDv7 规则不适用于 ACP 的 `session/update`、`session/cancel` 等消息。
ACP 连接、会话或 RPC ID 不代表派发权限。
