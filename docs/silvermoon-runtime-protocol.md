# Silvermoon Runtime Protocol：调用者、动作与行为

> 2026-12-29 · 独立设计讨论稿，非已实现接口。架构基线已确认；下文的方法名、参数、权限划分及异常处理是第一版提案，供逐项讨论。

## 1. 动作总表

按调用者要完成的工作组织，而不是按内部模块拆分。✓ 表示该主体可以请求该动作，仍须通过作用域和当前状态校验；— 表示不开放。Worker 列中的“本次”均指经过认证的派发。Observer 只读，默认只获授权范围内的看板数据。

`Batch` 列表示能否作为顶层 `batch` 的子操作，不能替代主体授权。△ 表示仅允许下文限定的参数形式。

| 编号 | 动作 | Assistant | Worker | Observer | Batch | 用途 |
|---|---|:---:|:---:|:---:|:---:|---|
| 01 | `squad.list` | ✓ | — | ✓ | — | 发现本机可访问的小队 |
| 02 | `squad.create` | ✓ | — | — | — | 创建空小队 |
| 03 | `squad.get` | ✓ | ✓ | ✓ | ✓ | 查看指定小队的基本信息与状态版本 |
| 04 | `squad.setName` | ✓ | — | — | ✓ | 修改小队名称 |
| 05 | `squad.setDescription` | ✓ | — | — | ✓ | 修改小队简介 |
| 06 | `bulletin.list` | ✓ | ✓ | ✓ | ✓ | 查看当前有效公告 |
| 07 | `bulletin.post` | ✓ | — | — | ✓ | 发布全队公告 |
| 08 | `bulletin.remove` | ✓ | — | — | ✓ | 撤下公告 |
| 09 | `batch` | ✓ | ✓ | ✓ | — | 有序原子执行一组 Core 操作或一组扩展操作 |
| 10 | `role.list` | ✓ | ✓ | — | ✓ | 查找可用角色 |
| 11 | `role.get` | ✓ | ✓ | — | △ | 读取角色定义及其 Skills |
| 12 | `role.put` | ✓ | — | — | ✓ | 完整写入角色及其 Skills |
| 13 | `role.remove` | ✓ | — | — | ✓ | 移除角色登记 |
| 14 | `template.list` | ✓ | ✓ | — | ✓ | 查找流程模板 |
| 15 | `template.get` | ✓ | ✓ | — | △ | 查看模板中的阶段、契约和门禁 |
| 16 | `template.put` | ✓ | — | — | ✓ | 完整写入流程模板 |
| 17 | `template.remove` | ✓ | — | — | ✓ | 移除模板登记 |
| 18 | `checker.list` | ✓ | ✓ | — | ✓ | 查找机检包 |
| 19 | `checker.get` | ✓ | ✓ | — | △ | 读取机检包及参数定义 |
| 20 | `checker.put` | ✓ | — | — | ✓ | 完整写入机检包，不授予执行权限 |
| 21 | `checker.remove` | ✓ | — | — | ✓ | 移除机检包登记 |
| 22 | `wiki.list` | ✓ | ✓ | — | ✓ | 枚举目录或按标签递归查询文档 |
| 23 | `wiki.get` | ✓ | ✓ | — | — | 读取指定文档的内容 |
| 24 | `wiki.put` | ✓ | — | — | ✓ | 创建或完整替换指定文档 |
| 25 | `wiki.remove` | ✓ | — | — | ✓ | 删除文档或目录及其标签关联 |
| 26 | `wiki.move` | ✓ | — | — | ✓ | 移动或重命名文档或目录并迁移标签关联 |
| 27 | `tag.list` | ✓ | ✓ | ✓ | ✓ | 枚举标签定义或反查实体的标签和值 |
| 28 | `tag.create` | ✓ | — | — | ✓ | 定义标签类型、说明和约束 |
| 29 | `tag.update` | ✓ | — | — | ✓ | 修改说明或枚举选项 |
| 30 | `tag.remove` | ✓ | — | — | ✓ | 删除标签和全部关联 |
| 31 | `tag.set` | ✓ | ✓ | — | ✓ | 标记实体或设置单个属性值 |
| 32 | `tag.unset` | ✓ | — | — | ✓ | 移除实体上的标记或属性值 |
| 33 | `tag.get` | ✓ | ✓ | ✓ | ✓ | 读取定义并分页查询可见的关联和值 |
| 34 | `task.list` | ✓ | ✓ | ✓ | — | 筛选任务并查看摘要 |
| 35 | `task.get` | ✓ | ✓ | ✓ | — | 查看单个任务的进度和阻塞原因 |
| 36 | `task.create` | ✓ | ✓ | — | — | 建立待办，或由 Assistant 编排并激活 |
| 37 | `task.setTitle` | ✓ | ✓ | — | ✓ | 修改任务标题 |
| 38 | `task.setDescription` | ✓ | ✓ | — | ✓ | 修改任务描述 |
| 39 | `task.setPriority` | ✓ | — | — | ✓ | 调整任务优先级 |
| 40 | `task.setWorkspace` | ✓ | — | — | ✓ | 设置或解除任务工作区绑定 |
| 41 | `task.activate` | ✓ | — | — | — | 将就绪待办投入执行 |
| 42 | `task.deactivate` | ✓ | — | — | — | 暂停任务并撤销在途授权 |
| 43 | `task.close` | ✓ | — | — | — | 无交付关闭任务 |
| 44 | `task.directive.list` | ✓ | ✓ | — | ✓ | 查看任务的全部指示 |
| 45 | `task.directive.post` | ✓ | — | — | ✓ | 追加纠偏要求并使旧工作失效 |
| 46 | `task.stage.list` | ✓ | ✓ | ✓ | ✓ | 查看有序阶段、门禁和共识进度 |
| 47 | `task.stage.insert` | ✓ | — | — | ✓ | 在指定位置插入阶段 |
| 48 | `task.stage.setContract` | ✓ | — | — | ✓ | 更换阶段契约 |
| 49 | `task.stage.setProposer` | ✓ | — | — | ✓ | 更换阶段提案者 |
| 50 | `task.stage.remove` | ✓ | — | — | ✓ | 移除阶段及其提交 |
| 51 | `task.stage.reopen` | ✓ | — | — | ✓ | 显式要求某阶段重新取得共识 |
| 52 | `task.stage.gate.add` | ✓ | — | — | ✓ | 增设评审、机检或终态依赖 |
| 53 | `task.stage.gate.remove` | ✓ | — | — | ✓ | 放宽出口条件并保留已有签收 |
| 54 | `task.stage.submission.list` | ✓ | ✓ | ✓ | ✓ | 查看某阶段的提交历史 |
| 55 | `task.stage.submission.get` | ✓ | ✓ | ✓ | ✓ | 查看指定提交与签收结果 |
| 56 | `artifact.list` | ✓ | ✓ | — | — | 枚举提交中的交付物 |
| 57 | `artifact.read` | ✓ | ✓ | — | — | 按需读取文件内容 |
| 58 | `artifact.diff` | ✓ | ✓ | — | — | 比较同一阶段的两轮交付物 |
| 59 | `task.stage.submission.propose` | — | ✓ | — | — | 以 IPAB 交付物正式提交 |
| 60 | `task.stage.submission.review` | ✓ | ✓ | — | — | 代记用户决定或作角色评审 |
| 61 | `task.raiseAndon` | — | ✓ | — | — | 报告无法继续并请求停线 |
| 62 | `task.resolveAndon` | ✓ | — | — | — | 处置指定安灯并复线 |
| 63 | `note.save` | — | ✓ | — | — | 保存可供重建会话使用的笔记 |
| 64 | `adapter.list` | ✓ | — | — | — | 查看本机已配置的 Adapter |
| 65 | `adapter.get` | ✓ | — | — | — | 查询可用状态、模型及配置选项 |
| 66 | `policy.get` | ✓ | — | — | — | 查看本机运行策略和模型绑定 |
| 67 | `policy.put` | ✓ | — | — | — | 按版本完整替换本机运行策略 |
| 68 | `execution.list` | ✓ | — | ✓ | — | 查看在途工作、资源占用和异常 |
| 69 | `execution.get` | ✓ | — | ✓ | — | 查看执行结果和获准披露的诊断 |
| 70 | `runtime.status` | ✓ | — | ✓ | — | 查看小队运行状态、并发占用和阻塞摘要 |
| 71 | `runtime.attention` | ✓ | — | ✓ | — | 查看待处置的安灯和待用户评审的事项 |
| 72 | `runtime.subscribe` | ✓ | — | ✓ | — | 订阅小队的 Bundle 和本机运行版本 |

**从三条典型路径读这张表：**

- Assistant：`task.create`（`activate=true`）→ SDK 等待需要用户决策 → `task.stage.submission.get` → 阅读交付物 → 用户明确确认 → `task.stage.submission.review`。
- 提案 Worker：收到 `DispatchContext` → 自行准备草稿并按需自测 → 使用 IPAB Skill 写入交付物 → `task.stage.submission.propose`。Runtime 按门禁自动机检。评审 Worker 读取指定提交和差异，调用 `task.stage.submission.review`。
- Widget：`runtime.subscribe` → 按需调用 `runtime.status`、`runtime.attention` 和 `task.list` → 按版本变化刷新相关视图。CLI 和 Widget 使用相同方法，不各自推导业务规则。

## 2. 边界与公共约定

### 2.1 谁提供、谁调用

```text
Assistant / Worker / Observer
       │ CLI、Widget、MCP 等访问层
       ▼
Daemon（每个 Silvermoon Home 一个）
  ├─ IPC 接入、身份认证、Squad 路由、Supervisor、跨 Squad 资源协调
  ├─ Runtime MCP 服务（本机 HTTP，Assistant 与 Worker 独立入口）
  ├─ Adapter Manager（ACP Client）── stdio ── 独立 ACP Agent 子进程
  ├─ Runtime A（绑定 Squad A，独立故障域）
  │   ├─ Runtime API ── Core 实例 ── IPAB Host ── Kernel
  │   ├─ Runner 异步循环 ── RunnerContext ── 内部派发能力
  │   └─ 执行管理、上下文、恢复记录、缓存
  └─ Runtime B …
```

Squad 的唯一标识是系统生成的 `id`（UUIDv7 字符串），全局唯一且不可修改。`name` 用于展示，可修改、可重名，不参与寻址。

一个 Squad 只由一个本机 Home 管理。Squad Bundle 不跨设备同步、不加入共享路径，不提供多机调度或执行权转移。仅使用明确隔离的本机存储；[IPAB 私有路径需求](https://github.com/silvermoon-work/ipab/issues/89) 尚不是已交付能力。Preset 等显式导出的独立资源不等于共享 Squad。

`squad.list`、`squad.create`、`adapter.list`、`adapter.get` 由 Daemon 直接处理，不接受 `squadId`。其余动作每次请求都必须显式提供 `squadId`，值为目标 Squad 的 `id`。Daemon 校验访问权限后路由到对应 Runtime；Worker 的 `squadId` 还必须与派发凭证绑定的小队一致。Daemon 不维护会话级或全局的默认小队。一次请求不能跨 Squad 写入。Runtime 采用线程还是子进程、空闲时何时卸载，暂不写入外部契约。

Assistant、Worker、Observer 是**授权身份**，不是客户端类型。Daemon 从已认证连接和派发凭证确定主体；参数不得自报 `actor`、角色或权限。Worker 只能访问派发允许的任务、上游交付物、角色资产和本次创建的待办。Observer 只有获授权的摘要和脱敏详情，不能读取工作区绝对路径、私有笔记、凭证、原始日志或用户确认原文。订阅、分页和缓存都必须执行同一授权检查。

**Runner 是内部调用者，Checker 是被调用的执行器。** Runner 不持有外部管理员身份；手动操作与自动操作共用授权、任务有效性和资源互斥检查。Checker 只收冻结输入并返回结果，不能自行调用签收接口。Runtime 核实执行身份和提交后才以 `check` 身份写入 Core。

### 2.2 接口与传输

Daemon 的普通调用采用本机 IPC 上的 [JSON-RPC 2.0](https://www.jsonrpc.org/specification)。Windows 使用命名管道，Unix 使用本地套接字；浏览器 Widget 需授权桥接，不默认开放网络端口。订阅和文件传输使用独立的 SSE 和字节流通道，沿用相同的身份和作用域检查。这里的信封约束只适用于 Runtime RPC，不改变进程内 Core ABI 或标准 ACP。

- 请求使用 `{jsonrpc:"2.0", id, method, params}`。读写调用的 `id` 均为客户端生成的 UUIDv7 字符串。`method` 为动作表中的完整名称，`params` 使用具名对象，适用时 `squadId` 位于其顶层。业务动作不接受无 ID 的通知调用；收到通知不执行业务写入，也不返回响应。
- 正常响应原样回显 `id`，且仅含 `result`、`error` 之一。解析失败或无法确定请求 ID 时错误响应使用 `id:null`。协议错误遵循标准错误码；业务错误使用整数 `error.code`、简短 `error.message` 和 §2.4 的 `error.data`。
- JSON-RPC 非空请求数组按标准分别处理和关联响应，不保证执行或返回顺序，不构成事务。Silvermoon `batch` 则是一个有结果的 RPC 请求，共用一个 ID，按 §4 有序原子执行。Runtime 不透传任意 Core 操作。

**Core 映射**：直接对应的 RPC 方法名沿用 Core `type`，共享字段沿用 Core 的类型、枚举和约束。Runtime 消费 `squadId`，把写入的 `generation` 映射为 `expectedGeneration`，从认证上下文构造 `actor`。派发限定的任务和阶段由 Runtime 核实或补齐。角色按 ID 传入，契约、机检包和交付物由可信侧冻结并生成 Core 所需的路径和摘要。客户端不能指定签收身份或调用 `task.stage.submission.check`。Tag 属于 Runtime 扩展，不转发到旧版 Core Tag 接口。

一次用户意图可对应多条 Core Action。涉及多条协作状态变更时使用一个有序、原子的 Core `batch`；需要返回新对象时在批末查询。文件冻结、启动进程、停止进程等外部操作不属于该事务，不宣称可回滚。Runtime 负责记录执行意图并在结果不明时对账。

### 2.3 下文简写

**请求和响应均无可选字段。** 每个对象必须且只能包含所选分支声明的字段，嵌套对象同样适用。缺字段、额外字段、错误类型或未声明的 `null` 均为协议错误。默认值只由 CLI 或 SDK 在发出请求前补齐。`description` 始终是字符串，无描述传 `""`；名称、标题、必需的理由仍须非空。无关联项或无筛选条件传 `[]`，开关显式传布尔值。空串不是 ID、引用或数字的占位符。

| 记号 | 定义 |
|---|---|
| `Changes<字段集合>` | 非空的 `{field, value}` 数组，`field` 决定 `value` 的类型。只修改列出的字段；重复或未知字段拒绝整次更新。`{"field":"description","value":""}` 明确清空描述。 |
| `Filter<字段集合>` | `{field, value}` 数组，按字段类型精确匹配，多项取交集。`[]` 不筛选。`tag` 的值为 `TagFilter`。 |
| `Snapshot` | `{kind:"latest"}` 或 `{kind:"fixed", bundleCid}`，后者只读指定小队的固定快照。 |
| `Plan` | `{kind:"none"}`、`{kind:"template", ref: TemplateRef}` 或 `{kind:"inline", stages: StageSpec[]}`，内联阶段不能为空。 |
| `workspace` | Task 持久化的必填不透明字符串，各阶段共用。非空值由调用方提供为 ACP 可用的绝对目录路径；`""` 表示未绑定。Core 与 Runtime 不探测或创建用户目录。 |
| `squadId` | 除四个 Home 级动作外的公共必填路由参数。每个适用动作的参数表均显式列出该字段。 |
| `T` / `S` / `U` | 分别展开为 `taskId`、`taskId + stageId`、`taskId + stageId + submissionId`。`S` 不隐含当前阶段，`U` 不隐含最新版本。 |
| `generation` | 已有小队的协作和扩展写入须绑定调用方观察到的世代。Worker 从派发中取得，Assistant 从读取结果取得。回滚后旧请求不得自动换世代重放。 |
| `Page` / `Page<X>` | 输入 `{limit, cursor}`，正整数限制条数，首页游标为 `null`；输出 `{items: X[], next: string 或 null}`，末页为 `null`。游标绑定读取版本、排序、筛选和授权范围；失效返回 `CURSOR_STALE`，重新开始，不混页。 |
| `Scope` | `Filter<taskId, tag, workspace>`，仅缩小观察范围，不改变权限。工作区按原字符串精确匹配，`""` 匹配未绑定任务；无读取权限的调用方不能按工作区筛选。 |
| `TagFilter` | `{kind:"present", tagId}` 或 `{kind:"equals", tagId, value}`，按定义类型匹配。 |
| `ExtensionChange` / `ExtensionChange<X>` | 扩展写入返回 `{generation, bundleCid}`，有结果时另含 `value: X`。同样校验调用方观察到的世代，不推进 Core `rev`。 |
| `Change` / `Change<X>` | 协作写入成功返回 `{generation, rev}`，带值时再含 `value: X`。不是存储层 CID；成功表示已发布。 |
| `RoleRef` / `TemplateRef` / `CheckerRef` / `WikiRef` | Runtime 签发的指定小队内的冻结版本引用，按类型校验，不可互换。持有引用不授予读取或执行权限。 |
| `Source` | `{kind:"cid", cid}` 或 `{kind:"ipab", path}`。后者为绑定的 IPAB Host 内的绝对逻辑路径，不是操作系统路径。两者都不代表读取授权。 |
| `StageSpec` | `{stageId, proposer: RoleId, contract: Contract, gates: GateSpec[]}`。`Contract` 为 `{text, attachments: Source[]}`，不是独立资产引用。 |
| `GateSpec` | 评审指定 `reviewer: RoleId` 或 `user`，机检指定 `CheckerRef` 和参数，依赖指定目标任务和可接受终态。 |
| `File` / `Range` | 文件元数据与字节流。范围为 `{kind:"all"}` 或 `{kind:"bytes", offset, length}`，字节偏移非负、长度为正。目录根用 `""`，文件路径非空，拒绝越界、绝对路径及越界链接。 |
| `ResourceRead` | `{kind:"info"}` 或 `{kind:"file", path}`，分别返回详情或文件。 |
| `SnapshotVersion` | `{bundleCid, runtimeId, executionRev}`。`bundleCid` 标识完整 Squad Bundle，只比较相等性；`executionRev` 在同一 `runtimeId` 内随可观察的本机运行状态变化递增，不跨实例比较大小。 |

协作读取返回对应 `generation、rev`；`SnapshotVersion` 记录查询所依据的两个来源版本，仅供刷新判断，不表示跨域原子快照。Core 的世代与修订号保留在业务读写协议中，不进入 SSE 通知。详情中的返回类型描述业务内容，不再重复元数据。`rev`、`taskRev`、`submissionId`、`andonRev` 不能互换。所有本机动作都不得伪造 Core 版本推进。

### 2.4 失败约定

业务错误为 `{code, message, details}`，无附加信息时 `details` 为 `{}`，置于 JSON-RPC `error.data`。`INVALID_ARGUMENT`、`FORBIDDEN`、`NOT_FOUND` 分别表示参数、权限、对象错误；`STALE` 表示业务前置条件已变，返回允许披露的当前版本和原因；`BUSY` 表示资源被占；`UNAVAILABLE` 表示依赖不可用；`COMMIT_UNKNOWN` 表示无法确认写入结果，须先核实。保留 Core 的业务错误码，不能把技术故障当作评审驳回或机检失败。

### 2.5 UUIDv7 与写请求幂等

[JSON-RPC `id`](https://www.jsonrpc.org/specification#request_object) 在标准中只负责关联请求与响应。Silvermoon 另约定将写请求的 `id` 同时用作幂等键和请求创建时间来源，不另加 `requestId`、`timestamp` 或自定义信封。每次新调用生成新 ID；同一次写入重试必须沿用原 ID、方法和参数，跨连接也一样。含写入的 `batch` 整批去重，子操作没有独立 ID。

1. **校验**：校验 UUIDv7 格式、版本和变体。纯读（含纯读 `batch`）不检查时效、不记去重回执。写请求按 [RFC 9562 §5.7](https://www.rfc-editor.org/rfc/rfc9562#section-5.7) 从前 48 位提取 Unix 毫秒时间 `t`。以 Daemon 时间为准，若 `t > now + 允许的时钟偏差` 则拒绝；若 `now >= t + 有效期` 则返回 `REQUEST_EXPIRED`，即使已无回执也不执行。有效期和未来偏差是 Home 级参数；24 小时仅为有效期建议值。
2. **占位**：Daemon 在本机按 Home、稳定的认证主体（Worker 另含派发身份）和规范化 UUID 持久化记录，执行前原子占位，绑定方法及规范化参数。时间戳不证明身份或授权。回执是权威事实，不能仅存于可丢弃索引。
3. **重试**：有效期内先复核访问权限。同键异参拒绝，同键同参在途返回 `BUSY`，已完成则返回原结果或已确定的业务错误，不重新生成对象 ID 或重做写入。提交结果不明返回 `COMMIT_UNKNOWN` 并对账；超时、断连或过期不代表失败，客户端不得自动换 ID 重放。
4. **恢复与清理**：重启后仍按持久化意图核实未决请求。终态回执至少保留至 `t + 有效期`，在途和结果不明的记录不得仅因过期清理。时钟回拨或调整有效期不得使已清理的旧请求重新有效。保障限于同一 Home，不承诺跨设备恰好执行一次。

请求去重只解决重复投递，不判断业务数据是否仍然有效。保留 `expectedTaskRev`、`expectedRef` 等已有业务前置条件和底层 CAS，不新增统一业务版本锁。

### 2.6 状态归属与临时根事务（目标设计）

按领域确定唯一事实来源，不要求所有持久数据使用同一存储：

- IPAB 中正式绑定的 Squad Bundle 是业务事实来源，包含 Core 状态、资产和标签。`bundleCid` 只表示该 Bundle 的根，不是整个 IPAB HEAD。
- Runtime DB（SQLite）是本机运行策略、笔记、执行意图与记录、会话引用和 RPC 幂等回执的事实来源。这些表不可丢弃，不随业务回滚而恢复旧授权。凭证留在系统凭据设施。纯本机写入与其回执使用同一数据库事务。
- 数据库中的派生索引和缓存可丢弃。启动时核对来源子树 CID 与索引格式版本，仅重建缺失、损坏或过期部分，切换前重验来源。重建索引不能恢复丢失的运行记录，也不重放业务请求。

**临时根**：依赖 [IPAB Temporary Root 任务](https://github.com/silvermoon-work/ipab/issues/90)，不假定现有 Host 已实现。Runtime 是正式 Squad 路径的唯一发布者。Core 使用注入的同构根客户端，路径相对于 Squad 根；`commit` 只推进临时 HEAD。临时根不挂在正式树下，不触发正式订阅，不允许发布其间的任何中间结果。

**写入顺序**：同一 Squad 从读取基线到回执落库串行执行，覆盖 RPC、Runner、恢复和回滚。不同 Squad 可并行。读请求只读取已发布的根。

1. SQLite 持久化 `received`，预分配的 ID、输入 CID 与请求绑定。读取正式路径的 `baseCid`，创建同构临时根；创建小队时使用空根和目标不存在条件。
2. Runtime 在临时根内准备契约和交付物，Core 在同一视图核验并裁决，或由扩展模块执行相应变更。取得最终 `candidateCid`，把基线、候选、返回值和待落实的运行记录写为 `prepared`，落库成功前禁止发布。
3. Runtime 以正式路径 `equal(baseCid)`（新建用 `absent`）做一次 CAS。发布前保护候选内容。明确冲突不发布，返回 `STALE`；结果不明则保留记录并阻止后续写入。成功后在 SQLite 事务中落实本机记录、标记 `committed`，才返回结果并放行下一次写入。临时根按 IPAB 生命周期契约释放。无实际变更时跳过发布，仅落库结果。
4. 崩溃恢复先排除旧写者及在途发布，再核对未决记录。`received` 尚未发布。对 `prepared`，在独占写入且不存在外部换根的前提下，正式根等于候选则补记成功，仍为基线则核实候选可用性和请求前置条件后再处理。其他根、写者归属不明或不能排除 ABA 时保持 `COMMIT_UNKNOWN`，不自动重放。候选暂存过期不代表提交失败。完成对账前不得开放该小队写入或调度。

这不是 SQLite 与 IPAB 的跨库原子事务。正式路径 CAS 是业务可见点；回执落库前的崩溃窗口由上述恢复协议覆盖。进程启动、外部副作用仍按 §10 对账。

### 2.7 内容输入

CLI 或 SDK 将本地内容写入 IPAB，再交给 Runtime 一个 `Source`；已有 IPAB 内容无需二次上传。Runtime 仅通过 Host 在调用方获准的范围内读取。直接 CID 必须能核实读取授权；不能核实则拒绝。路径输入在首次执行时按固定 Host 快照解析，同批多个路径共用快照。将解析出的 CID 与写意图绑定后再校验内容、类型及依赖；重试和 CAS 重裁沿用已固定的 CID，不重新跟随可变名称。

提交时将冻结内容纳入 Squad Bundle 的可达树，不依赖原路径长期存在。Wiki 路径和资源内部相对路径属于内容树；草稿由 Worker 隔离管理。任何 API 都不得将调用方提供的字符串当作本机文件读取入口。

下文每项均列出**参数 → 成功返回值**及处理规则。涉及新增枚举、排序和参数形式的内容均为讨论提案，不替代 Core ABI。

## 3. 小队与公告

### 01 `squad.list`

`{page: Page} → Page<{id, name, runtimeStatus}>`。Daemon 枚举可访问的 Squad；不为列表查询启动全部 Runtime。未加载不等于已停止或不存在。

### 02 `squad.create`

`{name, description} → Change<{id, name}>`。Daemon 验证名称与权限后生成 UUIDv7 作为 `id`，调用方不能指定。以目标不存在为条件初始化空小队和新世代，没有可派发任务时保持空闲。后续资源导入是独立请求。

### 03 `squad.get`

`{squadId} → {id, name, description, generation, rev}`。读取指定 Squad 的根信息；不返回任务树或运行配置。

### 04 `squad.setName`

`{squadId, generation, name} → Change`。名称非空，可重名，不改变小队 ID、世代或在途任务版本。

### 05 `squad.setDescription`

`{squadId, generation, description} → Change`。完整替换简介，空串清空。

### 06 `bulletin.list`

`{squadId, page: Page} → Page<{id, text, atRev}>`。按发布版本列出仍然有效的公告。续聊应核对当前全集，不能只追加新公告而遗漏撤下项。

### 07 `bulletin.post`

`{squadId, generation, text} → Change<{bulletinId}>`。文本非空。后续派发与续聊纳入公告，不撤销已派发任务；强制纠偏使用 `task.directive.post`。

### 08 `bulletin.remove`

`{squadId, generation, bulletinId} → Change`。撤下指定公告，不删任务指示，不影响已发布交付物。

## 4. 原子批次与小队资产

小队只管理 Role、Template、Checker 和 Wiki，不接受自定义资产类型。Skill 随 Role 发布，Contract 随 Template 中的 Stage 发布。直接编排任务时也可在 Stage 中提供 Contract。实例化模板时冻结契约和机检包，提案者与角色评审者仅绑定 `RoleId`（小队内的角色 ID 字符串）。`RoleRef` 用于读取特定资源版本和并发控制，不用于锁定任务的执行者版本。

**Checker 指机检资源，Check 指检查行为。** 机检包（Checker Bundle）发布后得到 `CheckerRef`。机检门禁（Check Gate）引用该版本；Runtime 调用它执行一次检查（Check Execution），核验检查结果（Check Result）。

### 09 `batch`

`{squadId, mode, operations: Operation[]} → {generation, rev, results} 或 {generation, bundleCid, results}`。一次请求内完成，不创建事务会话。`Operation` 为 `{method, params}`，列表非空。纯读用 `mode: {kind:"read", snapshot: Snapshot}`；含写入用 `mode: {kind:"write", generation}`，从最新根开始。子操作的参数类型从独立签名中移除 `squadId`、`generation`、`snapshot`，统一继承外层上下文，禁止重复指定、跨小队或嵌套 `batch`。

1. **范围与权限**：纯读和读写混合均限定在一个 Squad 的一个事务域内。仅允许矩阵标记的动作，分为 Core（`squad.*`、`bulletin.*`、`task.*`）和扩展（Role、Template、Checker、Wiki、Tag）。跨域请求在执行前整批拒绝，不自动拆批。逐项按执行位置校验权限和前置条件，不能通过批次扩大 Worker 或 Observer 权限。`runtime.*`、`execution.*`、文件传输均不参加。
2. **有序执行**：从一个固定的 Squad 快照开始，按序在临时视图中执行，后续读取可见前面写入。每项读取结果在其位置冻结，不按最终状态重算。没有条件分支、结果插值或回调。`role.get`、`template.get`、`checker.get` 仅限 `read.kind="info"` 的详情；目录清单使用 `wiki.list`，`wiki.get` 返回字节流，不可入批。含写入的批次要求所有 `page.cursor=null`，分页结果若需续页则拒绝整批，避免签发指向未发布状态的游标。
3. **输入与依赖**：提交前按 §2.7 固定所有 `Source`。模板清单可引用同批此前发布的角色和机检包，Runtime 在该位置校验角色 ID 并解析机检包的冻结引用；不允许前向引用、缺失依赖或把任意结果当参数。同一资产在一批内至多执行一次写入或移除。
4. **提交与结果**：纯读不写入。含写入的 Core 批次由 Runtime 转为一次临时根上的 Core `batch`；扩展批次也仅写临时根。两者都由 Runtime 按 §2.6 发布最终候选。Core 纯读只支持 `snapshot.kind="latest"`；固定 CID 读取仅用于扩展批次。Core 原生结果只含按序排列的查询结果；Runtime 按输入位置还原 `results`，查询返回业务值，写入返回 `null` 或由同批查询取得的业务值。Core 批次外层返回 `{generation, rev, results}`，扩展批次返回 `{generation, bundleCid, results}`。版本取自该批次，不在提交后另读最新根。仅最终发布后通知观察者。
5. **失败**：参数、授权、业务校验失败或明确的 CAS 冲突均不发布任何子项，不返回部分成功。可定位时错误详情含从零开始的 `index` 和原业务错误码；冲突返回 `STALE`。提交结果不明返回 `COMMIT_UNKNOWN`，须对账，不能当作已回滚。已上传的内容不属于回滚范围。

Core 批次按顺序展开为 `kind:"apply"` 或 `kind:"query"`。Runtime 仅在需要时插入内部查询：例如在批末追加 `squad.get` 取得同批的 `generation` 和 `rev`，不向 `results` 增加额外项。`squad.get` 的 `id` 由路由补齐。内部错误位置映射回外层操作。扩展批次保留 `put` 等动作的返回值，不从 Core 查询扩展信息。

例如，原子修改小队名称与简介并读取修改后的结果：

```json
{
  "jsonrpc": "2.0",
  "id": "01952cb3-4272-7fc2-8daa-45c5db338942",
  "method": "batch",
  "params": {
    "squadId": "01952cb3-4270-7fc2-8daa-45c5db338940",
    "mode": {"kind": "write", "generation": "01952cb3-4271-7fc2-8daa-45c5db338941"},
    "operations": [
      {"method": "squad.setName", "params": {"name": "研发小队"}},
      {"method": "squad.setDescription", "params": {"description": ""}},
      {"method": "squad.get", "params": {}}
    ]
  }
}
```

扩展批次示例：先定义属性再赋值，最后读取同批的关联：

```json
{
  "jsonrpc": "2.0",
  "id": "01952cb3-4273-7fc2-8daa-45c5db338943",
  "method": "batch",
  "params": {
    "squadId": "01952cb3-4270-7fc2-8daa-45c5db338940",
    "mode": {"kind": "write", "generation": "01952cb3-4271-7fc2-8daa-45c5db338941"},
    "operations": [
      {"method": "tag.create", "params": {"tagId": "estimate", "type": "number", "description": "", "options": []}},
      {"method": "tag.set", "params": {"tagId": "estimate", "target": {"kind": "task", "id": "t001"}, "value": 3}},
      {"method": "tag.get", "params": {"tagId": "estimate", "filter": [], "page": {"limit": 20, "cursor": null}}}
    ]
  }
}
```

#### Preset：由 Client SDK 编排，不是 RPC 动作

- **导入**：SDK 从 IPAB、GitHub Release、npm 包或本地取得并解析 Preset，不执行包内代码。校验依赖闭包、重写包内 ID、预上传各项内容，Wiki 文档按路径逐个准备 `wiki.put`。再按角色、机检包、模板和可选 Wiki 的顺序提交一个 `batch`。默认所有 `put` 均要求 `expectedRef=null`，冲突不覆盖。超出单批限制就明确失败，不静默拆批。若先创建了小队，确认导入失败后保留空小队并报告其 ID。
- **导出**：SDK 从首次资源读取取得 `bundleCid`。首次读取指定 `snapshot.kind="latest"`，后续资源列表、详情和 Wiki 读取指定 `snapshot: {kind:"fixed", bundleCid}`，只读同一小队的该快照，逐次校验权限；在纯读 `batch` 中只允许在外层指定。快照失效返回 `STALE`，不能退回最新版本。详情须提供文件清单与冻结依赖，SDK 按引用读取文件、改写成包内引用并打包。只导出显式选中的资源及依赖，不含任务、身份、凭据和本机状态。

Runtime 不理解 Preset 格式，不维护仓库或跟踪上游更新。导入后小队不依赖原始来源。

#### 资源读写约定

以下三组接口的列表和详情只返回获授权的内容，Worker 仅限本次派发范围。指定 `read.kind="file"` 时读取冻结版本内的文件。`put` 校验清单、路径和依赖后完整写入，首次登记要求 `expectedRef=null`，替换时须匹配当前版本。`remove` 必须匹配当前非空引用，版本不匹配返回 `STALE`。

`role.remove`、`template.remove`、`checker.remove` 均在同一扩展事务内移除登记并清除该类型、该 ID 的全部 Tag 关联及属性值。任一步失败均不提交。批内后续查询立即可见；保留标签定义、其他目标和历史冻结引用。同 ID 重新登记不继承旧标签。`put` 替换既有资源不删除关联。

### 10 `role.list`

`{squadId, snapshot: Snapshot, filter: Filter<tag>, page: Page} → Page<{id, title, ref: RoleRef}>`。列出可用角色及其当前版本。

### 11 `role.get`

`{squadId, snapshot: Snapshot, ref: RoleRef, read: ResourceRead} → RoleInfo 或 File`。返回角色职责、提示词入口和随附 Skills 清单。

### 12 `role.put`

`{squadId, generation, id, source: Source, expectedRef: RoleRef 或 null} → ExtensionChange<RoleRef>`。校验角色定义和技能入口，将角色与 Skills 一起冻结，不单独授予技能权限。

### 13 `role.remove`

`{squadId, generation, id, expectedRef: RoleRef} → ExtensionChange`。取消角色登记，不改写任务或在途执行。下次派发若无法解析角色则阻止派发并报告原因，不回退到历史版本。

### 14 `template.list`

`{squadId, snapshot: Snapshot, filter: Filter<tag>, page: Page} → Page<{id, title, ref: TemplateRef}>`。列出可用于编排任务的模板及其当前版本。

### 15 `template.get`

`{squadId, snapshot: Snapshot, ref: TemplateRef, read: ResourceRead} → TemplateInfo 或 File`。返回有序阶段、内含契约、门禁配置、角色 ID 和冻结的机检包引用。

### 16 `template.put`

`{squadId, generation, id, source: Source, expectedRef: TemplateRef 或 null} → ExtensionChange<TemplateRef>`。校验阶段顺序、阶段 ID 唯一性、契约内容、角色 ID 和门禁配置，冻结模板与机检包版本，不锁定角色版本。

### 17 `template.remove`

`{squadId, generation, id, expectedRef: TemplateRef} → ExtensionChange`。取消模板登记，不改变已实例化的阶段。

### 18 `checker.list`

`{squadId, snapshot: Snapshot, filter: Filter<tag>, page: Page} → Page<{id, title, ref: CheckerRef}>`。列出可见的机检包及其当前版本。

### 19 `checker.get`

`{squadId, snapshot: Snapshot, ref: CheckerRef, read: ResourceRead} → CheckerInfo 或 File`。返回机检入口、参数定义和文件清单，不执行检查。

### 20 `checker.put`

`{squadId, generation, id, source: Source, expectedRef: CheckerRef 或 null} → ExtensionChange<CheckerRef>`。校验机检包的入口和参数定义后冻结。发布不等于信任，执行前仍须通过执行策略校验。

### 21 `checker.remove`

`{squadId, generation, id, expectedRef: CheckerRef} → ExtensionChange`。取消机检包登记，不撤销已绑定的门禁，也不改变执行信任策略。

#### Wiki 的树形寻址

规范化的相对路径是 Wiki 文档的身份，`""` 表示根目录，仅用于列举。`WikiRef` 绑定小队、路径、条目类型和内容版本，目录引用覆盖整棵子树。写操作在同一快照核验权限和版本；版本不符返回 `STALE`。目录操作须有整个受影响范围的权限，不得部分成功。

### 22 `wiki.list`

`{squadId, snapshot: Snapshot, path, recursive: boolean, filter: Filter<tag>, page: Page} → Page<{path, kind, ref: WikiRef}>`。`false` 只列直接子项，`true` 遍历子树。无筛选时返回目录和文档；按标签筛选时只返回匹配文档，不因父目录未命中而跳过子树。先鉴权和筛选，再按路径排序分页。空根返回空页。

### 23 `wiki.get`

`{squadId, snapshot: Snapshot, path, range: Range} → File`。读取快照中指定文档，文件元数据含 `WikiRef`。目录使用 `wiki.list`。编辑副本由客户端准备。

### 24 `wiki.put`

`{squadId, generation, path, source: Source, expectedRef: WikiRef 或 null} → ExtensionChange<WikiRef>`。`null` 仅允许新建，替换要求匹配当前文档引用。自动创建缺失的父目录，拒绝文件与目录冲突。替换不改变标签关联。

### 25 `wiki.remove`

`{squadId, generation, path, expectedRef: WikiRef} → ExtensionChange`。删除文档或整个目录子树，在同一提交中清除所有受影响文档的标签关联，保留标签定义。禁止删除根目录。

### 26 `wiki.move`

`{squadId, generation, fromPath, toPath, expectedRef: WikiRef} → ExtensionChange<WikiRef>`。源引用须匹配，目标必须不存在。禁止移动根目录、覆盖已有条目或将目录移入自身子树。自动创建缺失的父目录。复用源内容 CID，返回新路径的引用。按完整路径段替换子树内文档的标签关联前缀，保留属性值；路径和标签在同一次根 CAS 中生效。批内后续查询立即看到新路径。

**同一 Bundle，分区维护。** Core 维护 `squad.json` 和 `tasks/`，Runtime 解释并维护 `assets/` 和 `tags/`。双方只在临时根中改动自己负责的路径，保留其他内容。仅 Runtime 发布正式根，冲突按 §2.6 处理。扩展读取返回 `generation、bundleCid`。导入 Preset、发布资产或修改标签实际改变内容时，完整 Bundle CID 变化，触发刷新，但不推进 Core `rev` 或本机 `executionRev`。

## 5. 标签与任务

Tag 是小队级的外部元数据，不属于 Core。标签定义和关联由 Runtime 单向维护；创建实体和设置标签分别提交，后者失败可单独重试，不回滚实体。标签不会改写终态任务、产生资产新版本或参与派发、共识和优先级裁决。

`Target` 为 `{kind, id}`（`kind` 取 `task`、`role`、`template`、`checker`）或 `{kind:"wiki", path}`。前者按实体 ID、后者按规范化文档路径关联，不绑定版本。目录仅用于组织文档，不直接打标签。Wiki 移动和删除维护已有关系的完整性，不会自动给新文档分类。

| `type` | `tag.set` 的 `value` | 约束 |
|---|---|---|
| `flag` | `true` | 持久化为 `true`；取消标记用 `tag.unset` |
| `string` | 字符串 | 空串是有效值 |
| `number` | 有限 JSON 数字 | `0` 是有效值 |
| `enum` | 字符串 | 必须属于定义的 `options` |
| `date` | `YYYY-MM-DD` | 有效公历日期，不含时间和时区 |

`TagDefinition` 为 `{id, type, description, options}`。每个目标对每个标签至多有一个值。不存在关联才表示未设置；`null` 不是值。不同类型之间不隐式转换。

每个标签独占 `tags/<tagId>.json`，例如 `tags/severity.json`：

```json
{
  "id": "severity",
  "type": "enum",
  "description": "严重程度",
  "options": ["low", "medium", "high"],
  "bindings": { "task": { "T001": "high", "T002": "medium" } }
}
```

`bindings` 按目标类型和键（ID 或 Wiki 文档路径）分组，是唯一持久化关联来源。Runtime 按需构建目标到标签和值的反向索引，按小队和 `tags/` 目录 CID 缓存。跨对象查询在同一 Bundle 快照内合并标签与实体，先校验可见性、筛选，再排序分页；游标绑定快照和授权范围，不通过计数泄露隐藏关联。目录不存在表示尚无标签，读取失败不能当作空目录。

### 27 `tag.list`

`{squadId, query, page: Page} → Page<TagDefinition> 或 Page<{definition: TagDefinition, value}>`。`query` 为 `{kind:"definitions"}` 时只列可见定义；为 `{kind:"target", target: Target}` 时先核验读取权限，只返回已设置的标签及其值。

### 28 `tag.create`

`{squadId, generation, tagId, type, description, options} → ExtensionChange<{tagId}>`。校验 ID 为安全的单个文件名组件，小队内不可重复。仅 `enum` 必须提供非空且无重复的字符串选项列表，其他类型必须传 `options: []`。初始关联为空。

### 29 `tag.update`

`{squadId, generation, tagId, changes: Changes<description, options>} → ExtensionChange`。ID 和类型不可变。空串清空说明；仅枚举可替换选项，须满足创建约束且覆盖全部已绑定值，否则整次拒绝。

### 30 `tag.remove`

`{squadId, generation, tagId} → ExtensionChange`。删除该标签文件及全部关联，不修改目标实体。

### 31 `tag.set`

`{squadId, generation, tagId, target: Target, value} → ExtensionChange`。核验定义、目标、权限及值，按目标写入或替换单值；相同值幂等。Assistant 可标记终态任务。Worker 仅能给本次派发新建的待办设置已有标签，不能标记其他任务或资产。

### 32 `tag.unset`

`{squadId, generation, tagId, target: Target} → ExtensionChange`。幂等移除指定关联，保留定义和其他目标的值。

### 33 `tag.get`

`{squadId, tagId, filter: Filter<kind, value>, page: Page} → {definition: TagDefinition, bindings: Page<{target: Target, value}>}`。读取单个标签，按给定条件精确筛选，只返回有权查看的关联。

### 34 `task.list`

`{squadId, scope: Scope, filter: Filter<status, priority, blocked>, page: Page} → Page<TaskSummary>`。按有效优先级从高到低、同级按稳定任务 ID 排序。摘要含 ID、标题、生命周期、当前阶段、优先级、标签和阻塞摘要；不取历史文件。`blocked` 是投影而非生命周期。

### 35 `task.get`

`{squadId, T} → {task, currentStageId, blockers, activeExecutions}`。组合 Core 事实与本机执行摘要。区分等待签收、依赖不可满足、安灯、缺少模型和资源暂不可用。Worker 的可见范围由本次派发决定。

### 36 `task.create`

`{squadId, generation, identity, title, description, priority, workspace: string, plan: Plan, activate: boolean} → Change<{taskId, status}>`。`identity` 为 `{kind:"auto"}` 时由 Runtime 分配 ID，或用 `{kind:"specified", taskId}` 指定。`activate=true` 要求非空编排；依次完成创建、设置、绑定、加门禁，最后按需激活。任一步失败均不留下半成品。需要分类时，取得 `taskId` 后单独调用 `tag.set`。Worker 只可报出普通优先级的 backlog，必须传 `workspace=""`，不能编排或激活。

### 37 `task.setTitle`

`{squadId, generation, T, title} → Change`。修改标题不使在途提交失效。Worker 仅可修改本次派发新建且仍为 backlog 的任务。这四个任务字段写入均拒绝终态任务。

### 38 `task.setDescription`

`{squadId, generation, T, description} → Change`。空串清空描述。实际变更使在途提交失效。Worker 限制同 `task.setTitle`。

### 39 `task.setPriority`

`{squadId, generation, T, priority} → Change`。取 `urgent`、`high`、`normal` 或 `low`，不使在途提交失效。

### 40 `task.setWorkspace`

`{squadId, generation, T, workspace: string} → Change`。`""` 解除绑定。原样保存，不探测目录。实际变更由 Core 推进 `task.rev`，使旧执行基础失效。Runtime 不创建、合并或清理 Git 工作树。

### 41 `task.activate`

`{squadId, generation, T, plan: Plan} → Change<{status}>`。尚无阶段须选择模板或内联阶段；已有阶段须用 `none` 保持原编排。验证标题与非空阶段，执行共识派生。激活后自动重新调度，不保证立即派发。

### 42 `task.deactivate`

`{squadId, generation, T, reason} → Change<{status, affectedExecutionIds}>`。将 active 退回 backlog，旧提交失效。阻止新派发，撤销相应执行授权并请求取消；成功不代表子进程已经退出。

### 43 `task.close`

`{squadId, generation, T, resolution, reason} → Change<{status, affectedExecutionIds}>`。处置类型为 `resolved-in`、`duplicate-to`、`wont-fix` 或 `obsolete`，前两种带 `refTaskId`。关闭不是完成，不伪造共识；依赖是否满足由目标 Gate 决定。

### 44 `task.directive.list`

`{squadId, T, page: Page} → Page<{id, text, atRev}>`。按追加顺序返回任务指示。任务指示没有撤销动作，不能用撤下公告代替。

### 45 `task.directive.post`

`{squadId, generation, T, text} → Change<{directiveId}>`。对非终态任务追加指示并更新执行版本。Worker 在旧基础上提交时得到 `STALE`；不能替它静默接受新要求后重提。

## 6. 阶段与门禁

### 46 `task.stage.list`

`{squadId, T} → StageView[]`。按契约顺序返回阶段 ID、提案者、契约版本、当前提交、共识版本及各 Gate 状态。区分尚未签收与当前允许签收；不附交付物正文。

### 47 `task.stage.insert`

`{squadId, generation, T, stageId, proposer: RoleId, contract: Contract, position, gates: GateSpec[]} → Change<{stageId}>`。`position.kind` 为 `start`、`end`、`before` 或 `after`，仅后两种分支须带 `position.stageId`。先冻结契约和机检包，再把插入和添加门禁放入同批；插入点之后的阶段失效。

### 48 `task.stage.setContract`

`{squadId, generation, S, contract: Contract} → Change`。Runtime 冻结契约并填入 `contractPath` 和 `contractDigest`。变更阶段及下游须重新取得共识，不把历史提交当作新契约的交付。

### 49 `task.stage.setProposer`

`{squadId, generation, S, proposer: RoleId} → Change`。更换提案角色 ID 时，本阶段及下游须重新取得共识。仅更新同一角色的 Prompt 不调用本动作。

### 50 `task.stage.remove`

`{squadId, generation, S} → Change<{status}>`。移除阶段及其门禁和提交，后续阶段失效。active 不能删至零阶段；可能立即完成任务。若只是替换末阶段，应先插入再删除，不能先删后补。

### 51 `task.stage.reopen`

`{squadId, generation, S, reason} → Change`。显式使本阶段及下游失效，保留旧提交供比较。Runtime 根据新的工作依据决定是否复用会话。

### 52 `task.stage.gate.add`

`{squadId, generation, S, gate: GateSpec} → Change<{gateId}>`。评审指定 reviewer，机检指定冻结机检包引用和参数，依赖指定目标任务和可接受终态。Runtime 解析资产，Core 检查环及前置条件。收紧要求使本阶段及下游失效。

### 53 `task.stage.gate.remove`

`{squadId, generation, S, gateId} → Change<{status, consensusRev}>`。不丢弃当前提交及已有签收。移除后若剩余条件满足，可能直接达成共识。迟到的被删门禁回调不得落账。

## 7. 提交与交付物

### 54 `task.stage.submission.list`

`{squadId, S, page: Page} → Page<SubmissionSummary>`。按提交版本升序返回 ID、前驱、摘要、状态和签收摘要；不展开所有文件。版本链只在本阶段内有效。

### 55 `task.stage.submission.get`

`{squadId, U} → SubmissionView`。按精确身份返回摘要、状态、前驱和按 Gate 关联的签收结论。Observer 看脱敏结果；不得用当前门禁反推旧提交当时的结论。

### 56 `artifact.list`

`{squadId, U, path, page: Page} → Page<FileEntry>`。从该轮冻结交付物根列目录，`path=""` 表示根目录。每项含相对名称、类型及可用的大小信息。

### 57 `artifact.read`

`{squadId, U, path, range: Range} → File`。按范围读取该轮文件，不从可编辑草稿或当前工作区回读。若指定版本不存在，不自动改读最新版。

### 58 `artifact.diff`

`{squadId, S, base, toSubmissionId, path, page: Page} → Page<FileChange>`。`base` 为 `{kind:"previous"}` 或 `{kind:"specified", fromSubmissionId}`；选择前驱且目标为首轮时，以空目录为基线。返回新增、删除及修改路径，正文按需读取。禁止跨阶段拼接版本链。

## 8. Worker 工作循环与人工干预

**调用场景**：Runtime 主动派发，Worker 不领任务、不启动自身，也不负责恢复进程。提案者自行管理草稿并通过 IPAB 提供交付物；评审者只读取冻结交付物。无法继续且需要业务决定时才拉安灯。提案者和评审者都可以在取得关键结论、遇到阻塞或准备交接时主动调用 `note.save`，无需等到执行结束。

### 59 `task.stage.submission.propose`

`{squadId, generation, source: Source, summary, expectedTaskRev} → Change<{submissionId, status}>`。任务、阶段和角色来自本次提案派发。Worker 提供 IPAB 路径或 CID；Runtime 按 §2.7 校验授权并固定 CID，核对工作基础后由可信侧生成 Core 的 `artifactPath` 和 `artifactDigest`，不接受本地路径或自报摘要。只有 Runtime 发布正式根成功才形成 Submission。`STALE` 时 Worker 保留成果，核实变化后再决定如何返工，不得自动换版本重提。

### 60 `task.stage.submission.review`

`{squadId, generation, U, gateId, decision, reviewAs} → Change<{submissionStatus, consensusRev}>`。`decision` 为 `{kind:"approve", comment}` 或 `{kind:"reject", reason}`，无评论传 `""`，驳回理由非空。Runtime 将 `decision.kind` 展开为 Core 的 `decision`，将对应的 `comment` 或 `reason` 置于同级。`reviewAs` 为 `{kind:"worker"}` 或 `{kind:"user", confirmation}`，须与已认证主体和门禁匹配，不用于授予权限。Runtime 据此核实并填写 `via=role` 或 `via=user-proxy`。Worker 必须与派发、角色及提交一致；Assistant 仅能代签 `user` 门禁，批准或驳回均须附用户明确确认。拒绝立即结束本轮，不影响历史提交。禁止传入自选的 `via`。

### 61 `task.raiseAndon`

`{squadId, generation, expectedTaskRev, reason} → Change<{andonRev}>`。对外仅当前派发的 Worker 可调用；Runner 通过内部 `RunnerContext` 报告派发或执行异常。二者均经 Core 对当前任务和阶段裁决。安灯属于 Task，不是 Execution 状态。停线覆盖该任务的所有在途执行，其他独立任务继续运行，详见 §10。

**Andon 是异常介入入口，Assistant 是第一处置人。** Worker 和 Runner 报告事实与阻塞原因，不直接向用户求助。Assistant 通过 `runtime.attention` 发现安灯，核查任务、执行和提交记录；在授权内能处理的自行处理，只有缺少权限、信息或需要用户决策时才向用户说明影响和可选方案。用户评审门禁属于正常流程，仍须明确确认，不能由解除安灯代替。

### 62 `task.resolveAndon`

**仅 Assistant 可用。** 只在 `/mcp/assistant` 注册此工具。Worker 端点不列出也不接受调用；直接 RPC 同样校验认证主体。Runner 只能拉灯，不能复线。除 `task.close` 终止任务并清除安灯外，其他动作均不得隐式清灯，包括停用再激活、阶段调整和批量操作。安灯中的 `stageId` 记录故障发生时的阶段，不要求该阶段仍存在。

`{squadId, generation, T, expectedAndonRev, reason} → Change<{status}>`。仅 Assistant 可在处置后说明原因并解除指定版本的安灯。Runtime 先核实停线涉及的全部执行：仍有未终止且未可靠隔离的执行、资源不能安全复用或副作用尚未核实时返回 `BUSY`，不调用 Core。通过后由 Core 校验 `expectedAndonRev`，使停线前未通过的活跃提交失效并重新派生。Runner 根据当前事实调度，不重放旧派发，不恢复旧授权。

### 63 `note.save`

`{squadId, text} → {version}`。Worker 自主决定内容和保存时机，可多次保存，每次完整替换本机笔记。Runtime 从派发凭证确定世代、任务、角色和执行身份，按小队、世代、任务和角色隔离。写入时核验当前执行的写权限并串行更新版本，拒绝已撤销或被接替的执行迟到写入。笔记只进入本机 Runtime DB，也不推进 Core 版本。

**笔记改善恢复质量，不保证恢复正确性。** 不要求最终输出采用笔记格式，也不把保存成功作为提交或评审的前提。缺失、过期或无法读取笔记时，Runtime 仍须根据契约、指示、交付物和签收记录重建工作上下文。

## 9. Adapter 发现与运行策略

**调用场景**：Assistant 用 `task.activate` / `task.deactivate` 控制任务是否参与调度，用 `policy.get` / `policy.put` 管理本机资源与模型策略。Runtime 自动管理调度循环，不要求用户启动或恢复 Runner。

### 64 `adapter.list`

`{page: Page} → Page<{id, name, status}>`。Assistant 在配置小队前枚举 Home 已配置的 Adapter。只读发现，不触发安装、升级、卸载或交互登录。未探测不同于不可用。

### 65 `adapter.get`

`{id, model: string 或 null} → {id, status, capabilities, models, options, diagnostics}`。`null` 查询基础能力，指定模型时查询该模型接受的配置项、类型与可选值，供填写 Binding。仅披露可核实的信息；模型或选项无法发现时相应字段为 `null`，不假定 ACP 提供通用模型目录。诊断不含凭证。实际派发仍以会话协商结果为准。

### 66 `policy.get`

`{squadId} → {version, concurrency, defaultBinding, roleBindings}`。返回指定 Squad 的本机配置，不含凭证。`defaultBinding` 为 `{adapter, model, options}` 或 `null`（尚未配置），`roleBindings` 按角色 ID 映射到完整绑定，无覆盖时为 `{}`。角色绑定整体优先，不跨模型合并。`options` 是模型选项 ID 到字符串或布尔值的映射，`{}` 表示模型默认配置。派发时无可用绑定由 Runner 拉安灯。绑定只进入本机 Runtime DB，不写入 Role 或业务子树。

### 67 `policy.put`

`{squadId, expectedVersion, concurrency, defaultBinding, roleBindings} → {version, concurrency, defaultBinding, roleBindings}`。按 `policy.get` 的版本完整替换，缺字段拒绝，版本冲突返回 `STALE`，不合并旧配置。并发为正整数，`adapter` 为本机已配置的稳定 ID，不能传入启动命令。仅允许受信任的模型选项，不允许覆盖权限策略。派发时先选模型再核对选项，无法满足时拉安灯。缩容不抢占在途工作；切换 Adapter 不复用旧会话。

## 10. 在途工作与恢复

**Task 记录是否停线，Execution 只记录一次执行的实际生命周期。** 结果不明是诊断信息和拉灯原因，不是独立的生命周期状态。`COMMIT_UNKNOWN` 仍是写请求结果不明的 RPC 错误；对账确认提交生效不证明进程已经退出，进程退出也不证明写入失败。

| `status` | 含义 |
|---|---|
| `starting` | 已记录执行意图，正在启动。若确认启动失败且没有遗留执行，可直接转入 `finished`。 |
| `running` | 正在执行 Worker 或 Checker。 |
| `cancelling` | 已决定停止执行，仍在撤销授权、取消或确认隔离。包括失联且无法确认存活情况的执行，不要求取消请求已成功送达。 |
| `finished` | 已确认执行结束或已可靠隔离，不能再影响本次派发。不是业务成功的同义词；隔离不等于确认进程退出。 |

**停线与恢复顺序**

1. 派发或执行失败，或首次对账后仍无法确定执行结局时，Runtime 先阻止该任务的新派发并持久化处置意图。Runner 按原世代、阶段和任务版本请求拉灯。安灯写入本身结果不明时先核实 Core 状态，不能假定已成功或自动重派。
2. 无论是 Worker、Runner 拉灯，还是重启后发现已有安灯，Runtime 都按任务撤销全部在途派发的业务写入授权，将未结束的 Worker 和 Checker 转为 `cancelling`，请求取消并核实结果。已 `finished` 的历史记录不变。重复处理同一次停线不得重复拉灯；预期取消不再引发新安灯。
3. 拒绝已失效派发的迟到写入，不撤销停线前已生效的业务事实。并发提交先成功导致拉灯依据过期时，重新读取任务和回执，不自动换用新版本拉灯。即使任务已终结，旧执行也须清理。
4. 只有确认退出或可靠隔离后才转为 `finished`。仅收到取消回执、撤销 MCP 授权、超时或找不到原连接都不足以证明隔离。仍可能被旧进程访问的资源不得复用。执行记录保留诊断及终止或隔离依据，副作用另行核实。后续证据可以补全诊断，不自动解除安灯。

例如，同一任务已有一轮提案结束、一个评审异常退出、另一个评审失联。任务拉灯后，前两项仍为 `finished`，失联项为 `cancelling`；只有最后一项确认退出或可靠隔离后，才可能满足复线条件。

**调用场景**：看板用 `runtime.status` 查看概况；Assistant 或 Observer 排查积压、查看历史时才用 `execution.list` 分页定位，再用 `execution.get` 查看某次执行的诊断。Worker 不调用执行管理接口。Assistant 通过 `task.deactivate` 停用任务；Runtime 内部撤销执行授权、请求取消并在确认退出后释放资源。对账由 Runtime 自动完成，结果不明时通过 `runtime.attention` 提示人工处理。

### 68 `execution.list`

`{squadId, scope: Scope, filter: Filter<kind, status>, page: Page} → Page<ExecutionSummary>`。列出 Worker 和机检的执行记录。`status` 仅取 `starting`、`running`、`cancelling`、`finished`。查看任务是否停线用 `task.get`。

### 69 `execution.get`

`{squadId, executionId} → ExecutionView`。按执行 ID 返回绑定目标、状态、时间、结果及允许披露的诊断。机检业务结论 `pass/fail` 与超时、异常退出等执行错误分开返回。

## 11. 实时观测

### 70 `runtime.status`

`{squadId, scope: Scope} → {version: SnapshotVersion, squadStatus, activeExecutions, concurrencyLimit, blockers}`。返回授权范围内的运行概况。`activeExecutions` 是范围内在途执行数，`concurrencyLimit` 是小队并发上限，`blockers` 按原因汇总可见阻塞数。`squadStatus` 为 `idle`、`working`、`blocked` 或 `degraded`。不展开任务树、门禁或执行明细，不暴露调度循环生命周期。读取依赖失败不得伪装成空闲。

### 71 `runtime.attention`

`{squadId, scope: Scope, page: Page} → {version: SnapshotVersion, items: AttentionItem[], next: string 或 null}`。只列当前待办，不返回历史通知。每项包含 `kind`、`summary` 和对应定位字段：`user-review` 带 `U` 和 `gateId`，`andon` 带 `T`、`andonRev` 和 `executionIds`（无关联时为 `[]`）。Runtime 按小队、世代、任务及安灯版本关联可见执行记录。配置错误和执行结果不明是安灯原因，不另列重复事项。先鉴权、筛选，再分页。Observer 只能查看脱敏信息。读取不代表确认或签收。

### 72 `runtime.subscribe`

`{squadId} → SSE<BundleEvent 或 RuntimeEvent>`。只推送版本变化，客户端按需拉取视图。同一条 SSE 连接按来源区分两类事件，不传业务对象、差异清单或日志。

```text
event: bundle
data: {"cid":"bafy..."}

event: runtime
data: {"runtimeId":"r1","rev":123}

```

| SSE 事件 | 与快照对照 | 触发条件 |
|---|---|---|
| `bundle` | `cid` 对应 `bundleCid` | 指定小队的 UnixFS 根 CID 改变，包括 Core 提交、资产或标签变更、回滚及外部更新。一次原子批次只看最终根，不按子操作推送。 |
| `runtime` | `runtimeId` 和 `rev` 对应 `runtimeId` 和 `executionRev` | Runtime 实例更换，或 Worker、机检、资源占用、运行策略、故障恢复等本机可观察状态发生实质变化。这里的 `rev` 不是 Core 修订号。 |

Runtime 以 IPAB Host 上该小队路径解析出的根 CID 为准，不以整个工作台的 HEAD 变化为准。若 Host 支持路径订阅，可用它触发核对；否则定期核对根 CID，不能只依赖本进程的写入回调。Token、工具进度、笔记保存、调度心跳和时间流逝不推进运行版本。SSE 保活使用注释，不产生业务事件。

首次连接和重连时，服务端鉴权并登记监听，再各发送一次当前版本，确保初始化期间的更新不会丢失。此后哪个域变化就发哪类事件；两者都变则分别推送，不要求跨域顺序。每条连接每个域只保留最新待发版本，允许合并中间变化。连接关闭即释放订阅资源，无独立退订动作、订阅 ID 或历史重放。

客户端按视图依赖比较版本：Wiki 和资产列表只看 `bundle`，本机策略只看 `runtime`，`runtime.status` 和 `runtime.attention` 关注两者。Client SDK 分别查询并组合展示，不承诺跨域原子快照。拉取期间收到新提示时保留刷新需求，不能把旧响应当作已覆盖后续变化。

#### 条件等待：由 Client SDK 编排，不是 RPC 动作

`wait({squadId, scope: Scope, conditions, timeoutMs}) → {outcome, matched}`。SDK 先订阅，再按条件查询：`need-user` 查 `runtime.attention` 的 `user-review`，`andon` 查同一接口的任务安灯，`task-terminal` 查 `task.list` 的终态，`squad-idle` 查 `runtime.status`。Assistant 同时关注 `andon` 和 `need-user`，安灯不直接通知用户。按原 `scope` 筛选并按需翻页，任一命中即返回匹配事实，不自行推导共识。重连或相关版本变化时重新核实，超时前最后检查一次；读取失败不能伪装成超时。退出时关闭 SSE，不停止任务。只等待当前状态，不保证捕获瞬时事件。

## 12. 内部契约：不加入外部动作表

### Runtime 提供 MCP 服务

Daemon 托管两个逻辑独立的 [Streamable HTTP](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports) 端点，共用 Runtime 的业务实现和授权检查，不调用 CLI。只监听本机回环地址，校验 Origin 和身份；端点路径不替代授权。

- `/mcp/assistant`：只列出并允许矩阵中 Assistant 获准的动作，依其授权访问 Home 或指定小队。
- `/mcp/worker`：仅暴露 Worker 列与本次派发权限的交集。通过 ACP 的 `mcpServers` 注入端点和短期授权头，绑定小队、世代、执行、任务、阶段及角色；评审另绑定提交和门禁。不得把授权值写入提示、URL 或日志。

派发结束、取消或失效即撤销授权。复用会话不能沿用旧派发身份；无法刷新 MCP 配置时重新建立会话。MCP 工具发现与实际调用都要检查授权，包括批内每一项。MCP 的 JSON-RPC ID 遵循 MCP 自身规则；桥接层为每个写意图生成并在内部重试时复用 Runtime UUIDv7，不把 MCP 重连当作同一业务意图的证明。

### Agent Harness 接入：采用标准 ACP

每次 Worker Execution 独占一个 ACP Agent 子进程及其连接。Supervisor 负责执行结束或所属 Runtime 崩溃后的进程回收；未能核实退出或隔离时按 §10 处理。后续派发可恢复会话，但不接管或复用上一轮进程。

无人值守执行的最小能力、权限边界、降级规则和一致性验收见独立的 [Silvermoon ACP Profile](silvermoon-acp-profile.md)。以下只概述 Runtime 的集成职责。

Silvermoon 直接采用 [Agent Client Protocol（ACP）](https://agentclientprotocol.com/protocol/v1/schema)，不另定义 Adapter RPC。Daemon 的 Adapter Manager 作为 ACP Client，按需启动独立的 ACP Agent 子进程。原生支持 ACP 的 Harness 可直接接入；否则由独立软件包适配其 CLI 或 SDK。安装、升级和卸载由外部工具负责。连接使用 [JSON-RPC over stdio](https://agentclientprotocol.com/protocol/v1/transports)，标准输出仅承载协议消息。Runtime API 的全必填约定不改变 ACP 的字段规则。

1. **连接**：通过 [`initialize`](https://agentclientprotocol.com/protocol/v1/initialization) 协商版本、能力和认证方式。只声明实际提供的客户端能力。按 Agent 支持的标准配置机制落实模型绑定；版本不兼容、缺少认证或无法满足指定模型时报告阻塞，不静默换用其他模型或 Adapter。
2. **会话**：每次派发按角色 ID 解析最新 Role 与 Skills，在 Execution 中记录选用的角色 CID，不改变在途执行。要求 Agent 声明 `sessionCapabilities.systemPrompt`。每次创建或恢复会话均用 `append` 发送完整的当前 Role Prompt，保留 Harness 内置指令。仅修改 Prompt 不强制重建会话；记录的 CID 不证明 Agent 已应用新版。需立即传达的业务要求用 `task.directive.post`，在下一轮上下文中注入。仅在支持加载且派发与授权范围仍匹配时加载历史；无法恢复时先核实旧执行，再按权威状态和笔记重建。
3. **执行**：Runtime 将派发上下文装配为输入，通过 [`session/prompt`](https://agentclientprotocol.com/protocol/v1/prompt-turn) 发起一轮工作，接收 `session/update` 通知，以请求响应的 `stopReason` 判断该轮如何结束。`session/cancel` 只请求取消；进程崩溃或连接中断后按已有执行恢复规则对账。
4. **业务边界**：ACP 只承载 Agent 交互。Worker 通过受限工具调用 Runtime API，权限请求由客户端按派发授权和本机策略裁决。会话结束、文本输出或工具进度都不能替代正式提案、评审或安灯。Adapter 不需要理解 Silvermoon 业务对象。

### DispatchContext

`{squadId, executionId, assignment, basis, contract, upstream, feedback, bulletins, directives, cwd: string, note: string}`。Runtime 在启动、续聊或恢复 Worker 前核验派发仍然有效，并主动注入。`assignment` 指明任务、阶段、角色和提案或评审职责；`basis` 固定世代和任务版本，评审还绑定提交与门禁。大文件只传授权引用。续聊刷新公告、指示和失效原因，跨世代必须重建。

Runner 通过 ACP Client 将非空 `task.workspace` 原样作为 `cwd` 传给 Harness，不探测或创建目录。未绑定时使用部署预先配置的已有起始目录，不写回 Task。若无可用起始目录或 Harness 无法进入显式目录，则本机阻塞，不静默回退。会话启动后，项目目录初始化及文件操作由获授权的 Worker 自行完成。

Runtime 自行决定复用或重建 Session，并注入同一小队、世代、任务和角色的最新有效笔记正文；无可用笔记时传 `""`。笔记仅供参考，不能覆盖权威状态、指示或授权。

上下文是派发时的快照，不是权限凭证。需要最新状态时按授权调用 `task.get` 等查询；提交仍须使用实际工作依据的版本，不能用最新版本掩盖过期工作。

### 提案草稿

每个 Worker 配备 IPAB Skill 和职责所需的受限工具。Skill 说明如何读写，不授予权限。提案 Worker 自行管理草稿的创建、编辑、恢复、写入 IPAB 和清理；Runtime 不持有草稿目录。`assignment` 的提案分支携带 `baseSubmissionId: integer 或 null`，首次为空，返工由 Worker 从上次冻结交付物初始化副本，不能覆盖未提交的修改。基线读取失败不得静默改为空白。

Worker 仅向获准的暂存位置写入，不直接改写 Squad 根。提交时通过 Worker MCP 传 `source`，在结果确定前保留来源。评审 Worker 读取冻结交付物，无权代替提案者写入。将内容写入 IPAB 不等于完成业务提交。

### RunnerContext

任务激活、依赖变化或资源释放时，Runtime 自动唤醒 Runner 重新计算可执行工作；无工作时休眠。重启或收到迟到回执时，Runtime 自动核对持久化意图、可验证进程身份、工作区、提交和外部回执。不能只凭 PID 或“Core 没有提交”断定安全重试。无法确认时按 §10 停线处置。

| 能力 | 输入 → 输出 | 规则 |
|---|---|---|
| `getSnapshot` | `() → 调度视图` | 组合最新协作状态、运行策略、在途目标、资源和执行版本。 |
| `dispatchWorker` | `候选工作 + 观察基础 → executionId 或拒绝原因` | 派发前重新核实资格，预占资源、记录意图，再启动 Worker。 |
| `dispatchCheck` | `提交 + 门禁 + 观察基础 → executionId 或拒绝原因` | 锁定具体提交、门禁和冻结机检包；不等待程序执行完毕。 |
| `raiseAndon` | `阶段 + 任务版本 + 失败证据 → 安灯版本` | 派发失败、执行失败或对账后仍不明时立即拉安灯。Runner 不参与提案或签收。 |
| `waitForChange` | `观察版本 + 唤醒期限 + 取消信号 → 唤醒原因` | 状态、资源、计时器或取消触发后重新计算，不重放旧计划。 |

**Runner 不自动重试失败的执行。** 缺少 Role、Skill、Adapter、模型、IPAB 工具、可用工作目录，或 ACP 启动和 MCP 连接失败时记录诊断并拉安灯。正常排队等待资源不是故障。Harness 内部网络重试、RPC 同键去重和 Core 的 CAS 重裁不属于重新派发。

派发前记录预期动作：提案者提交、评审者给出决定，或 Worker 主动拉安灯。结束时核对本次派发的业务回执，不从最终文本推断成功。正常结束却未完成预期动作时拉安灯；若已有有效回执，保留业务结果，不因 ACP 随后异常而重复提交。用户主动停用导致的预期取消不另拉安灯。评审驳回、机检 `fail` 是正常返工；Checker 崩溃、超时等执行故障先核实结果，再按执行失败或未决处理。

Scheduler 根据调度视图计算候选计划；Runner Loop 通过注入的接口执行，不走 IPC。Runner 不保存循环调用栈。Runtime 在派发前持久化执行意图，重启先对账；Supervisor 隔离故障、约束重启频率并协调全机资源。

### Checker

Runtime 仅根据 Check Gate 对冻结的 Submission 自动执行机检，提供只读输入、参数、时限及受控工作区。Checker 只输出业务判定和证据，不取得通用 Runtime 凭证。`pass/fail` 经 Runtime 校验后绑定到原 `submissionId + gateId`；返工时通过 `DispatchContext.feedback` 注入获准披露的失败原因。超时、崩溃、格式错误、摘要不符均属于执行错误，不能代写 `fail`。

## 13. 下一轮需要决策的边界

1. **人工执行**：Assistant 是否需要绕开自动调度请求“立即执行一次”？本稿不开放，若引入也必须经过相同的资源与派发检查。
2. **复合编排**：除了创建、激活、插入等已有组合动作，阶段替换可在同一 Core 批次内先插入再删除；是否还需要其他专用组合动作？
3. **恢复**：如何验证旧执行已可靠隔离、受影响资源可复用以及外部副作用已核实？Assistant 如何提交可验证的处置依据？
4. **观察范围**：Widget 是否需要额外的交付物读取授权？本稿将 Observer 限定为脱敏看板，默认不开放文件正文。
5. **故障域实现**：线程或子进程、遗留 Worker 进程回收、空闲卸载，以及 Daemon 重启后的 Runner 启动策略，需单独推演。
