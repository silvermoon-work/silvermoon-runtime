# Silvermoon ACP Profile：无人值守 Worker 接入规范

> 2026-12-29 · 设计稿 · 基线为 Agent Client Protocol v1（`protocolVersion: 1`）。本文定义接入要求，不代表已完成实现或兼容性认证。

## 1. 适用范围

Silvermoon 只依赖 ACP 中完成一次无人值守派发所需的能力，不定义新的线协议。原生 ACP Agent 与封装厂商 CLI 或 SDK 的独立 Adapter 使用同一验收标准。下文统称二者为 Agent。

- ACP 的必选行为、字段可选性、错误和消息顺序以[官方规范与 Schema](https://agentclientprotocol.com/protocol/v1/schema)为准。Runtime API 的全必填约定不适用于 ACP。测试时记录采用的官方 Schema 发布版本和 Agent 版本。
- Profile 可以要求特定部署能力，不得改变 ACP 方法含义。基本流程不依赖私有方法、扩展字段或实验性能力；支持更多标准能力不影响兼容性。
- **协议兼容不等于可接受某次派发。** 例如，不能切换模型的 Agent 仍可能符合基础要求，但若无法确认使用了策略要求的模型，则本次派发必须阻塞。

## 2. 责任和信任边界

| 参与方 | 负责 | 不负责 |
|---|---|---|
| Daemon 的 Adapter Manager（ACP Client） | 启动独立进程、协商能力、管理连接、处理反向请求和退出 | 安装、升级或卸载软件包 |
| Squad Runtime | 决定派发资格，传递工作目录，装配上下文和 Worker MCP，落实模型与授权策略，记录执行意图及对账 | 创建用户目录、管理草稿、解析厂商私有输出推断业务成功 |
| ACP Agent | 按约定运行 Harness、管理会话、执行一轮提示、报告更新并响应取消 | 理解 Squad、Stage、Gate 或裁决提交 |
| Worker | 使用 IPAB Skill 处理获准的交付物，提案者自管草稿和暂存，通过 Worker MCP 提交、评审、拉安灯或保存笔记 | 直接改写 Squad 根、管理调度或会话生命周期 |

ACP 是执行通道，不是业务 API。Worker 通过受限工具访问 [Runtime Protocol](silvermoon-runtime-protocol.md)。一条 ACP 连接、一个 `sessionId` 或一个 JSON-RPC 请求 ID 都不是 Worker 凭证。正式机检由 Runtime 调用 Checker，不走本 Profile。

## 3. 最小互操作面

采用 [stdio](https://agentclientprotocol.com/protocol/v1/transports)：Client 启动 Agent 子进程，双向传输 UTF-8 JSON-RPC 2.0，每条消息独占一行。标准输出只写协议消息；诊断写标准错误，不记录凭证。Client 必须在等待请求响应期间持续处理通知和反向请求。

| 方法 | 方向与形式 | Silvermoon 要求 |
|---|---|---|
| `initialize` | Client → Agent，请求 | 每条连接先协商版本、双方能力和认证方式。版本不兼容或未声明 `agentCapabilities.sessionCapabilities.systemPrompt` 时不创建会话，报告不满足 Profile。 |
| `session/new` | Client → Agent，请求 | 提供绝对路径 `cwd`、授权的 `mcpServers` 和完整的 `systemPrompt`，取得 `sessionId`。必须能在没有历史会话时开始工作。 |
| `session/prompt` | Client → Agent，请求 | 至少支持文本内容块。每个会话同时至多一轮在途；最终响应以 `stopReason` 表示停止原因，协议错误单独处理。 |
| `session/update` | Agent → Client，通知 | 按会话接收输出、工具活动和状态更新。不能要求每轮必有文本或按特定格式输出。 |
| `session/request_permission` | Agent → Client，请求 | Client 必须能按策略应答。Agent 不必为每次调用发请求；不得依赖有人现场点击批准。 |
| `session/cancel` | Client → Agent，通知 | 取消指定会话的在途轮次。通知本身无响应，通过原 `session/prompt` 的终态核实结局。 |

这里列的是双方必须能处理的交互，不是要求 Agent 实现全部六个服务端方法。未协商的可选能力不得假定可用。需要认证时遵循 [ACP 认证流程](https://agentclientprotocol.com/protocol/v1/authentication)；部署须预先完成需要人在场的步骤。

### Role Prompt 与会话复用

ACP v1 的 [System Prompt](https://agentclientprotocol.com/protocol/v1/session-setup#system-prompt) 是可选能力；本 Profile 要求支持 `append`，不要求也不使用 `override`。能力值 `{}` 表示支持追加；缺失或 `null` 表示不支持，不能静默降级为普通用户消息。

每次 `session/new`、`session/load` 或 `session/resume` 都传入当前受信任的完整角色指令。以下为请求中的字段片段：

```json
{
  "systemPrompt": {
    "mode": "append",
    "content": [{"type": "text", "text": "你负责架构评审。先核对契约，再报告风险。"}]
  }
}
```

`append` 相对 Harness 内置指令，不是向上一版角色指令追加。角色从 v1 更新到 v2 时，Client 只发送完整 v2，不拼接 v1、差异或历史消息。任务指示、交付物和笔记不提升为系统指令。

仅修改 Role Prompt 不强制重建 Session。直接续聊的 `session/prompt` 不是系统指令更新接口；恢复时 Agent 也可能延迟到下一次重建提示时才应用新版本。成功响应不证明新版已生效，也不会清除历史对话。必须立即传达的业务变更通过 Task Directive 进入下一轮派发上下文，旧执行依据按 Core 规则失效。权限变更始终由 Runtime 执行，不依赖提示词。

## 4. 一次派发

1. Runtime 核对任务版本和权限，记录 `executionId` 及执行意图。按角色绑定、再按小队默认绑定选择 Adapter 与模型；不把启动命令交给 Worker。
2. 每次 Worker Execution 独占一个新 ACP Agent 子进程和 stdio 连接，并重新执行 `initialize`。Runner 经 Client 把非空 `task.workspace` 原样传为会话的绝对 `cwd`，空串使用部署预配的已有起始目录。Runtime 不创建目录。Harness 无法进入目标目录时阻塞派发，不回退。Worker 只能在会话成功启动后初始化项目内容。
3. 本 Profile 要求 `agentCapabilities.mcpCapabilities.http=true`。按 [ACP HTTP MCP 配置](https://agentclientprotocol.com/protocol/v1/session-setup#http-transport) 在 `session/new`、`session/load` 或 `session/resume` 的 `mcpServers` 传入 `type:"http"`、名称、Worker 端点 URL 和派发授权头，绝不注入 Assistant 端点。结束或取消即撤销授权；无法刷新派发身份时重建会话。确认工具授权和模型满足要求后才发提示。`DispatchContext` 只包含业务输入和受控引用，不含凭证。
4. Client 关联本地执行、连接实例、会话和请求，按会话接收更新。`session/update` 中的工具活动是观察记录，不是要求 Client 再次执行工具的指令。不得将原始会话或推理内容转发到看板。
5. `session/prompt` 返回后，Runtime 分别核对执行终态和 Runtime 业务回执。`end_turn` 只说明本轮结束，不表示已经提交、评审通过或任务完成。没有业务回执不能从输出文本补造。笔记由 Worker 自主调用 `note.save`，不是结束条件。

## 5. 可选能力与降级

| 能力 | 使用条件 | 不可用时 |
|---|---|---|
| 历史恢复 | 仅在 `agentCapabilities.loadSession=true` 且上下文仍匹配时调用 `session/load`。回放的更新不算新工作。 | 先核实旧执行已结束，再用 `session/new` 和权威状态重建；有有效笔记时一并注入。 |
| 模型选择 | 优先使用会话返回的 `configOptions` 和 `session/set_config_option`，按实际选项 ID 设置并核对生效值。 | 若可信部署配置已固定且可核实目标模型，可直接使用；否则报告阻塞，不静默替换。 |
| 推理强度、会话选项 | 仅使用 Agent 实际提供的选项。 | 无明确要求则跳过；无法满足强制策略时阻塞。 |
| 用量和费用 | 按 Agent 提供的字段、单位和统计范围记录。 | 标记未知，不填零，不把累计数据逐次相加。 |
| 客户端文件、终端、多媒体、交互界面 | 基础流程不要求，不声明未实现的能力。 | 以文本、受控工作目录及获准工具完成工作；依赖缺失则报告阻塞。 |

**复用会话，不复用进程。** 执行结束或取消时，Supervisor 负责回收该次执行的进程及受管子进程。新进程仅在 Agent 支持跨进程恢复时使用 `session/load` 或已声明支持的 `session/resume`，否则使用 `session/new`。跨小队、世代、任务、角色或 Adapter 不复用会话。授权范围缩小、工作目录变化或绑定不再兼容时，应重建而非继承旧权限。是否支持会话复用不影响恢复正确性。

## 6. 无人值守权限、取消与恢复

- **权限**：Client 只从请求提供的选项中选取符合当前派发策略的选项，优先单次授权；信息不足、范围不明或需要人工确认时拒绝或取消，不自动选择永久允许。取消轮次时以 `cancelled` 结束待处理的权限请求。工具授权不能替代用户对业务门禁的明确确认。
- **隔离**：Agent 可能自行访问文件或启动进程，未声明 Client 文件与终端能力不等于已隔离。部署方须限制进程的目录、环境和工具权限；无法满足派发隔离要求时不得启动。
- **阻塞**：认证失效、依赖缺失或必须交互时，返回可诊断的阻塞原因，不挂起等待终端输入。任务派发因此失败时，Runner 拉安灯交由 Assistant 处置，不自动重派，也不解释为业务驳回。独立的 Adapter 能力查询不触发任务安灯。
- **取消**：任务拉灯时撤销该任务全部在途派发的业务写入授权，对仍可联系的在途轮次发送 `session/cancel`。取消与正常完成竞争时保留已确认的业务事实。收到取消响应不代表资源已可复用。
- **异常**：进程退出、连接中断或超时不证明业务操作失败。Runtime 核对持久化意图、进程身份和外部回执。仍无法确认时通过任务安灯交给 Assistant；未确认终止或可靠隔离的执行保留 `cancelling`，不盲目重派。恢复连接必须重新初始化，不能仅凭会话历史判断可以重试。

## 7. 一致性验收

用受控 Agent 测 Client，用受控 Client 测候选 Agent；另以真实 Adapter 验证一次端到端派发。记录 Profile、Schema、Adapter 与 Harness 版本、实际协商能力和脱敏结果。以下是验收要求，不是已执行的测试报告。

| 场景 | 通过条件 |
|---|---|
| 最小能力 | 声明 `sessionCapabilities.systemPrompt: {}` 和 `mcpCapabilities.http: true`，可建立带 Worker MCP 的会话、执行文本轮次和取消；未声明加载能力时不调用 `session/load`。 |
| 派发隔离 | 不支持 HTTP MCP 时阻塞。Worker 无法调用 Assistant 专属动作；换派发后旧授权失效，无法刷新时不复用旧会话。 |
| 缺少系统指令能力 | 能力缺失或为 `null` 时阻塞派发，不发送业务提示。 |
| 更新角色指令 | 仅修改提示词不强制重建；创建或恢复时只传完整新版，模式为 `append`。即使 Agent 延迟应用，也能在下一轮收到最新 Directive。 |
| 版本或认证不符 | 不发送业务提示，明确报告原因，不等待交互。 |
| 双向通信 | 提示在途时收到权限请求仍能回复，拒绝越权；标准输出无日志污染。 |
| 工作闭环 | 获准 Worker 可经工具提交；仅输出“已完成”且无业务回执时不产生提交。 |
| 取消竞争 | 有待决权限请求时取消，权限请求得到取消结果；已提交事实不回滚，迟到写入被拒绝。 |
| 断连与恢复 | 在业务写入后、提示响应前断开，核实回执，不重复提交。若仍不能确定执行结局则拉灯；失联执行保持 `cancelling`，不提前释放资源。 |
| 同任务并行停线 | 一个 Worker 拉灯后，同任务其他在途轮次也被撤权并请求取消，历史执行和无关任务不受影响。 |
| 会话加载（若声明） | 加载时的历史回放不引发新业务动作；跨世代或授权不匹配时不加载。 |
| 模型与计量 | 指定模型不能确认时阻塞；未报告费用时保留未知。 |

## 8. 官方依据

[初始化与能力协商](https://agentclientprotocol.com/protocol/v1/initialization) · [会话创建与加载](https://agentclientprotocol.com/protocol/v1/session-setup) · [提示轮次与取消](https://agentclientprotocol.com/protocol/v1/prompt-turn) · [工具调用与权限](https://agentclientprotocol.com/protocol/v1/tool-calls) · [会话配置](https://agentclientprotocol.com/protocol/v1/session-config-options)
