# Silvermoon CLI：本机 Runtime 入口

使用仓库锁定的 Node 24.14.0 / npm 11.9.0 执行 `npm ci`、`npm run build`，再运行 `silvermoon-cli`（workspace bin 在 npm 执行环境中可见），或直接运行 `node packages/silvermoon-cli/dist/bin.js`。这是独立的新版工具，不读取旧账本，不启动 Daemon，不颁发凭据。

可信启动器提供绝对目录 `SILVERMOON_HOME`、稳定的 `SILVERMOON_PRINCIPAL` 和 Assistant 的 `SILVERMOON_TOKEN`。`--home` 优先于环境变量；只连接该受信 Home 的本机 Unix socket / Windows 命名管道。Windows 要求启动宿主保护 Home 的 ACL，只从受信部署获取目录和凭据。不要将令牌写入历史、文件、参数或日志。`--help`、`-h`、`help <命令>` 和 `--version` 不连接 Daemon。

## 命令

只有 `squad list/create` 和 `adapter list/get` 是 Home 命令，禁止 `--squad`。**其他每条命令**需要明确传 `--squad <UUIDv7>`；`preset import --squad new` 明确表示建队。默认没有小队和会话。要写入小队业务数据，请传读回的 `--generation`；已有队导入亦如此。`policy put` 只接受 `--expected-version`。资产写入必须用 `--create-only`（只新建）或 `--expected-ref`（只替换指定版本）；移动和删除必须用 `--expected-ref`。

| 命令组                                                   | 动作                                                                                                                        |
| -------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `squad`                                                  | `list`, `create`, `get`, `set-name`, `set-description`                                                                      |
| `adapter`                                                | `list`, `get`                                                                                                               |
| `bulletin`                                               | `list`, `post --body <file\|->`, `remove`                                                                                   |
| `role`, `template`, `checker`                            | `list`, `get`, `put --source <file\|->`, `remove`                                                                           |
| `wiki`                                                   | `list`, `get`, `put`（`--source` 或 `--body`），`remove`, `move`                                                            |
| `tag`                                                    | `list`, `get`, `create`, `update`, `set`, `unset`, `remove`                                                                 |
| `policy`, `execution`                                    | `policy get/put`，`execution list/get`                                                                                      |
| `task`                                                   | `list`, `get`, `create`, `set-title`, `set-description`, `set-priority`, `set-workspace`, `activate`, `deactivate`, `close` |
| `stage`, `gate`                                          | `stage list/insert/set-contract/set-proposer/remove/reopen`，`gate add/remove`                                              |
| `directive`, `submission`                                | `directive list/post`，`submission list/get`                                                                                |
| `artifact`                                               | `list`, `read`, `diff`                                                                                                      |
| `status`, `attention`, `review`, `resolve-andon`, `wait` | 概况、待办、代记用户审批、按修订处置安灯、条件等待                                                                          |
| `preset`                                                 | `export --out <新目录>`，`import --from <目录>`                                                                             |

```text
silvermoon-cli adapter list --json
silvermoon-cli task list --squad <id> --scope all --filter active.json --json
silvermoon-cli wait --squad <id> --scope all --condition need-user --condition andon --timeout-ms 60000 --json
silvermoon-cli review --squad <id> --generation <g> --task T --stage qa --submission 3 --gate G --decision reject --confirmation confirmed.md --reason reason.md --json
silvermoon-cli artifact read --squad <id> --task T --stage qa --submission 3 --path report.md --offset 10 --length 20 --json
```

多值参数逐次重复选项名，不使用逗号列表。只有字面选项 `--scope all` 表示全队，且必须单独使用；文件或 stdin 必须各提供一个 JSON 对象，如 `{"field":"taskId","value":"T"}`，不接受字符串 `"all"` 或数组。`--filter` 同样使用一份 JSON 记录，例如 `{"field":"status","value":"active"}`；资产筛选 `--tag` 为标签存在。列表使用 SDK 分页，一次输出全部响应；可用 `--limit` 和 `--max-pages` 控制预算。支持快照的读可用 `--bundle-cid`；范围读取同时传 `--offset` 和 `--length`。`artifact diff` 默认对比上一个提交；`--from-submission` 可指定基准。

### 文本与确认

正文、描述、合同、确认、评语、理由及结构化 JSON 一律使用 UTF-8 文件路径或 `-`，不接受内联文本。每次调用最多一个 `-`，即使 stdin 尚未关闭，也会在任何 I/O 前拒绝多个 `-`。JSON 必须没有重复键，且符合对应[协议结构](../packages/runtime-protocol/README.md)；Source JSON 只能指定受权 CID 或 IPAB 逻辑路径，不是本机文件路径。文件和管道中的文本不会被 trim 或转换换行；Shell 可自行附加末尾换行。

PowerShell：

```powershell
$OutputEncoding = [System.Text.UTF8Encoding]::new($false)
@'
中文 Markdown，保留 `backticks` 与 $value。
'@ | silvermoon-cli bulletin post --squad $squad --generation $generation --body - --json
```

Linux：

```sh
printf '%s\n' '中文 Markdown，保留 `backticks` 与 $value。' |
  silvermoon-cli bulletin post --squad "$squad" --generation "$generation" --body - --json
```

`review` 需要精确匹配当前 task/stage/submission/gate 四元组和非空的用户确认文件。批准可附 `--comment`，拒绝必须提供非空 `--reason`，两者不能混用。不得把待办消失当作共识成立。`resolve-andon` 要求先核实外部副作用及恢复条件，然后明确传 `--expected-andon-rev` 与非空 `--reason`。`wait` 至少选一个条件（`need-user`、`andon`、`task-terminal`、`squad-idle`），必须传 scope 与超时；本地中断不停止任务。

### Preset 与可信发布宿主

官方 format v1 使用 `presets/software-dev` 作为 `--from`；发行资料 `migration-reference` 不进入导入。CLI 导出的 `entries/<序号>/` 可原样作为导入源。不要用可被其他进程并发改写的目录。导入校验已声明文件、路径、预算和依赖，不执行任何内容；已有队只提交一次扩展写批。新队先准备内容，随后建队、提交单批；切勿把批次失败理解为建队失败。

普通读写无需内容桥。导入和 `wiki put --body` 必须由可信发布宿主用私有 fd 3 启动，独立运行时缺少能力会明确失败，不会建队。宿主示例（嵌入已持有私有 Host 客户端的 Daemon 启动器）：

```js
import { createCliLauncher } from "./scripts/launch-cli.mjs";

let launcher;
// 把该回调作为 Daemon 的 publication.authorizeSource。
const authorizeSource = (call, source) =>
  launcher?.authorizeSource(call, source) === true;
// Daemon 就绪后，从同一私有内容宿主取得已授权的、本机 privateContent。
launcher = createCliLauncher({
  home,
  privateContent,
  authorizeAttachment: ({ principal, squadId, bundleCid, templateRef }) =>
    isAuthorizedFixedTemplate(principal, squadId, bundleCid, templateRef),
  report: (code) => process.stderr.write(`${code}\n`),
});
const { child, finished } = launcher.launch({
  principal,
  token,
  argv: [
    "preset",
    "import",
    "--squad",
    "new",
    "--name",
    "demo",
    "--description",
    "about.md",
    "--from",
    presetDir,
    "--json",
  ],
});
// 调用方等待 child 的 close 事件及 finished，不向 CLI 暴露 RootClient。
```

`isAuthorizedFixedTemplate` 是由可信宿主实现的具体授权策略：校验主体、队号与可见的固定快照和模板，不可默认放行。对 `--squad new`，可信宿主签发带 `allowPresetBootstrap: true` 的短时 Assistant grant（还须列出 `squad.create`、`batch` 和所需资产写动作）。它只允许该 grant 首次确认创建的小队，以返回世代发出一个仅含资产 create-only 操作的批次；不会开放新队的其他读写、放宽子动作授权或跨 grant 继承。普通 grant 无此能力。

内容桥只接受受限的清单、字节与精确附件查询；不会执行命令、提供任意路径或操作正式根。没有可验证映射的附件会阻断导出。导出会把所选内容及依赖的正文写在新目录中，可能包含敏感内容；目标父目录必须可信，已有目标（包括空目录）不会用作输出。提交不明时，暂存能力保留至有界租期结束。

## JSON、退出码与恢复

`--json` 的 stdout 为一行 UTF-8 对象：`schemaVersion`（当前为 1）、`command`、`ok`、`squadId`、`requests`、`data`、`error`。`requests` 只列写尝试的原 `method` 和 SDK 请求 `id`。分页结果在 `data.pages`；文件结果为 `{meta,encoding:"base64",content}`；`wait` 返回原事实 `matched` 或正常 `timeout`。错误诊断另写 stderr，默认中文输出不会打印确认、策略正文或原始错误。JSON **成功**结果保留已授权正文，请按敏感数据处理。

写失败时 stderr 保留已知小队 ID、失败请求的方法和原 ID、提交状态与恢复提示。新队 Preset 批次明确未提交时会提示保留已建空队；`error.preset.retainedEmptySquad` 为 `null` 表示 SDK 未确认保留空队，不表示小队非空。建队结果不明时不要推断队号或重新创建；用原请求 ID 对账。

| 退出码        | 含义                                                                        |
| ------------- | --------------------------------------------------------------------------- |
| 0             | 成功，或等待正常超时                                                        |
| 2             | 参数、文件、格式或预算不合法                                                |
| 3             | 明确业务或协议拒绝，例如 `STALE`、`BUSY`、`REQUEST_EXPIRED`、`CURSOR_STALE` |
| 4             | 提交结果未知；保留原请求 ID 与已知小队 ID                                   |
| 5             | 权限或本机 IPC、文件、内容宿主错误                                          |
| 1 / 130 / 143 | 内部失败 / 本地 SIGINT / SIGTERM                                            |

`STALE` 应重新观察并重新确认意图；`CURSOR_STALE` 要丢弃整个遍历；`BUSY` 仅持有原 SDK 句柄的客户端可以同键恢复。遇 `COMMIT_UNKNOWN`、`REQUEST_EXPIRED` 或投递后断连，先用原请求 ID、已知队号和只读状态对账。CLI 不提供跨进程重试，绝不替换请求 UUIDv7、世代、引用或策略版本重放请求。详情见 [Runtime Client SDK](runtime-client.md)。
