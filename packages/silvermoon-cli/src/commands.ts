import { actions, checkRequest } from "@silvermoon-ai/runtime-protocol";
import type { Method, Request } from "@silvermoon-ai/runtime-protocol";
import type { PageMethod, WaitCondition } from "@silvermoon-ai/runtime-client";
import { InputError, object, option, repeat } from "./inputs.js";
import type { Slots, Values } from "./inputs.js";

type Ordinary = Exclude<
  Method,
  | "batch"
  | "runtime.subscribe"
  | "task.stage.submission.propose"
  | "task.raiseAndon"
  | "note.save"
>;
type Command = {
  label: string;
  slots: Slots;
  squad: boolean;
  change?: boolean;
  build?: (values: Values) => Request;
  mode?: "pages" | "review" | "wiki" | "wait" | "import" | "export";
};
const commands = new Map<string, Command>();
const dummy = "00000000-0000-7000-8000-000000000000";
const short = option("short");
const optional = option("short", false);
const text = option("text");
const json = option("json");
const integer = option("number");
const positive = option("positive");
const flag = option("flag", false);
const optionalJson = option("json", false);
const scopeSlot = repeat("scope");
const pageSlots = {
  limit: { ...positive, required: false },
  "max-pages": { ...positive, required: false },
};
const rangeSlots = {
  offset: { ...integer, required: false },
  length: { ...positive, required: false },
};
const snapshotSlots = { "bundle-cid": optional };
const scopes = { scope: scopeSlot };
const filters = { filter: repeat("json") };
const tagFilters = { ...filters, tag: repeat("short") };
const task = { task: short };
const stage = { ...task, stage: short };
const submission = { ...stage, submission: positive };
const expected = { "expected-ref": short };
const put = { "expected-ref": optional, "create-only": flag };
type MapFields = (v: Values) => Record<string, unknown>;
const fields =
  (...names: (string | [string, string])[]): MapFields =>
  (v) =>
    Object.fromEntries(
      names.map((name) =>
        typeof name === "string"
          ? [name, v.get(name)]
          : [name[0], v.get(name[1])],
      ),
    );
const paging = (v: Values) => ({
  limit: v.number("limit", 100),
  maxPages: v.number("max-pages", 1000),
});
export { paging };
const fixed = (v: Values) =>
  v.has("bundle-cid")
    ? { kind: "fixed", bundleCid: v.get("bundle-cid") }
    : { kind: "latest" };
const range = (v: Values) => {
  if (v.has("offset") !== v.has("length"))
    throw new InputError("--offset 和 --length 必须同时提供。");
  return v.has("offset")
    ? { kind: "bytes", offset: v.get("offset"), length: v.get("length") }
    : { kind: "all" };
};
const getScope = (v: Values) =>
  v.get("scope") === "all" ? [] : v.many("scope");
const getFilters = (v: Values) =>
  v.items.flatMap(({ name, value }) =>
    name === "tag"
      ? [{ field: "tag", value: { kind: "present", tagId: value } }]
      : name === "filter"
        ? [value]
        : [],
  );
const t = fields(["taskId", "task"]);
const s = fields(["taskId", "task"], ["stageId", "stage"]);
const u = fields(
  ["taskId", "task"],
  ["stageId", "stage"],
  ["submissionId", "submission"],
);
const tag = fields(["tagId", "tag-id"]);
const plan = (v: Values) => (v.has("plan") ? v.get("plan") : { kind: "none" });
const expectedRef = (v: Values) => {
  if (v.has("create-only") === v.has("expected-ref"))
    throw new InputError("必须且只能使用 --create-only 或 --expected-ref。");
  return v.has("create-only") ? null : v.get("expected-ref");
};
const merged =
  (...maps: MapFields[]): MapFields =>
  (v) =>
    Object.assign({}, ...maps.map((map) => map(v)));
const definitions = (name: string, value: unknown, allowed: string[]) => {
  if (
    !object(value) ||
    Object.keys(value).some((key) => !allowed.includes(key))
  )
    throw new InputError(`--${name} 含有非法字段。`);
  return value;
};

function register(
  path: string,
  method: Ordinary,
  label: string,
  slots: Slots,
  map: MapFields,
  mode?: Command["mode"],
) {
  const action = actions[method];
  const squad = action.scope === "squad";
  const change = Object.hasOwn(action.params.shape, "generation");
  commands.set(path, {
    label,
    squad,
    change,
    slots: {
      ...(squad ? { squad: short } : {}),
      ...(change ? { generation: short } : {}),
      ...slots,
    },
    ...(mode ? { mode } : {}),
    build(values) {
      return validate(method, {
        ...map(values),
        ...(squad ? { squadId: values.text("squad") } : {}),
        ...(change ? { generation: values.text("generation") } : {}),
      });
    },
  });
}

function validate<M extends Method>(method: M, params: unknown) {
  const checked = checkRequest({ jsonrpc: "2.0", id: dummy, method, params });
  if (!checked.ok)
    throw new InputError(
      "参数不符合 Runtime 协议；请检查必填字段、类型与范围。",
    );
  return checked.value;
}

function list(
  path: string,
  method: PageMethod,
  label: string,
  slots: Slots = {},
  map: MapFields = () => ({}),
) {
  register(
    path,
    method,
    label,
    { ...slots, ...pageSlots },
    (v) => ({ ...map(v), page: { limit: paging(v).limit, cursor: null } }),
    "pages",
  );
}

list("squad list", "squad.list", "列出小队");
register(
  "squad create",
  "squad.create",
  "创建小队",
  { name: short, description: text },
  fields("name", "description"),
);
register("squad get", "squad.get", "查看小队", {}, fields());
register(
  "squad set-name",
  "squad.setName",
  "修改小队名称",
  { name: short },
  fields("name"),
);
register(
  "squad set-description",
  "squad.setDescription",
  "修改小队说明",
  { description: text },
  fields("description"),
);
list("adapter list", "adapter.list", "列出适配器");
register(
  "adapter get",
  "adapter.get",
  "查看适配器",
  { id: short, model: optional },
  (v) => ({ id: v.get("id"), model: v.get("model") ?? null }),
);
list("bulletin list", "bulletin.list", "列出公告");
register(
  "bulletin post",
  "bulletin.post",
  "发布公告",
  { body: text },
  fields(["text", "body"]),
);
register(
  "bulletin remove",
  "bulletin.remove",
  "移除公告",
  { bulletin: short },
  fields(["bulletinId", "bulletin"]),
);

for (const kind of ["role", "template", "checker"] as const) {
  list(
    `${kind} list`,
    `${kind}.list`,
    "列出资产",
    { ...snapshotSlots, ...tagFilters },
    (v) => ({ snapshot: fixed(v), filter: getFilters(v) }),
  );
  register(
    `${kind} get`,
    `${kind}.get`,
    "读取资产",
    { ...snapshotSlots, ref: short, path: optional },
    (v) => ({
      snapshot: fixed(v),
      ref: v.get("ref"),
      read: v.has("path")
        ? { kind: "file", path: v.get("path") }
        : { kind: "info" },
    }),
  );
  register(
    `${kind} put`,
    `${kind}.put`,
    "写入资产",
    { id: short, source: json, ...put },
    (v) => ({
      id: v.get("id"),
      source: v.get("source"),
      expectedRef: expectedRef(v),
    }),
  );
  register(
    `${kind} remove`,
    `${kind}.remove`,
    "移除资产",
    { id: short, ...expected },
    fields("id", ["expectedRef", "expected-ref"]),
  );
}

list(
  "wiki list",
  "wiki.list",
  "列出知识库",
  { ...snapshotSlots, ...tagFilters, path: optional, recursive: flag },
  (v) => ({
    snapshot: fixed(v),
    filter: getFilters(v),
    path: v.get("path") ?? "",
    recursive: v.has("recursive"),
  }),
);
register(
  "wiki get",
  "wiki.get",
  "读取知识库文件",
  { ...snapshotSlots, ...rangeSlots, path: short },
  (v) => ({ snapshot: fixed(v), path: v.get("path"), range: range(v) }),
);
register(
  "wiki put",
  "wiki.put",
  "写入知识库文件",
  { path: short, body: option("text", false), source: optionalJson, ...put },
  (v) => {
    if (v.has("body") === v.has("source"))
      throw new InputError("必须且只能使用 --body 或 --source。");
    return {
      path: v.get("path"),
      source: v.has("body") ? { kind: "cid", cid: "x" } : v.get("source"),
      expectedRef: expectedRef(v),
    };
  },
  "wiki",
);
register(
  "wiki remove",
  "wiki.remove",
  "移除知识库文件",
  { path: short, ...expected },
  fields("path", ["expectedRef", "expected-ref"]),
);
register(
  "wiki move",
  "wiki.move",
  "移动知识库文件",
  { "from-path": short, "to-path": short, ...expected },
  fields(
    ["fromPath", "from-path"],
    ["toPath", "to-path"],
    ["expectedRef", "expected-ref"],
  ),
);

const tagId = { "tag-id": short };
list(
  "tag list",
  "tag.list",
  "列出标签或目标标签",
  { target: optionalJson },
  (v) => ({
    query: v.has("target")
      ? { kind: "target", target: v.get("target") }
      : { kind: "definitions" },
  }),
);
register(
  "tag create",
  "tag.create",
  "创建标签",
  { ...tagId, type: short, description: text, option: repeat("short") },
  merged(tag, fields("type", "description"), (v) => ({
    options: v.many("option"),
  })),
);
register(
  "tag update",
  "tag.update",
  "更新标签定义",
  { ...tagId, changes: json },
  merged(tag, fields("changes")),
);
register("tag remove", "tag.remove", "移除标签定义", tagId, tag);
register(
  "tag set",
  "tag.set",
  "设置目标标签",
  { ...tagId, target: json, value: json },
  merged(tag, fields("target", "value")),
);
register(
  "tag unset",
  "tag.unset",
  "移除目标标签",
  { ...tagId, target: json },
  merged(tag, fields("target")),
);
list(
  "tag get",
  "tag.get",
  "查看标签定义和绑定",
  { ...tagId, ...filters },
  merged(tag, (v) => ({ filter: getFilters(v) })),
);

register("policy get", "policy.get", "查看运行策略", {}, fields());
register(
  "policy put",
  "policy.put",
  "更新运行策略",
  { "expected-version": integer, policy: json },
  (v) => {
    const shape = actions["policy.put"].params.shape;
    const allowed = Object.keys(shape).filter(
      (key) => key !== "squadId" && key !== "expectedVersion",
    );
    return {
      ...definitions("policy", v.get("policy"), allowed),
      expectedVersion: v.get("expected-version"),
    };
  },
);
const scopedFilter: MapFields = (v) => ({
  scope: getScope(v),
  filter: getFilters(v),
});
list(
  "execution list",
  "execution.list",
  "列出执行",
  { ...scopes, ...filters },
  scopedFilter,
);
register(
  "execution get",
  "execution.get",
  "查看执行",
  { execution: short },
  fields(["executionId", "execution"]),
);
register("status", "runtime.status", "查看运行概况", scopes, (v) => ({
  scope: getScope(v),
}));
list("attention", "runtime.attention", "查看待办和安灯", scopes, (v) => ({
  scope: getScope(v),
}));

list(
  "task list",
  "task.list",
  "列出任务",
  { ...scopes, ...filters },
  scopedFilter,
);
register("task get", "task.get", "查看任务", task, t);
register(
  "task create",
  "task.create",
  "创建任务",
  {
    task: optional,
    title: short,
    description: text,
    priority: short,
    workspace: short,
    plan: optionalJson,
    activate: flag,
  },
  merged(fields("title", "description", "priority", "workspace"), (v) => ({
    identity: v.has("task")
      ? { kind: "specified", taskId: v.get("task") }
      : { kind: "auto" },
    plan: plan(v),
    activate: v.has("activate"),
  })),
);
register(
  "task set-title",
  "task.setTitle",
  "修改任务标题",
  { ...task, title: short },
  merged(t, fields("title")),
);
register(
  "task set-description",
  "task.setDescription",
  "修改任务说明",
  { ...task, description: text },
  merged(t, fields("description")),
);
register(
  "task set-priority",
  "task.setPriority",
  "修改任务优先级",
  { ...task, priority: short },
  merged(t, fields("priority")),
);
register(
  "task set-workspace",
  "task.setWorkspace",
  "修改任务工作区",
  { ...task, workspace: short },
  merged(t, fields("workspace")),
);
register(
  "task activate",
  "task.activate",
  "激活任务",
  { ...task, plan: optionalJson },
  merged(t, (v) => ({ plan: plan(v) })),
);
register(
  "task deactivate",
  "task.deactivate",
  "停用任务",
  { ...task, reason: text },
  merged(t, fields("reason")),
);
register(
  "task close",
  "task.close",
  "关闭任务",
  { ...task, reason: text, resolution: json },
  merged(t, fields("reason", "resolution")),
);
list("directive list", "task.directive.list", "列出任务指令", task, t);
register(
  "directive post",
  "task.directive.post",
  "发布任务指令",
  { ...task, text },
  merged(t, fields("text")),
);
register("stage list", "task.stage.list", "列出阶段", task, t);
register(
  "stage insert",
  "task.stage.insert",
  "插入阶段",
  { ...task, definition: json, position: json },
  merged(t, fields("position"), (v) =>
    definitions("definition", v.get("definition"), [
      "stageId",
      "proposer",
      "contract",
      "gates",
    ]),
  ),
);
register(
  "stage set-contract",
  "task.stage.setContract",
  "设置阶段合同",
  { ...stage, contract: json },
  merged(s, fields("contract")),
);
register(
  "stage set-proposer",
  "task.stage.setProposer",
  "设置阶段提案者",
  { ...stage, proposer: short },
  merged(s, fields("proposer")),
);
register("stage remove", "task.stage.remove", "移除阶段", stage, s);
register(
  "stage reopen",
  "task.stage.reopen",
  "重开阶段",
  { ...stage, reason: text },
  merged(s, fields("reason")),
);
register(
  "gate add",
  "task.stage.gate.add",
  "添加阶段门禁",
  { ...stage, definition: json },
  merged(s, fields(["gate", "definition"])),
);
register(
  "gate remove",
  "task.stage.gate.remove",
  "移除阶段门禁",
  { ...stage, gate: short },
  merged(s, fields(["gateId", "gate"])),
);
list("submission list", "task.stage.submission.list", "列出阶段提交", stage, s);
register(
  "submission get",
  "task.stage.submission.get",
  "查看阶段提交",
  submission,
  u,
);
const dir: MapFields = (v) => ({ path: v.get("path") ?? "" });
list(
  "artifact list",
  "artifact.list",
  "列出交付物",
  { ...submission, path: optional },
  merged(u, dir),
);
register(
  "artifact read",
  "artifact.read",
  "读取交付物字节",
  { ...submission, path: short, ...rangeSlots },
  merged(u, fields("path"), (v) => ({ range: range(v) })),
);
list(
  "artifact diff",
  "artifact.diff",
  "对比两次提交",
  {
    ...stage,
    path: optional,
    "from-submission": { ...positive, required: false },
    "to-submission": positive,
  },
  merged(s, dir, fields(["toSubmissionId", "to-submission"]), (v) => ({
    base: v.has("from-submission")
      ? { kind: "specified", fromSubmissionId: v.get("from-submission") }
      : { kind: "previous" },
  })),
);
register(
  "resolve-andon",
  "task.resolveAndon",
  "按观测修订解除安灯",
  { ...task, "expected-andon-rev": integer, reason: text },
  merged(t, fields(["expectedAndonRev", "expected-andon-rev"], "reason")),
);
register(
  "review",
  "task.stage.submission.review",
  "在核对待办后代记明确的用户审批",
  {
    ...submission,
    gate: short,
    decision: { ...short, choices: ["approve", "reject"] },
    confirmation: text,
    comment: option("text", false),
    reason: option("text", false),
  },
  merged(u, fields(["gateId", "gate"]), (v) => {
    const kind = v.text("decision");
    if (
      kind === "reject" ? !v.has("reason") || v.has("comment") : v.has("reason")
    )
      throw new InputError(
        "拒绝必须提供 --reason 且不接受 --comment；批准只接受 --comment。",
      );
    return {
      reviewAs: { kind: "user", confirmation: v.get("confirmation") },
      decision:
        kind === "reject"
          ? { kind, reason: v.get("reason") }
          : { kind, comment: v.get("comment") ?? "" },
    };
  }),
  "review",
);

export const conditions = [
  "need-user",
  "andon",
  "task-terminal",
  "squad-idle",
] as const satisfies readonly WaitCondition[];
commands.set("wait", {
  label: "等待当前事实，不改变任务状态",
  squad: true,
  mode: "wait",
  slots: {
    squad: short,
    scope: { ...scopeSlot, required: true },
    condition: { ...repeat("short", conditions), required: true },
    "timeout-ms": integer,
  },
  build: (v) =>
    validate("runtime.status", {
      squadId: v.text("squad"),
      scope: getScope(v),
    }),
});
commands.set("preset import", {
  label: "验证声明式文件后以单个批次导入",
  squad: true,
  mode: "import",
  slots: {
    squad: short,
    from: short,
    generation: optional,
    name: optional,
    description: option("text", false),
  },
});
export const assetKinds = ["role", "checker", "template", "wiki"] as const;
commands.set("preset export", {
  label: "将选中资产及依赖正文从固定快照导出到新目录",
  squad: true,
  mode: "export",
  slots: {
    squad: short,
    out: short,
    role: repeat("short"),
    checker: repeat("short"),
    template: repeat("short"),
    wiki: repeat("short"),
  },
});
export { commands };
