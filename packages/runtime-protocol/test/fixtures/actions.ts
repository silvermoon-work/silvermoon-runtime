export const id = "01952cb3-4272-7fc2-8daa-45c5db338942";
export const squadId = "01952cb3-4270-7fc2-8daa-45c5db338940";
export const generation = "01952cb3-4271-7fc2-8daa-45c5db338941";
export const request = (method: string, params: unknown) => ({
  jsonrpc: "2.0",
  id,
  method,
  params,
});

const s = { squadId };
const g = { ...s, generation };
const t = { taskId: "t1" };
const st = { ...t, stageId: "impl" };
const u = { ...st, submissionId: 1 };
const gate = { kind: "review", reviewer: "user" };
const contract = { text: "", attachments: [] };
const stage = { stageId: "impl", proposer: "dev", contract, gates: [gate] };
const reason = { reason: "核对" };
const page = { limit: 10, cursor: null };
const list = { items: [], next: null };
const core = { generation, rev: 1 };
const cid = "bafy-example";
const ext = { generation, bundleCid: cid };
const version = { bundleCid: cid, runtimeId: "r1", executionRev: 1 };
const c = (value: unknown) => ({ ...core, value });
const e = (value: unknown) => ({ ...ext, value });
const snapshot = { kind: "latest" };
const filter = { filter: [] };
const scope = { scope: [] };
const listing = { page, ...filter };
const assets = { ...s, snapshot, ...listing };
const source = { kind: "cid", cid };
const target = { kind: "task", id: "t1" };
const definition = {
  id: "estimate",
  type: "number",
  description: "",
  options: [],
};
const summary = {
  id: "t1",
  title: "实现",
  status: "active",
  currentStageId: "impl",
  priority: "normal",
  tags: [],
  blockers: [],
};
const submission = {
  submissionId: 1,
  previousSubmissionId: null,
  summary: "",
  status: "pending",
  reviews: [],
};
const execution = { id: "e1", ...st, kind: "worker", status: "running" };
const policy = { concurrency: 2, defaultBinding: null, roleBindings: {} };
const info = { kind: "info" };
const writeAsset = { ...g, id: "asset", source, expectedRef: null };
const file = { path: "index.md", size: 12, offset: 0, length: 12 };
const squadValue = { id: squadId, name: "研发", description: "" };
const squad = { ...squadValue, ...core };

// 当前位置对应 P §1 的编号；业务值独立于生产注册表。
const cases: readonly (readonly [
  string,
  Record<string, unknown>,
  unknown,
  ("file" | "sse")?,
])[] = [
  ["squad.list", { page }, list],
  [
    "squad.create",
    { name: "研发", description: "" },
    c({ id: squadId, name: "研发" }),
  ],
  ["squad.get", s, squad],
  ["squad.setName", { ...g, name: "研发" }, core],
  ["squad.setDescription", { ...g, description: "" }, core],
  ["bulletin.list", { ...s, page }, c(list)],
  ["bulletin.post", { ...g, text: "公告" }, c({ bulletinId: "b1" })],
  ["bulletin.remove", { ...g, bulletinId: "b1" }, core],
  [
    "batch",
    {
      ...s,
      mode: { kind: "write", generation },
      operations: [
        { method: "squad.setName", params: { name: "研发" } },
        { method: "squad.setDescription", params: { description: "" } },
        { method: "squad.get", params: {} },
      ],
    },
    { ...core, results: [null, null, squadValue] },
  ],
  ["role.list", assets, e(list)],
  [
    "role.get",
    { ...s, snapshot, ref: "role:r", read: info },
    e({
      id: "asset",
      title: "角色",
      description: "",
      promptPath: "index.md",
      skills: [],
      files: [],
    }),
  ],
  ["role.put", writeAsset, e("role:r")],
  ["role.remove", { ...g, id: "asset", expectedRef: "role:r" }, ext],
  ["template.list", assets, e(list)],
  [
    "template.get",
    { ...s, snapshot, ref: "template:r", read: info },
    e({ id: "asset", title: "模板", stages: [stage], files: [] }),
  ],
  ["template.put", writeAsset, e("template:r")],
  ["template.remove", { ...g, id: "asset", expectedRef: "template:r" }, ext],
  ["checker.list", assets, e(list)],
  [
    "checker.get",
    { ...s, snapshot, ref: "checker:r", read: info },
    e({
      id: "asset",
      title: "机检",
      entry: "index.md",
      parameters: [],
      files: [],
    }),
  ],
  ["checker.put", writeAsset, e("checker:r")],
  ["checker.remove", { ...g, id: "asset", expectedRef: "checker:r" }, ext],
  ["wiki.list", { ...assets, path: "", recursive: false }, e(list)],
  [
    "wiki.get",
    { ...s, snapshot, path: file.path, range: { kind: "all" } },
    { ...file, ref: "wiki:r" },
    "file",
  ],
  [
    "wiki.put",
    { ...g, path: file.path, source, expectedRef: null },
    e("wiki:r"),
  ],
  ["wiki.remove", { ...g, path: file.path, expectedRef: "wiki:r" }, ext],
  [
    "wiki.move",
    { ...g, fromPath: file.path, toPath: "next.md", expectedRef: "wiki:r" },
    e("wiki:r2"),
  ],
  [
    "tag.list",
    { ...s, query: { kind: "definitions" }, page },
    e({ ...list, items: [definition] }),
  ],
  [
    "tag.create",
    { ...g, tagId: "estimate", type: "number", description: "", options: [] },
    e({ tagId: "estimate" }),
  ],
  [
    "tag.update",
    { ...g, tagId: "estimate", changes: [{ field: "description", value: "" }] },
    ext,
  ],
  ["tag.remove", { ...g, tagId: "estimate" }, ext],
  ["tag.set", { ...g, tagId: "estimate", target, value: 0 }, ext],
  ["tag.unset", { ...g, tagId: "estimate", target }, ext],
  [
    "tag.get",
    { ...s, tagId: "estimate", ...listing },
    e({ definition, bindings: { ...list, items: [{ target, value: 0 }] } }),
  ],
  [
    "task.list",
    { ...s, ...scope, ...listing },
    c({ ...list, items: [summary] }),
  ],
  [
    "task.get",
    { ...s, ...t },
    c({
      task: summary,
      currentStageId: "impl",
      blockers: [],
      activeExecutions: [],
    }),
  ],
  [
    "task.create",
    {
      ...g,
      identity: { kind: "auto" },
      title: "实现",
      description: "",
      priority: "normal",
      workspace: "",
      plan: { kind: "inline", stages: [stage] },
      activate: true,
    },
    c({ ...t, status: "active" }),
  ],
  ["task.setTitle", { ...g, ...t, title: "实现" }, core],
  ["task.setDescription", { ...g, ...t, description: "" }, core],
  ["task.setPriority", { ...g, ...t, priority: "high" }, core],
  ["task.setWorkspace", { ...g, ...t, workspace: "" }, core],
  [
    "task.activate",
    { ...g, ...t, plan: { kind: "none" } },
    c({ status: "active" }),
  ],
  [
    "task.deactivate",
    { ...g, ...t, ...reason },
    c({ status: "backlog", affectedExecutionIds: [] }),
  ],
  [
    "task.close",
    { ...g, ...t, resolution: { kind: "obsolete" }, ...reason },
    c({ status: "closed", affectedExecutionIds: [] }),
  ],
  ["task.directive.list", { ...s, ...t, page }, c(list)],
  [
    "task.directive.post",
    { ...g, ...t, text: "纠偏" },
    c({ directiveId: "d1" }),
  ],
  [
    "task.stage.list",
    { ...s, ...t },
    c([
      {
        stageId: "impl",
        proposer: "dev",
        contractRev: 1,
        currentSubmissionId: 1,
        consensusRev: null,
        gates: [{ gateId: "g1", spec: gate, status: "ready" }],
      },
    ]),
  ],
  [
    "task.stage.insert",
    { ...g, ...t, ...stage, position: { kind: "end" } },
    c({ stageId: "impl" }),
  ],
  ["task.stage.setContract", { ...g, ...st, contract }, core],
  ["task.stage.setProposer", { ...g, ...st, proposer: "dev" }, core],
  ["task.stage.remove", { ...g, ...st }, c({ status: "completed" })],
  ["task.stage.reopen", { ...g, ...st, ...reason }, core],
  ["task.stage.gate.add", { ...g, ...st, gate }, c({ gateId: "g1" })],
  [
    "task.stage.gate.remove",
    { ...g, ...st, gateId: "g1" },
    c({ status: "active", consensusRev: 1 }),
  ],
  [
    "task.stage.submission.list",
    { ...s, ...st, page },
    c({ ...list, items: [submission] }),
  ],
  ["task.stage.submission.get", { ...s, ...u }, c(submission)],
  [
    "artifact.list",
    { ...s, ...u, path: "", page },
    c({ ...list, items: [{ path: "index.md", kind: "file", size: 12 }] }),
  ],
  [
    "artifact.read",
    {
      ...s,
      ...u,
      path: file.path,
      range: { kind: "bytes", offset: 0, length: 2 },
    },
    { ...file, length: 2 },
    "file",
  ],
  [
    "artifact.diff",
    {
      ...s,
      ...st,
      base: { kind: "previous" },
      toSubmissionId: 1,
      path: "",
      page,
    },
    c({ ...list, items: [{ path: "index.md", kind: "added" }] }),
  ],
  [
    "task.stage.submission.propose",
    { ...g, source, summary: "", expectedTaskRev: 1 },
    c({ submissionId: 1, status: "pending" }),
  ],
  [
    "task.stage.submission.review",
    {
      ...g,
      ...u,
      gateId: "g1",
      decision: { kind: "approve", comment: "" },
      reviewAs: { kind: "user", confirmation: "同意" },
    },
    c({ submissionStatus: "approved", consensusRev: 1 }),
  ],
  [
    "task.raiseAndon",
    { ...g, expectedTaskRev: 1, ...reason },
    c({ andonRev: 1 }),
  ],
  [
    "task.resolveAndon",
    { ...g, ...t, expectedAndonRev: 1, ...reason },
    c({ status: "active" }),
  ],
  ["note.save", { ...s, text: "" }, { version: 1 }],
  [
    "adapter.list",
    { page },
    { ...list, items: [{ id: "a1", name: "Adapter", status: "unprobed" }] },
  ],
  [
    "adapter.get",
    { id: "a1", model: null },
    {
      id: "a1",
      status: "unprobed",
      capabilities: [],
      models: null,
      options: null,
      diagnostics: [],
    },
  ],
  ["policy.get", s, { ...policy, version: 0 }],
  [
    "policy.put",
    { ...s, ...policy, expectedVersion: 0 },
    { ...policy, version: 1 },
  ],
  [
    "execution.list",
    { ...s, ...scope, ...listing },
    { ...list, items: [execution] },
  ],
  [
    "execution.get",
    { ...s, executionId: "e1" },
    {
      ...execution,
      startedAt: 1,
      finishedAt: null,
      result: { kind: "pending" },
      diagnostics: [],
    },
  ],
  [
    "runtime.status",
    { ...s, ...scope },
    {
      version,
      squadStatus: "idle",
      activeExecutions: 0,
      concurrencyLimit: 2,
      blockers: [],
    },
  ],
  [
    "runtime.attention",
    { ...s, ...scope, page },
    {
      version,
      ...list,
      items: [
        { kind: "user-review", summary: "评审", ...u, gateId: "g1" },
        { kind: "andon", summary: "检查", ...t, andonRev: 1, executionIds: [] },
      ],
    },
  ],
  ["runtime.subscribe", s, { event: "bundle", data: { cid } }, "sse"],
];

export const vectors = Object.fromEntries(
  cases.map(([method, params, result, channel]) => [
    method,
    { params, result, channel },
  ]),
);

const actorGroups = {
  Observer: [1, 3, 6, 9, 27, 33, 34, 35, 46, 54, 55, 68, 69, 70, 71, 72],
  Worker: [
    3, 6, 9, 10, 11, 14, 15, 18, 19, 22, 23, 27, 31, 33, 34, 35, 36, 37, 38, 44,
    46, 54, 55, 56, 57, 58, 59, 60, 61, 63,
  ],
};
const workerOnly = [59, 61, 63];
const home = [1, 2, 64, 65];
const coreBatch = [
  3, 4, 5, 6, 7, 8, 37, 38, 39, 40, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54,
  55,
];
const extensionBatch = [
  10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 24, 25, 26, 27, 28, 29,
  30, 31, 32, 33,
];
const writes = [
  2, 4, 5, 7, 8, 12, 13, 16, 17, 20, 21, 24, 25, 26, 28, 29, 30, 31, 32, 36, 37,
  38, 39, 40, 41, 42, 43, 45, 47, 48, 49, 50, 51, 52, 53, 59, 60, 61, 62, 63,
  67,
];

export const matrix = cases.map(([method], i) => {
  const n = i + 1;
  return {
    id: String(n).padStart(2, "0"),
    method,
    scope: home.includes(n) ? "home" : "squad",
    actors: [
      ...(!workerOnly.includes(n) ? ["Assistant"] : []),
      ...(actorGroups.Worker.includes(n) ? ["Worker"] : []),
      ...(actorGroups.Observer.includes(n) ? ["Observer"] : []),
    ],
    domain: coreBatch.includes(n)
      ? "core"
      : extensionBatch.includes(n)
        ? "extension"
        : null,
    capability: [11, 15, 19].includes(n) ? "infoOnly" : "full",
    access: n === 9 ? "byMode" : writes.includes(n) ? "write" : "read",
  };
});
