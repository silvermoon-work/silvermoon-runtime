import { readFileSync } from "node:fs";
import { expect, test } from "vitest";
import {
  actions,
  businessCodes,
  checkCaller,
  checkEvent,
  checkFile,
  checkProtocolError,
  checkRequest,
  checkResponse,
  checkTagValue,
  checkTime,
  checkTransport,
  matchResponses,
  pendingDecisions,
  responseChannel,
  uuidTime,
} from "../src/index.js";
import type { CallerContext, Request } from "../src/index.js";
import {
  generation,
  id,
  matrix,
  request,
  squadId,
  vectors,
} from "./fixtures/actions.js";
import wireVectors from "./fixtures/wire.json" with { type: "json" };

const other = id.replace(/2$/, "3");
const page = { limit: 1, cursor: null };
const latest = { kind: "latest" };
const fixed = { kind: "fixed", bundleCid: "bafy-fixed" };
const route = { squadId };
const observed = { ...route, generation };
const params = (method: string) => {
  const vector = vectors[method];
  if (!vector) throw new Error(`无向量 ${method}`);
  return vector.params;
};
const value = (method: string) => vectors[method]?.result;
function checked(method: string, input = params(method)): Request {
  const result = checkRequest(request(method, input));
  if (!result.ok)
    throw new Error(`${method} ${result.issue.rule} ${result.issue.path}`);
  return result.value;
}
const result = (value: unknown, callId = id) => ({
  jsonrpc: "2.0",
  id: callId,
  result: value,
});
const fault = (code: keyof typeof businessCodes, details: object = {}) => ({
  jsonrpc: "2.0",
  id,
  error: {
    code: businessCodes[code],
    message: "错误",
    data: { code, message: "错误", details },
  },
});
const op = (method: string, params: object = {}) => ({ method, params });
const readBatch = (operations: unknown[], snapshot: object = latest) => ({
  ...route,
  mode: { kind: "read", snapshot },
  operations,
});
const writeBatch = (operations: unknown[]) => ({
  ...route,
  mode: { kind: "write", generation },
  operations,
});
const caseRoot = "../../../";

const submission = (submissionId: number) => ({
  submissionId,
  previousSubmissionId: null,
  summary: "",
  status: "pending",
  reviews: [],
});
const tagDetails = (id: string) => ({
  definition: { id, type: "number", description: "", options: [] },
  bindings: { items: [], next: null },
});
const coreVersion = { generation, rev: 1 };
const extensionVersion = { generation, bundleCid: "bafy-result" };
const submissionTarget = { taskId: "t1", stageId: "impl" };

test.each([
  {
    method: "task.stage.submission.get",
    input: { ...route, ...submissionTarget, submissionId: 1 },
    good: { ...coreVersion, value: submission(1) },
    bad: { ...coreVersion, value: submission(2) },
    path: "/result/value/submissionId",
  },
  {
    method: "tag.get",
    input: params("tag.get"),
    good: { ...extensionVersion, value: tagDetails("estimate") },
    bad: { ...extensionVersion, value: tagDetails("other") },
    path: "/result/value/definition/id",
  },
  {
    method: "adapter.get",
    input: params("adapter.get"),
    good: value("adapter.get"),
    bad: {
      id: "a2",
      status: "unprobed",
      capabilities: [],
      models: null,
      options: null,
      diagnostics: [],
    },
    path: "/result/id",
  },
  {
    method: "execution.get",
    input: params("execution.get"),
    good: value("execution.get"),
    bad: {
      id: "e2",
      ...submissionTarget,
      kind: "worker",
      status: "running",
      startedAt: 1,
      finishedAt: null,
      result: { kind: "pending" },
      diagnostics: [],
    },
    path: "/result/id",
  },
  {
    method: "tag.create",
    input: params("tag.create"),
    good: value("tag.create"),
    bad: { ...extensionVersion, value: { tagId: "other" } },
    path: "/result/value/tagId",
  },
  {
    method: "task.stage.insert",
    input: params("task.stage.insert"),
    good: value("task.stage.insert"),
    bad: { ...coreVersion, value: { stageId: "other" } },
    path: "/result/value/stageId",
  },
  {
    method: "task.create",
    input: {
      ...params("task.create"),
      identity: { kind: "specified", taskId: "t1" },
    },
    good: value("task.create"),
    bad: { ...coreVersion, value: { taskId: "t2", status: "active" } },
    path: "/result/value/taskId",
  },
  {
    method: "task.get",
    input: params("task.get"),
    good: value("task.get"),
    bad: {
      ...coreVersion,
      value: {
        task: {
          id: "t2",
          title: "实现",
          status: "active",
          currentStageId: "impl",
          priority: "normal",
          tags: [],
          blockers: [],
        },
        currentStageId: "impl",
        blockers: [],
        activeExecutions: [],
      },
    },
    path: "/result/value/task/id",
  },
])(
  "AC-3 复审: $method 拒绝形状合法但身份错配的独立结果",
  ({ method, input, good, bad, path }) => {
    const call = checked(method, input);
    expect(checkResponse(call, result(good)).ok).toBe(true);
    expect(checkResponse(call, result(bad))).toMatchObject({
      ok: false,
      issue: { rule: "result.identity", path },
    });
  },
);

test.each([
  {
    domain: "Core",
    version: coreVersion,
    operations: [1, 2].map((submissionId) =>
      op("task.stage.submission.get", { ...submissionTarget, submissionId }),
    ),
    results: [submission(1), submission(2)],
    path: "/result/results/0/submissionId",
  },
  {
    domain: "扩展",
    version: extensionVersion,
    operations: ["a", "b"].map((tagId) =>
      op("tag.get", { tagId, page, filter: [] }),
    ),
    results: [tagDetails("a"), tagDetails("b")],
    path: "/result/results/0/definition/id",
  },
])(
  "AC-7 复审: $domain 读批接受正序，拒绝同方法同形结果颠倒",
  ({ version, operations, results, path }) => {
    const call = checked("batch", readBatch(operations));
    expect(checkResponse(call, result({ ...version, results })).ok).toBe(true);
    expect(
      checkResponse(
        call,
        result({ ...version, results: [...results].reverse() }),
      ),
    ).toMatchObject({
      ok: false,
      issue: { rule: "result.identity", path },
    });
  },
);

test.each([
  {
    method: "squad.setName",
    input: params("squad.setName"),
    output: coreVersion,
  },
  {
    method: "tag.remove",
    input: params("tag.remove"),
    output: extensionVersion,
  },
  {
    method: "batch",
    input: writeBatch([op("squad.setName", { name: "研发" })]),
    output: { ...coreVersion, results: [null] },
  },
  {
    method: "batch",
    input: writeBatch([op("tag.remove", { tagId: "estimate" })]),
    output: { ...extensionVersion, results: [null] },
  },
])(
  "AC-7 复审: $method 已有小队写入不能返回其他世代",
  ({ method, input, output }) => {
    const call = checked(method, input);
    expect(checkResponse(call, result(output)).ok).toBe(true);
    expect(
      checkResponse(call, result({ ...output, generation: other })),
    ).toMatchObject({
      ok: false,
      issue: { rule: "result.generation", path: "/result/generation" },
    });
    expect(
      checkResponse(
        call,
        fault("STALE", { generation: other, rev: 1, reason: "世代已变化" }),
      ).ok,
    ).toBe(true);
  },
);

test("AC-7 复审: Core 带值写槽可以为空，有值时仍核对身份", () => {
  const { squadId, generation, ...child } = params("task.stage.insert");
  expect(squadId).toBe(route.squadId);
  expect(generation).toBe(coreVersion.generation);
  const call = checked("batch", writeBatch([op("task.stage.insert", child)]));
  for (const slot of [null, { stageId: "impl" }]) {
    expect(
      checkResponse(call, result({ ...coreVersion, results: [slot] })).ok,
    ).toBe(true);
  }
  expect(
    checkResponse(
      call,
      result({ ...coreVersion, results: [{ stageId: "other" }] }),
    ),
  ).toMatchObject({
    ok: false,
    issue: { rule: "result.identity", path: "/result/results/0/stageId" },
  });
});

test("AC-7 复审: 读、新建及本机动作不套用写入世代约束", () => {
  const read = checked(
    "batch",
    readBatch([
      op("task.stage.submission.get", { ...submissionTarget, submissionId: 1 }),
    ]),
  );
  expect(
    checkResponse(
      read,
      result({ ...coreVersion, generation: other, results: [submission(1)] }),
    ).ok,
  ).toBe(true);
  const create = checked("squad.create");
  expect(
    checkResponse(
      create,
      result({
        ...coreVersion,
        generation: other,
        value: { id: squadId, name: "研发" },
      }),
    ).ok,
  ).toBe(true);
  expect(
    checkResponse(checked("policy.put"), result(value("policy.put"))).ok,
  ).toBe(true);
});

test.each(wireVectors)("$caseId ($source)", (vector) => {
  if (vector.kind === "event") {
    expect(vector.channel).toBe("sse");
    expect(checkEvent(vector.input)).toMatchObject(vector.expected);
  } else if (vector.kind === "file") {
    const call = checkRequest(vector.request);
    if (!call.ok) throw new Error(call.issue.path);
    expect(responseChannel(call.value)).toBe(vector.channel);
    expect(checkFile(call.value, vector.input)).toMatchObject(vector.expected);
  } else {
    const call = checkRequest(vector.input);
    if (call.ok) expect(responseChannel(call.value)).toBe(vector.channel);
    expect(call).toMatchObject(vector.expected);
  }
});

test("AC-3/4: 独立期望表与设计原文、批裁剪和公开注册表一致", () => {
  const docs = readFileSync(
    new URL(`${caseRoot}docs/silvermoon-runtime-protocol.md`, import.meta.url),
    "utf8",
  );
  const table = [
    ...docs.matchAll(
      /^\| (\d{2}) \| `([^`]+)` \| ([✓—]) \| ([✓—]) \| ([✓—]) \| ([✓—△]) \|/gm,
    ),
  ];
  const sections = [...docs.matchAll(/^### (\d{2}) `([^`]+)`/gm)];
  expect(Object.keys(actions)).toHaveLength(72);
  expect(table).toHaveLength(72);
  expect(sections).toHaveLength(72);
  expect(matrix.filter(({ scope }) => scope === "home")).toHaveLength(4);
  expect(matrix.filter(({ domain }) => domain === "core")).toHaveLength(22);
  expect(matrix.filter(({ domain }) => domain === "extension")).toHaveLength(
    23,
  );
  for (const [i, expected] of matrix.entries()) {
    const action = Object.values(actions).find(
      ({ number }) => number === expected.id,
    );
    if (!action) throw new Error(expected.id);
    const text = table[i];
    expect(text?.slice(1, 3)).toEqual([expected.id, expected.method]);
    expect(sections[i]?.slice(1)).toEqual([expected.id, expected.method]);
    expect(text?.slice(3, 6)).toEqual(
      ["Assistant", "Worker", "Observer"].map((actor) =>
        expected.actors.includes(actor) ? "✓" : "—",
      ),
    );
    expect(text?.[6]).toBe(
      expected.domain === null
        ? "—"
        : expected.capability === "infoOnly"
          ? "△"
          : "✓",
    );
    if (action.batch) {
      expect(action.batch.capability).toBe(expected.capability);
      const {
        squadId: route,
        generation: gen,
        snapshot: snap,
        ...child
      } = params(expected.method);
      expect(route).toBe(squadId);
      expect(action.batch.childParams.safeParse(child).success).toBe(true);
      for (const extra of [
        { squadId },
        { generation: gen ?? generation },
        { snapshot: snap ?? latest },
      ]) {
        expect(
          action.batch.childParams.safeParse({ ...child, ...extra }).success,
        ).toBe(false);
      }
    } else expect(expected.domain).toBeNull();
  }
});

function* mutate(input: unknown): Generator<unknown> {
  if (Array.isArray(input)) {
    for (const [index, item] of input.entries()) {
      for (const child of mutate(item))
        yield input.map((value, i) => (i === index ? child : value));
    }
  } else if (typeof input === "object" && input !== null) {
    yield { ...input, unexpected: true };
    for (const [key, value] of Object.entries(input)) {
      yield Object.fromEntries(
        Object.entries(input).filter(([field]) => field !== key),
      );
      yield {
        ...input,
        [key]: Array.isArray(value) ? true : value === null ? -1 : [],
      };
      if (
        value !== null &&
        ![
          "expectedRef",
          "cursor",
          "next",
          "currentStageId",
          "defaultBinding",
          "startedAt",
          "size",
          "consensusRev",
          "currentSubmissionId",
          "model",
          "models",
          "options",
        ].includes(key)
      ) {
        yield { ...input, [key]: null };
      }
      for (const child of mutate(value)) yield { ...input, [key]: child };
    }
  }
}

test("AC-5: 所有动作正例递归删除字段、注入键、错型和非法空值", () => {
  for (const [method, vector] of Object.entries(vectors)) {
    const original = checked(method);
    for (const mutation of mutate(vector.params)) {
      expect(
        checkRequest(request(method, mutation)).ok,
        `${method} params ${JSON.stringify(mutation)}`,
      ).toBe(false);
    }
    for (const mutation of mutate(vector.result)) {
      const check =
        vector.channel === "file"
          ? checkFile(original, mutation)
          : vector.channel === "sse"
            ? checkEvent(mutation)
            : checkResponse(original, result(mutation));
      expect(check.ok, `${method} result ${JSON.stringify(mutation)}`).toBe(
        false,
      );
    }
  }
});

test("AC-5: 联合按判别字段分支，不接受串支字段", () => {
  const stage = {
    stageId: "dev",
    proposer: "dev",
    contract: {
      text: "",
      attachments: [{ kind: "ipab", path: "/draft/index.md" }],
    },
    gates: [
      { kind: "check", checkerRef: "checker:r", params: { enabled: true } },
      { kind: "dependency", taskId: "t2", statuses: ["completed", "closed"] },
    ],
  };
  const child = {
    ...observed,
    title: "实现",
    description: "",
    priority: "normal",
    workspace: "",
    activate: false,
  };
  const cases: [string, object, object][] = [
    [
      "task.create",
      {
        ...child,
        identity: { kind: "specified", taskId: "t1" },
        plan: { kind: "template", ref: "template:r" },
      },
      { identity: { kind: "auto", taskId: "t1" } },
    ],
    [
      "task.create",
      {
        ...child,
        identity: { kind: "auto" },
        plan: { kind: "inline", stages: [stage] },
      },
      { plan: { kind: "inline", stages: [stage, stage] } },
    ],
    [
      "task.create",
      { ...child, identity: { kind: "auto" }, plan: { kind: "none" } },
      { activate: true },
    ],
    [
      "task.close",
      {
        ...params("task.close"),
        resolution: { kind: "duplicate-to", refTaskId: "t2" },
      },
      { resolution: { kind: "obsolete", refTaskId: "t2" } },
    ],
    [
      "task.stage.insert",
      {
        ...params("task.stage.insert"),
        position: { kind: "after", stageId: "earlier" },
      },
      { position: { kind: "end", stageId: "earlier" } },
    ],
    [
      "artifact.diff",
      {
        ...params("artifact.diff"),
        base: { kind: "specified", fromSubmissionId: 1 },
      },
      { base: { kind: "previous", fromSubmissionId: 1 } },
    ],
    [
      "task.stage.submission.review",
      {
        ...params("task.stage.submission.review"),
        reviewAs: { kind: "worker" },
        decision: { kind: "reject", reason: "缺文件" },
      },
      { decision: { kind: "reject", reason: "" } },
    ],
    [
      "role.list",
      {
        ...params("role.list"),
        snapshot: fixed,
        filter: [
          {
            field: "tag",
            value: { kind: "equals", tagId: "estimate", value: 0 },
          },
        ],
      },
      { snapshot: { ...fixed, kind: "latest" } },
    ],
    [
      "wiki.list",
      {
        ...params("wiki.list"),
        filter: [
          { field: "tag", value: { kind: "present", tagId: "estimate" } },
        ],
      },
      {
        filter: [
          {
            field: "tag",
            value: { kind: "present", tagId: "estimate", value: true },
          },
        ],
      },
    ],
    [
      "tag.set",
      { ...params("tag.set"), target: { kind: "wiki", path: "index.md" } },
      { target: { kind: "wiki", path: "index.md", id: "fake" } },
    ],
    [
      "tag.set",
      { ...params("tag.set"), target: { kind: "checker", id: "checker" } },
      { tagId: "con.txt" },
    ],
    [
      "tag.update",
      {
        ...params("tag.update"),
        changes: [
          { field: "options", value: ["low"] },
          { field: "description", value: "" },
        ],
      },
      {
        changes: [
          { field: "options", value: ["low"] },
          { field: "options", value: ["high"] },
        ],
      },
    ],
    ["wiki.move", params("wiki.move"), { toPath: "index.md/child" }],
    [
      "policy.put",
      {
        ...params("policy.put"),
        defaultBinding: {
          adapter: "a1",
          model: "m1",
          options: { enabled: true, mode: "" },
        },
      },
      {
        roleBindings: {
          dev: { adapter: "a1", model: "m1", options: { enabled: 0 } },
        },
      },
    ],
  ];
  for (const [method, good, mutation] of cases) {
    expect(checkRequest(request(method, good)).ok, method).toBe(true);
    expect(
      checkRequest(request(method, { ...good, ...mutation })).ok,
      method,
    ).toBe(false);
  }
});

test("AC-5: 标签定义、值和查询分支关联", () => {
  for (const tagId of ["_estimate", "评审"]) {
    expect(
      checkRequest(request("tag.get", { ...params("tag.get"), tagId })).ok,
    ).toBe(true);
  }
  for (const tagId of ["x/y", "x:y", "estimate.", "estimate ", "LPT1.txt"]) {
    expect(
      checkRequest(request("tag.get", { ...params("tag.get"), tagId })).ok,
    ).toBe(false);
  }
  for (const [type, options, valid, invalid] of [
    ["flag", [], true, false],
    ["string", [], "", 0],
    ["number", [], 0, "0"],
    ["enum", ["low", "high"], "high", "mid"],
    ["date", [], "2000-02-29", "1900-02-29"],
  ] as const) {
    const definition = { id: "tag", type, description: "", options };
    expect(checkTagValue(definition, valid).ok).toBe(true);
    expect(checkTagValue(definition, invalid).ok).toBe(false);
    expect(checkTagValue(definition, null).ok).toBe(false);
    expect(checkTagValue(definition, Number.POSITIVE_INFINITY).ok).toBe(false);
    expect(
      checkTagValue(
        { ...definition, options: type === "enum" ? ["low", "low"] : ["x"] },
        valid,
      ).ok,
    ).toBe(false);
  }
  const date = { id: "tag", type: "date", description: "", options: [] };
  for (const invalid of [
    "0000-01-01",
    "2026-02-29",
    "2030-13-01",
    "2024-01-00",
    "2024-04-31",
    "2024-02-01\n",
  ]) {
    expect(checkTagValue(date, invalid).ok).toBe(false);
  }
  for (const valid of ["2024-02-29", "2024-04-30", "2024-12-31"])
    expect(checkTagValue(date, valid).ok).toBe(true);
  const definition = {
    id: "estimate",
    type: "number",
    description: "",
    options: [],
  };
  const tagList = checked("tag.list", {
    ...route,
    page,
    query: { kind: "target", target: { kind: "task", id: "t1" } },
  });
  const bindings = (value: unknown) =>
    result({
      generation,
      bundleCid: "bafy-tag",
      value: { items: [{ definition, value }], next: null },
    });
  expect(checkResponse(tagList, bindings(0)).ok).toBe(true);
  expect(checkResponse(tagList, bindings("0"))).toMatchObject({
    issue: { rule: "tag.value", path: "/result/value/items/0/value" },
  });
  expect(checkResponse(tagList, result(value("tag.list"))).ok).toBe(false);
  expect(
    checkResponse(
      checked("tag.get"),
      result({
        generation,
        bundleCid: "bafy-tag",
        value: {
          definition,
          bindings: {
            items: [{ target: { kind: "task", id: "t1" }, value: "" }],
            next: null,
          },
        },
      }),
    ),
  ).toMatchObject({
    issue: { rule: "tag.value", path: "/result/value/bindings/items/0/value" },
  });
});

test("AC-6: 信封、时效及错误分支", () => {
  const read = checked("squad.list");
  const time = uuidTime(id)!;
  for (const invalid of [
    undefined,
    id.slice(1),
    id.replace("-8daa-", "-fdaa-"),
    "x".repeat(36),
    `${id}\n`,
  ]) {
    expect(uuidTime(invalid)).toBeNull();
  }
  for (const bad of [
    { method: "toString" },
    { method: "task.stage.submission.check" },
    { params: [] },
    { jsonrpc: "1.0" },
    { id: 1 },
  ]) {
    expect(
      checkRequest({ ...request(read.method, read.params), ...bad }).ok,
    ).toBe(false);
  }
  expect(
    checkRequest({ jsonrpc: "2.0", method: read.method, params: read.params })
      .ok,
  ).toBe(false);
  expect(checkRequest({ jsonrpc: "2.0", id, method: read.method }).ok).toBe(
    false,
  );
  expect(
    checkTime(read, { nowMs: time + 100, ttlMs: 1, futureSkewMs: 0 }).ok,
  ).toBe(true);
  const write = checked(
    "batch",
    writeBatch([op("squad.setName", { name: "新名称" })]),
  );
  expect(checkTime(write, { nowMs: time, ttlMs: 0, futureSkewMs: 0 }).ok).toBe(
    false,
  );
  expect(
    checkTime(write, { nowMs: time + 1, ttlMs: 1, futureSkewMs: 0 }),
  ).toMatchObject({ issue: { rule: "REQUEST_EXPIRED" } });
  expect(
    checkTime({ ...write, id: "x" }, { nowMs: time, ttlMs: 1, futureSkewMs: 0 })
      .ok,
  ).toBe(false);
  expect(
    checkResponse(read, result(value("squad.list"), id.toUpperCase())),
  ).toMatchObject({ issue: { rule: "rpc.id" } });
  expect(
    checkResponse(read, {
      ...result(value("squad.list")),
      error: fault("BUSY").error,
    }).ok,
  ).toBe(false);
  expect(checkResponse(read, fault("BUSY"))).toMatchObject({
    issue: { rule: "rpc.errorCode" },
  });
  expect(checkResponse(write, fault("BUSY")).ok).toBe(true);
  expect(
    checkResponse(write, fault("STALE", { generation, rev: 1, reason: "冲突" }))
      .ok,
  ).toBe(true);
  expect(
    checkResponse(write, fault("BUSY", { version: 1, reason: "错误" })),
  ).toMatchObject({ issue: { rule: "rpc.errorDetails" } });
  expect(
    checkResponse(read, {
      ...fault("FORBIDDEN"),
      error: {
        code: -32010,
        message: "错误",
        data: { code: "CORE_OTHER", message: "错误", details: {} },
      },
    }),
  ).toMatchObject({ issue: { rule: "rpc.errorUnsupported" } });
  for (const code of [-32700, -32600, -32601, -32602, -32603]) {
    expect(
      checkProtocolError({
        jsonrpc: "2.0",
        id: code === -32700 ? null : id,
        error: { code, message: "错误" },
      }).ok,
    ).toBe(true);
    expect(
      checkResponse(read, {
        jsonrpc: "2.0",
        id,
        error: { code, message: "错误" },
      }).ok,
    ).toBe(code !== -32700);
  }
  expect(
    checkProtocolError({
      jsonrpc: "2.0",
      id,
      error: { code: -10, message: "错误" },
    }).ok,
  ).toBe(false);
});

test("AC-6: unknown 输入仅接受 JSON 数据，不执行访问器", () => {
  const cyclic: Record<string, unknown> = {};
  cyclic["self"] = cyclic;
  const getter = {
    get key() {
      throw new Error("不能求值");
    },
  };
  const sparse = [, 1];
  const arrayWithProp = Object.assign([1], { extra: 0 });
  const bad = [
    cyclic,
    getter,
    sparse,
    arrayWithProp,
    new Date(0),
    undefined,
    NaN,
    Infinity,
    Symbol(),
    { [Symbol()]: 0 },
    Object.defineProperty({}, "hidden", { value: 1 }),
  ];
  for (const input of bad)
    expect(checkRequest(request("squad.list", input))).toMatchObject({
      issue: { rule: "data.json" },
    });
  expect(
    checkRequest(request("squad.list", { page, ["__proto__"]: null })),
  ).toMatchObject({
    issue: { rule: "schema.extra", path: "/params/__proto__" },
  });
  expect(
    checkRequest(
      request("squad.list", Object.assign(Object.create(null), { page })),
    ).ok,
  ).toBe(true);
});

test("AC-7: 传输数组拒绝歧义，未关联协议错误单列", () => {
  const call = checked("squad.list");
  const answer = result(value("squad.list"));
  const malformed = {
    jsonrpc: "2.0",
    id: null,
    error: { code: -32600, message: "格式错误" },
  };
  expect(checkTransport([]).ok).toBe(false);
  expect(checkTransport(call)).toMatchObject({ value: [{ ok: true }] });
  const accessor = Object.defineProperty([null], 0, {
    get: () => {
      throw new Error("不能求值");
    },
  });
  expect(checkTransport(accessor)).toMatchObject({
    value: [{ issue: { rule: "data.json", path: "/0" } }],
  });
  expect(matchResponses([call], accessor)).toMatchObject({
    issue: { rule: "data.json", path: "/0" },
  });
  expect(checkTransport(Object.assign([call], { extra: 1 }))).toMatchObject({
    issue: { rule: "data.json", path: "/extra" },
  });
  expect(checkTransport(Object.setPrototypeOf([call], null))).toMatchObject({
    issue: { rule: "data.json", path: "" },
  });
  expect(matchResponses([call], [])).toMatchObject({
    issue: { rule: "transport.empty" },
  });
  expect(matchResponses([call, call], [answer])).toMatchObject({
    issue: { rule: "transport.duplicate" },
  });
  expect(matchResponses([call], [answer, answer])).toMatchObject({
    issue: { rule: "transport.duplicate" },
  });
  expect(
    matchResponses([call], [result(value("squad.list"), other)]),
  ).toMatchObject({ issue: { rule: "transport.unexpected" } });
  expect(matchResponses([call], [malformed])).toMatchObject({
    value: {
      matched: [{ issue: { rule: "transport.missing" } }],
      unassociated: [malformed],
    },
  });
  expect(
    matchResponses(
      [call],
      [{ ...malformed, error: { code: -32601, message: "未知" } }],
    ),
  ).toMatchObject({ issue: { path: "/0/id" } });
  expect(matchResponses([call], [null])).toMatchObject({
    issue: { path: "/0" },
  });
  expect(matchResponses([call], [undefined])).toMatchObject({
    issue: { rule: "data.json", path: "/0" },
  });
  expect(matchResponses([call], [result(null)])).toMatchObject({
    value: { matched: [{ issue: { path: "/0/result" } }] },
  });
});

test("AC-7: 两域、模式、批资产、Slot 及错误定位", () => {
  const name = op("squad.setName", { name: "新名称" });
  const bulletin = op("bulletin.list", { page });
  const put = op("role.put", {
    id: "dev",
    source: { kind: "cid", cid: "bafy-role" },
    expectedRef: null,
  });
  const tagId = "severity";
  const create = op("tag.create", {
    tagId,
    type: "enum",
    description: "",
    options: ["low", "high"],
  });
  const set = op("tag.set", {
    tagId,
    target: { kind: "task", id: "t1" },
    value: "high",
  });
  const get = op("tag.get", { tagId, page, filter: [] });
  const binding = {
    definition: {
      id: tagId,
      type: "enum",
      description: "",
      options: ["low", "high"],
    },
    bindings: { items: [], next: null },
  };
  const extension = checked("batch", writeBatch([create, set, get]));
  const bundle = { generation, bundleCid: "bafy-fixed" };
  expect(
    checkResponse(
      extension,
      result({ ...bundle, results: [{ tagId }, null, binding] }),
    ).ok,
  ).toBe(true);
  expect(
    checkResponse(
      extension,
      result({ ...bundle, results: [null, { tagId }, binding] }),
    ).ok,
  ).toBe(false);
  expect(
    checkResponse(extension, result({ ...bundle, results: [{ tagId }, null] })),
  ).toMatchObject({ issue: { rule: "batch.length" } });
  expect(
    checkResponse(extension, fault("STALE", { index: 0, code: "STALE" })).ok,
  ).toBe(true);
  expect(
    checkResponse(extension, fault("STALE", { index: 3, code: "STALE" })),
  ).toMatchObject({ issue: { rule: "batch.index" } });
  expect(
    checkResponse(extension, fault("STALE", { index: 0, code: "NOT_FOUND" })),
  ).toMatchObject({ issue: { rule: "batch.errorCode" } });
  const coreRead = checked("batch", readBatch([bulletin]));
  expect(
    checkResponse(
      coreRead,
      result({ generation, rev: 0, results: [{ items: [], next: "next" }] }),
    ).ok,
  ).toBe(true);
  expect(checkResponse(coreRead, fault("REQUEST_EXPIRED")).ok).toBe(false);
  const coreWrite = checked("batch", writeBatch([name, bulletin]));
  expect(
    checkResponse(
      coreWrite,
      result({
        generation,
        rev: 1,
        results: [null, { items: [], next: "next" }],
      }),
    ),
  ).toMatchObject({ issue: { rule: "batch.cursor" } });
  expect(
    checkResponse(
      coreWrite,
      result({ ...bundle, results: [null, { items: [], next: null }] }),
    ).ok,
  ).toBe(false);
  const fixedRead = checked(
    "batch",
    readBatch(
      [
        op("tag.list", {
          query: { kind: "target", target: { kind: "task", id: "t1" } },
          page,
        }),
      ],
      fixed,
    ),
  );
  expect(
    checkResponse(
      fixedRead,
      result({ ...bundle, results: [{ items: [], next: null }] }),
    ).ok,
  ).toBe(true);
  expect(
    checkResponse(
      fixedRead,
      result({
        ...bundle,
        bundleCid: "other",
        results: [{ items: [], next: null }],
      }),
    ),
  ).toMatchObject({ issue: { rule: "batch.snapshot" } });
  const wrong = [
    readBatch([]),
    readBatch([name]),
    readBatch([bulletin], fixed),
    writeBatch([bulletin]),
    readBatch([op("batch")]),
    readBatch([op("wiki.get")]),
    readBatch([op("task.create")]),
    readBatch([op("runtime.status")]),
    readBatch([op("squad.get", route)]),
    writeBatch([name, op("bulletin.list", { page: { ...page, cursor: "c" } })]),
    readBatch([
      op("role.get", {
        ref: "role:r",
        read: { kind: "file", path: "index.md" },
      }),
    ]),
    writeBatch([put, op("role.remove", { id: "dev", expectedRef: "role:r" })]),
    writeBatch([create, create]),
    writeBatch([set, set]),
    writeBatch([create, op("tag.set", { ...set.params, value: true })]),
    writeBatch([
      op("wiki.move", { fromPath: "a", toPath: "a/b", expectedRef: "wiki:r" }),
    ]),
  ];
  for (const batch of wrong)
    expect(
      checkRequest(request("batch", batch)).ok,
      JSON.stringify(batch),
    ).toBe(false);
});

test("AC-3: Worker 派发、用户评审及 Observer 约束不由载荷授权", () => {
  const dispatch = {
    squadId,
    generation,
    expectedTaskRev: 1,
    role: "dev",
    assignment: { kind: "proposal" } as const,
    active: true,
    createdBacklogIds: new Set(["t1"]),
  };
  const worker: CallerContext = {
    actor: "Worker",
    dispatch,
    authorize: () => true,
  };
  const assistant: CallerContext = {
    actor: "Assistant",
    authorize: () => true,
  };
  const observer: CallerContext = { actor: "Observer", authorize: () => true };
  expect(checkCaller(checked("squad.create"), assistant).ok).toBe(true);
  expect(
    checkCaller(checked("squad.create"), {
      ...assistant,
      authorize: () => false,
    }),
  ).toMatchObject({
    issue: { rule: "caller.scope" },
  });
  expect(checkCaller(checked("task.stage.submission.propose"), worker).ok).toBe(
    true,
  );
  expect(
    checkCaller(
      checked("task.stage.submission.propose", {
        ...params("task.stage.submission.propose"),
        expectedTaskRev: 2,
      }),
      worker,
    ).ok,
  ).toBe(false);
  expect(
    checkCaller(checked("note.save"), {
      ...worker,
      dispatch: { ...dispatch, active: false },
    }).ok,
  ).toBe(false);
  expect(
    checkCaller(checked("note.save", { squadId: other, text: "" }), worker).ok,
  ).toBe(false);
  expect(checkCaller(checked("task.create"), worker).ok).toBe(false);
  expect(
    checkCaller(
      checked("task.create", {
        ...params("task.create"),
        plan: { kind: "none" },
        activate: false,
      }),
      worker,
    ).ok,
  ).toBe(true);
  expect(checkCaller(checked("tag.set"), worker).ok).toBe(true);
  expect(
    checkCaller(
      checked("tag.set", {
        ...params("tag.set"),
        target: { kind: "role", id: "dev" },
      }),
      worker,
    ).ok,
  ).toBe(false);
  expect(
    checkCaller(
      checked("task.setTitle", {
        ...params("task.setTitle"),
        taskId: "foreign",
      }),
      worker,
    ).ok,
  ).toBe(false);
  const review = checked("task.stage.submission.review");
  const target = {
    taskId: "t1",
    stageId: "impl",
    submissionId: 1,
    gateId: "g1",
  };
  const reviewGate = { ...target, reviewer: "user" };
  expect(checkCaller(review, assistant)).toMatchObject({
    issue: { rule: "context.required" },
  });
  expect(checkCaller(review, { ...assistant, reviewGate }).ok).toBe(true);
  expect(
    checkCaller(review, {
      ...assistant,
      reviewGate: { ...reviewGate, submissionId: 2 },
    }).ok,
  ).toBe(false);
  expect(
    checkCaller(review, {
      ...assistant,
      reviewGate: { ...reviewGate, reviewer: "dev" },
    }).ok,
  ).toBe(false);
  expect(checkCaller(review, worker).ok).toBe(false);
  const roleReview = checked("task.stage.submission.review", {
    ...params(review.method),
    reviewAs: { kind: "worker" },
  });
  expect(
    checkCaller(roleReview, {
      ...worker,
      reviewGate: { ...target, reviewer: "dev" },
    }).ok,
  ).toBe(false);
  const reviewer = {
    ...worker,
    dispatch: {
      ...dispatch,
      assignment: { ...target, kind: "review" as const },
    },
    reviewGate: { ...target, reviewer: "dev" },
  };
  expect(checkCaller(roleReview, reviewer).ok).toBe(true);
  expect(
    checkCaller(checked("task.stage.submission.propose"), reviewer).ok,
  ).toBe(false);
  expect(
    checkCaller(
      checked("task.list", {
        ...params("task.list"),
        scope: [{ field: "workspace", value: "" }],
      }),
      observer,
    ).ok,
  ).toBe(false);
  expect(
    checkCaller(checked("runtime.subscribe"), {
      ...observer,
      authorize: () => false,
    }).ok,
  ).toBe(false);
  expect(checkCaller(checked("batch"), observer)).toMatchObject({
    issue: { rule: "caller.actor", path: "/params/operations/0/params" },
  });
  expect(checkCaller(checked("batch"), assistant).ok).toBe(true);
  expect(
    checkCaller(
      checked("batch", {
        ...writeBatch([op("task.setTitle", { taskId: "t1", title: "标题" })]),
        mode: { kind: "write", generation: other },
      }),
      worker,
    ),
  ).toMatchObject({ issue: { path: "/params/mode/generation" } });
});

test("AC-8: 文件关联、范围、相对路径与事件版本", () => {
  for (const method of ["role.get", "template.get", "checker.get"]) {
    const info = checked(method);
    const file = checked(method, {
      ...params(method),
      read: { kind: "file", path: "sub/index.md" },
    });
    const metadata = { path: "sub/index.md", size: 0, offset: 0, length: 0 };
    expect(responseChannel(info)).toBe("json");
    expect(checkFile(info, metadata).ok).toBe(false);
    expect(responseChannel(file)).toBe("file");
    expect(checkFile(file, metadata).ok).toBe(true);
    expect(checkFile(file, { ...metadata, path: "index.md" })).toMatchObject({
      issue: { rule: "file.path" },
    });
    expect(checkResponse(file, result(value(method))).ok).toBe(false);
    expect(checkResponse(file, fault("NOT_FOUND")).ok).toBe(true);
  }
  const file = checked("artifact.read");
  const meta = { path: "index.md", size: 12, offset: 0, length: 2 };
  for (const content of [
    { ...meta, size: 1 },
    { ...meta, offset: 1 },
    { ...meta, length: 1 },
    { ...meta, bytes: [] },
  ]) {
    expect(checkFile(file, content).ok).toBe(false);
  }
  expect(checkFile(file, undefined)).toMatchObject({
    issue: { rule: "data.json" },
  });
  for (const path of [
    "",
    "/",
    "/x",
    "c:x",
    "C:/x",
    "\\\\x\\y",
    "x\\y",
    "x//y",
    "./y",
    "x/../y",
    "x\0",
  ]) {
    expect(
      checkRequest(request(file.method, { ...file.params, path })).ok,
      path,
    ).toBe(false);
  }
  for (const range of [
    { kind: "all", offset: 0 },
    { kind: "bytes", offset: -1, length: 1 },
    { kind: "bytes", offset: 0, length: 0 },
    { kind: "bytes", offset: Number.MAX_SAFE_INTEGER, length: 1 },
    { kind: "bytes", offset: 0.1, length: 2 },
  ]) {
    expect(
      checkRequest(request(file.method, { ...file.params, range })).ok,
    ).toBe(false);
  }
  expect(
    checkResponse(
      checked("squad.get"),
      result({ id: other, name: "队", description: "", generation, rev: 1 }),
    ),
  ).toMatchObject({ issue: { rule: "rpc.scope" } });
  const fixedList = checked("role.list", {
    ...params("role.list"),
    snapshot: fixed,
  });
  expect(checkResponse(fixedList, result(value("role.list")))).toMatchObject({
    issue: { rule: "rpc.snapshot" },
  });
  expect(responseChannel(checked("runtime.subscribe"))).toBe("sse");
  for (const event of [
    undefined,
    { event: "ping", data: {} },
    { event: "runtime", data: { runtimeId: "r1", rev: 1.5 } },
    {
      event: "runtime",
      data: { runtimeId: "r1", rev: Number.MAX_SAFE_INTEGER + 1 },
    },
  ])
    expect(checkEvent(event).ok).toBe(false);
});

test("AC-9: 未决项编号与中文文档双向核对；ACP 通知不是 Runtime 动作", () => {
  const docs = readFileSync(new URL("../README.md", import.meta.url), "utf8");
  const entries = [...docs.matchAll(/^\| `([a-z-]+)` +\|/gm)].map(
    (match) => match[1],
  );
  expect(entries).toEqual(pendingDecisions.map(({ id }) => id));
  for (const item of pendingDecisions) {
    expect(
      item.fields &&
        item.owner &&
        item.exit &&
        item.provisional &&
        item.constraint &&
        item.source,
    ).toBeTruthy();
    if (item.methods !== "all")
      for (const method of item.methods) expect(actions[method]).toBeDefined();
    for (const action of Object.values(actions)) {
      expect(action.pending.includes(item.id)).toBe(
        item.methods === "all" ||
          item.methods.some((method) => method === action.method),
      );
    }
  }
  for (const method of ["session/update", "session/cancel"]) {
    expect(
      checkRequest({ jsonrpc: "2.0", method, params: { sessionId: "s1" } }).ok,
    ).toBe(false);
  }
});
