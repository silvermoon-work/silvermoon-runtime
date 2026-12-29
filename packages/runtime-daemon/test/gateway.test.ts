import { expect, it, vi } from "vitest";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import { Gateway, Grants, MemoryReceipts, uuidV7 } from "../src/gateway.js";
import type { Application, GrantSpec } from "../src/gateway.js";

const squadId = "01955b60-7820-7000-8000-000000000001";
const spec: GrantSpec = {
  actor: "Assistant",
  principalId: "assistant",
  methods: ["squad.create"],
  squadIds: [],
  expiresAt: 20_000,
};

function setup(prepare: NonNullable<Application["prepare"]>) {
  const grants = new Grants(() => 10_000);
  const { grant, token } = grants.issue(spec);
  const gateway = new Gateway({
    grants,
    application: { authorize: () => true, prepare },
    receipts: new MemoryReceipts(),
    now: () => 10_000,
  });
  const request = {
    jsonrpc: "2.0",
    id: uuidV7(10_000),
    method: "squad.create",
    params: { name: "test", description: "" },
  } as const;
  const call = () => gateway.call(request, grant, new AbortController().signal);
  return { grants, grant, token, gateway, request, call };
}

it("AC-9 reconnect replays a terminal write, not the application commit", async () => {
  const commit = vi.fn(() => ({
    value: { id: squadId, name: "test" },
    generation: squadId,
    rev: 1,
  }));
  const { call } = setup(() => ({ commit }));
  const first = await call();
  expect(first).toHaveProperty("result.value.id", squadId);
  await expect(call()).resolves.toEqual(first);
  expect(commit).toHaveBeenCalledTimes(1);
});

it("AC-9 late-write rejects a candidate released after revocation", async () => {
  const entered = Promise.withResolvers<void>();
  const resume = Promise.withResolvers<void>();
  const commit = vi.fn();
  const { call, grants, grant, token } = setup(async () => {
    entered.resolve();
    await resume.promise;
    return { commit };
  });
  const pending = call();
  await entered.promise;
  grants.revoke(grant.id);
  expect(grants.resolve(`Bearer ${token}`)).toBeUndefined();
  resume.resolve();
  await expect(pending).resolves.toHaveProperty("error.data.code", "FORBIDDEN");
  expect(commit).not.toHaveBeenCalled();
});

it("AC-4 rejects an invalid commit result and fences later writes in that scope", async () => {
  const commit = vi.fn(() => ({ rev: 99, invalid: true }));
  const { call, gateway, grant, request } = setup(() => ({ commit }));
  const unknown = { error: { data: { code: "COMMIT_UNKNOWN" } } };
  await expect(call()).resolves.toMatchObject(unknown);
  await expect(call()).resolves.toMatchObject(unknown);
  await expect(
    gateway.call(
      { ...request, id: uuidV7(10_000) },
      grant,
      new AbortController().signal,
    ),
  ).resolves.toMatchObject(unknown);
  expect(commit).toHaveBeenCalledTimes(1);
});

it("AC-4 dispatches an authorized atomic batch once and never prepares a denied tail", async () => {
  const grants = new Grants();
  const { grant } = grants.issue({
    actor: "Assistant",
    principalId: "assistant",
    squadIds: [squadId],
    methods: ["batch", "squad.get", "squad.setName"],
    expiresAt: Date.now() + 30_000,
  });
  let published = "initial";
  let writes = 0;
  const prepare = vi.fn<NonNullable<Application["prepare"]>>(({ request }) => {
    if (request.method !== "batch") throw new Error("expected batch");
    let name = published;
    const results = request.params.operations.map(({ method, params }) => {
      if (method === "squad.setName" && "name" in params) {
        name = String(params.name);
        return null;
      }
      return { id: squadId, name, description: "" };
    });
    return {
      commit() {
        published = name;
        return { generation: squadId, rev: ++writes, results };
      },
    };
  });
  const gateway = new Gateway({
    grants,
    receipts: new MemoryReceipts(),
    application: { authorize: () => true, prepare },
  });
  const run = (operations: unknown[]) => {
    const request = checkRequest({
      jsonrpc: "2.0",
      id: uuidV7(),
      method: "batch",
      params: {
        squadId,
        mode: { kind: "write", generation: squadId },
        operations,
      },
    });
    if (!request.ok) throw new Error(request.issue.rule);
    return gateway.call(request.value, grant, new AbortController().signal);
  };
  const write = (name: string) => ({
    method: "squad.setName",
    params: { name },
  });
  const read = { method: "squad.get", params: {} };
  await expect(
    run([
      write("one"),
      { method: "squad.setDescription", params: { description: "denied" } },
    ]),
  ).resolves.toMatchObject({
    error: { data: { code: "FORBIDDEN", details: { index: 1 } } },
  });
  expect(prepare).not.toHaveBeenCalled();
  expect(published).toBe("initial");
  await expect(
    run([write("one"), read, write("two"), read]),
  ).resolves.toMatchObject({
    result: { results: [null, { name: "one" }, null, { name: "two" }] },
  });
  expect(published).toBe("two");
  expect(writes).toBe(1);
});

it("AC-8 hard denies Worker andon resolution and rejects a replaced dispatch", async () => {
  const grants = new Grants(Date.now, () => true);
  const worker = {
    actor: "Worker",
    principalId: "dev",
    squadIds: [squadId],
    methods: ["note.save", "task.resolveAndon"],
    expiresAt: Date.now() + 30_000,
    dispatch: {
      dispatchId: "one",
      squadId,
      generation: squadId,
      runtimeId: "runtime",
      executionId: "execution-one",
      taskId: "t1",
      stageId: "impl",
      role: "dev",
      active: true,
      expectedTaskRev: 1,
      assignment: { kind: "proposal" },
      createdBacklogIds: new Set<string>(),
    },
  } as const;
  const old = grants.issue(worker);
  const prepare = vi.fn(() => ({ commit: () => ({ version: 1 }) }));
  const gateway = new Gateway({
    grants,
    receipts: new MemoryReceipts(),
    application: { authorize: () => true, prepare },
  });
  const signal = new AbortController().signal;
  expect(gateway.allows(old.grant, "task.resolveAndon")).toBe(false);
  await expect(
    gateway.call(
      {
        jsonrpc: "2.0",
        id: uuidV7(),
        method: "task.resolveAndon",
        params: {
          squadId,
          generation: squadId,
          taskId: "t1",
          expectedAndonRev: 1,
          reason: "test",
        },
      },
      old.grant,
      signal,
    ),
  ).resolves.toMatchObject({ error: { data: { code: "FORBIDDEN" } } });
  grants.revokeDispatch("one");
  const next = grants.issue({
    ...worker,
    dispatch: {
      ...worker.dispatch,
      dispatchId: "two",
      executionId: "execution-two",
    },
  });
  const note = {
    jsonrpc: "2.0",
    id: uuidV7(),
    method: "note.save",
    params: { squadId, text: "" },
  } as const;
  await expect(gateway.call(note, old.grant, signal)).resolves.toMatchObject({
    error: { data: { code: "FORBIDDEN" } },
  });
  await expect(gateway.call(note, next.grant, signal)).resolves.toMatchObject({
    result: { version: 1 },
  });
  expect(prepare).toHaveBeenCalledTimes(1);
});
