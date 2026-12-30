import { expect, it, vi } from "vitest";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import { Gateway, Grants, MemoryReceipts, uuidV7 } from "../src/gateway.js";
import type { Application, GrantSpec } from "../src/gateway.js";
import { Executions } from "../src/executions.js";
import { ResourcePool } from "../src/supervisor.js";
import { BusinessError } from "../src/rpc.js";

const squadId = "01955b60-7820-7000-8000-000000000001";

it("AC-4 retries canonical input only within the TTL, rejecting same-key changes and future skew", async () => {
  const now = 100_000_000;
  const grants = new Grants(() => now);
  const { grant } = grants.issue({ ...spec, expiresAt: now + 30_000 });
  const commit = vi.fn(() => ({
    value: { id: squadId, name: "test" },
    generation: squadId,
    rev: 1,
  }));
  const gateway = new Gateway({
    grants,
    receipts: new MemoryReceipts(),
    application: { authorize: () => true, prepare: () => ({ commit }) },
    now: () => now,
  });
  const signal = new AbortController().signal;
  const request = {
    jsonrpc: "2.0",
    method: "squad.create",
    id: uuidV7(now - 86_400_000 + 1),
    params: { name: "test", description: "" },
  } as const;
  try {
    const accepted = await gateway.call(request, grant, signal);
    expect(accepted).toHaveProperty("result.rev", 1);
    const id = request.id.toUpperCase();
    await expect(
      gateway.call(
        { ...request, id, params: { description: "", name: "test" } },
        grant,
        signal,
      ),
    ).resolves.toEqual({ ...accepted, id });
    await expect(
      gateway.call(
        { ...request, params: { ...request.params, name: "different" } },
        grant,
        signal,
      ),
    ).resolves.toHaveProperty("error.data.code", "INVALID_ARGUMENT");
    for (const [at, result] of [
      [now - 86_400_000, "REQUEST_EXPIRED"],
      [now + 60_001, "INVALID_ARGUMENT"],
    ] as const)
      await expect(
        gateway.call({ ...request, id: uuidV7(at) }, grant, signal),
      ).resolves.toHaveProperty("error.data.code", result);
    await expect(
      gateway.call({ ...request, id: uuidV7(now + 60_000) }, grant, signal),
    ).resolves.toHaveProperty("result.rev", 1);
    expect(commit).toHaveBeenCalledTimes(2);
  } finally {
    grants.close();
  }
});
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

it("AC-3/4 scope reconciliation resumes writes and scheduling across instances without replay", async () => {
  class Journal extends MemoryReceipts {
    unknownKey = "";
    override set(...args: Parameters<MemoryReceipts["set"]>) {
      super.set(...args);
      if (args[1].kind === "unknown") this.unknownKey = args[0];
    }
  }
  const receipts = new Journal();
  const grants = new Grants();
  const other = "01955b60-7820-7000-8000-000000000002";
  const { grant } = grants.issue({
    ...spec,
    methods: ["squad.setName"],
    squadIds: [squadId, other],
    expiresAt: Date.now() + 30_000,
  });
  const commit = vi.fn<(scope: string) => unknown>((scope) => ({
    generation: scope,
    rev: 2,
  }));
  commit.mockImplementationOnce(() => {
    throw new Error("possibly committed");
  });
  const application: Application = {
    authorize: () => true,
    prepare: ({ request }) => {
      if (request.method !== "squad.setName") throw new Error("expected write");
      const { squadId: scope } = request.params;
      return { commit: () => commit(scope) };
    },
  };
  const first = new Gateway({ grants, application, receipts });
  const next = new Gateway({ grants, application, receipts });
  const executions = new Executions(
    new ResourcePool(),
    () => {},
    () => {},
    (scope) => first.blocked(scope),
  );
  const request = {
    jsonrpc: "2.0",
    method: "squad.setName",
    id: uuidV7(),
    params: { squadId, generation: squadId, name: "test" },
  } as const;
  const signal = new AbortController().signal;
  const unknown = { error: { data: { code: "COMMIT_UNKNOWN" } } };
  try {
    await expect(first.call(request, grant, signal)).resolves.toMatchObject(
      unknown,
    );
    await expect(next.call(request, grant, signal)).resolves.toMatchObject(
      unknown,
    );
    await expect(
      executions.start(squadId, "blocked", [], "not-absolute", []),
    ).rejects.toThrow("COMMIT_UNKNOWN");
    await expect(
      executions.start(other, "unrelated", [], "not-absolute", []),
    ).rejects.toThrow("PROCESS_ISOLATION_UNAVAILABLE");
    await expect(
      next.call(
        {
          ...request,
          id: uuidV7(),
          params: { ...request.params, squadId: other, generation: other },
        },
        grant,
        signal,
      ),
    ).resolves.toHaveProperty("result.rev", 2);
    const receipt = receipts.get(receipts.unknownKey)!;
    const response = {
      jsonrpc: "2.0",
      id: request.id,
      result: { generation: squadId, rev: 1 },
    } as const;
    receipts.set(receipts.unknownKey, {
      ...receipt,
      kind: "terminal",
      response,
    });
    for (const gateway of [first, next]) {
      await expect(gateway.call(request, grant, signal)).resolves.toEqual(
        response,
      );
      await expect(
        gateway.call({ ...request, id: uuidV7() }, grant, signal),
      ).resolves.toHaveProperty("result.rev", 2);
    }
    await expect(
      executions.start(squadId, "restored", [], "not-absolute", []),
    ).rejects.toThrow("PROCESS_ISOLATION_UNAVAILABLE");
    expect(commit.mock.calls).toEqual([
      [squadId],
      [other],
      [squadId],
      [squadId],
    ]);
  } finally {
    await executions.close();
    grants.close();
  }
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
        if (name === "stale") throw new BusinessError("STALE", 1);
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
  await expect(run([write("one"), write("stale")])).resolves.toHaveProperty(
    "error.data",
    {
      code: "STALE",
      message: "STALE",
      details: { index: 1, code: "STALE" },
    },
  );
  expect(published).toBe("initial");
  expect(writes).toBe(0);
  await expect(
    run([write("one"), read, write("two"), read]),
  ).resolves.toMatchObject({
    result: { results: [null, { name: "one" }, null, { name: "two" }] },
  });
  expect(published).toBe("two");
  expect(writes).toBe(1);
});

it("allows only a create-only Preset batch under the issuing grant and returned squad version", async () => {
  const grants = new Grants();
  const input = {
    actor: "Assistant",
    principalId: "assistant",
    squadIds: [],
    methods: [
      "squad.create",
      "batch",
      "role.put",
      "squad.get",
      "squad.setName",
    ],
    expiresAt: Date.now() + 30_000,
  } as const;
  const { grant } = grants.issue({ ...input, allowPresetBootstrap: true });
  const normal = grants.issue(input).grant;
  const gateway = new Gateway({
    grants,
    receipts: new MemoryReceipts(),
    application: {
      authorize: () => true,
      prepare: () => ({
        commit: () => ({
          value: { id: squadId, name: "test" },
          generation: squadId,
          rev: 1,
        }),
      }),
    },
  });
  const signal = new AbortController().signal;
  const batch = (
    id = squadId,
    generation = squadId,
    operation: unknown = {
      method: "role.put",
      params: {
        id: "agent",
        source: { kind: "cid", cid: "content" },
        expectedRef: null,
      },
    },
  ) => {
    const request = checkRequest({
      jsonrpc: "2.0",
      id: uuidV7(),
      method: "batch",
      params: {
        squadId: id,
        mode: { kind: "write", generation },
        operations: [operation],
      },
    });
    if (!request.ok) throw new Error(request.issue.rule);
    return request.value;
  };
  const observed = batch();
  try {
    expect(() => gateway.authorize(observed, grant, signal)).toThrow(
      "FORBIDDEN",
    );
    const create = {
      jsonrpc: "2.0",
      id: uuidV7(),
      method: "squad.create",
      params: { name: "test", description: "" },
    } as const;
    await expect(gateway.call(create, grant, signal)).resolves.toHaveProperty(
      "result.value.id",
      squadId,
    );
    expect(() => gateway.authorize(observed, normal, signal)).toThrow(
      "FORBIDDEN",
    );
    expect(() => gateway.authorize(batch(uuidV7()), grant, signal)).toThrow(
      "FORBIDDEN",
    );
    expect(() =>
      gateway.authorize(batch(squadId, uuidV7()), grant, signal),
    ).toThrow("FORBIDDEN");
    expect(() =>
      gateway.authorize(
        batch(squadId, squadId, {
          method: "squad.setName",
          params: { name: "denied" },
        }),
        grant,
        signal,
      ),
    ).toThrow("FORBIDDEN");
    expect(() => gateway.authorize(observed, grant, signal)).not.toThrow();
    expect(() => gateway.authorize(observed, grant, signal)).not.toThrow();
    await gateway.call(create, grant, signal);
    expect(() => gateway.authorize(batch(), grant, signal)).toThrow(
      "FORBIDDEN",
    );
    expect(() =>
      gateway.authorize(
        {
          jsonrpc: "2.0",
          id: uuidV7(),
          method: "squad.get",
          params: { squadId },
        },
        grant,
        signal,
      ),
    ).toThrow("FORBIDDEN");
  } finally {
    grants.close();
  }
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
