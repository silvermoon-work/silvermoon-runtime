import { Agent, get, request } from "node:http";
import type { IncomingMessage, RequestOptions } from "node:http";
import { expect, it, vi } from "vitest";
import { parseJson } from "../src/input.js";
import { startTransport } from "../src/transport.js";
import { bindWindowsPipe } from "../src/windows-pipe.js";
import { Gateway, Grants, MemoryReceipts, uuidV7 } from "../src/gateway.js";
import type { Application } from "../src/gateway.js";
import { NotDelivered } from "../src/rpc.js";
import { SquadVersions } from "../src/versions.js";

const squadId = "01955b60-7820-7000-8000-000000000001";
const pipe =
  process.platform === "win32"
    ? `\\\\.\\pipe\\sm-transport-test-${process.pid}`
    : `/tmp/sm-transport-test-${process.pid}.sock`;
const cid = "bafybeifxuygqcjioqgbystrrmmdhk6zu5ws744chudl4yfw2g7za23iz3a";
const secondCid = "bafybeibm73j4dexfwih2pbf3ihpsiuldpvrb7ddbg76d366tcrpx6h3bbe";

function post(options: RequestOptions, body: unknown) {
  const pending = Promise.withResolvers<IncomingMessage>();
  const req = request(
    { agent: false, ...options, method: "POST" },
    pending.resolve,
  );
  req.on("error", pending.reject);
  req.end(JSON.stringify(body));
  return pending.promise;
}

async function setup(
  application: Application,
  receipts = new MemoryReceipts(),
  actor: "Assistant" | "Worker" = "Assistant",
) {
  const grants = new Grants(Date.now, () => actor === "Worker");
  const { token, grant } = grants.issue({
    ...(actor === "Assistant"
      ? { actor }
      : {
          actor,
          dispatch: {
            dispatchId: "dispatch",
            executionId: "execution",
            generation: squadId,
            squadId,
            runtimeId: "runtime",
            taskId: "t1",
            stageId: "impl",
            role: "dev",
            active: true,
            expectedTaskRev: 1,
            assignment: { kind: "proposal" },
            createdBacklogIds: new Set<string>(),
          },
        }),
    principalId: actor,
    methods: [
      "runtime.subscribe",
      "adapter.list",
      "artifact.read",
      "squad.create",
      "task.resolveAndon",
      "task.raiseAndon",
      "task.stage.submission.review",
      "note.save",
      "batch",
      "squad.get",
    ],
    squadIds: [squadId],
    expiresAt: Date.now() + 60_000,
  });
  const gateway = new Gateway({
    grants,
    application,
    receipts,
  });
  const transport = await startTransport({
    gateway,
    ipc: pipe,
    ...(process.platform === "win32" ? { bindIpc: bindWindowsPipe } : {}),
  });
  return { ...transport, grants, grant, authorization: `Bearer ${token}` };
}

const rpc = (method: string, params = {}) => ({
  jsonrpc: "2.0",
  id: uuidV7(),
  method,
  params,
});
const envelope = (method: string, params = {}) => ({
  jsonrpc: "2.0",
  id: 1,
  method,
  params,
});
const ipcOptions = (
  authorization: string,
  path = "/rpc",
  accept = "application/json",
) => ({
  socketPath: pipe,
  path,
  headers: { authorization, accept, "content-type": "application/json" },
});
async function bytes(response: IncomingMessage) {
  const parts: Buffer[] = [];
  for await (const part of response) parts.push(Buffer.from(part));
  return Buffer.concat(parts);
}
async function json(response: IncomingMessage): Promise<unknown> {
  return JSON.parse((await bytes(response)).toString());
}

function frames(response: IncomingMessage) {
  const chunks = response[Symbol.asyncIterator]();
  let pending = "";
  return async () => {
    while (!pending.includes("\n\n")) {
      const { value, done } = await chunks.next();
      if (done) throw new Error("SSE_EOF");
      pending += String(value);
    }
    const end = pending.indexOf("\n\n");
    const frame = pending.slice(0, end);
    pending = pending.slice(end + 2);
    return frame;
  };
}

it("AC-6 live SSE coalesces updates by domain and stops polling after the last listener", async () => {
  let root = cid;
  let checks = 0;
  const versions = new SquadVersions(
    "r1",
    () => {
      checks++;
      return root;
    },
    () => {},
  );
  const service = await setup({ authorize: () => true, watch: () => versions });
  const options = ipcOptions(
    service.authorization,
    "/events",
    "text/event-stream",
  );
  const body = rpc("runtime.subscribe", { squadId });
  try {
    const [a, b] = await Promise.all([
      post(options, body),
      post(options, body),
    ]);
    const left = frames(a);
    const right = frames(b);
    for (const read of [left, right]) {
      expect(await read()).toBe(`event: bundle\ndata: {"cid":"${cid}"}`);
      expect(await read()).toBe(
        'event: runtime\ndata: {"runtimeId":"r1","rev":0}',
      );
    }
    a.pause();
    for (let i = 0; i < 50; i++) versions.runtimeChanged();
    for (const read of [left, right])
      expect(await read()).toBe(
        'event: runtime\ndata: {"runtimeId":"r1","rev":50}',
      );
    root = secondCid;
    await versions.checkRoot();
    for (const read of [left, right])
      expect(await read()).toBe(`event: bundle\ndata: {"cid":"${secondCid}"}`);
    a.destroy();
    const remaining = checks;
    await expect
      .poll(() => checks, { timeout: 3500 })
      .toBeGreaterThan(remaining);
    b.destroy();
    await new Promise((resolve) => setTimeout(resolve, 200));
    const stopped = checks;
    await new Promise((resolve) => setTimeout(resolve, 2150));
    expect(checks).toBe(stopped);
  } finally {
    await service.stop();
  }
}, 10_000);

it("AC-5 length mismatch truncates rather than returning success; all, empty, and revocation close sources", async () => {
  const closed: string[] = [];
  let pulls = 0;
  let checkLength = Promise.withResolvers<void>();
  const buffer = Buffer.alloc(65536, 0x7f);
  const service = await setup({
    authorize: () => true,
    openFile: ({ request }) => {
      if (request.method !== "artifact.read")
        throw new Error("unexpected request");
      const { path } = request.params;
      const size =
        path === "empty"
          ? 0
          : path === "slow" || path === "disconnect"
            ? buffer.length * 800
            : 2;
      return {
        metadata: { path, size, offset: 0, length: size },
        chunks: (async function* () {
          if (path === "empty") return;
          if (path === "short" || path === "long") await checkLength.promise;
          if (path === "short") {
            yield buffer.subarray(0, 1);
            return;
          }
          if (path === "long") {
            yield buffer.subarray(0, 2);
            yield buffer.subarray(0, 1);
            return;
          }
          if (path === "all") {
            yield buffer.subarray(0, 2);
            return;
          }
          for (let i = 0; i < 800; i++) {
            pulls++;
            yield buffer;
          }
        })(),
        close() {
          closed.push(path);
        },
      };
    },
  });
  const options = ipcOptions(
    service.authorization,
    "/file",
    "application/octet-stream",
  );
  const open = (path: string) =>
    post(
      options,
      rpc("artifact.read", {
        squadId,
        taskId: "t1",
        stageId: "test",
        submissionId: 1,
        path,
        range: { kind: "all" },
      }),
    );
  try {
    for (const path of ["all", "empty"]) {
      const body = await bytes(await open(path));
      const offset = 4 + body.readUInt32BE();
      expect(JSON.parse(body.subarray(4, offset).toString())).toMatchObject({
        path,
        offset: 0,
        length: path === "all" ? 2 : 0,
      });
      expect(body.subarray(offset)).toEqual(
        path === "all" ? buffer.subarray(0, 2) : Buffer.alloc(0),
      );
    }
    for (const path of ["short", "long"]) {
      checkLength = Promise.withResolvers<void>();
      const response = await open(path);
      checkLength.resolve();
      await expect(bytes(response)).rejects.toThrow();
      expect(response.complete).toBe(false);
    }
    const disconnect = await open("disconnect");
    disconnect.destroy();
    await expect.poll(() => closed.includes("disconnect")).toBe(true);
    pulls = 0;
    const slow = await open("slow");
    slow.pause();
    await expect.poll(() => pulls).toBeGreaterThan(0);
    expect(pulls).toBeLessThan(800);
    service.grants.revoke(service.grant.id);
    await expect(bytes(slow)).rejects.toThrow();
    expect(slow.complete).toBe(false);
    expect(closed).toEqual([
      "all",
      "empty",
      "short",
      "long",
      "disconnect",
      "slow",
    ]);
  } finally {
    checkLength.resolve();
    await service.stop();
  }
});

async function initMcp(options: RequestOptions) {
  const response = await post(
    options,
    envelope("initialize", {
      protocolVersion: "2025-11-25",
      capabilities: {},
      clientInfo: { name: "test", version: "1" },
    }),
  );
  expect(response.statusCode).toBe(200);
  const sessionId = response.headers["mcp-session-id"];
  await bytes(response);
  expect(sessionId).toEqual(expect.any(String));
  const session = {
    ...options,
    headers: {
      ...options.headers,
      "mcp-session-id": String(sessionId),
      "mcp-protocol-version": "2025-11-25",
    },
  };
  const ready = await post(session, {
    jsonrpc: "2.0",
    method: "notifications/initialized",
  });
  expect(ready.statusCode).toBe(202);
  await bytes(ready);
  return session;
}

it("AC-4/7 quota shares 32 connections between IPC and MCP and releases closed slots", async () => {
  const ready = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let reads = 0;
  const service = await setup({
    authorize: () => true,
    read: async () => {
      if (++reads === 31) ready.resolve();
      await release.promise;
      return { items: [], next: null };
    },
  });
  const agent = new Agent({ keepAlive: true, maxSockets: 1 });
  const call = rpc("adapter.list", { page: { limit: 1, cursor: null } });
  const ipc = ipcOptions(service.authorization);
  const parked = Array.from({ length: 31 }, () => {
    const req = request({ ...ipc, agent: false, method: "POST" }, (res) =>
      res.resume(),
    );
    req.on("error", () => {});
    req.end(JSON.stringify(call));
    return req;
  });
  const options = {
    hostname: "127.0.0.1",
    port: service.port,
    path: "/mcp/assistant",
    headers: {
      authorization: service.authorization,
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
    },
  };
  try {
    await ready.promise;
    const session = await initMcp({ ...options, agent });
    const overflow = await post(options, envelope("ping"));
    expect(overflow.statusCode).toBe(429);
    await bytes(overflow);
    const ipcOverflow = await post(ipc, call);
    expect(ipcOverflow.statusCode).toBe(429);
    await bytes(ipcOverflow);
    parked[0]!.destroy();
    await expect
      .poll(async () => {
        const probe = await post(
          { ...session, agent: false },
          envelope("ping"),
        );
        await bytes(probe);
        return probe.statusCode;
      })
      .toBe(200);
    expect(reads).toBe(31);
  } finally {
    agent.destroy();
    release.resolve();
    for (const req of parked) req.destroy();
    await service.stop();
  }
}, 12_000);

it("AC-7/9 MCP reconnect invalidates closed sessions, keeps retry UUID, and consumes a frozen IPC locator", async () => {
  const observed: string[] = [];
  let unknown = 0;
  let closed = 0;
  const contents = Buffer.from([0x00, 0xff]);
  const service = await setup({
    authorize: () => true,
    discover: () => true,
    prepare: ({ request }) => {
      observed.push(request.id);
      if (observed.length === 1) throw new NotDelivered();
      return {
        commit: () => {
          if (observed.length === 4) {
            unknown++;
            throw new Error("uncertain");
          }
          return {
            generation: squadId,
            rev: observed.length,
            value: { id: squadId, name: "test" },
          };
        },
      };
    },
    openFile: () => ({
      metadata: {
        path: "index.md",
        size: contents.length,
        offset: 0,
        length: contents.length,
      },
      chunks: (async function* () {
        yield contents;
      })(),
      close() {
        closed++;
      },
    }),
  });
  const options = {
    hostname: "127.0.0.1",
    port: service.port,
    path: "/mcp/assistant",
    headers: {
      authorization: service.authorization,
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
    },
  };
  const call = envelope("tools/call", {
    name: "squad.create",
    arguments: { name: "test", description: "" },
  });
  try {
    const first = await initMcp(options);
    expect(await json(await post(first, call))).toHaveProperty(
      "result.structuredContent.rev",
      2,
    );
    expect(observed[0]).toBe(observed[1]);
    expect(observed[0]).toMatch(/^[a-f\d-]{14}7[a-f\d-]{21}$/);
    const deleted = await new Promise<IncomingMessage>((resolve, reject) => {
      request({ ...first, method: "DELETE", agent: false }, resolve)
        .on("error", reject)
        .end();
    });
    expect(deleted.statusCode).toBe(204);
    await bytes(deleted);
    const old = await post(first, call);
    expect(old.statusCode).toBe(404);
    await bytes(old);
    const second = await initMcp(options);
    expect(second.headers["mcp-session-id"]).not.toBe(
      first.headers["mcp-session-id"],
    );
    expect(await json(await post(second, call))).toHaveProperty(
      "result.structuredContent.rev",
      3,
    );
    expect(observed[2]).not.toBe(observed[0]);
    expect(await json(await post(second, call))).toHaveProperty(
      "result.isError",
      true,
    );
    expect(observed).toHaveLength(4);
    expect(unknown).toBe(1);
    const args = {
      squadId,
      taskId: "t1",
      stageId: "test",
      submissionId: 1,
      path: "index.md",
      range: { kind: "all" },
    };
    const result = await bytes(
      await post(
        second,
        envelope("tools/call", { name: "artifact.read", arguments: args }),
      ),
    );
    const locator = /silvermoon-file:([\w-]+)/.exec(result.toString())?.[1];
    expect(locator).toBeDefined();
    const file = ipcOptions(
      service.authorization,
      "/file",
      "application/octet-stream",
    );
    const target = {
      ...file,
      headers: { ...file.headers, "x-runtime-file-locator": locator! },
    };
    const wrong = await post(
      target,
      rpc("artifact.read", { ...args, path: "other.md" }),
    );
    expect(await json(wrong)).toHaveProperty("error.data.code", "FORBIDDEN");
    const received = await bytes(
      await post(target, rpc("artifact.read", args)),
    );
    expect(received.subarray(4 + received.readUInt32BE())).toEqual(contents);
    expect(
      await json(await post(target, rpc("artifact.read", args))),
    ).toHaveProperty("error.data.code", "FORBIDDEN");
    expect(closed).toBe(1);
  } finally {
    await service.stop();
  }
});

it("AC-9 late-write Worker loses to D2 rotation and stop-line but does not roll back an entered commit (AC-8)", async () => {
  const entered = Promise.withResolvers<void>();
  const replace = Promise.withResolvers<void>();
  const committing = Promise.withResolvers<void>();
  const complete = Promise.withResolvers<void>();
  const stopping = Promise.withResolvers<void>();
  const stopLine = Promise.withResolvers<void>();
  const queued = Promise.withResolvers<void>();
  class Journal extends MemoryReceipts {
    override set(...args: Parameters<MemoryReceipts["set"]>) {
      super.set(...args);
      if (
        args[1].kind === "pending" &&
        args[1].fingerprint.includes("after stop")
      )
        queued.resolve();
    }
  }
  const published: string[] = [];
  let discarded = 0;
  const service = await setup(
    {
      authorize: () => true,
      reviewGate: () => ({
        taskId: "t1",
        stageId: "impl",
        submissionId: 1,
        gateId: "g1",
        reviewer: "dev",
      }),
      prepare: async ({ request }) => {
        if (request.method === "task.raiseAndon")
          return {
            async commit() {
              stopping.resolve();
              await stopLine.promise;
              return { generation: squadId, rev: 1, value: { andonRev: 1 } };
            },
          };
        if (request.method === "task.stage.submission.review")
          return {
            commit: () => ({
              generation: squadId,
              rev: 2,
              value: { submissionStatus: "approved", consensusRev: 1 },
            }),
          };
        if (request.method !== "note.save")
          throw new Error("unexpected request");
        const { text } = request.params;
        if (text === "D1") {
          entered.resolve();
          await replace.promise;
        }
        return {
          discard() {
            discarded++;
          },
          async commit() {
            published.push(text);
            if (text === "D2") {
              committing.resolve();
              await complete.promise;
            }
            return { version: published.length };
          },
        };
      },
    },
    new Journal(),
    "Worker",
  );
  if (service.grant.actor !== "Worker") throw new Error("expected Worker");
  const worker = service.grant;
  const rotate = (dispatchId: string) => {
    const issued = service.grants.issue({
      ...worker,
      dispatch: {
        ...worker.dispatch,
        dispatchId,
        executionId: dispatchId,
        assignment: {
          kind: "review",
          taskId: "t1",
          stageId: "impl",
          submissionId: 1,
          gateId: "g1",
        },
      },
    });
    return ipcOptions(`Bearer ${issued.token}`);
  };
  const note = (target: RequestOptions, text: string) =>
    post(target, rpc("note.save", { squadId, text })).then(json);
  const waitFor = (barrier: Promise<void>, response: Promise<unknown>) =>
    Promise.race([
      barrier,
      response.then((value) => {
        throw new Error(
          `Request finished before its barrier: ${JSON.stringify(value)}`,
        );
      }),
    ]);
  try {
    const pending = note(ipcOptions(service.authorization), "D1");
    await waitFor(entered.promise, pending);
    service.grants.revokeDispatch(worker.dispatch.dispatchId);
    const d2 = rotate("D2");
    replace.resolve();
    expect(await pending).toHaveProperty("error.data.code", "FORBIDDEN");
    expect(discarded).toBe(1);
    const review = {
      squadId,
      generation: squadId,
      taskId: "t1",
      stageId: "impl",
      submissionId: 1,
      gateId: "g1",
      decision: { kind: "approve", comment: "" },
      reviewAs: { kind: "worker" },
    };
    for (const change of [
      { generation: uuidV7() },
      { submissionId: 2 },
      { gateId: "other" },
    ]) {
      expect(
        await json(
          await post(
            d2,
            rpc("task.stage.submission.review", { ...review, ...change }),
          ),
        ),
      ).toHaveProperty("error.data.code", "FORBIDDEN");
    }
    expect(
      await json(await post(d2, rpc("task.stage.submission.review", review))),
    ).toHaveProperty("result.value.submissionStatus", "approved");
    const reverse = note(d2, "D2");
    await waitFor(committing.promise, reverse);
    service.grants.revokeDispatch("D2");
    complete.resolve();
    expect(await reverse).toHaveProperty("error.data.code", "FORBIDDEN");
    expect(published).toEqual(["D2"]);

    const d3 = rotate("D3");
    const stop = post(
      d3,
      rpc("task.raiseAndon", {
        squadId,
        generation: squadId,
        expectedTaskRev: 1,
        reason: "stop",
      }),
    ).then(json);
    await waitFor(stopping.promise, stop);
    const d4 = rotate("D4");
    const late = note(d4, "after stop");
    await waitFor(queued.promise, late);
    stopLine.resolve();
    expect(await stop).toHaveProperty("result.value.andonRev", 1);
    expect(await late).toHaveProperty("error.data.code", "FORBIDDEN");
    const rejected = await post(
      d3,
      rpc("note.save", { squadId, text: "after stop" }),
    );
    expect(rejected.statusCode).toBe(401);
    await bytes(rejected);
    expect(published).toEqual(["D2"]);
  } finally {
    replace.resolve();
    complete.resolve();
    stopLine.resolve();
    await service.stop();
  }
});

it("AC-8 Assistant can resolve andon through its own MCP entry", async () => {
  const service = await setup({
    authorize: () => true,
    discover: () => true,
    prepare: () => ({
      commit: () => ({
        generation: squadId,
        rev: 1,
        value: { status: "active" },
      }),
    }),
  });
  try {
    const target = await initMcp({
      hostname: "127.0.0.1",
      port: service.port,
      path: "/mcp/assistant",
      headers: {
        authorization: service.authorization,
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
      },
    });
    const outcome = await json(
      await post(
        target,
        envelope("tools/call", {
          name: "task.resolveAndon",
          arguments: {
            squadId,
            generation: squadId,
            taskId: "t1",
            expectedAndonRev: 1,
            reason: "resolved",
          },
        }),
      ),
    );
    expect(outcome).toHaveProperty(
      "result.structuredContent.value.status",
      "active",
    );
  } finally {
    await service.stop();
  }
});
it("AC-4 real IPC arrays preserve per-entry errors and never execute notifications", async () => {
  let reads = 0;
  const service = await setup({
    authorize: () => true,
    read: () => {
      reads++;
      return { items: [], next: null };
    },
  });
  const valid = rpc("adapter.list", { page: { limit: 1, cursor: null } });
  const { id, ...notification } = valid;
  const bad = rpc("not.a.method");
  try {
    const options = ipcOptions(service.authorization);
    expect(
      await json(
        await post(options, [
          valid,
          notification,
          4,
          bad,
          rpc("runtime.subscribe", { squadId }),
        ]),
      ),
    ).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ id, result: { items: [], next: null } }),
        expect.objectContaining({
          id: null,
          error: expect.objectContaining({ code: -32600 }),
        }),
        expect.objectContaining({
          id: bad.id,
          error: expect.objectContaining({ code: -32601 }),
        }),
        expect.objectContaining({
          error: expect.objectContaining({ code: -32602 }),
        }),
      ]),
    );
    const empty = await post(options, [notification, notification]);
    expect(empty.statusCode).toBe(204);
    expect(await bytes(empty)).toHaveLength(0);
    expect(reads).toBe(1);
  } finally {
    await service.stop();
  }
});

it("AC-9 reconnect retries the same IPC write after dropping the first connection", async () => {
  const committed = Promise.withResolvers<void>();
  const recorded = Promise.withResolvers<void>();
  const deliver = Promise.withResolvers<void>();
  class Journal extends MemoryReceipts {
    override set(...args: Parameters<MemoryReceipts["set"]>) {
      super.set(...args);
      if (args[1].kind === "terminal") recorded.resolve();
    }
  }
  let published = 0;
  const service = await setup(
    {
      authorize: () => true,
      prepare: () => ({
        commit: async () => {
          published++;
          committed.resolve();
          await deliver.promise;
          return {
            generation: squadId,
            rev: published,
            value: { id: squadId, name: "test" },
          };
        },
      }),
    },
    new Journal(),
  );
  const options = {
    path: "/rpc",
    socketPath: pipe,
    headers: {
      authorization: service.authorization,
      "content-type": "application/json",
      accept: "application/json",
    },
  };
  const body = {
    jsonrpc: "2.0",
    id: uuidV7(),
    method: "squad.create",
    params: { name: "test", description: "" },
  };
  try {
    const first = request({ agent: false, ...options, method: "POST" });
    const closed = Promise.withResolvers<void>();
    first.on("error", () => {});
    first.once("close", closed.resolve);
    first.end(JSON.stringify(body));
    await committed.promise;
    first.destroy();
    await closed.promise;
    deliver.resolve();
    await recorded.promise;
    const retry = await post(options, body);
    let output = "";
    for await (const chunk of retry) output += String(chunk);
    expect(JSON.parse(output)).toMatchObject({
      id: body.id,
      result: { rev: 1, value: { id: squadId } },
    });
    expect(published).toBe(1);
  } finally {
    deliver.resolve();
    await service.stop();
  }
});

it("AC-4 rejects duplicate decoded JSON keys and unsafe numbers", () => {
  expect(() => parseJson(Buffer.from('{"id":1,"\\u0069d":2}'))).toThrow();
  expect(() => parseJson(Buffer.from("9007199254740993"))).toThrow();
  expect(parseJson(Buffer.from('{"a":[true,null,"x"]}'))).toEqual({
    a: [true, null, "x"],
  });
});

it("AC-6 reconnect sends both versions without regressing across initialization", async () => {
  let version = 1;
  let released = 0;
  const service = await setup({
    authorize: () => true,
    watch: () => ({
      listen: (notify) => {
        notify({
          event: "runtime",
          data: { runtimeId: "runtime", rev: ++version },
        });
        return () => {
          released++;
        };
      },
      current: () => [
        { event: "bundle", data: { cid } },
        { event: "runtime", data: { runtimeId: "runtime", rev: 1 } },
      ],
    }),
  });
  try {
    for (const rev of [2, 3]) {
      const response = await post(
        {
          path: "/events",
          socketPath: pipe,
          headers: {
            authorization: service.authorization,
            "content-type": "application/json",
            accept: "text/event-stream",
          },
        },
        {
          jsonrpc: "2.0",
          id: uuidV7(),
          method: "runtime.subscribe",
          params: { squadId },
        },
      );
      expect(response.statusCode).toBe(200);
      let output = "";
      for await (const chunk of response) {
        output += String(chunk);
        if (output.split("\n\n").length >= 3) break;
      }
      expect(output).toContain(`event: bundle\ndata: {"cid":"${cid}"}`);
      expect(output).toContain(
        `event: runtime\ndata: {"runtimeId":"runtime","rev":${rev}}`,
      );
      await expect.poll(() => released).toBe(rev - 1);
    }
  } finally {
    await service.stop();
  }
});

it("AC-4/7 quota charges inner operations on both ingress paths before dispatch", async () => {
  let invoked = 0;
  let time = performance.now();
  const service = await setup({
    authorize: () => true,
    discover: () => true,
    read: ({ request }) => {
      invoked++;
      if (request.method !== "batch") throw new Error("expected batch");
      return {
        results: request.params.operations.map(() => ({
          id: squadId,
          name: "test",
          description: "",
        })),
        generation: squadId,
        rev: 1,
      };
    },
  });
  const headers = {
    authorization: service.authorization,
    "content-type": "application/json",
    accept: "application/json, text/event-stream",
  };
  const options = {
    hostname: "127.0.0.1",
    port: service.port,
    path: "/mcp/assistant",
    headers,
  };
  const batch = {
    squadId,
    mode: { kind: "read", snapshot: { kind: "latest" } },
    operations: Array.from({ length: 120 }, () => ({
      method: "squad.get",
      params: {},
    })),
  };
  const clock = vi.spyOn(performance, "now").mockImplementation(() => time);
  try {
    const initialized = await post(options, {
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: "2025-11-25",
        capabilities: {},
        clientInfo: { name: "test", version: "1" },
      },
    });
    initialized.resume();
    const session = {
      ...options,
      headers: {
        ...headers,
        "mcp-session-id": String(initialized.headers["mcp-session-id"]),
        "mcp-protocol-version": "2025-11-25",
      },
    };
    (
      await post(session, {
        jsonrpc: "2.0",
        method: "notifications/initialized",
      })
    ).resume();
    const ipc = await post(
      { socketPath: pipe, path: "/rpc", headers },
      {
        jsonrpc: "2.0",
        id: uuidV7(),
        method: "batch",
        params: batch,
      },
    );
    ipc.resume();
    expect(ipc.statusCode).toBe(429);
    const mcp = await post(session, {
      jsonrpc: "2.0",
      id: 2,
      method: "tools/call",
      params: { name: "batch", arguments: batch },
    });
    mcp.resume();
    expect(mcp.statusCode).toBe(429);
    expect(invoked).toBe(0);
    const ping = await post(session, { jsonrpc: "2.0", id: 3, method: "ping" });
    ping.resume();
    expect(ping.statusCode).toBe(200);
    const legal = { ...batch, operations: batch.operations.slice(0, 64) };
    const mcpCall = (args: unknown) =>
      post(session, envelope("tools/call", { name: "batch", arguments: args }));
    expect(await json(await mcpCall(legal))).toHaveProperty(
      "result.structuredContent.results.length",
      64,
    );
    const nativeCall = () =>
      post({ socketPath: pipe, path: "/rpc", headers }, rpc("batch", legal));
    const limited = await nativeCall();
    expect(limited.statusCode).toBe(429);
    await bytes(limited);
    time += 1000;
    expect(await json(await nativeCall())).toHaveProperty(
      "result.results.length",
      64,
    );
    expect(invoked).toBe(2);
  } finally {
    clock.mockRestore();
    await service.stop();
  }
});
it("AC-7 establishes a real MCP session, validates Origin and calls the Service", async () => {
  const service = await setup({
    authorize: () => true,
    discover: () => true,
    read: () => ({ items: [], next: null }),
  });
  const options = {
    hostname: "127.0.0.1",
    port: service.port,
    path: "/mcp/assistant",
    headers: {
      authorization: service.authorization,
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
    },
  };
  const message = (method: string, params = {}) => ({
    jsonrpc: "2.0",
    id: 1,
    method,
    params,
  });
  try {
    const initialize = message("initialize", {
      protocolVersion: "2025-11-25",
      capabilities: {},
      clientInfo: { name: "test", version: "1" },
    });
    const forbidden = await post(
      {
        ...options,
        headers: { ...options.headers, origin: "https://example.invalid" },
      },
      initialize,
    );
    expect(forbidden.statusCode).toBe(403);
    forbidden.resume();
    const response = await post(options, initialize);
    expect(response.statusCode).toBe(200);
    const session = response.headers["mcp-session-id"];
    expect(session).toEqual(expect.any(String));
    response.resume();
    const established = {
      ...options,
      headers: {
        ...options.headers,
        "mcp-session-id": String(session),
        "mcp-protocol-version": "2025-11-25",
      },
    };
    const ready = await post(established, {
      jsonrpc: "2.0",
      method: "notifications/initialized",
    });
    expect(ready.statusCode).toBe(202);
    ready.resume();
    const list = await post(established, message("tools/list"));
    let discovered = "";
    for await (const chunk of list) discovered += String(chunk);
    expect(JSON.parse(discovered)).toMatchObject({
      result: {
        tools: expect.arrayContaining([
          expect.objectContaining({ name: "adapter.list" }),
        ]),
      },
    });
    expect(discovered).not.toContain("runtime.subscribe");
    const call = await post(
      established,
      message("tools/call", {
        name: "adapter.list",
        arguments: { page: { limit: 1, cursor: null } },
      }),
    );
    let output = "";
    for await (const chunk of call) output += String(chunk);
    expect(JSON.parse(output)).toMatchObject({
      id: 1,
      result: { structuredContent: { items: [], next: null } },
    });
    const stream = await new Promise<IncomingMessage>((resolve, reject) =>
      get(established, resolve).on("error", reject),
    );
    expect(stream.statusCode).toBe(405);
    stream.resume();
  } finally {
    await service.stop();
  }
});

it("AC-8 Worker MCP does not discover or call the andon resolution tool", async () => {
  let published = 0;
  const service = await setup(
    {
      authorize: () => true,
      discover: () => true,
      prepare: () => ({ commit: () => ({ version: ++published }) }),
    },
    new MemoryReceipts(),
    "Worker",
  );
  const options = {
    hostname: "127.0.0.1",
    port: service.port,
    path: "/mcp/worker",
    headers: {
      authorization: service.authorization,
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
    },
  };
  const run = async (target: RequestOptions, message: unknown) => {
    const response = await post(target, message);
    let output = "";
    for await (const chunk of response) output += String(chunk);
    return { status: response.statusCode, headers: response.headers, output };
  };
  try {
    const initialize = {
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: "2025-11-25",
        capabilities: {},
        clientInfo: { name: "test", version: "1" },
      },
    };
    expect(
      (await run({ ...options, path: "/mcp/assistant" }, initialize)).status,
    ).toBe(403);
    const session = await run(options, initialize);
    expect(session.status).toBe(200);
    const target = {
      ...options,
      headers: {
        ...options.headers,
        "mcp-session-id": String(session.headers["mcp-session-id"]),
        "mcp-protocol-version": "2025-11-25",
      },
    };
    await run(target, { jsonrpc: "2.0", method: "notifications/initialized" });
    const directory = await run(target, {
      jsonrpc: "2.0",
      id: 2,
      method: "tools/list",
    });
    expect(directory.output).toContain('"name":"note.save"');
    expect(directory.output).not.toContain('"name":"task.resolveAndon"');
    const call = (name: string, args: unknown) =>
      run(target, {
        jsonrpc: "2.0",
        id: 3,
        method: "tools/call",
        params: { name, arguments: args },
      });
    expect(
      JSON.parse(
        (
          await call("task.resolveAndon", {
            squadId,
            generation: squadId,
            taskId: "t1",
            expectedAndonRev: 1,
            reason: "test",
          })
        ).output,
      ),
    ).toMatchObject({ error: { code: -32602 } });
    expect(
      JSON.parse((await call("note.save", { squadId, text: "" })).output),
    ).toMatchObject({ result: { structuredContent: { version: 1 } } });
    expect(published).toBe(1);
  } finally {
    await service.stop();
  }
});

it("AC-5 streams an exact binary range and closes the frozen file handle once", async () => {
  const contents = Buffer.from([0xff, 0x00, 0xcc, 0x01, 0x42]);
  let closed = 0;
  const service = await setup({
    authorize: () => true,
    openFile: ({ request }) => {
      if (request.method !== "artifact.read")
        throw new Error("unexpected method");
      const { path, range } = request.params;
      if (range.kind !== "bytes") throw new Error("unexpected range");
      return {
        metadata: {
          path,
          size: contents.length,
          offset: range.offset,
          length: range.length,
        },
        chunks: (async function* () {
          yield contents.subarray(range.offset, range.offset + range.length);
        })(),
        close() {
          closed++;
        },
      };
    },
  });
  try {
    for (const length of [2, 3]) {
      const id = uuidV7();
      const response = await post(
        {
          path: "/file",
          socketPath: pipe,
          headers: {
            authorization: service.authorization,
            "content-type": "application/json",
            accept: "application/octet-stream",
            range: "bytes=0-1",
          },
        },
        {
          jsonrpc: "2.0",
          id,
          method: "artifact.read",
          params: {
            squadId,
            taskId: "t1",
            stageId: "test",
            submissionId: 1,
            path: "index.md",
            range: { kind: "bytes", offset: 3, length },
          },
        },
      );
      const parts: Buffer[] = [];
      for await (const chunk of response) parts.push(Buffer.from(chunk));
      const body = Buffer.concat(parts);
      if (length === 2) {
        expect(response.headers["x-runtime-request-id"]).toBe(id);
        const header = 4 + body.readUInt32BE();
        expect(JSON.parse(body.subarray(4, header).toString())).toEqual({
          path: "index.md",
          size: 5,
          offset: 3,
          length: 2,
        });
        expect(body.subarray(header)).toEqual(contents.subarray(3));
      } else {
        expect(JSON.parse(body.toString())).toMatchObject({
          error: { data: { code: "INVALID_ARGUMENT" } },
        });
      }
    }
    expect(closed).toBe(2);
  } finally {
    await service.stop();
  }
});
