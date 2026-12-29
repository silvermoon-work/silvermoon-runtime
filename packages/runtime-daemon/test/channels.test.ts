import { get, request } from "node:http";
import type { IncomingMessage, RequestOptions } from "node:http";
import { expect, it } from "vitest";
import { parseJson } from "../src/input.js";
import { startTransport } from "../src/transport.js";
import { bindWindowsPipe } from "../src/windows-pipe.js";
import { Gateway, Grants, MemoryReceipts, uuidV7 } from "../src/gateway.js";
import type { Application } from "../src/gateway.js";

const squadId = "01955b60-7820-7000-8000-000000000001";
const pipe =
  process.platform === "win32"
    ? `\\\\.\\pipe\\sm-transport-test-${process.pid}`
    : `/tmp/sm-transport-test-${process.pid}.sock`;
const cid = "bafybeifxuygqcjioqgbystrrmmdhk6zu5ws744chudl4yfw2g7za23iz3a";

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
  const { token } = grants.issue({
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
      "note.save",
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
  return { ...transport, authorization: `Bearer ${token}` };
}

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
