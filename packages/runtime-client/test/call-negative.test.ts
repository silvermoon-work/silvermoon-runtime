import { expect, it, vi } from "vitest";
import type { Request, Params } from "@silvermoon-ai/runtime-protocol";
import {
  generation,
  id,
  squadId,
} from "../../runtime-protocol/test/fixtures/actions.js";
import { createClient, NotSentError } from "../src/index.js";
import { binding, failure, reply, transport } from "./support.js";

const params = { squadId, generation, name: "target" };
const range = {
  squadId,
  taskId: "t",
  stageId: "s",
  submissionId: 1,
  path: "result.md",
  range: { kind: "all" as const },
};
const meta = { path: range.path, length: 1, size: 1, offset: 0 };
async function drain(stream: AsyncIterable<Uint8Array>) {
  for await (const chunk of stream) expect(chunk).toBeInstanceOf(Uint8Array);
}

it.each([
  { bytes: [], message: "early" },
  { bytes: [new Uint8Array(2)], message: "length" },
])(
  "validates file byte count and releases on $message",
  async ({ bytes, message }) => {
    const close = vi.fn();
    const client = createClient({
      transport: transport({
        file: () => ({ kind: "file", meta, bytes, close }),
      }),
    });
    const read = await client.call("artifact.read", range);
    await expect(drain(read.bytes)).rejects.toMatchObject({
      kind: "protocol",
      message: expect.stringContaining(message),
    });
    await read.close();
    expect(close).toHaveBeenCalledTimes(1);
  },
);

it("releases file streams on early exit or metadata rejection", async () => {
  const close = vi.fn();
  const client = createClient({
    transport: transport({
      file: () => ({
        kind: "file",
        meta: { ...meta, size: 2, length: 2 },
        bytes: [new Uint8Array(1)],
        close,
      }),
    }),
  });
  const file = await client.call("artifact.read", range);
  for await (const chunk of file.bytes) {
    expect(chunk.length).toBe(1);
    break;
  }
  expect(close).toHaveBeenCalledTimes(1);
  await expect(
    client.call("artifact.read", { ...range, path: "wrong.md" }),
  ).rejects.toMatchObject({
    kind: "protocol",
    issue: { rule: "file.path" },
  });
  expect(close).toHaveBeenCalledTimes(2);
});

it("handles an empty file, rejects mismatched ranges, and preserves pre-stream RPC errors", async () => {
  const close = vi.fn();
  const rpc = vi.fn();
  const file = vi
    .fn<import("../src/index.js").Transport["file"]>()
    .mockReturnValueOnce({
      kind: "file",
      meta: { ...meta, size: 0, length: 0 },
      bytes: [],
      close,
    })
    .mockReturnValueOnce({ kind: "file", meta, bytes: [], close })
    .mockImplementationOnce((req) => ({
      kind: "rpc",
      response: failure(req, "FORBIDDEN"),
    }));
  const client = createClient({ transport: transport({ rpc, file }) });
  await expect(
    drain((await client.call("artifact.read", range)).bytes),
  ).resolves.toBeUndefined();
  await expect(
    client.call("artifact.read", {
      ...range,
      range: { kind: "bytes", offset: 1, length: 1 },
    }),
  ).rejects.toMatchObject({
    kind: "protocol",
    issue: { rule: "file.range" },
  });
  await expect(client.call("artifact.read", range)).rejects.toMatchObject({
    kind: "business",
    message: "FORBIDDEN",
  });
  expect(close).toHaveBeenCalledTimes(2);
  expect(rpc).not.toHaveBeenCalled();
});

it("distinguishes a missing acknowledgement from not sent and permits only explicit same-binding recovery", async () => {
  const observed: string[] = [];
  const rpc = vi.fn((req: Request, _signal: AbortSignal, bytes: string) => {
    observed.push(bytes);
    if (observed.length === 1) throw new NotSentError("No bytes sent");
    if (observed.length === 2) throw new Error("Connection interrupted");
    return reply(req, { generation, rev: 1 });
  });
  const client = createClient({ transport: transport({ rpc }) });
  const intent = client.prepareWrite("squad.setName", params);
  await expect(intent.send()).rejects.toMatchObject({
    kind: "transport",
    commit: "not-sent",
  });
  await expect(intent.retry()).rejects.toMatchObject({
    kind: "transport",
    commit: "unknown",
    id: intent.id,
  });
  await expect(
    intent.retry({
      verified: true,
      transport: transport({ rpc, binding: { ...binding, home: "other" } }),
    }),
  ).rejects.toMatchObject({ kind: "input" });
  await expect(
    intent.retry({
      verified: true,
      transport: transport({ rpc, binding: { ...binding, dispatch: "other" } }),
    }),
  ).rejects.toMatchObject({ kind: "input" });
  await expect(
    intent.retry({ verified: true, transport: transport({ rpc }) }),
  ).resolves.toEqual({ generation, rev: 1 });
  expect(new Set(observed).size).toBe(1);
});

it("does not turn a cancelled write into a success or permit concurrent sends", async () => {
  const ready = Promise.withResolvers<void>();
  const block = Promise.withResolvers<unknown>();
  const rpc = vi.fn(() => {
    ready.resolve();
    return block.promise;
  });
  const client = createClient({ transport: transport({ rpc }) });
  const intent = client.prepareWrite("squad.setName", params);
  const controller = new AbortController();
  const first = intent.send({ signal: controller.signal });
  await ready.promise;
  await expect(intent.send()).rejects.toMatchObject({ kind: "input" });
  controller.abort();
  await expect(first).rejects.toMatchObject({
    kind: "cancelled",
    commit: "unknown",
    id: intent.id,
  });
  block.resolve({
    jsonrpc: "2.0",
    id: intent.id,
    result: { generation, rev: 1 },
  });
  intent.dispose();
  await expect(intent.retry({ verified: true })).rejects.toMatchObject({
    kind: "input",
  });
  expect(rpc).toHaveBeenCalledTimes(1);
});

it("does not correlate a null-ID error with a write, and keeps detailed errors out of default JSON", async () => {
  const secret = "private-confirmation";
  const client = createClient({
    transport: transport({
      rpc: () => ({
        jsonrpc: "2.0",
        id: null,
        error: { code: -32600, message: secret },
      }),
    }),
  });
  try {
    await client.call("squad.setName", { ...params, name: secret });
    throw new Error("should reject");
  } catch (error) {
    expect(error).toMatchObject({
      kind: "protocol",
      commit: "unknown",
      rpc: { message: secret },
      intent: { id: expect.any(String) },
    });
    expect(JSON.stringify(error)).not.toContain(secret);
  }
});

it("rejects mismatching write batch slots and malformed or unrecognized responses", async () => {
  const batch = {
    squadId,
    mode: { kind: "write", generation },
    operations: [
      {
        method: "role.put",
        params: {
          id: "dev",
          source: { kind: "cid", cid: "content" },
          expectedRef: null,
        },
      },
    ],
  } satisfies Params<"batch">;
  const rpc = vi
    .fn()
    .mockImplementationOnce((r: Request) =>
      reply(r, { generation, bundleCid: "a", results: [] }),
    )
    .mockImplementationOnce((r: Request) => ({
      ...failure(r, "UNAVAILABLE"),
      error: { code: -32099, message: "unknown" },
    }))
    .mockImplementationOnce((r: Request) => ({ ...reply(r, {}), id }));
  const client = createClient({ transport: transport({ rpc }) });
  await expect(client.call("batch", batch)).rejects.toMatchObject({
    kind: "protocol",
    commit: "unknown",
    issue: { rule: "batch.length" },
  });
  await expect(client.call("squad.setName", params)).rejects.toMatchObject({
    kind: "protocol",
    commit: "unknown",
  });
  await expect(client.call("squad.setName", params)).rejects.toMatchObject({
    kind: "protocol",
    commit: "unknown",
    issue: { rule: "rpc.id" },
  });
});

it("retries a whole batch without rereading mutable operations, and never retries expiration", async () => {
  const batch = {
    squadId,
    mode: { kind: "write", generation },
    operations: [
      { method: "squad.setName", params: { name: "original" } },
      { method: "squad.setDescription", params: { description: "" } },
    ],
  } satisfies Params<"batch">;
  const rpc = vi
    .fn<(r: Request, signal: AbortSignal, bytes: string) => unknown>()
    .mockImplementationOnce((r) => failure(r, "BUSY"))
    .mockImplementationOnce((r) => failure(r, "REQUEST_EXPIRED"));
  const client = createClient({ transport: transport({ rpc }) });
  const intent = client.prepareWrite("batch", batch);
  await expect(intent.send()).rejects.toMatchObject({ commit: "pending" });
  batch.operations[0]!.params.name = "changed";
  await expect(
    intent.retry({ transport: transport({ rpc }) }),
  ).rejects.toMatchObject({ commit: "unknown", message: "REQUEST_EXPIRED" });
  await expect(intent.retry({ verified: true })).rejects.toMatchObject({
    kind: "input",
  });
  expect(rpc.mock.calls.map(([, , raw]) => raw)).toEqual([
    rpc.mock.calls[0]![2],
    rpc.mock.calls[0]![2],
  ]);
  expect(rpc.mock.calls[0]![2]).toContain("original");
});

it("rejects accessors, invalid time and request budgets before dispatch", async () => {
  const rpc = vi.fn();
  const client = createClient({ transport: transport({ rpc }) });
  const getter = vi.fn(() => "hidden");
  const object = {
    ...params,
    get name() {
      return getter();
    },
  };
  await expect(client.call("squad.setName", object)).rejects.toMatchObject({
    kind: "input",
    issue: { rule: "data.json" },
  });
  expect(getter).not.toHaveBeenCalled();
  await expect(
    createClient({ now: () => -1, transport: transport({ rpc }) }).call(
      "squad.get",
      { squadId },
    ),
  ).rejects.toMatchObject({ kind: "input" });
  await expect(
    createClient({ maxRequestBytes: 16, transport: transport({ rpc }) }).call(
      "squad.setName",
      params,
    ),
  ).rejects.toMatchObject({ kind: "limit", commit: "not-sent" });
  expect(rpc).not.toHaveBeenCalled();
});
