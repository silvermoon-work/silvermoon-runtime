import { Readable } from "node:stream";
import { describe, expect, it, vi } from "vitest";
import { run } from "../src/run.js";
import { commands } from "../src/commands.js";
import type { Transport } from "@silvermoon-ai/runtime-client";
import { businessCodes } from "@silvermoon-ai/runtime-protocol";

function fixture(
  rpc: Transport["rpc"] = () => {
    throw new Error("Unexpected RPC");
  },
  file: Transport["file"] = () => {
    throw new Error("Unexpected file request");
  },
) {
  const connect = vi.fn((): Transport => ({
    binding: { home: "test", principal: "assistant", dispatch: null },
    rpc: vi.fn(rpc),
    file: vi.fn(file),
    subscribe: vi.fn(() => {
      throw new Error("Unexpected subscription");
    }),
  }));
  const read = vi.fn(async () => Buffer.from("中文 `literal` $value\r\n  "));
  const stdout = vi.fn();
  const stderr = vi.fn();
  const io = { stdin: Readable.from([]), stdout, stderr };
  const invoke = async (...argv: string[]) => {
    const exit = await run(
      [...argv, "--json"],
      {},
      io,
      new AbortController().signal,
      { connect, read },
    );
    const output: Record<string, unknown> = JSON.parse(
      stdout.mock.lastCall?.[0],
    );
    return { exit, output };
  };
  return { invoke, read, connect, stderr };
}

const squad = "01900000-0000-7000-8000-000000000001";

describe("silvermoon-cli contract", () => {
  it("uses explicit Squad scope everywhere except the four Home commands", async () => {
    const home = new Set([
      "squad list",
      "squad create",
      "adapter list",
      "adapter get",
    ]);
    for (const [command, spec] of commands) {
      expect(spec.squad, command).toBe(!home.has(command));
      const f = fixture();
      const result = await f.invoke(
        ...command.split(" "),
        ...(home.has(command) ? ["--squad", squad] : []),
      );
      expect(result.exit, command).toBe(2);
      expect(f.connect, command).not.toHaveBeenCalled();
    }
  });

  it("rejects two stdin consumers before input or connection", async () => {
    const f = fixture();
    const result = await f.invoke(
      "review",
      "--squad",
      squad,
      "--generation",
      squad,
      "--task",
      "T",
      "--stage",
      "qa",
      "--submission",
      "1",
      "--gate",
      "G",
      "--decision",
      "reject",
      "--confirmation=-",
      "--reason",
      "-",
    );
    expect(result).toMatchObject({
      exit: 2,
      output: { ok: false, data: null },
    });
    expect(f.read).not.toHaveBeenCalled();
    expect(f.connect).not.toHaveBeenCalled();
  });

  it("keeps Home requests unscoped and provides the null adapter model", async () => {
    const rpc = vi.fn<Transport["rpc"]>(({ id }) => ({
      jsonrpc: "2.0",
      id,
      error: {
        code: businessCodes.NOT_FOUND,
        message: "private token",
        data: { code: "NOT_FOUND", message: "private token", details: {} },
      },
    }));
    const f = fixture(rpc);
    await f.invoke("adapter", "get", "--id", "example");
    expect(rpc.mock.calls[0]?.[0]).toMatchObject({
      method: "adapter.get",
      params: { id: "example", model: null },
    });
    expect(rpc.mock.calls[0]?.[0].params).not.toHaveProperty("squadId");
    expect((await f.invoke("adapter", "list", "--squad", squad)).exit).toBe(2);
    expect((await f.invoke("task", "list")).exit).toBe(2);
    expect(rpc).toHaveBeenCalledTimes(1);
  });

  it("preserves input text and never replays an ambiguous write", async () => {
    const rpc = vi.fn<Transport["rpc"]>(() => {
      throw new Error("private token");
    });
    const f = fixture(rpc);
    const { exit, output } = await f.invoke(
      "bulletin",
      "post",
      "--squad",
      squad,
      "--generation",
      squad,
      "--body",
      "note.md",
    );
    const request = rpc.mock.calls[0]?.[0];
    expect(request?.params).toEqual({
      squadId: squad,
      generation: squad,
      text: "中文 `literal` $value\r\n  ",
    });
    expect(rpc).toHaveBeenCalledTimes(1);
    expect(exit).toBe(4);
    expect(output).toMatchObject({
      requests: [{ method: "bulletin.post", id: request?.id }],
      error: { commit: "unknown", recovery: "reconcile" },
    });
    expect(JSON.stringify(output)).not.toContain("private token");
  });

  it.each([
    ["STALE", 3, "reobserve"],
    ["BUSY", 3, "same-key-only"],
    ["COMMIT_UNKNOWN", 4, "reconcile"],
    ["REQUEST_EXPIRED", 3, "reconcile"],
    ["FORBIDDEN", 5, "check-access"],
  ] as const)(
    "projects %s safely without retrying",
    async (code, exit, recovery) => {
      const rpc = vi.fn<Transport["rpc"]>(({ id }) => ({
        jsonrpc: "2.0",
        id,
        error: {
          code: businessCodes[code],
          message: "private /path",
          data: { code, message: "private /path", details: {} },
        },
      }));
      const f = fixture(rpc);
      const response = await f.invoke(
        "bulletin",
        "post",
        "--squad",
        squad,
        "--generation",
        squad,
        "--body",
        "note.md",
      );
      expect(response).toMatchObject({
        exit,
        output: {
          data: null,
          error: {
            code,
            recovery,
            id: rpc.mock.calls[0]?.[0].id,
          },
        },
      });
      expect(rpc).toHaveBeenCalledTimes(1);
      expect(JSON.stringify(response)).not.toContain("/path");
      expect(f.stderr.mock.lastCall?.[0]).not.toContain("/path");
    },
  );

  it("discards all pages after CURSOR_STALE", async () => {
    const rpc = vi.fn<Transport["rpc"]>(({ id }) => {
      if (rpc.mock.calls.length === 1)
        return { jsonrpc: "2.0", id, result: { items: [], next: "opaque" } };
      return {
        jsonrpc: "2.0",
        id,
        error: {
          code: businessCodes.CURSOR_STALE,
          message: "stale",
          data: { code: "CURSOR_STALE", message: "stale", details: {} },
        },
      };
    });
    const f = fixture(rpc);
    const response = await f.invoke("squad", "list");
    expect(response).toMatchObject({
      exit: 3,
      output: {
        data: null,
        error: {
          code: "CURSOR_STALE",
          discardPages: true,
          recovery: "discard-pages",
        },
      },
    });
    expect(rpc.mock.calls.map(([r]) => r.params)).toEqual([
      { page: { limit: 100, cursor: null } },
      { page: { limit: 100, cursor: "opaque" } },
    ]);
  });

  it("never outputs truncated bytes and closes the stream", async () => {
    const close = vi.fn();
    const f = fixture(undefined, () => ({
      kind: "file",
      meta: { path: "test.md", size: 3, offset: 0, length: 3 },
      bytes: [Buffer.from("ab")],
      close,
    }));
    const { output, exit } = await f.invoke(
      "artifact",
      "read",
      "--squad",
      squad,
      "--task",
      "T",
      "--stage",
      "qa",
      "--submission",
      "1",
      "--path",
      "test.md",
    );
    expect(exit).not.toBe(0);
    expect(output).toMatchObject({ ok: false, data: null });
    expect(close).toHaveBeenCalledTimes(1);
  });

  it("refuses a mismatched user gate without sending any write", async () => {
    const rpc = vi.fn<Transport["rpc"]>(({ id }) => ({
      jsonrpc: "2.0",
      id,
      result: {
        version: {
          bundleCid: "fixture",
          runtimeId: "runtime",
          executionRev: 1,
        },
        items: [
          {
            kind: "user-review",
            summary: "review",
            taskId: "T",
            stageId: "qa",
            submissionId: 2,
            gateId: "G",
          },
        ],
        next: null,
      },
    }));
    const f = fixture(rpc);
    const { exit, output } = await f.invoke(
      "review",
      "--squad",
      squad,
      "--generation",
      squad,
      "--task",
      "T",
      "--stage",
      "qa",
      "--submission",
      "1",
      "--gate",
      "G",
      "--decision",
      "approve",
      "--confirmation",
      "human.md",
    );
    expect(exit).toBe(2);
    expect(output).toMatchObject({ requests: [], data: null });
    expect(rpc.mock.calls.map(([r]) => r.method)).toEqual([
      "runtime.attention",
    ]);
  });
});
