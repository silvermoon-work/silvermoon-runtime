import { describe, expect, it, vi } from "vitest";
import { handleRpc } from "../src/rpc.js";

const id = "01955b60-7820-7000-8000-000000000001";
const request = {
  jsonrpc: "2.0",
  id,
  method: "squad.list",
  params: { page: { limit: 1, cursor: null } },
};

describe("AC-4 JSON-RPC transport", () => {
  it("isolates malformed elements and ignores notifications without dispatch", async () => {
    const call = vi.fn(() => ({ jsonrpc: "2.0", id, result: [] }));
    const { id: _, ...notification } = request;
    await expect(
      handleRpc(
        [request, false, notification, { ...request, method: "fake" }],
        "json",
        call,
      ),
    ).resolves.toEqual([
      { jsonrpc: "2.0", id, result: [] },
      {
        jsonrpc: "2.0",
        id: null,
        error: { code: -32600, message: expect.any(String) },
      },
      {
        jsonrpc: "2.0",
        id,
        error: { code: -32601, message: expect.any(String) },
      },
    ]);
    expect(call).toHaveBeenCalledTimes(1);
  });

  it("does not mistake id:null for a notification", async () => {
    const call = vi.fn();
    await expect(
      handleRpc({ ...request, id: null }, "json", call),
    ).resolves.toMatchObject({
      id: null,
      error: { code: -32600 },
    });
    expect(call).not.toHaveBeenCalled();
  });
});
