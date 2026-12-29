import { describe, expect, it, vi } from "vitest";
import { checkRequest, uuidTime } from "@silvermoon-ai/runtime-protocol";
import type { Request } from "@silvermoon-ai/runtime-protocol";
import {
  generation,
  matrix,
  request,
  squadId,
  vectors,
} from "../../runtime-protocol/test/fixtures/actions.js";
import { createClient } from "../src/index.js";
import { binding, failure, reply, transport } from "./support.js";

const now = 1760000000000;
const write = { squadId, generation, name: "before" };

describe("runtime client", () => {
  it("uses the independent vector for every action and routes its success", async () => {
    expect(matrix).toHaveLength(72);
    for (const { method, scope } of matrix) {
      const entry = vectors[method]!;
      const { params } = entry;
      expect(Object.hasOwn(params, "squadId")).toBe(scope === "squad");
      const seen: string[] = [];
      const close = vi.fn();
      const client = createClient({
        now: () => now,
        transport: transport({
          rpc: (req) => {
            seen.push("json");
            return reply(req, entry.result);
          },
          file: () => {
            seen.push("file");
            const meta = entry.result as { length: number };
            return {
              kind: "file",
              meta,
              bytes: [new Uint8Array(meta.length)],
              close,
            };
          },
          subscribe: () => {
            seen.push("sse");
            return { kind: "sse", events: [entry.result], close };
          },
        }),
      });
      const checked = checkRequest(request(method, params));
      if (!checked.ok) throw new Error(checked.issue.message);
      const result = await client.call(
        ...([checked.value.method, checked.value.params] as Parameters<
          typeof client.call
        >),
      );
      expect(seen).toEqual([entry.channel ?? "json"]);
      if (result && typeof result === "object" && "close" in result)
        await result.close();
      else expect(result).toEqual(entry.result);
    }
  });

  it("validates before sending and correlates responses", async () => {
    const rpc = vi.fn((request: Request) => ({
      ...reply(request, {}),
      id: null,
    }));
    const client = createClient({ transport: transport({ rpc }) });
    await expect(
      client.call("squad.list", {
        page: { limit: 1, cursor: null },
        ...{ squadId },
      }),
    ).rejects.toMatchObject({ kind: "input" });
    expect(rpc).not.toHaveBeenCalled();
    await expect(client.call("squad.get", { squadId })).rejects.toMatchObject({
      kind: "protocol",
    });
  });

  it("keeps the original id, serialized params, and binding across explicit BUSY retry", async () => {
    const first = vi.fn((req: Request) => failure(req, "BUSY"));
    const next = vi.fn((req: Request) => reply(req, { generation, rev: 1 }));
    const client = createClient({
      now: () => now,
      transport: transport({ rpc: first }),
    });
    const params = { ...write };
    const intent = client.prepareWrite("squad.setName", params);
    params.name = "after";
    await expect(intent.send()).rejects.toMatchObject({
      kind: "business",
      commit: "pending",
      id: intent.id,
    });
    expect(uuidTime(intent.id)).toBe(now);
    await expect(
      intent.retry({
        transport: transport({
          rpc: next,
          binding: { ...binding, principal: "different" },
        }),
      }),
    ).rejects.toMatchObject({ kind: "input" });
    expect(next).not.toHaveBeenCalled();
    await intent.retry({ transport: transport({ rpc: next }) });
    expect(next.mock.calls).toEqual(first.mock.calls);
    await expect(intent.retry()).rejects.toMatchObject({ kind: "input" });
  });

  it.each([
    "UNAVAILABLE",
    "COMMIT_UNKNOWN",
    "REQUEST_EXPIRED",
    "STALE",
  ] as const)("does not automatically replay %s", async (code) => {
    const rpc = vi.fn((req: Request) => failure(req, code));
    const client = createClient({ transport: transport({ rpc }) });
    const intent = client.prepareWrite("squad.setName", write);
    await expect(intent.send()).rejects.toMatchObject({
      kind: "business",
      id: intent.id,
      commit: code === "STALE" ? "rejected" : "unknown",
    });
    await expect(intent.retry()).rejects.toMatchObject({ kind: "input" });
    expect(rpc).toHaveBeenCalledTimes(1);
  });
});
