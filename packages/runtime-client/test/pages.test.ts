import { expect, it, vi } from "vitest";
import type { Request } from "@silvermoon-ai/runtime-protocol";
import {
  generation,
  squadId,
  vectors,
} from "../../runtime-protocol/test/fixtures/actions.js";
import { createClient, type PageMethod, type PageQuery } from "../src/index.js";
import { failure, reply, transport } from "./support.js";

const query = { squadId, scope: [], filter: [] };
const task = {
  id: "t",
  title: "title",
  status: "completed",
  priority: "normal",
  currentStageId: null,
  tags: [],
  blockers: [],
};
it("follows an empty page with a cursor and stops at truncation", async () => {
  const rpc = vi.fn((req: Request) => {
    if (req.method !== "task.list") throw new Error("unexpected");
    return reply(req, {
      generation,
      rev: 1,
      value:
        req.params.page.cursor === null
          ? { items: [], next: "opaque" }
          : { items: [task, { ...task, id: "other" }], next: "unconsumed" },
    });
  });
  const result = await createClient({ transport: transport({ rpc }) }).collect(
    "task.list",
    query,
    { limit: 2, maxItems: 1 },
  );
  expect(result).toEqual({ items: [task], truncated: true });
  expect(rpc.mock.calls.map(([r]) => r.params)).toEqual([
    { ...query, page: { limit: 2, cursor: null } },
    { ...query, page: { limit: 2, cursor: "opaque" } },
  ]);
});

it("aborts collection on cursor invalidation rather than returning a partial success", async () => {
  const rpc = vi.fn((req: Request) =>
    req.method === "task.list" && req.params.page.cursor === null
      ? reply(req, {
          generation,
          rev: 1,
          value: { items: [task], next: "obsolete" },
        })
      : failure(req, "CURSOR_STALE"),
  );
  await expect(
    createClient({ transport: transport({ rpc }) }).collect(
      "task.list",
      query,
      { limit: 1 },
    ),
  ).rejects.toMatchObject({ kind: "business", discardPages: true });
  expect(rpc).toHaveBeenCalledTimes(2);
});

it.each([
  "adapter.list",
  "artifact.diff",
  "artifact.list",
  "bulletin.list",
  "checker.list",
  "execution.list",
  "role.list",
  "runtime.attention",
  "squad.list",
  "tag.get",
  "tag.list",
  "task.directive.list",
  "task.list",
  "task.stage.submission.list",
  "template.list",
  "wiki.list",
] as const satisfies readonly PageMethod[])(
  "locates %s items while preserving its raw response shell",
  async (method) => {
    const vector = vectors[method]!;
    const { page: _page, ...params } = vector.params;
    const rpc = vi.fn((req: Request) => reply(req, vector.result));
    const client = createClient({ transport: transport({ rpc }) });
    const pages = client.pages(method, params as PageQuery<typeof method>, {
      limit: 3,
    });
    expect(rpc).not.toHaveBeenCalled();
    for await (const page of pages) {
      expect(page.response).toEqual(vector.result);
      expect(Array.isArray(page.items)).toBe(true);
      expect(page.next).toBeNull();
    }
    expect(rpc).toHaveBeenCalledTimes(1);
  },
);

it("stops a cursor loop and bounds distinct cursors without restarting", async () => {
  const rpc = vi.fn((req: Request) =>
    reply(req, { generation, rev: 1, value: { items: [], next: "repeat" } }),
  );
  const client = createClient({ transport: transport({ rpc }) });
  await expect(
    client.collect("task.list", query, { limit: 2 }),
  ).rejects.toMatchObject({ kind: "protocol" });
  await expect(
    client.collect("task.list", query, { limit: 2, maxPages: 1 }),
  ).rejects.toMatchObject({ kind: "limit" });
  expect(rpc).toHaveBeenCalledTimes(3);
  expect(() => client.pages("task.list", query, { limit: 0 })).toThrow(
    "positive",
  );
  expect(() =>
    client.pages("task.list", { ...query, ...{ page: null } }, { limit: 1 }),
  ).toThrow("unpaged");
});
