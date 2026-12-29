import { actions, checkRequest } from "@silvermoon-ai/runtime-protocol";
import { expect, it, vi } from "vitest";
import { Gateway, Grants, MemoryReceipts, uuidV7 } from "../src/gateway.js";
import { routeServices } from "../src/services.js";
import { BusinessError } from "../src/rpc.js";
import { vectors } from "../../runtime-protocol/test/fixtures/actions.js";

const squadId = "01955b60-7820-7000-8000-000000000001";
const second = "01955b60-7820-7000-8000-000000000002";
const denied = "01955b60-7820-7000-8000-000000000003";

it("AC-2 routes only explicit Squad and Home calls and never gives Observer the full view", async () => {
  const methods = Object.values(actions);
  const home = methods.filter(({ scope }) => scope === "home");
  expect(home.map(({ method }) => method).sort()).toEqual(
    ["squad.list", "squad.create", "adapter.list", "adapter.get"].sort(),
  );
  expect(methods.length - home.length).toBe(68);
  for (const { method, scope } of methods) {
    const vector = vectors[method]!;
    const params = { ...vector.params };
    if (scope === "home") params["squadId"] = squadId;
    else delete params["squadId"];
    expect(
      checkRequest({ jsonrpc: "2.0", id: uuidV7(), method, params }).ok,
      method,
    ).toBe(false);
  }
  const grants = new Grants();
  const { grant } = grants.issue({
    actor: "Observer",
    principalId: "observer",
    squadIds: [squadId, second],
    methods: ["squad.list", "squad.get", "task.list"],
    expiresAt: Date.now() + 30_000,
  });
  const normal = vi.fn(() => {
    throw new Error("private data");
  });
  const rows = [
    { id: denied, name: "hidden", workspace: "SECRET_HIDDEN" },
    {
      id: squadId,
      name: "visible",
      workspace: "SECRET_PATH",
      note: "SECRET_NOTE",
    },
    { id: second, name: "second", confirmation: "SECRET_CONFIRMATION" },
  ];
  let version = 1;
  const squad = vi.fn(() => ({
    read: normal,
    readObserver: () => ({
      id: squadId,
      name: "visible",
      description: "",
      generation: squadId,
      rev: 1,
    }),
  }));
  const application = routeServices({
    checks: { authorize: () => true },
    home: {
      read: normal,
      readObserver: ({ grant, request }) => {
        if (request.method !== "squad.list") throw new Error("expected list");
        const { limit, cursor } = request.params.page;
        const continuation = `${grant.principalId}:${version}`;
        if (cursor !== null && cursor !== continuation)
          throw new BusinessError("CURSOR_STALE");
        const visible = rows.filter(({ id }) => grant.squadIds.includes(id));
        const offset = cursor === null ? 0 : 1;
        const items = visible
          .slice(offset, offset + limit)
          .map(({ id, name }) => ({ id, name, runtimeStatus: "unloaded" }));
        return {
          items,
          next: offset + limit < visible.length ? continuation : null,
        };
      },
    },
    squad,
  });
  const gateway = new Gateway({
    grants,
    application,
    receipts: new MemoryReceipts(),
  });
  async function send(method: string, params: unknown) {
    const request = checkRequest({
      jsonrpc: "2.0",
      id: uuidV7(),
      method,
      params,
    });
    if (!request.ok) throw new Error(request.issue.rule);
    return gateway.call(request.value, grant, new AbortController().signal);
  }
  const first = await send("squad.list", { page: { limit: 1, cursor: null } });
  expect(first).toHaveProperty("result", {
    items: [{ id: squadId, name: "visible", runtimeStatus: "unloaded" }],
    next: "observer:1",
  });
  const following = await send("squad.list", {
    page: { limit: 1, cursor: "observer:1" },
  });
  expect(following).toHaveProperty("result", {
    items: [{ id: second, name: "second", runtimeStatus: "unloaded" }],
    next: null,
  });
  expect(JSON.stringify([first, following])).not.toMatch(/SECRET_|hidden/);
  version++;
  await expect(
    send("squad.list", { page: { limit: 1, cursor: "observer:1" } }),
  ).resolves.toHaveProperty("error.data.code", "CURSOR_STALE");
  await expect(
    send("squad.list", { squadId, page: { limit: 1, cursor: null } }),
  ).rejects.toThrow();
  await expect(send("squad.get", {})).rejects.toThrow();
  await expect(
    send("task.list", {
      squadId,
      scope: [{ field: "workspace", value: "SECRET_PATH" }],
      filter: [],
      page: { limit: 1, cursor: null },
    }),
  ).resolves.toHaveProperty("error.data.code", "FORBIDDEN");
  expect(squad).not.toHaveBeenCalled();
  await expect(send("squad.get", { squadId: uuidV7() })).resolves.toMatchObject(
    {
      error: { data: { code: "FORBIDDEN" } },
    },
  );
  expect(squad).not.toHaveBeenCalled();
  await expect(send("squad.get", { squadId })).resolves.toMatchObject({
    result: { id: squadId, name: "visible" },
  });
  expect(squad).toHaveBeenCalledTimes(1);
  expect(squad).toHaveBeenCalledWith(squadId);
  expect(normal).not.toHaveBeenCalled();
});
