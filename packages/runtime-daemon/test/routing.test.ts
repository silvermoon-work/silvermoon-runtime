import { actions, checkRequest } from "@silvermoon-ai/runtime-protocol";
import { expect, it, vi } from "vitest";
import { Gateway, Grants, MemoryReceipts, uuidV7 } from "../src/gateway.js";
import { routeServices } from "../src/services.js";

const squadId = "01955b60-7820-7000-8000-000000000001";

it("AC-2 routes only explicit Squad and Home calls and never gives Observer the full view", async () => {
  const methods = Object.values(actions);
  const home = methods.filter(({ scope }) => scope === "home");
  expect(home.map(({ method }) => method).sort()).toEqual(
    ["squad.list", "squad.create", "adapter.list", "adapter.get"].sort(),
  );
  expect(methods.length - home.length).toBe(68);
  const grants = new Grants();
  const { grant } = grants.issue({
    actor: "Observer",
    principalId: "observer",
    squadIds: [squadId],
    methods: ["squad.list", "squad.get"],
    expiresAt: Date.now() + 30_000,
  });
  const normal = vi.fn(() => {
    throw new Error("private data");
  });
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
    home: { read: normal, readObserver: () => ({ items: [], next: null }) },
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
  await expect(
    send("squad.list", { page: { limit: 1, cursor: null } }),
  ).resolves.toMatchObject({
    result: { items: [], next: null },
  });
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
