import { expect, it } from "vitest";
import { fileURLToPath } from "node:url";
import { ResourcePool, SquadRouter } from "../src/supervisor.js";
import { spawnSquad } from "../src/squad-process.js";

it("AC-3 reserves shared resources atomically and only releases an exact verified lease", () => {
  const pool = new ResourcePool(2);
  const first = pool.reserve("A", "A1", ["shared"]);
  expect(first).toBeDefined();
  expect(pool.reserve("B", "B1", ["shared", "other"])).toBeUndefined();
  const second = pool.reserve("B", "B1", ["other"]);
  expect(second).toBeDefined();
  pool.resize(1);
  expect(pool.release("A1", "wrong")).toBe(false);
  expect(pool.reserve("A", "A2", [])).toBeUndefined();
  expect(pool.release("A1", first!.id)).toBe(true);
  expect(pool.reserve("A", "A2", [])).toBeUndefined();
  expect(pool.release("B1", second!.id)).toBe(true);
  expect(pool.reserve("A", "A2", ["shared"])).toBeDefined();
});

it("AC-9 isolation rejects a failed squad while another remains responsive", async () => {
  const module = fileURLToPath(
    new URL("./fixtures/squad.mjs", import.meta.url),
  );
  const isolated = new Set<string>();
  const router = new SquadRouter(
    (squadId, runtimeId, signal) =>
      spawnSquad(module, squadId, runtimeId, signal),
    (squadId) => {
      isolated.add(squadId);
    },
  );
  const signal = new AbortController().signal;
  try {
    await expect(router.read("A", signal)).resolves.toMatchObject({
      squadId: "A",
    });
    const healthy = await router.read("B", signal);
    await expect(router.read("A", signal, "crash")).rejects.toThrow(
      "UNAVAILABLE",
    );
    await expect(router.read("A", signal)).rejects.toThrow("UNAVAILABLE");
    await expect(router.read("B", signal)).resolves.toEqual(healthy);
    expect(isolated).toEqual(new Set(["A"]));
  } finally {
    await router.close();
  }
});
