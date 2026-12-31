import assert from "node:assert/strict";
import { test } from "node:test";
import { compareVectors, runVectors } from "./vectors.mjs";

test("publication contract transcripts detect code, pin and fence drift", () => {
  const entry = {
    id: "host",
    step: "conflict",
    outcome: { code: "expected", pins: ["pin"], reusedFence: false },
  };
  for (const [field, value] of [
    ["code", "wrong"],
    ["pins", []],
    ["reusedFence", true],
  ]) {
    assert.throws(
      () =>
        compareVectors(
          [entry],
          [{ ...entry, outcome: { ...entry.outcome, [field]: value } }],
        ),
      /host\/conflict/,
    );
  }
});

test(
  "same publication vectors on memory and pinned real IPC",
  { timeout: 180_000 },
  async (t) => {
    const [{ realFactory }, { memoryFactory }] = await Promise.all([
      import("./real.mjs"),
      import("./memory.mjs"),
    ]);
    const log = (side) => (step) => t.diagnostic(`${side}: ${step}`);
    const memory = await runVectors(memoryFactory, { onResult: log("memory") });
    const real = await runVectors(await realFactory(), {
      onResult: log("real"),
    });
    compareVectors(memory, real);
  },
);
