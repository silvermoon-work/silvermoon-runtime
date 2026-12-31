import { test } from "node:test";
import { withLightGuard } from "./guard.mjs";

test("R4: publication business contracts", { timeout: 15_000 }, async (t) => {
  const counts = await withLightGuard(async () => {
    const { positionalBatch } = await import("./r4-batch.mjs");
    await t.test("H01: positional results and atomic failure", positionalBatch);
    const { publicationRecovery } = await import("./r4-recovery.mjs");
    for (const [id, fault] of [
      ["H37", "ack"],
      ["H38", "cas"],
    ])
      await t.test(`${id}: ${fault}`, () => publicationRecovery(fault));
    const { presetFault } = await import("./r4-cli.mjs");
    for (const kind of ["reject", "batch-ack", "create-ack"])
      for (const machine of [true, false])
        await t.test(`H35: ${kind}/${machine ? "json" : "text"}`, () =>
          presetFault(kind, machine),
        );
  });
  t.diagnostic(JSON.stringify(counts));
});
