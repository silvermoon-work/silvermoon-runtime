import { test } from "node:test";
import { withLightGuard } from "./guard.mjs";

test("R4: publication business contracts", { timeout: 15_000 }, async (t) => {
  const counts = await withLightGuard(async () => {
    const { publicationRecovery } = await import("./r4-recovery.mjs");
    for (const [id, fault] of [
      ["H37", "ack"],
      ["H38", "cas"],
    ])
      await t.test(`${id}: ${fault}`, () => publicationRecovery(fault));
  });
  t.diagnostic(JSON.stringify(counts));
});
