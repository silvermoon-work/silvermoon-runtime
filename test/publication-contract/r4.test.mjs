import assert from "node:assert/strict";
import { test } from "node:test";
import { withLightGuard } from "./guard.mjs";
import { trackCases } from "./r4-cases.mjs";

test("R4: scenario ledger rejects missing, extra, repeated and unexecuted keys", () => {
  const registerOnly = { test() {} };
  assert.throws(() => trackCases(registerOnly, []), /no expected cases/);
  assert.throws(
    () => trackCases(registerOnly, ["H01", "H01"]),
    /duplicate expectation/,
  );
  const ledger = trackCases(registerOnly, ["H07/identity", "H35/reject/json"]);
  ledger.run("H07", "identity", "identity", () => assert.fail("not run"));
  ledger.run("H35", "rejected", "wrong key", () => assert.fail("not run"));
  assert.throws(
    () => ledger.run("H07", "identity", "identity duplicate", () => {}),
    /duplicate case: H07\/identity/,
  );
  assert.throws(
    () => ledger.verify(),
    (error) => {
      assert.deepEqual(error.actual, {
        missing: ["H35/reject/json"],
        unexpected: ["H35/rejected"],
        incomplete: ["H07/identity", "H35/rejected"],
      });
      return true;
    },
  );
});

test("R4: publication business contracts", { timeout: 15_000 }, async (t) => {
  const { run, verify } = trackCases(t);
  const counts = await withLightGuard(async () => {
    const { positionalBatch, versionRollback } = await import("./r4-batch.mjs");
    await run(
      "H01",
      "",
      "positional results and atomic failure",
      positionalBatch,
    );
    const { diagnosticsScope, frozenAssets, workerCannotResolveAndon } =
      await import("./r4-access.mjs");
    await run(
      "H02",
      "",
      "scoped diagnostics and lazy loading",
      diagnosticsScope,
    );
    const { wikiTags } = await import("./r4-wiki.mjs");
    await run("H03", "", "Wiki subtrees and typed tags", wikiTags);
    await run(
      "H04",
      "",
      "asset authorization and frozen Checker bytes",
      frozenAssets,
    );
    await run(
      "H34",
      "",
      "Worker MCP cannot resolve Andon",
      workerCannotResolveAndon,
    );
    const { publicationRecovery } = await import("./r4-recovery.mjs");
    const { recoverDetached } = await import("./r4-detached.mjs");
    for (const [id, mode] of [
      ["H06", "claim"],
      ["H07", "identity"],
      ["H08", "prepared"],
      ["H09", "published"],
      ["H10", "cancelling"],
      ["H11", "cancel-deactivate"],
      ["H12", "cancel-reject"],
      ["H13", "late-proof"],
      ["H15", "checker-claim"],
      ["H16", "checker-identity"],
      ["H28", "note-only"],
    ])
      await run(id, mode, mode, () => recoverDetached(mode));
    for (const [id, fault] of [
      ["H37", "ack"],
      ["H38", "cas"],
    ])
      await run(id, fault, fault, () => publicationRecovery(fault));
    await run(
      "H39",
      "",
      "private rollback and unaffected local policy",
      versionRollback,
    );
    const { presetFault } = await import("./r4-cli.mjs");
    for (const kind of ["reject", "batch-ack", "create-ack"])
      for (const machine of [true, false]) {
        const variant = `${kind}/${machine ? "json" : "text"}`;
        await run("H35", variant, variant, () => presetFault(kind, machine));
      }
    const { presetRoundtrip } = await import("./r4-cli-roundtrip.mjs");
    await run(
      "H35",
      "roundtrip",
      "CLI import, export, Wiki bytes and wait",
      presetRoundtrip,
    );
    const { protectedCandidate, recoverOriginalDelta, rejectLostContinuity } =
      await import("./r4-journal.mjs");
    await run(
      "H40",
      "",
      "stale publish and protection-only candidate",
      protectedCandidate,
    );
    await run("H41", "", "prepared write loses continuity", () =>
      rejectLostContinuity("verified route or endpoint"),
    );
    await run("H42", "", "recover the original delta once", () =>
      recoverOriginalDelta(false),
    );
    await run("H43", "", "observed divergence stays fenced", () =>
      recoverOriginalDelta(true),
    );
    const { workerPreflight } = await import("./r4-runner.mjs");
    for (const [id, mode] of [
      ["H17", "unbound"],
      ["H18", "missing-role"],
      ["H19", "missing-skill"],
    ])
      await run(id, mode, mode, () => workerPreflight(mode));
    const { workerProtocol } = await import("./r4-acp.mjs");
    for (const [id, mode] of [
      ["H20", "append-absent"],
      ["H21", "http"],
      ["H22", "auth"],
      ["H23", "runtime-fixed"],
      ["H24", "bad-workspace"],
      ["H25", "bad-start-dir"],
      ["H26", "startup-exit"],
      ["H27", "runtime-text-only"],
    ])
      await run(id, mode, mode, () => workerProtocol(mode));
    const { checkerResult, frozenRework, workerDelivery } =
      await import("./r4-delivery.mjs");
    await run("H14", "", "live quarantine does not stall unrelated work", () =>
      workerDelivery(true),
    );
    await run(
      "H29",
      "",
      "disconnect after commit does not replay the delivery",
      () => workerDelivery(false),
    );
    await run("H30", "", "Checker rejection uses frozen delivery", () =>
      frozenRework("checker"),
    );
    for (const reviewer of ["qa", "user"])
      await run(
        "H31",
        reviewer,
        `${reviewer} rejection uses frozen delivery`,
        () => frozenRework(reviewer),
      );
    for (const mode of ["pass", "fail", "trap", "output", "digest"])
      await run("H32", mode, `Checker ${mode}`, () => checkerResult(mode));
  });
  verify();
  t.diagnostic(JSON.stringify(counts));
});
