import { test } from "node:test";
import { withLightGuard } from "./guard.mjs";

test("R4: publication business contracts", { timeout: 15_000 }, async (t) => {
  const counts = await withLightGuard(async () => {
    const { positionalBatch, versionRollback } = await import("./r4-batch.mjs");
    await t.test("H01: positional results and atomic failure", positionalBatch);
    const { diagnosticsScope, frozenAssets, workerCannotResolveAndon } =
      await import("./r4-access.mjs");
    await t.test("H02: scoped diagnostics and lazy loading", diagnosticsScope);
    const { wikiTags } = await import("./r4-wiki.mjs");
    await t.test("H03: Wiki subtrees and typed tags", wikiTags);
    await t.test(
      "H04: asset authorization and frozen Checker bytes",
      frozenAssets,
    );
    await t.test(
      "H34: Worker MCP cannot resolve Andon",
      workerCannotResolveAndon,
    );
    const { publicationRecovery } = await import("./r4-recovery.mjs");
    const { recoverDetached } = await import("./r4-detached.mjs");
    for (const [id, mode] of [
      ["H06", "claim"],
      ["H09", "published"],
      ["H11", "cancel-deactivate"],
      ["H12", "cancel-reject"],
    ])
      await t.test(`${id}: ${mode}`, () => recoverDetached(mode));
    for (const [id, fault] of [
      ["H37", "ack"],
      ["H38", "cas"],
    ])
      await t.test(`${id}: ${fault}`, () => publicationRecovery(fault));
    await t.test(
      "H39: private rollback and unaffected local policy",
      versionRollback,
    );
    const { presetFault } = await import("./r4-cli.mjs");
    for (const kind of ["reject", "batch-ack", "create-ack"])
      for (const machine of [true, false])
        await t.test(`H35: ${kind}/${machine ? "json" : "text"}`, () =>
          presetFault(kind, machine),
        );
    const { presetRoundtrip } = await import("./r4-cli-roundtrip.mjs");
    await t.test(
      "H35: CLI import, export, Wiki bytes and wait",
      presetRoundtrip,
    );
    const { recoverOriginalDelta, rejectLostContinuity } =
      await import("./r4-journal.mjs");
    await t.test("H41: prepared write loses continuity", () =>
      rejectLostContinuity("verified route or endpoint"),
    );
    await t.test("H42: recover the original delta once", () =>
      recoverOriginalDelta(false),
    );
    await t.test("H43: observed divergence stays fenced", () =>
      recoverOriginalDelta(true),
    );
    const { workerPreflight } = await import("./r4-runner.mjs");
    for (const [id, mode] of [
      ["H17", "unbound"],
      ["H18", "missing-role"],
      ["H19", "missing-skill"],
    ])
      await t.test(`${id}: ${mode}`, () => workerPreflight(mode));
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
      await t.test(`${id}: ${mode}`, () => workerProtocol(mode));
  });
  t.diagnostic(JSON.stringify(counts));
});
