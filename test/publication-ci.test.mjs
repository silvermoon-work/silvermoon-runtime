import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { mkdtemp, mkdir, writeFile, cp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

test("PR publication workflow registers exactly one smoke entry and no legacy filtering", () => {
  const workflow = readFileSync(
    ".github/workflows/publication-host.yml",
    "utf8",
  );
  assert.equal(
    workflow.match(
      /node --test (?:--test-reporter=tap )?test\/publication-smoke\.test\.mjs/g,
    )?.length,
    1,
  );
  assert.doesNotMatch(
    workflow,
    /--test-(?:name|skip)-pattern|vitest|contracts: true/,
  );
});

test("regression selection covers deletions, both rename endpoints and unknown history", async () => {
  const { needsRegression, gate } =
    await import("../scripts/publication-ci.mjs");
  assert.equal(needsRegression("M\0docs/notes.md\0"), false);
  assert.equal(needsRegression("D\0scripts/native.mjs\0"), true);
  assert.equal(needsRegression("R100\0test/a.mjs\0docs/a.md\0"), true);
  assert.equal(needsRegression("R100\0docs/a.md\0test/a.mjs\0"), true);
  assert.equal(needsRegression(null), true);
  assert.equal(needsRegression("M\0"), true);
  assert.doesNotThrow(() => gate(true, "success", "success"));
  for (const result of ["failure", "cancelled", "skipped", ""])
    assert.throws(() => gate(true, "success", result));
});

test("artifact identity changes on every input and relocation rejects modified or extra files", async (t) => {
  const { artifactKey, seal, verify } =
    await import("../scripts/publication-deps.mjs");
  const input = {
    platform: "win32",
    arch: "x64",
    abi: "137",
    node: "24.14.0",
    lock: "one",
    pin: "sha",
    schema: 1,
    tools: "original",
  };
  for (const key of Object.keys(input))
    assert.notEqual(
      artifactKey(input),
      artifactKey({ ...input, [key]: "other" }),
    );
  const dir = await mkdtemp(join(tmpdir(), "sm-artifact-test-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const source = join(dir, "first");
  const target = join(dir, "second");
  await mkdir(source);
  await writeFile(join(source, "kernel"), "native fixture");
  await seal(source, input, {});
  await cp(source, target, { recursive: true });
  await verify(target, input);
  await assert.rejects(verify(target, { ...input, pin: "wrong" }), /identity/i);
  await writeFile(join(target, "unexpected"), "extra");
  await assert.rejects(verify(target, input), /inventory/i);
  await rm(join(target, "unexpected"));
  await writeFile(join(target, "kernel"), "broken data!!!");
  await assert.rejects(verify(target, input), /inventory/i);
  await rm(join(target, "kernel"));
  await assert.rejects(verify(target, input), /inventory/i);
});

test("coverage audit rejects missing, duplicate, skipped and failed observations", async () => {
  const { audit } = await import("../scripts/publication-coverage.mjs");
  const report = "TAP version 13\nok 1 - smoke\n    ok 1 - ack\n";
  assert.doesNotThrow(() => audit(report, ["smoke", "ack"]));
  assert.throws(() => audit(report, ["smoke", "cas"]), /missing/i);
  assert.throws(
    () => audit(`${report}ok 2 - smoke\n`, ["smoke"]),
    /duplicate/i,
  );
  assert.throws(
    () => audit(report.replace(" - ack", " - ack # SKIP"), ["smoke", "ack"]),
    /skipped/i,
  );
  assert.throws(
    () =>
      audit(report.replace("ok 1 - ack", "not ok 1 - ack"), ["smoke", "ack"]),
    /failed/i,
  );
});
