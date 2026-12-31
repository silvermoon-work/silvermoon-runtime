import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { mkdtemp, mkdir, writeFile, cp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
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

test("release selection and terminal gate reject a valid checkout on a different run SHA", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "sm-release-binding-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const git = (...args) =>
    execFileSync(
      "git",
      [
        "-c",
        "user.name=Publication test",
        "-c",
        "user.email=publication@example.test",
        ...args,
      ],
      {
        cwd: dir,
        encoding: "utf8",
      },
    ).trim();
  git("init", "--quiet");
  git("commit", "--quiet", "--allow-empty", "-m", "trigger ref A");
  const other = git("rev-parse", "HEAD");
  git("commit", "--quiet", "--allow-empty", "-m", "valid candidate B");
  const candidate = git("rev-parse", "HEAD");
  const script = resolve("scripts/publication-ci.mjs");
  for (const command of [
    ["select", "workflow_dispatch", candidate, "", candidate],
    ["select", "workflow_call", candidate, "", candidate],
    ["gate", "true", "success", "success", candidate, candidate],
    ["gate", "true", "success", "success", candidate, ""],
  ]) {
    const run = (runSha) =>
      spawnSync(process.execPath, [script, ...command], {
        cwd: dir,
        encoding: "utf8",
        env: {
          ...process.env,
          GITHUB_SHA: runSha,
          GITHUB_OUTPUT: join(dir, "output"),
        },
      });
    const wrong = run(other);
    assert.equal(wrong.status, 1, command.join(" "));
    assert.match(wrong.stderr, /run SHA/);
    assert.equal(run(candidate).status, 0, command.join(" "));
  }
});

test("the commit boundary rejects a serial contender even if both use the same head", async () => {
  const { overlappingCommits } = await import("./publication-race.mjs");
  const input = { expectedHead: "same-head" };
  const send = async () => true;
  await assert.rejects(
    overlappingCommits(async (commit) => {
      await commit(input, send);
      await commit(input, send);
    }, 20),
    /did not reach the boundary together/,
  );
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
  const report =
    "TAP version 13\n# Subtest: smoke\n    ok 1 - ack\nok 1 - smoke\n";
  assert.doesNotThrow(() => audit(report, ["smoke", ["smoke", "ack"]]));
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

test("coverage requires the parameter under its own parent even when all parent titles survive", async () => {
  const { audit } = await import("../scripts/publication-coverage.mjs");
  const other = "another scenario";
  for (const [parent, child] of [
    [
      "publisher hands a real lease to the durable pin or aborts on renewal failure",
      "content survives lease release",
    ],
    [
      "P-02/P-05 Core draft, durable handoff, IPC subscription and CLI private source",
      "CLI IPC round trip creates and releases the private source lease",
    ],
  ]) {
    const report = (one, two) =>
      `TAP version 13\n# Subtest: ${parent}\n${one}ok 1 - ${parent}\n` +
      `# Subtest: ${other}\n${two}ok 2 - ${other}\n`;
    const line = `    ok 1 - ${child}\n`;
    const expected = [parent, [parent, child], other];
    assert.doesNotThrow(() => audit(report(line, ""), expected));
    assert.throws(() => audit(report("", ""), expected), /missing/i);
    assert.throws(() => audit(report("", line), expected), /missing/i);
  }
});
