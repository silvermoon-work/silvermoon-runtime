import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmdirSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";

console.log(
  `Node ${process.version} ${process.platform}/${process.arch}; ACP schema-v1.39.1/wire v1; controlled Agent, Harness and Checker v1`,
);
const roots = [];
let baseline;
try {
  for (let round = 1; round <= 2; round++) {
    const root = mkdtempSync(join(tmpdir(), "sm-conformance-"));
    roots.push(root);
    const run = spawnSync(
      process.execPath,
      [
        "--test",
        "--test-reporter=tap",
        "--test-timeout=120000",
        "test/contracts.test.mjs",
        "test/worker.test.mjs",
      ],
      {
        env: {
          HOME: root,
          TMPDIR: root,
          SM_TEST_SENTINEL: "SECRET_SENTINEL",
          ...(process.platform === "win32"
            ? { SystemRoot: process.env.SystemRoot, TEMP: root, TMP: root }
            : {}),
        },
        encoding: "utf8",
      },
    );
    process.stdout.write(run.stdout ?? "");
    process.stderr.write(run.stderr ?? "");
    assert.ifError(run.error);
    assert.equal(run.status, 0, `offline run ${round}`);
    assert.doesNotMatch(`${run.stdout}${run.stderr}`, /SECRET_SENTINEL/);
    const stable = (run.stdout ?? "").replaceAll(
      /^[ \t]*(?:# )?duration_ms[: ]+[^\n]*\n/gm,
      "",
    );
    if (round === 1) baseline = stable;
    else assert.equal(stable, baseline);
  }
} finally {
  for (const root of roots) rmdirSync(root);
}
