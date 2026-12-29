import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const report = JSON.parse(
  readFileSync(
    new URL("../coverage/coverage-summary.json", import.meta.url),
    "utf8",
  ),
);
assert(report.total, "覆盖率报告缺少总计");
for (const name of ["runtime-protocol", "runtime-daemon"]) {
  const root = fileURLToPath(
    new URL(`../packages/${name}/src`, import.meta.url),
  );
  const measured = new Set(
    Object.keys(report)
      .filter((key) => key !== "total")
      .map((file) => relative(root, file)),
  );
  for (const file of readdirSync(root, {
    recursive: true,
    withFileTypes: true,
  })) {
    if (
      file.isFile() &&
      file.name.endsWith(".ts") &&
      !file.name.endsWith(".d.ts")
    ) {
      const source = relative(root, join(file.parentPath, file.name));
      assert(measured.has(source), `覆盖率报告缺少源码: ${name}/${source}`);
    }
  }
}
