import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../packages", import.meta.url));
const report = JSON.parse(
  readFileSync(
    new URL("../coverage/coverage-summary.json", import.meta.url),
    "utf8",
  ),
);
assert(report.total, "覆盖率报告缺少总计");
const measured = new Set(
  Object.keys(report)
    .filter((key) => key !== "total")
    .map((file) => relative(root, file)),
);
for (const name of [
  "runtime-protocol",
  "runtime-client",
  "runtime-daemon",
  "silvermoon-cli",
]) {
  for (const file of readdirSync(join(root, name, "src"), {
    recursive: true,
    withFileTypes: true,
  })) {
    if (
      file.isFile() &&
      file.name.endsWith(".ts") &&
      !file.name.endsWith(".d.ts")
    ) {
      const source = relative(root, join(file.parentPath, file.name));
      assert(measured.has(source), `覆盖率报告缺少源码: ${source}`);
    }
  }
}
