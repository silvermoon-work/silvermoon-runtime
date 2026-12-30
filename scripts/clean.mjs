import { rmSync } from "node:fs";

for (const name of [
  "runtime-protocol",
  "runtime-client",
  "runtime-daemon",
  "silvermoon-cli",
]) {
  rmSync(new URL(`../packages/${name}/dist`, import.meta.url), {
    recursive: true,
    force: true,
  });
}
rmSync(new URL("../dist", import.meta.url), { recursive: true, force: true });
