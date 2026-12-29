import { rmSync } from "node:fs";

rmSync(new URL("../packages/runtime-protocol/dist", import.meta.url), {
  recursive: true,
  force: true,
});
rmSync(new URL("../packages/runtime-client/dist", import.meta.url), {
  recursive: true,
  force: true,
});
rmSync(new URL("../dist", import.meta.url), { recursive: true, force: true });
