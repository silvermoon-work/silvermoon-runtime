import { test } from "node:test";
import { withLightGuard } from "./guard.mjs";

test(
  "light publication contract cannot load the real adapter or spawn",
  { timeout: 15_000 },
  async (t) => {
    const counts = await withLightGuard(async () => {
      const [{ memoryFactory }, { runVectors }] = await Promise.all([
        import("./memory.mjs"),
        import("./vectors.mjs"),
      ]);
      await runVectors(memoryFactory);
    });
    t.diagnostic(JSON.stringify(counts));
  },
);
