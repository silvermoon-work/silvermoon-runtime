import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { registerHooks, syncBuiltinESMExports } from "node:module";
import { test } from "node:test";

test(
  "light publication contract cannot load the real adapter or spawn",
  { timeout: 15_000 },
  async () => {
    for (const key of ["SM_IPAB", "SM_CORE", "SM_PRESETS"])
      delete process.env[key];
    const checkout = new URL("../../", import.meta.url).href;
    const real = new URL("./real.mjs", import.meta.url).href;
    const bootstrap = new URL("../publication-kernel.mjs", import.meta.url)
      .href;
    let resolutions = 0;
    let spawns = 0;
    const { spawn } = childProcess.ChildProcess.prototype;
    const synchronous = ["spawnSync", "execSync", "execFileSync"];
    const original = synchronous.map((name) => childProcess[name]);
    function denySpawn() {
      spawns++;
      throw new Error("contract guard: subprocess");
    }
    childProcess.ChildProcess.prototype.spawn = denySpawn;
    for (const name of synchronous) childProcess[name] = denySpawn;
    syncBuiltinESMExports();
    const hooks = registerHooks({
      resolve(specifier, context, next) {
        const parent = context.parentURL ?? checkout;
        if (
          /(?:^|[/\\])(?:@ipab|\.pinned-ipab|kernel|host-client)(?:[/\\]|$)/i.test(
            specifier,
          ) ||
          [real, bootstrap].includes(new URL(specifier, parent).href)
        ) {
          resolutions++;
          throw new Error("contract guard: real dependency");
        }
        const result = next(specifier, context);
        if (
          result.url.startsWith("file:") &&
          !result.url.startsWith(checkout)
        ) {
          resolutions++;
          throw new Error("contract guard: external checkout");
        }
        return result;
      },
    });
    try {
      await assert.rejects(
        import(
          "data:text/javascript,await import(" + JSON.stringify(bootstrap) + ")"
        ),
        /contract guard: real dependency/,
      );
      await assert.rejects(
        import(new URL("../publication-host.mjs?r4-probe", import.meta.url)),
        /contract guard: real dependency.*publication-host\.mjs/,
      );
      assert.throws(
        () => childProcess.spawn(process.execPath, ["-v"]),
        /contract guard: subprocess/,
      );
      assert.throws(
        () => childProcess.spawnSync(process.execPath, ["-v"]),
        /contract guard: subprocess/,
      );
      assert.deepEqual([resolutions, spawns], [1, 2]);
      resolutions = spawns = 0;
      const [{ memoryFactory }, { runVectors }] = await Promise.all([
        import("./memory.mjs"),
        import("./vectors.mjs"),
      ]);
      await runVectors(memoryFactory);
      assert.deepEqual([resolutions, spawns], [0, 0]);
    } finally {
      hooks.deregister();
      childProcess.ChildProcess.prototype.spawn = spawn;
      for (const [index, name] of synchronous.entries())
        childProcess[name] = original[index];
      syncBuiltinESMExports();
    }
  },
);
