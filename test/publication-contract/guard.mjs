import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { registerHooks, syncBuiltinESMExports } from "node:module";
import { fileURLToPath } from "node:url";

function pathKey(url) {
  const path = fileURLToPath(url).replaceAll("\\", "/");
  return process.platform === "win32" ? path.toLowerCase() : path;
}

const checkout = new URL("../../", import.meta.url);
const worktree = pathKey(checkout);
const realEntries = new Set(
  [
    "./real.mjs",
    "./real.test.mjs",
    "../publication-host.mjs",
    "../publication-kernel.mjs",
    "../publication-crash.mjs",
    "../runner-crash-child.mjs",
    "../guarded-execution.mjs",
    "../execution-fixtures.mjs",
  ].map((entry) => pathKey(new URL(entry, import.meta.url))),
);
const realPackage =
  /(?:^|[/\\])(?:@ipab(?:-ai)?|\.pinned-[^/\\]+|ipab-kernel|kernel|host-client)(?:[/\\]|$)/i;
const envKeys = ["SM_IPAB", "SM_CORE", "SM_PRESETS"];

function guardedError(kind, detail) {
  return Object.assign(new Error(`contract guard: ${kind} (${detail})`), {
    code: kind === "subprocess" ? "CONTRACT_SPAWN" : "CONTRACT_RESOLVE",
  });
}

function install() {
  const env = new Map(envKeys.map((key) => [key, process.env[key]]));
  for (const key of envKeys) delete process.env[key];
  const attempts = { resolutions: 0, spawns: 0 };
  const violations = [];
  const { spawn } = childProcess.ChildProcess.prototype;
  const synchronous = ["spawnSync", "execSync", "execFileSync"];
  const previous = synchronous.map((name) => childProcess[name]);
  function denySpawn() {
    attempts.spawns++;
    violations.push("child_process");
    throw guardedError("subprocess", "child_process");
  }
  function denyResolve(detail) {
    attempts.resolutions++;
    violations.push(detail);
    throw guardedError("real dependency", detail);
  }
  function checkUrl(url) {
    if (url.protocol !== "file:") return;
    const path = pathKey(url);
    if (
      !path.startsWith(worktree) ||
      realEntries.has(path) ||
      realPackage.test(path.slice(worktree.length)) ||
      /(?:^|[/\\])(?:packages|node_modules(?:[/\\]@silvermoon(?:-ai|-work)?)?)[/\\](?:host|gateway|core)(?:[/\\]|$)/i.test(
        path.slice(worktree.length),
      )
    )
      denyResolve(path);
  }
  const hooks = registerHooks({
    resolve(specifier, context, next) {
      if (
        realPackage.test(specifier) ||
        specifier === "worker_threads" ||
        specifier === "node:worker_threads"
      )
        denyResolve(specifier);
      if (/^(?:file:|\.{1,2}[/\\]|\/)/.test(specifier)) {
        const url = URL.parse(specifier, context.parentURL ?? checkout);
        if (url) checkUrl(url);
      }
      const result = next(specifier, context);
      if (result.url.startsWith("file:")) checkUrl(new URL(result.url));
      return result;
    },
  });
  childProcess.ChildProcess.prototype.spawn = denySpawn;
  for (const name of synchronous) childProcess[name] = denySpawn;
  syncBuiltinESMExports();
  return {
    attempts,
    violations,
    restore() {
      hooks.deregister();
      childProcess.ChildProcess.prototype.spawn = spawn;
      for (const [index, name] of synchronous.entries())
        childProcess[name] = previous[index];
      syncBuiltinESMExports();
      for (const [key, value] of env)
        if (value === undefined) delete process.env[key];
        else process.env[key] = value;
    },
  };
}

export async function withLightGuard(run) {
  const guard = install();
  try {
    const boot = new URL("../publication-kernel.mjs", import.meta.url);
    const host = new URL("../publication-host.mjs?r4-probe", import.meta.url);
    const alias = new URL("./%72eal.mjs?alias", import.meta.url);
    const indirect = `data:text/javascript,await import(${JSON.stringify(boot.href)})`;
    for (const [entry, message] of [
      [host, /publication-host\.mjs/],
      [alias, /real\.mjs/],
      [indirect, /publication-kernel\.mjs/],
      ["@ipab/host", /@ipab\/host/],
      ["node:worker_threads", /worker_threads/],
    ])
      await assert.rejects(import(entry), {
        code: "CONTRACT_RESOLVE",
        message,
      });
    for (const launch of [
      () => childProcess.spawn(process.execPath, ["-v"]),
      () => childProcess.fork("unused-probe.mjs"),
      () => childProcess.execFile(process.execPath, ["-v"]),
      () => childProcess.exec("unused-probe"),
      () => childProcess.spawnSync(process.execPath, ["-v"]),
      () => childProcess.execFileSync(process.execPath, ["-v"]),
      () => childProcess.execSync("unused-probe"),
    ])
      assert.throws(launch, { code: "CONTRACT_SPAWN" });
    assert.deepEqual(guard.attempts, { resolutions: 5, spawns: 7 });
    const probes = { ...guard.attempts };
    Object.assign(guard.attempts, { resolutions: 0, spawns: 0 });
    guard.violations.length = 0;
    try {
      await run();
    } finally {
      assert.deepEqual(
        guard.attempts,
        { resolutions: 0, spawns: 0 },
        guard.violations.join("\n"),
      );
    }
    return { probes, business: { ...guard.attempts } };
  } finally {
    guard.restore();
  }
}
