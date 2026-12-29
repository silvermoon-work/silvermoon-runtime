import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  copyFile,
  mkdtemp,
  readFile,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { after } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

export const windows = process.platform === "win32";
export const agentPath = fileURLToPath(new URL("./agent.mjs", import.meta.url));

export async function writeLauncher(path, label) {
  if (windows) {
    // A real executable avoids cmd.exe quoting and symlink privileges.
    await copyFile(process.execPath, path);
  } else {
    await writeFile(
      path,
      `#!/bin/sh\n# ${label}\nexec '${process.execPath.replaceAll("'", "'\\''")}' "$@"\n`,
      { mode: 0o700 },
    );
  }
}

export async function renameLauncher(source, target) {
  const until = performance.now() + 2000;
  for (;;) {
    try {
      await rename(source, target);
      return;
    } catch (error) {
      // NTFS image or scanner handles may briefly block renaming a closed fixture.
      if (
        !windows ||
        !["EPERM", "EBUSY", "EACCES"].includes(error.code) ||
        performance.now() >= until
      )
        throw error;
      await delay(50);
    }
  }
}

export async function fixtureProcessLive(pid) {
  if (windows) {
    try {
      process.kill(pid, 0);
      return true;
    } catch (error) {
      if (error.code === "ESRCH") return false;
      throw error;
    }
  }
  return readFile(`/proc/${pid}/stat`, "utf8").then(
    (stat) => !/^\S+ \(.*\) [ZX] /.test(stat),
    (error) => {
      if (error.code === "ENOENT") return false;
      throw error;
    },
  );
}

let fixtureSupervisor;
let closeWindowsSupervisor;
after(async () => closeWindowsSupervisor?.());

export function getFixtureSupervisor() {
  return (fixtureSupervisor ??= windows
    ? windowsSupervisor()
    : import("../dist/process.js").then(
        ({ linuxSupervisor }) => linuxSupervisor,
      ));
}

export async function getCheckerFixtureSupervisor(fixture = {}) {
  if (!windows) return undefined;
  const supervisor = await getFixtureSupervisor();
  return { start: (spec) => supervisor.start(spec, fixture) };
}

async function windowsSupervisor() {
  assert.equal(process.arch, "x64");
  const root = await mkdtemp(join(tmpdir(), "sm-win-jobs-"));
  const checkerLauncher = join(root, "checker-launcher.exe");
  const broker = spawn(
    join(
      process.env.SystemRoot,
      "System32",
      "WindowsPowerShell",
      "v1.0",
      "powershell.exe",
    ),
    [
      "-NoProfile",
      "-NonInteractive",
      "-ExecutionPolicy",
      "Bypass",
      "-File",
      fileURLToPath(new URL("./windows-job.ps1", import.meta.url)),
      checkerLauncher,
    ],
    { windowsHide: true },
  );
  const brokerExit = new Promise((resolve) => broker.once("close", resolve));
  const replies = createInterface({ input: broker.stdout })[
    Symbol.asyncIterator
  ]();
  broker.stderr.pipe(process.stderr);
  closeWindowsSupervisor = async () => {
    broker.stdin.end();
    await brokerExit;
    await rm(root, { recursive: true, force: true });
  };
  await new Promise((resolve, reject) => {
    broker.once("spawn", resolve);
    broker.once("error", reject);
  });
  assert.equal((await replies.next()).value, "ready");

  let queue = Promise.resolve();
  function request(action, key, pid = "") {
    const result = queue.then(async () => {
      await new Promise((resolve, reject) =>
        broker.stdin.write(`${action} ${key} ${pid}\n`, (error) =>
          error ? reject(error) : resolve(),
        ),
      );
      assert.equal(
        (await replies.next()).value,
        "ok",
        `Windows fixture job ${action}`,
      );
    });
    queue = result.catch(() => {});
    return result;
  }

  return {
    async start(spec, checkerFixture) {
      const instance = randomUUID();
      const gate = join(root, instance);
      // Wait before loading any fixture code, so every descendant inherits the job.
      const systemRoot = process.env.SystemRoot;
      const preload = checkerFixture
        ? `delete process.env.SystemRoot;
if (Object.keys(process.env).length !== 0) throw new Error("nonempty Checker environment");`
        : `import {stat} from "node:fs/promises";
import {setTimeout} from "node:timers/promises";
for (;;) { try { await stat(${JSON.stringify(gate)}); break; }
catch (error) { if (error.code !== "ENOENT") throw error; await setTimeout(10); } }`;
      const args = [
        "--import",
        `data:text/javascript,${encodeURIComponent(preload)}`,
        ...spec.args,
      ];
      // libuv copies Windows system variables from the parent even with env: {}.
      // No JavaScript runs between clearing and restoring this test process's env.
      const ambient = Object.entries(process.env);
      let child;
      try {
        for (const [key] of ambient)
          if (key.toUpperCase() !== "SYSTEMROOT") delete process.env[key];
        child = spawn(
          checkerFixture ? checkerLauncher : spec.command,
          checkerFixture
            ? [
                gate,
                checkerFixture.extra ?? "none",
                checkerFixture.config ?? "",
                spec.command,
                ...args,
              ]
            : args,
          {
            cwd: spec.cwd,
            env: { ...spec.env, SystemRoot: systemRoot },
            shell: false,
            windowsHide: true,
            stdio: ["pipe", "pipe", "pipe"],
          },
        );
      } finally {
        for (const [key, value] of ambient) process.env[key] = value;
      }
      child.stderr.resume();
      child.stdin.on("error", () => {});
      const exit = new Promise((resolve) =>
        child.once("exit", (code, signal) => resolve({ code, signal })),
      );
      await new Promise((resolve, reject) => {
        child.once("spawn", resolve);
        child.once("error", reject);
      });
      try {
        await request("attach", instance, child.pid);
      } catch (error) {
        child.kill();
        await exit;
        throw error;
      }
      try {
        await writeFile(gate, "");
      } catch (error) {
        await request("stop", instance);
        await exit;
        throw error;
      }
      let stopping;
      return {
        child,
        exit,
        instance,
        stop() {
          return (stopping ??= (async () => {
            child.stdin.end();
            try {
              await request("stop", instance);
              await exit;
              return "exited";
            } catch (error) {
              console.error(error.message);
              return null;
            }
          })());
        },
      };
    },
  };
}
