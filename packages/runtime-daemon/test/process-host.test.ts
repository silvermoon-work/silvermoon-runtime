import { mkdtemp, readFile, rm, rmdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { expect, it } from "vitest";
import { startControlled } from "../src/process-host.js";

const command = `
  const { spawn } = require('node:child_process');
  const { writeFileSync } = require('node:fs');
  const descendant = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], {stdio:'ignore'});
  writeFileSync(process.argv[1], String(descendant.pid));
  setInterval(() => {}, 1000);
`;

async function pidFrom(file: string) {
  for (let i = 0; i < 80; i++) {
    try {
      const pid = Number(await readFile(file, "utf8"));
      if (pid > 0) return pid;
    } catch (error) {
      if (
        !(error instanceof Error) ||
        !("code" in error) ||
        error.code !== "ENOENT"
      )
        throw error;
    }
    await delay(25);
  }
  throw new Error("DESCENDANT_NOT_READY");
}

it("AC-9 cleanup waits for native proof that a real descendant has exited", async () => {
  const dir = await mkdtemp(join(tmpdir(), "sm-tree-"));
  const file = join(dir, "descendant");
  const execution = await startControlled(process.execPath, [
    "-e",
    command,
    file,
  ]);
  try {
    const pid = await pidFrom(file);
    expect(() => process.kill(pid, 0)).not.toThrow();
    await expect(execution.stop()).resolves.toBe("empty");
    expect(() => process.kill(pid, 0)).toThrow(/ESRCH/);
  } finally {
    await execution.stop();
    await rm(file, { force: true });
    await rmdir(dir);
  }
}, 12_000);

it("AC-9 cleanup reaps the execution tree when the owner process dies without stop", async () => {
  const dir = await mkdtemp(join(tmpdir(), "sm-tree-owner-"));
  const file = join(dir, "descendant");
  const program = `
    import { startControlled } from "@silvermoon-ai/runtime-daemon";
    await startControlled(process.execPath, ["-e", process.argv[1], process.argv[2]]);
    setInterval(() => {}, 1000);
  `;
  const owner = spawn(
    process.execPath,
    ["--input-type=module", "-e", program, command, file],
    {
      stdio: "ignore",
      windowsHide: true,
    },
  );
  const exited = once(owner, "exit");
  try {
    const pid = await pidFrom(file);
    expect(() => process.kill(pid, 0)).not.toThrow();
    owner.kill("SIGKILL");
    await exited;
    await expect
      .poll(
        () => {
          try {
            process.kill(pid, 0);
            return false;
          } catch (error) {
            if (
              error instanceof Error &&
              "code" in error &&
              error.code === "ESRCH"
            )
              return true;
            throw error;
          }
        },
        { timeout: 5000 },
      )
      .toBe(true);
  } finally {
    if (owner.exitCode === null && owner.signalCode === null)
      owner.kill("SIGKILL");
    await exited;
    await rm(file, { force: true });
    await rmdir(dir);
  }
}, 10_000);
