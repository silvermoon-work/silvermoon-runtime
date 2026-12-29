import { spawn } from "node:child_process";
import type { Readable, Writable } from "node:stream";
import { createHash, randomUUID } from "node:crypto";
import {
  access,
  open,
  readdir,
  readFile,
  realpath,
  stat,
} from "node:fs/promises";
import { constants } from "node:fs";
import { isAbsolute } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { errorCode, fail } from "./internal.ts";

export interface ProcessSpec {
  command: string;
  args: readonly string[];
  cwd: string;
  env?: Readonly<Record<string, string>>;
}
export type Exit = { code: number | null; signal: NodeJS.Signals | null };
export interface ManagedProcess {
  child: { stdin: Writable; stdout: Readable; stderr: Readable };
  instance: string;
  exit: Promise<Exit>;
  stop(): Promise<"exited" | "isolated" | null>;
}
export interface Supervisor {
  /** Rejection asserts no process started unless its code is PROCESS_CLEANUP_UNCONFIRMED. */
  start(spec: ProcessSpec): Promise<ManagedProcess>;
}

export async function identity(path: string, directory: boolean) {
  try {
    if (!isAbsolute(path)) fail(directory ? "CWD" : "SPAWN");
    const resolved = await realpath(path);
    const info = await stat(resolved, { bigint: true });
    if (directory ? !info.isDirectory() : !info.isFile())
      fail(directory ? "CWD" : "SPAWN");
    await access(path, constants.X_OK);
    if (!directory && process.platform === "win32") {
      // Executing an unchanged image can update its NTFS change time.
      const file = await open(resolved, "r");
      try {
        const hash = createHash("sha256");
        for await (const chunk of file.createReadStream({
          autoClose: false,
          highWaterMark: 1024 * 1024,
        }))
          hash.update(chunk);
        const same = (current: typeof info) =>
          current.dev === info.dev &&
          current.ino === info.ino &&
          current.ctimeNs === info.ctimeNs &&
          current.size === info.size;
        if (
          !same(await file.stat({ bigint: true })) ||
          !same(await stat(resolved, { bigint: true }))
        )
          fail("SPAWN");
        return JSON.stringify([
          resolved,
          String(info.dev),
          String(info.ino),
          hash.digest("hex"),
        ]);
      } finally {
        await file.close();
      }
    }
    return JSON.stringify([
      resolved,
      String(info.dev),
      String(info.ino),
      ...(directory ? [] : [String(info.ctimeNs), String(info.size)]),
    ]);
  } catch {
    fail(directory ? "CWD" : "SPAWN");
  }
}

function signalGroup(pid: number, signal: NodeJS.Signals | 0) {
  try {
    process.kill(-pid, signal);
    return true;
  } catch (error) {
    if (errorCode(error) === "ESRCH") return false;
    throw error;
  }
}

async function groupLive(pid: number) {
  if (!signalGroup(pid, 0)) return false;
  for (const entry of await readdir("/proc")) {
    if (!/^[1-9]\d*$/.test(entry)) continue;
    let data: string;
    try {
      data = await readFile(`/proc/${entry}/stat`, "utf8");
    } catch (error) {
      if (["ENOENT", "ESRCH"].includes(errorCode(error) ?? "")) continue;
      throw error;
    }
    const [state, , group] = data.slice(data.lastIndexOf(")") + 2).split(" ");
    if (group === String(pid) && state !== "Z" && state !== "X") return true;
  }
  return false;
}

/**
 * For the fixed Checker host and cooperative, deployment-trusted fixtures.
 * A process group is not an OS security sandbox for arbitrary native Agents.
 */
export const linuxSupervisor: Supervisor = {
  async start(spec) {
    if (process.platform !== "linux") fail("ISOLATION");
    try {
      await access("/proc/self/stat", constants.R_OK);
    } catch {
      fail("ISOLATION");
    }
    const child = spawn(spec.command, [...spec.args], {
      cwd: spec.cwd,
      env: spec.env ?? {},
      shell: false,
      detached: true,
      stdio: ["pipe", "pipe", "pipe"],
    });
    const exit = new Promise<Exit>((resolve) =>
      child.once("exit", (code, signal) => resolve({ code, signal })),
    );
    child.stderr.resume();
    child.stdin.on("error", () => {
      /* The owning protocol observes the write or disconnect. */
    });
    await new Promise<void>((resolve, reject) => {
      child.once("spawn", resolve);
      child.once("error", () => reject(new Error("SPAWN")));
    }).catch(() => fail("SPAWN"));
    const pid = child.pid!;
    let stopping: ReturnType<ManagedProcess["stop"]> | undefined;
    return {
      child,
      exit,
      instance: randomUUID(),
      stop() {
        return (stopping ??= (async () => {
          child.stdin.end();
          try {
            for (const signal of [null, "SIGTERM", "SIGKILL"] as const) {
              if (signal && (await groupLive(pid))) signalGroup(pid, signal);
              for (let attempt = 0; attempt < (signal ? 50 : 5); attempt++) {
                if (
                  !(await groupLive(pid)) &&
                  (child.exitCode !== null || child.signalCode !== null)
                )
                  return "exited";
                await delay(20);
              }
            }
          } catch {
            return null;
          }
          return null;
        })());
      },
    };
  },
};
