import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  chmod,
  lstat,
  mkdir,
  realpath,
  rename,
  rm,
  statfs,
  writeFile,
} from "node:fs/promises";
import { createConnection } from "node:net";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { windowsHelper } from "./windows-pipe.js";

const isWindows = process.platform === "win32";
const localTypes = new Set([
  0xef53, 0x01021994, 0x794c7630, 0x58465342, 0x9123683e, 0x2fc12fc1,
]);

export function errorCode(error: unknown) {
  return error instanceof Error && "code" in error ? error.code : undefined;
}

export async function checkDirectory(path: string) {
  const stat = await lstat(path);
  if (!stat.isDirectory() || stat.isSymbolicLink())
    throw new Error("HOME_DIRECTORY_UNTRUSTED");
  if (isWindows) {
    const check = spawnSync(windowsHelper, ["home", path], {
      windowsHide: true,
      stdio: "ignore",
    });
    if (check.status !== 0) throw new Error("HOME_DIRECTORY_UNTRUSTED");
  } else {
    if (
      stat.uid !== process.geteuid?.() ||
      (stat.mode & 0o077) !== 0 ||
      !localTypes.has((await statfs(path)).type >>> 0)
    )
      throw new Error("HOME_DIRECTORY_UNTRUSTED");
  }
}

export async function ensureLaunchDirectory(path: string) {
  if (isWindows) {
    const result = spawnSync(windowsHelper, ["launch-directory", path], {
      windowsHide: true,
      stdio: "ignore",
    });
    if (result.status !== 0) throw new Error("HOME_DIRECTORY_UNTRUSTED");
  } else {
    await mkdir(path, { mode: 0o700, recursive: true });
    await checkDirectory(path);
  }
}

async function checkFile(path: string, type: "file" | "socket") {
  try {
    const stat = await lstat(path);
    if (
      !(type === "file" ? stat.isFile() : stat.isSocket()) ||
      stat.isSymbolicLink() ||
      (!isWindows &&
        (stat.uid !== process.geteuid?.() ||
          ((stat.mode & 0o077) !== 0 && type !== "socket"))) ||
      stat.nlink !== 1
    )
      throw new Error("HOME_ENDPOINT_UNTRUSTED");
    return true;
  } catch (error) {
    if (errorCode(error) === "ENOENT") return false;
    throw error;
  }
}

async function staleSocket(path: string) {
  if (!(await checkFile(path, "socket"))) return;
  const sock = createConnection(path);
  try {
    await new Promise<void>((resolve, reject) => {
      sock.setTimeout(1000, () => reject(new Error("IPC_ENDPOINT_UNVERIFIED")));
      sock.once("connect", () => reject(new Error("IPC_ENDPOINT_LIVE")));
      sock.once("error", (error) => {
        if (
          errorCode(error) === "ECONNREFUSED" ||
          errorCode(error) === "ENOENT"
        )
          resolve();
        else reject(new Error("IPC_ENDPOINT_UNVERIFIED"));
      });
    });
  } finally {
    sock.destroy();
  }
  await rm(path, { force: true });
}

export async function acquireHome(home: string) {
  if (!isWindows && process.platform !== "linux")
    throw new Error("HOME_PLATFORM_UNAVAILABLE");
  if ((await lstat(home)).isSymbolicLink())
    throw new Error("HOME_DIRECTORY_UNTRUSTED");
  const physical = await realpath(home);
  await checkDirectory(physical);
  const run = join(physical, "run");
  try {
    await mkdir(run, { mode: 0o700 });
  } catch (error) {
    if (errorCode(error) !== "EEXIST") throw error;
  }
  await checkDirectory(run);
  const path = join(run, "owner.sqlite");
  if (!(await checkFile(path, "file"))) {
    try {
      await writeFile(path, "", { mode: 0o600, flag: "wx" });
    } catch (error) {
      if (errorCode(error) !== "EEXIST") throw error;
    }
    await checkFile(path, "file");
  }
  const identity = await lstat(path, { bigint: true });
  const db = new DatabaseSync(path, { timeout: 0 });
  try {
    db.exec("BEGIN EXCLUSIVE");
  } catch (error) {
    db.close();
    if (error instanceof Error && "errcode" in error && error.errcode === 5)
      throw new Error("HOME_IN_USE");
    throw new Error("HOME_LOCK_UNAVAILABLE");
  }
  const bootId = randomUUID();
  const homeKey = createHash("sha256")
    .update(physical.toLowerCase())
    .digest("hex")
    .slice(0, 24);
  const ipc = isWindows
    ? `\\\\.\\pipe\\silvermoon-${homeKey}-${bootId}`
    : join(run, "daemon.sock");
  const discovery = join(run, "endpoint.json");
  let published = false;
  let released = false;
  try {
    await checkFile(discovery, "file");
    if (!isWindows) {
      if (Buffer.byteLength(ipc) >= 108) throw new Error("IPC_PATH_TOO_LONG");
      await staleSocket(ipc);
    }
    await rm(discovery, { force: true });
    return {
      ipc,
      bootId,
      home: physical,
      discovery,
      async verify() {
        await checkDirectory(physical);
        await checkDirectory(run);
        if (released || !db.isTransaction || !(await checkFile(path, "file")))
          throw new Error("HOME_LOCK_UNAVAILABLE");
        const current = await lstat(path, { bigint: true });
        if (current.ino !== identity.ino || current.dev !== identity.dev)
          throw new Error("HOME_LOCK_REPLACED");
      },
      async publish(port: number) {
        if (!isWindows) await chmod(ipc, 0o600);
        const draft = join(run, `endpoint-${bootId}.tmp`);
        try {
          await writeFile(
            draft,
            JSON.stringify({
              version: 1,
              bootId,
              ipc,
              mcp: `http://127.0.0.1:${port}`,
            }),
            { mode: 0o600, flag: "wx" },
          );
          await rename(draft, discovery);
          published = true;
        } finally {
          await rm(draft, { force: true });
        }
      },
      async release() {
        if (released) return;
        if (published) await rm(discovery, { force: true });
        db.close();
        released = true;
      },
    };
  } catch (error) {
    db.close();
    throw error;
  }
}
