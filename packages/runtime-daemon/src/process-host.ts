import { spawn } from "node:child_process";
import { lstat, open } from "node:fs/promises";
import { isAbsolute, join } from "node:path";
import { fileURLToPath } from "node:url";
import { checkDirectory, errorCode } from "./home.js";
import { abortable } from "./supervisor.js";
import { windowsHelper } from "./windows-pipe.js";

const linuxHelper = fileURLToPath(
  new URL("../dist/linux-monitor", import.meta.url),
);

type IsolationIdentity = { pid: number; created: string };
type TreeEvidence = { directory: string; id: string };
export type HeldLaunch = {
  beforeRelease(
    identity: IsolationIdentity,
    signal: AbortSignal,
  ): Promise<void>;
  evidence?: TreeEvidence;
  signal?: AbortSignal;
};

export class HeldStartRejected extends Error {
  constructor(cause: unknown) {
    super("PROCESS_START_NOT_RELEASED", { cause });
  }
}

async function evidencePath({ directory, id }: TreeEvidence) {
  if (
    !isAbsolute(directory) ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(
      id,
    )
  )
    throw new Error("PROCESS_EVIDENCE_LOCATION_INVALID");
  await checkDirectory(directory);
  return join(directory, `${id}.empty`);
}

export async function readTreeEvidence(
  evidence: TreeEvidence,
  identity: IsolationIdentity,
): Promise<"empty" | "unknown"> {
  if (
    !Number.isSafeInteger(identity.pid) ||
    identity.pid <= 0 ||
    !/^[1-9]\d{0,19}$/.test(identity.created)
  )
    return "unknown";
  const path = await evidencePath(evidence);
  const expected = `v1 ${evidence.id} ${identity.pid} ${identity.created}\n`;
  try {
    const info = await lstat(path, { bigint: true });
    if (!info.isFile() || info.nlink !== 1n) return "unknown";
    const file = await open(path, "r");
    try {
      const current = await file.stat({ bigint: true });
      if (current.ino !== info.ino || current.dev !== info.dev)
        return "unknown";
      const bytes = Buffer.alloc(expected.length + 1);
      const { bytesRead } = await file.read(bytes);
      return bytes.toString("utf8", 0, bytesRead) === expected
        ? "empty"
        : "unknown";
    } finally {
      await file.close();
    }
  } catch (error) {
    if (errorCode(error) === "ENOENT") return "unknown";
    throw error;
  }
}

export async function startControlled(
  command: string,
  args: readonly string[],
  options?: HeldLaunch,
) {
  if (
    !isAbsolute(command) ||
    (process.platform !== "win32" && process.platform !== "linux")
  )
    throw new Error("PROCESS_ISOLATION_UNAVAILABLE");
  if (options?.evidence) {
    try {
      const path = await evidencePath(options.evidence);
      for (const name of [
        path,
        join(options.evidence.directory, `${options.evidence.id}.pending`),
      ]) {
        try {
          await lstat(name);
          throw new Error("PROCESS_EVIDENCE_ID_IN_USE");
        } catch (error) {
          if (errorCode(error) !== "ENOENT") throw error;
        }
      }
    } catch (error) {
      throw new HeldStartRejected(error);
    }
  }
  if (options?.signal?.aborted)
    throw new HeldStartRejected(options.signal.reason);
  const windows = process.platform === "win32";
  const native = spawn(
    windows ? windowsHelper : linuxHelper,
    [
      ...(windows
        ? [options?.evidence ? "proved-job" : options ? "held-job" : "job"]
        : options?.evidence
          ? ["--proved"]
          : options
            ? ["--held"]
            : []),
      ...(options?.evidence
        ? [options.evidence.directory, options.evidence.id]
        : []),
      command,
      ...args,
    ],
    {
      windowsHide: true,
      // The Windows monitor must survive Node's child Job to verify tree cleanup.
      detached: windows && options !== undefined,
      env: windows
        ? {
            SystemRoot: process.env["SystemRoot"],
            WINDIR: process.env["WINDIR"],
          }
        : {},
      stdio: ["pipe", "pipe", "ignore"],
    },
  );
  const held = Promise.withResolvers<IsolationIdentity | null>();
  const ready = Promise.withResolvers<boolean>();
  const done = Promise.withResolvers<"empty" | "unknown">();
  let transcript = "";
  let releaseSent = false;
  const heldLine = /^held ([1-9]\d{0,9}) ([1-9]\d{0,19})\n/;
  native.stdout.setEncoding("utf8").on("data", (chunk: string) => {
    if (transcript.length > 80) return;
    transcript += chunk.replaceAll("\r", "");
    if (transcript.length > 80) {
      native.stdin.end();
      return;
    }
    const match = options ? heldLine.exec(transcript) : null;
    if (match) held.resolve({ pid: Number(match[1]), created: match[2]! });
    const afterHold = options
      ? match && releaseSent && transcript.slice(match[0].length)
      : transcript;
    if (afterHold && afterHold.startsWith("ready\n")) ready.resolve(true);
  });
  native.stdin.on("error", () => {
    native.stdin.destroy();
  });
  native.on("error", () => {
    held.resolve(null);
    ready.resolve(false);
    done.resolve("unknown");
  });
  native.on("close", (code) => {
    const match = options ? heldLine.exec(transcript) : null;
    const remaining = options
      ? match && transcript.slice(match[0].length)
      : transcript;
    const empty =
      releaseSent || !options
        ? remaining === "ready\nempty\n"
        : remaining === "empty\n";
    done.resolve(code === 0 && empty ? "empty" : "unknown");
    held.resolve(null);
    ready.resolve(false);
  });
  const deadline = AbortSignal.timeout(10_000);
  const startup = options?.signal
    ? AbortSignal.any([deadline, options.signal])
    : deadline;
  try {
    if (options) {
      const identity = await abortable(held.promise, startup);
      if (!identity) throw new Error("PROCESS_START_UNCONFIRMED");
      startup.throwIfAborted();
      await abortable(options.beforeRelease(identity, startup), startup);
      startup.throwIfAborted();
      if (native.stdin.destroyed || native.stdin.writableEnded)
        throw new Error("PROCESS_START_UNCONFIRMED");
      releaseSent = true;
      native.stdin.write("G");
    }
    if (!(await abortable(ready.promise, deadline)))
      throw new Error("PROCESS_START_UNCONFIRMED");
  } catch (error) {
    native.stdin.end();
    if ((await abortable(done.promise, AbortSignal.timeout(5_000))) !== "empty")
      throw new Error("PROCESS_CLEANUP_UNCONFIRMED");
    if (options && !releaseSent) throw new HeldStartRejected(error);
    throw error;
  }
  let stopping: Promise<"empty"> | undefined;
  return {
    exited: done.promise,
    stop: () =>
      (stopping ??= (async () => {
        if (!native.stdin.destroyed) native.stdin.write("C");
        try {
          if (
            (await abortable(done.promise, AbortSignal.timeout(8500))) !==
            "empty"
          )
            throw new Error("PROCESS_CLEANUP_UNCONFIRMED");
          return "empty" as const;
        } finally {
          native.stdin.end();
        }
      })()),
  };
}
