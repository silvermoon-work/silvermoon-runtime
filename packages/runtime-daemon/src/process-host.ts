import { spawn } from "node:child_process";
import { lstat, open } from "node:fs/promises";
import { constants } from "node:os";
import { isAbsolute, join } from "node:path";
import { Readable, Writable } from "node:stream";
import { fileURLToPath } from "node:url";
import { checkDirectory, errorCode } from "./home.js";
import { abortable } from "./supervisor.js";
import { windowsHelper } from "./windows-pipe.js";

const linuxHelper = fileURLToPath(
  new URL("../dist/linux-monitor", import.meta.url),
);

export function publicationKernel(binaryPath: string) {
  if (!isAbsolute(binaryPath)) throw new Error("PROCESS_ISOLATION_UNAVAILABLE");
  if (process.platform !== "linux" && process.platform !== "win32")
    return { binaryPath };
  return {
    binaryPath:
      process.platform === "win32"
        ? windowsHelper
        : fileURLToPath(
            new URL("../dist/linux-publication-kernel", import.meta.url),
          ),
    env: {
      ...process.env,
      SM_PUBLICATION_KERNEL: binaryPath,
      SM_PUBLICATION_OWNER: String(process.pid),
    },
  };
}

export type IsolationIdentity = { pid: number; created: string };
type TreeEvidence = { directory: string; id: string };
export type HeldLaunch = {
  beforeRelease(
    identity: IsolationIdentity,
    signal: AbortSignal,
  ): Promise<void>;
  evidence?: TreeEvidence;
  signal?: AbortSignal;
  business?: { cwd: string; env: Readonly<Record<string, string>> };
};

export class HeldStartRejected extends Error {
  constructor(cause: unknown) {
    super("PROCESS_START_NOT_RELEASED", { cause });
  }
}

export class ProcessCleanupUnconfirmed extends Error {
  readonly code = "PROCESS_CLEANUP_UNCONFIRMED";

  constructor(cause?: unknown) {
    super("PROCESS_CLEANUP_UNCONFIRMED", { cause });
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
    (options?.business && !isAbsolute(options.business.cwd)) ||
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
  const business = options?.business;
  const native = spawn(
    windows ? windowsHelper : linuxHelper,
    [
      ...(windows
        ? [
            options?.evidence
              ? business
                ? "proved-business"
                : "proved-job"
              : business
                ? "held-business"
                : options
                  ? "held-job"
                  : "job",
          ]
        : [
            ...(business ? ["--business"] : []),
            ...(options?.evidence ? ["--proved"] : options ? ["--held"] : []),
          ]),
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
      cwd: business?.cwd,
      env:
        business?.env ??
        (windows
          ? {
              SystemRoot: process.env["SystemRoot"],
              WINDIR: process.env["WINDIR"],
            }
          : {}),
      stdio: business
        ? ["pipe", "pipe", "ignore", "pipe", "pipe", "pipe"]
        : ["pipe", "pipe", "ignore"],
    },
  );
  const { stdin: controlIn, stdout: controlOut } = native;
  if (!controlIn || !controlOut) throw new Error("PROCESS_STDIO_UNAVAILABLE");
  const descriptors: readonly (Readable | Writable | null | undefined)[] =
    native.stdio;
  const [, , , stdin, stdout, stderr] = descriptors;
  const streams =
    business &&
    stdin instanceof Writable &&
    stdout instanceof Readable &&
    stderr instanceof Readable
      ? { stdin, stdout, stderr }
      : undefined;
  for (const stream of streams
    ? [streams.stdin, streams.stdout, streams.stderr]
    : [])
    stream.on("error", () => stream.destroy());
  const held = Promise.withResolvers<IsolationIdentity | null>();
  const ready = Promise.withResolvers<boolean>();
  const done = Promise.withResolvers<"empty" | "unknown">();
  const exit = Promise.withResolvers<{
    code: number | null;
    signal: NodeJS.Signals | null;
  }>();
  const unknownExit = { code: null, signal: null };
  const stopped = Promise.withResolvers<boolean>();
  const linuxSignals = Object.entries(constants.signals) as [
    NodeJS.Signals,
    number,
  ][];
  let transcript = "";
  let releaseSent = false;
  const heldLine = /^held ([1-9]\d{0,9}) ([1-9]\d{0,19})\n/;
  controlOut.setEncoding("utf8").on("data", (chunk: string) => {
    if (transcript.length > 80) return;
    transcript += chunk.replaceAll("\r", "");
    if (transcript.length > 80) {
      controlIn.end();
      return;
    }
    const match = options ? heldLine.exec(transcript) : null;
    if (match) held.resolve({ pid: Number(match[1]), created: match[2]! });
    const afterHold = options
      ? match && releaseSent && transcript.slice(match[0].length)
      : transcript;
    if (afterHold && afterHold.startsWith("ready\n")) ready.resolve(true);
  });
  controlIn.on("error", () => {
    controlIn.destroy();
  });
  native.on("error", () => {
    held.resolve(null);
    ready.resolve(false);
    exit.resolve(unknownExit);
    stopped.resolve(false);
    done.resolve("unknown");
  });
  native.on("close", (code) => {
    const match = options ? heldLine.exec(transcript) : null;
    const remaining = options
      ? match && transcript.slice(match[0].length)
      : transcript;
    const result =
      business && remaining
        ? /^ready\n(exit|stopped) (-?\d{1,10})\nempty\n$/.exec(remaining)
        : null;
    const empty =
      releaseSent || !options
        ? business
          ? result !== null
          : remaining === "ready\nempty\n"
        : remaining === "empty\n";
    const status = result && code === 0 ? Number(result[2]) : null;
    stopped.resolve(status !== null && result?.[1] === "stopped");
    exit.resolve(
      status === null
        ? unknownExit
        : status >= 0
          ? { code: status, signal: null }
          : {
              code: null,
              signal:
                linuxSignals.find(([, number]) => number === -status)?.[0] ??
                null,
            },
    );
    done.resolve(code === 0 && empty ? "empty" : "unknown");
    held.resolve(null);
    ready.resolve(false);
  });
  const deadline = AbortSignal.timeout(10_000);
  const startup = options?.signal
    ? AbortSignal.any([deadline, options.signal])
    : deadline;
  const treeEmpty = async (ms: number) => {
    try {
      if ((await abortable(done.promise, AbortSignal.timeout(ms))) === "empty")
        return "empty" as const;
    } catch (error) {
      throw new ProcessCleanupUnconfirmed(error);
    }
    throw new ProcessCleanupUnconfirmed();
  };
  try {
    if (options) {
      const identity = await abortable(held.promise, startup);
      if (!identity) throw new Error("PROCESS_START_UNCONFIRMED");
      startup.throwIfAborted();
      await abortable(options.beforeRelease(identity, startup), startup);
      startup.throwIfAborted();
      if (controlIn.destroyed || controlIn.writableEnded)
        throw new Error("PROCESS_START_UNCONFIRMED");
      releaseSent = true;
      controlIn.write("G");
    }
    if (!(await abortable(ready.promise, deadline)))
      throw new Error("PROCESS_START_UNCONFIRMED");
    if (business && !streams) throw new Error("PROCESS_STDIO_UNAVAILABLE");
  } catch (error) {
    controlIn.end();
    for (const stream of [stdin, stdout, stderr]) stream?.destroy();
    if (native.pid === undefined) throw new HeldStartRejected(error);
    await treeEmpty(5_000);
    if (options && !releaseSent) throw new HeldStartRejected(error);
    throw error;
  }
  let stopping: Promise<"empty"> | undefined;
  return {
    exited: done.promise,
    business: streams && {
      ...streams,
      exit: exit.promise,
      stopped: stopped.promise,
    },
    stop: () =>
      (stopping ??= (async () => {
        if (!controlIn.destroyed) controlIn.write("C");
        try {
          return await treeEmpty(8500);
        } finally {
          controlIn.end();
        }
      })()),
  };
}
