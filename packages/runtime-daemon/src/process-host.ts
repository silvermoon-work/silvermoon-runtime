import { spawn } from "node:child_process";
import { isAbsolute } from "node:path";
import { fileURLToPath } from "node:url";
import { abortable } from "./supervisor.js";
import { windowsHelper } from "./windows-pipe.js";

const linuxHelper = fileURLToPath(
  new URL("../dist/linux-monitor", import.meta.url),
);

export async function startControlled(
  command: string,
  args: readonly string[],
) {
  if (
    !isAbsolute(command) ||
    (process.platform !== "win32" && process.platform !== "linux")
  )
    throw new Error("PROCESS_ISOLATION_UNAVAILABLE");
  const windows = process.platform === "win32";
  const native = spawn(
    windows ? windowsHelper : linuxHelper,
    [...(windows ? ["job"] : []), command, ...args],
    {
      windowsHide: true,
      env: windows
        ? {
            SystemRoot: process.env["SystemRoot"],
            WINDIR: process.env["WINDIR"],
          }
        : {},
      stdio: ["pipe", "pipe", "ignore"],
    },
  );
  const ready = Promise.withResolvers<void>();
  const done = Promise.withResolvers<"empty" | "unknown">();
  let transcript = "";
  native.stdout.setEncoding("utf8").on("data", (chunk: string) => {
    transcript += chunk;
    if (transcript.length > 32) native.stdin.end();
    if (transcript.replaceAll("\r", "").startsWith("ready\n")) ready.resolve();
  });
  native.stdin.on("error", () => {
    native.stdin.destroy();
  });
  native.on("error", () => {
    ready.reject(new Error("PROCESS_HOST_UNAVAILABLE"));
    done.resolve("unknown");
  });
  native.on("close", (code) => {
    if (code === 0 && transcript.replaceAll("\r", "") === "ready\nempty\n")
      done.resolve("empty");
    else {
      ready.reject(new Error("PROCESS_START_UNCONFIRMED"));
      done.resolve("unknown");
    }
  });
  try {
    await abortable(ready.promise, AbortSignal.timeout(10_000));
  } catch (error) {
    native.stdin.end();
    if ((await abortable(done.promise, AbortSignal.timeout(5_000))) !== "empty")
      throw new Error("PROCESS_CLEANUP_UNCONFIRMED");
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
