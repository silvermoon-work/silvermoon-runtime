import { spawnSync } from "node:child_process";
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const daemon = fileURLToPath(
  new URL("../packages/runtime-daemon/", import.meta.url),
);
const out = join(daemon, "dist");
mkdirSync(out, { recursive: true });

if (process.platform === "win32") {
  const csc = join(
    process.env.SystemRoot,
    "Microsoft.NET",
    "Framework64",
    "v4.0.30319",
    "csc.exe",
  );
  const result = spawnSync(
    csc,
    [
      "/nologo",
      "/optimize+",
      `/out:${join(out, "windows.exe")}`,
      join(daemon, "native", "windows.cs"),
    ],
    { stdio: "inherit", windowsHide: true },
  );
  if (result.error) throw result.error;
  if (result.status !== 0) process.exitCode = 1;
} else if (process.platform === "linux") {
  for (const [source, executable] of [
    ["linux.c", "linux-monitor"],
    ["publication-kernel.c", "linux-publication-kernel"],
  ]) {
    const result = spawnSync(
      "cc",
      [
        "-std=c11",
        "-Wall",
        "-Wextra",
        "-Werror",
        "-O2",
        join(daemon, "native", source),
        "-o",
        join(out, executable),
      ],
      { stdio: "inherit" },
    );
    if (result.error) throw result.error;
    if (result.status !== 0) {
      process.exitCode = 1;
      break;
    }
  }
} else {
  throw new Error("UNSUPPORTED_DAEMON_PLATFORM");
}
