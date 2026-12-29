#!/usr/bin/env node
import type { Writable } from "node:stream";
import { run } from "./run.js";

const controller = new AbortController();
const interrupt = () => controller.abort("SIGINT");
const terminate = () => controller.abort("SIGTERM");
process.once("SIGINT", interrupt);
process.once("SIGTERM", terminate);
const write = (stream: Writable) => (text: string) =>
  new Promise<void>((resolve, reject) => {
    stream.write(text, "utf8", (error) => {
      if (error) reject(error);
      else resolve();
    });
  });
try {
  process.exitCode = await run(
    process.argv.slice(2),
    process.env,
    {
      stdin: process.stdin,
      stdout: write(process.stdout),
      stderr: write(process.stderr),
    },
    controller.signal,
  );
} catch {
  process.exitCode = 1;
  await write(process.stderr)(
    "终端输出失败；如已发送写操作，请先核对状态，不要直接重放。\n",
  );
} finally {
  process.removeListener("SIGINT", interrupt);
  process.removeListener("SIGTERM", terminate);
}
