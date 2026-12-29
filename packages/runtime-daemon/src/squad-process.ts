import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { isAbsolute } from "node:path";
import { fileURLToPath } from "node:url";
import { abortable, SquadCleanupUnconfirmed } from "./supervisor.js";
import { BusinessError, record } from "./rpc.js";

const entry = fileURLToPath(new URL("../dist/squad-child.js", import.meta.url));

export async function spawnSquad(
  module: string,
  squadId: string,
  runtimeId: string,
  signal: AbortSignal,
) {
  if (!isAbsolute(module)) throw new Error("INVALID_SQUAD_SERVICE");
  const child = fork(entry, [module, squadId, runtimeId], {
    stdio: ["ignore", "ignore", "ignore", "ipc"],
    execArgv: [],
    env:
      process.platform === "win32"
        ? { SystemRoot: process.env["SystemRoot"] }
        : {},
    windowsHide: true,
  });
  const lifetime = new AbortController();
  const ready = Promise.withResolvers<void>();
  const exited = Promise.withResolvers<void>();
  const calls = new Map<
    string,
    ReturnType<typeof Promise.withResolvers<unknown>>
  >();
  let timestamp = performance.now();
  let stop: Promise<void> | undefined;
  let running = false;
  const heartbeat = setInterval(() => {
    if (!running) return;
    if (performance.now() - timestamp >= 6000) return protocolFailure();
    child.send(
      JSON.stringify({ operation: "heartbeat", runtimeId }),
      (error) => {
        if (error) fail();
      },
    );
  }, 2000).unref();

  function fail() {
    clearInterval(heartbeat);
    ready.reject(new BusinessError("UNAVAILABLE"));
    lifetime.abort(new BusinessError("UNAVAILABLE"));
    for (const call of calls.values())
      call.reject(new BusinessError("UNAVAILABLE"));
    calls.clear();
  }
  const close = () =>
    (stop ??= (async () => {
      fail();
      if (child.connected) child.disconnect();
      try {
        await abortable(exited.promise, AbortSignal.timeout(1000));
      } catch {
        child.kill("SIGKILL");
        await abortable(exited.promise, AbortSignal.timeout(5000));
      }
    })());
  function protocolFailure() {
    fail();
    child.kill("SIGKILL");
  }
  child.on("error", () => {
    if (!child.pid) exited.resolve();
    fail();
  });
  child.on("exit", () => {
    exited.resolve();
    fail();
  });
  child.on("disconnect", fail);
  child.on("message", (message: unknown) => {
    if (typeof message !== "string" || Buffer.byteLength(message) > 1024 * 1024)
      return protocolFailure();
    let response: unknown;
    try {
      response = JSON.parse(message);
    } catch {
      return protocolFailure();
    }
    if (!record(response) || response["runtimeId"] !== runtimeId)
      return protocolFailure();
    switch (response["state"]) {
      case "ready":
        ready.resolve();
        break;
      case "heartbeat":
        timestamp = performance.now();
        break;
      case "success":
      case "failure": {
        const id = response["id"];
        if (typeof id !== "string") return protocolFailure();
        const call = calls.get(id);
        if (response["state"] === "success") call?.resolve(response["value"]);
        else call?.reject(new BusinessError("UNAVAILABLE"));
        break;
      }
      default:
        protocolFailure();
    }
  });
  try {
    await abortable(ready.promise, signal);
  } catch (error) {
    try {
      await close();
    } catch (cleanup) {
      throw new SquadCleanupUnconfirmed(cleanup);
    }
    throw error;
  }
  timestamp = performance.now();
  running = true;

  async function send(
    operation: "read" | "prepare",
    content: unknown,
    signal: AbortSignal,
  ) {
    if (lifetime.signal.aborted) throw new BusinessError("UNAVAILABLE");
    if (calls.size >= 16) throw new BusinessError("BUSY");
    const active = AbortSignal.any([signal, lifetime.signal]);
    active.throwIfAborted();
    const id = randomUUID();
    const result = Promise.withResolvers<unknown>();
    const message = JSON.stringify({ runtimeId, id, operation, content });
    if (Buffer.byteLength(message) > 1024 * 1024)
      throw new BusinessError("INVALID_ARGUMENT");
    calls.set(id, result);
    child.send(message, (error) => {
      if (error) result.reject(new BusinessError("UNAVAILABLE"));
    });
    try {
      return await abortable(result.promise, active);
    } finally {
      calls.delete(id);
    }
  }

  return {
    runtimeId,
    lifetime: lifetime.signal,
    read: (...args: unknown[]) => send("read", args, lifetime.signal),
    send,
    close,
  };
}
