import { createHash } from "node:crypto";
import { lstat, realpath } from "node:fs/promises";
import { request } from "node:http";
import type { IncomingMessage } from "node:http";
import { isAbsolute, join } from "node:path";
import { NotSentError } from "@silvermoon-ai/runtime-client";
import type { Transport } from "@silvermoon-ai/runtime-client";
import type { Request } from "@silvermoon-ai/runtime-protocol";
import {
  fileBytes,
  HostError,
  object,
  readInput,
  requestBytes,
  responseBytes,
  strictJson,
  utf8,
} from "./inputs.js";

const windows = process.platform === "win32";
const headMs = 10_000;
const writeBatchHeadMs = 30_000;
const idleMs = 30_000;
const maxFrame = 65_536;

async function privatePath(
  path: string,
  type: "directory" | "file" | "socket",
) {
  const stat = await lstat(path);
  if (
    stat.isSymbolicLink() ||
    (type === "directory"
      ? !stat.isDirectory()
      : stat.nlink !== 1 ||
        (type === "file" ? !stat.isFile() : !stat.isSocket())) ||
    (!windows &&
      (stat.uid !== process.geteuid?.() || (stat.mode & 0o077) !== 0))
  )
    throw new HostError("ENDPOINT_UNTRUSTED");
}

async function discover(home: string, signal: AbortSignal) {
  const run = join(home, "run");
  await privatePath(home, "directory");
  await privatePath(run, "directory");
  const path = join(run, "endpoint.json");
  await privatePath(path, "file");
  const record = strictJson(utf8(await readInput(path, 4096, signal)));
  if (
    !object(record) ||
    record.version !== 1 ||
    typeof record.bootId !== "string" ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(
      record.bootId,
    )
  )
    throw new HostError("ENDPOINT_UNTRUSTED");
  const key = createHash("sha256")
    .update(home.toLowerCase())
    .digest("hex")
    .slice(0, 24);
  const ipc = windows
    ? `\\\\.\\pipe\\silvermoon-${key}-${record.bootId}`
    : join(run, "daemon.sock");
  if (record.ipc !== ipc) throw new HostError("ENDPOINT_UNTRUSTED");
  if (!windows) await privatePath(ipc, "socket");
  return ipc;
}

async function readJson(message: IncomingMessage) {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of message as AsyncIterable<Buffer>) {
    if ((total += chunk.length) > responseBytes)
      throw new HostError("RESPONSE_LIMIT");
    chunks.push(chunk);
  }
  if (!message.complete) throw new HostError("IPC_TRUNCATED");
  return strictJson(utf8(Buffer.concat(chunks, total)));
}

function header(response: IncomingMessage, key: string) {
  const value = response.headersDistinct[key];
  return value?.length === 1 ? value[0] : undefined;
}

async function fileStream(message: IncomingMessage) {
  const prefix = Buffer.alloc(4);
  const reader = (message as AsyncIterable<Buffer>)[Symbol.asyncIterator]();
  let buffered: Buffer = Buffer.alloc(0);
  async function fill(target: Buffer) {
    let written = 0;
    while (written < target.length) {
      if (!buffered.length) {
        const chunk = await reader.next();
        if (chunk.done) throw new HostError("IPC_TRUNCATED");
        buffered = chunk.value;
      }
      const count = buffered.copy(target, written);
      buffered = buffered.subarray(count);
      written += count;
    }
  }
  await fill(prefix);
  const size = prefix.readUInt32BE();
  if (size === 0 || size > maxFrame) throw new HostError("FILE_FRAME_INVALID");
  const metadata = Buffer.alloc(size);
  await fill(metadata);
  const meta = strictJson(utf8(metadata));
  if (
    !object(meta) ||
    typeof meta.length !== "number" ||
    meta.length > fileBytes ||
    Number(header(message, "content-length")) !== size + 4 + meta.length
  )
    throw new HostError("FILE_FRAME_INVALID");
  async function* bytes() {
    if (buffered.length) yield buffered;
    while (true) {
      const chunk = await reader.next();
      if (chunk.done) break;
      yield chunk.value;
    }
    if (!message.complete) throw new HostError("IPC_TRUNCATED");
  }
  return {
    kind: "file" as const,
    meta,
    bytes: bytes(),
    close: () => {
      message.destroy();
    },
  };
}

async function* events(message: IncomingMessage) {
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let buffer = "";
  let event = "";
  let data: string[] = [];
  let size = 0;
  for await (const chunk of message as AsyncIterable<Buffer>) {
    buffer += decoder.decode(chunk, { stream: true });
    let newline: number;
    while ((newline = buffer.indexOf("\n")) >= 0) {
      const line = buffer.slice(0, newline).replace(/\r$/, "");
      buffer = buffer.slice(newline + 1);
      if ((size += Buffer.byteLength(line) + 1) > maxFrame)
        throw new HostError("SSE_FRAME_INVALID");
      if (!line) {
        if (data.length) yield { event, data: strictJson(data.join("\n")) };
        size = 0;
        event = "";
        data = [];
      } else if (line.startsWith("event:"))
        event = line.slice(6).replace(/^ /, "");
      else if (line.startsWith("data:"))
        data.push(line.slice(5).replace(/^ /, ""));
    }
    if (size + Buffer.byteLength(buffer) > maxFrame)
      throw new HostError("SSE_FRAME_INVALID");
  }
  if (decoder.decode() || buffer || size)
    throw new HostError("SSE_FRAME_INVALID");
}

export async function connect(
  homeArg: string | undefined,
  env: NodeJS.ProcessEnv,
): Promise<Transport> {
  const home = homeArg ?? env.SILVERMOON_HOME;
  const principal = env.SILVERMOON_PRINCIPAL;
  const token = env.SILVERMOON_TOKEN;
  if (
    !principal?.trim() ||
    !token ||
    !/^[\x21-\x7e]+$/.test(token) ||
    /[\r\n\u0000]/.test(principal)
  )
    throw new HostError("CREDENTIALS_REQUIRED", true);
  if (
    (process.platform !== "linux" && !windows) ||
    !home ||
    !isAbsolute(home) ||
    (windows ? !/^[a-z]:[\\/]/i.test(home) : home.startsWith("//"))
  )
    throw new HostError("HOME_REQUIRED");
  let physical: string;
  try {
    await privatePath(home, "directory");
    physical = await realpath(home);
  } catch {
    throw new HostError("HOME_UNAVAILABLE");
  }
  async function post(
    route: "/rpc" | "/file" | "/events",
    accept: string,
    serialized: string,
    signal: AbortSignal,
    responseDeadlineMs = headMs,
  ) {
    let socketPath: string;
    try {
      signal.throwIfAborted();
      socketPath = await discover(physical, signal);
      signal.throwIfAborted();
    } catch (cause) {
      throw new NotSentError("IPC discovery failed", { cause });
    }
    const length = Buffer.byteLength(serialized);
    if (length > requestBytes)
      throw new NotSentError("Request exceeds IPC limit");
    return new Promise<IncomingMessage>((resolve, reject) => {
      const req = request({
        socketPath,
        path: route,
        method: "POST",
        agent: false,
        signal,
        headers: {
          authorization: `Bearer ${token}`,
          accept,
          "content-type": "application/json",
          "content-length": length,
          connection: "close",
        },
      });
      let connected = false;
      req.once("socket", (socket) => {
        connected = !socket.connecting;
        if (!connected)
          socket.once("connect", () => {
            connected = true;
          });
      });
      const timer = setTimeout(
        () => req.destroy(new HostError("IPC_TIMEOUT")),
        responseDeadlineMs,
      );
      req.on("error", (error) => {
        clearTimeout(timer);
        reject(
          connected
            ? error
            : new NotSentError("IPC connection failed", { cause: error }),
        );
      });
      req.once("response", (response) => {
        clearTimeout(timer);
        const status = response.statusCode;
        if (status === 401 || status === 403) {
          response.destroy();
          reject(new HostError("FORBIDDEN", true));
          return;
        }
        if (
          route !== "/events" ||
          !header(response, "content-type")?.startsWith("text/event-stream")
        )
          response.setTimeout(idleMs, () =>
            response.destroy(new HostError("IPC_TIMEOUT")),
          );
        resolve(response);
      });
      req.end(serialized);
    });
  }

  function media(res: IncomingMessage) {
    return header(res, "content-type")?.split(";", 1)[0]?.trim().toLowerCase();
  }
  function streamHeader(res: IncomingMessage, request: Request, type: string) {
    if (
      res.statusCode !== 200 ||
      media(res) !== type ||
      header(res, "x-runtime-request-id") !== request.id
    )
      throw new HostError("STREAM_HEADER_INVALID");
  }
  async function json(res: IncomingMessage) {
    if (
      media(res) !== "application/json" ||
      (res.statusCode !== 200 && res.statusCode !== 400)
    )
      throw new HostError("IPC_RESPONSE_INVALID");
    return readJson(res);
  }
  async function channel<T>(
    req: Request,
    signal: AbortSignal,
    route: "/file" | "/events",
    type: string,
    stream: (response: IncomingMessage) => T | Promise<T>,
  ) {
    const res = await post(route, type, JSON.stringify(req), signal);
    try {
      if (media(res) === "application/json")
        return { kind: "rpc" as const, response: await json(res) };
      streamHeader(res, req, type);
      return await stream(res);
    } catch (error) {
      res.destroy();
      throw error;
    }
  }
  return {
    binding: { home: physical, principal, dispatch: null },
    async rpc(req, signal, serialized) {
      // Write batches validate and publish all child operations before replying.
      const deadline =
        req.method === "batch" && req.params.mode.kind === "write"
          ? writeBatchHeadMs
          : headMs;
      const res = await post(
        "/rpc",
        "application/json",
        serialized,
        signal,
        deadline,
      );
      try {
        return await json(res);
      } finally {
        res.destroy();
      }
    },
    file: (req, signal) =>
      channel(req, signal, "/file", "application/octet-stream", fileStream),
    subscribe: (req, signal) =>
      channel(req, signal, "/events", "text/event-stream", (res) => ({
        kind: "sse" as const,
        events: events(res),
        close: () => {
          res.destroy();
        },
      })),
  };
}
