import { once } from "node:events";
import type { ServerResponse } from "node:http";
import { checkEvent, checkFile } from "@silvermoon-ai/runtime-protocol";
import type { Request } from "@silvermoon-ai/runtime-protocol";
import { BusinessError } from "./rpc.js";
import type { FileSource, VersionSource } from "./gateway.js";
import { abortable } from "./supervisor.js";

async function write(
  res: ServerResponse,
  chunk: string | Buffer,
  signal: AbortSignal,
) {
  signal.throwIfAborted();
  if (!res.write(chunk))
    await once(res, "drain", {
      signal: AbortSignal.any([signal, AbortSignal.timeout(30_000)]),
    });
}

export async function sendFile(
  res: ServerResponse,
  request: Request,
  source: FileSource,
  signal: AbortSignal,
) {
  let closing: Promise<void> | undefined;
  function close() {
    return (closing ??= Promise.resolve().then(() => source.close()));
  }
  function abort() {
    void close().catch(() => res.destroy());
  }
  signal.addEventListener("abort", abort, { once: true });
  try {
    const meta = checkFile(request, source.metadata);
    if (!meta.ok) throw new BusinessError("INVALID_ARGUMENT");
    const metadata = Buffer.from(JSON.stringify(meta.value));
    if (metadata.length > 65_536 || meta.value.length > 64 * 1024 * 1024)
      throw new BusinessError("INVALID_ARGUMENT");
    signal.throwIfAborted();
    const iterator = source.chunks[Symbol.asyncIterator]();
    const next = () => abortable(Promise.resolve(iterator.next()), signal);
    let remaining = meta.value.length;
    if (!remaining) {
      const empty = await next();
      if (!empty.done) throw new Error("INVALID_FILE_CHUNK");
    }
    const prefix = Buffer.alloc(4);
    prefix.writeUInt32BE(metadata.length);
    res.writeHead(200, {
      "content-type": "application/octet-stream",
      "content-length": 4 + metadata.length + meta.value.length,
      "x-runtime-request-id": request.id,
      "cache-control": "no-store",
      connection: "close",
    });
    await write(res, Buffer.concat([prefix, metadata]), signal);
    let tail: Buffer | undefined;
    while (remaining > 0) {
      const entry = await next();
      if (entry.done) throw new Error("TRUNCATED_FILE");
      const chunk = entry.value;
      if (chunk.byteLength > remaining || chunk.byteLength > 65_536)
        throw new Error("INVALID_FILE_CHUNK");
      if (!chunk.byteLength) throw new Error("INVALID_FILE_CHUNK");
      remaining -= chunk.byteLength;
      if (remaining === 0) {
        tail = Buffer.from(chunk);
        if (!(await next()).done) throw new Error("INVALID_FILE_CHUNK");
      } else {
        await write(res, Buffer.from(chunk), signal);
      }
    }
    await close();
    if (tail) await write(res, tail, signal);
    res.end();
  } finally {
    signal.removeEventListener("abort", abort);
    await close();
  }
}

type Version = Extract<ReturnType<typeof checkEvent>, { ok: true }>["value"];
const domains = ["bundle", "runtime"] as const;
const frame = ({ event, data }: Version) =>
  `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

export async function sendEvents(
  res: ServerResponse,
  request: Request,
  source: VersionSource,
  signal: AbortSignal,
) {
  const pending = new Map<Version["event"], Version>();
  const previous = new Map<Version["event"], Version>();
  const failure = new AbortController();
  const active = AbortSignal.any([signal, failure.signal]);
  function offer(raw: unknown, initial = false) {
    const checked = checkEvent(raw);
    if (!checked.ok) {
      failure.abort(new Error("INVALID_VERSION_EVENT"));
      return;
    }
    const version = checked.value;
    if (!initial || !pending.has(version.event)) {
      pending.set(version.event, version);
      wake.resolve();
    }
  }
  let wake = Promise.withResolvers<void>();
  active.throwIfAborted();
  const off = source.listen(offer);
  let heartbeat: NodeJS.Timeout | undefined;
  try {
    for (const raw of await abortable(
      Promise.resolve(source.current()),
      active,
    ))
      offer(raw, true);
    active.throwIfAborted();
    if (domains.some((domain) => !pending.has(domain)))
      throw new Error("MISSING_VERSION_EVENT");
    const first = [...pending.values()];
    first.sort((a, b) => domains.indexOf(a.event) - domains.indexOf(b.event));
    pending.clear();
    res.writeHead(200, {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-store",
      "x-runtime-request-id": request.id,
      connection: "close",
      "x-accel-buffering": "no",
    });
    res.flushHeaders();
    res.socket?.setKeepAlive(true, 15_000);
    const abort = () => wake.resolve();
    active.addEventListener("abort", abort, { once: true });
    try {
      for (const event of first) {
        await write(res, frame(event), active);
        previous.set(event.event, event);
      }
      while (!active.aborted) {
        if (!pending.size) {
          wake = Promise.withResolvers<void>();
          let keepalive = false;
          heartbeat = setTimeout(() => {
            keepalive = true;
            wake.resolve();
          }, 15_000).unref();
          await wake.promise;
          clearTimeout(heartbeat);
          if (keepalive && !pending.size)
            await write(res, ": keepalive\n\n", active);
        }
        for (const domain of domains) {
          const next = pending.get(domain);
          if (!next) continue;
          pending.delete(domain);
          const last = previous.get(domain);
          const duplicate =
            next.event === "bundle" && last?.event === "bundle"
              ? next.data.cid === last.data.cid
              : next.event === "runtime" &&
                last?.event === "runtime" &&
                next.data.runtimeId === last.data.runtimeId &&
                next.data.rev <= last.data.rev;
          if (!duplicate) {
            await write(res, frame(next), active);
            previous.set(domain, next);
          }
        }
      }
      active.throwIfAborted();
    } finally {
      active.removeEventListener("abort", abort);
    }
  } finally {
    if (heartbeat) clearTimeout(heartbeat);
    off();
  }
}
