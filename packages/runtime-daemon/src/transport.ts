import { createServer } from "node:http";
import type { IncomingMessage, Server, ServerResponse } from "node:http";
import type { Socket } from "node:net";
import { once } from "node:events";
import { header, json, Mcp, media } from "./mcp.js";
import { InputLimit, parseJson, readBody } from "./input.js";
import { BusinessError, handleRpc, protocolError, record } from "./rpc.js";
import { sendEvents, sendFile } from "./streams.js";
import { abortable } from "./supervisor.js";
import type { Gateway } from "./gateway.js";

type Options = {
  gateway: Gateway;
  ipc: string;
  bindIpc?: (server: Server, endpoint: string) => Promise<() => Promise<void>>;
};

const routes = {
  "/rpc": ["json", "application/json"],
  "/file": ["file", "application/octet-stream"],
  "/events": ["sse", "text/event-stream"],
} as const;

const serverOptions = {
  maxHeaderSize: 16_384,
  headersTimeout: 5_000,
  requestTimeout: 15_000,
  connectionsCheckingInterval: 1000,
  keepAliveTimeout: 5000,
};

export async function startTransport(options: Options) {
  const { gateway } = options;
  const mcp = new Mcp(gateway);
  const sockets = new Set<Socket>();
  const active = new Set<Promise<void>>();
  const bindings = new WeakMap<Socket, string>();
  const exclusive = new WeakSet<Socket>();
  const usage = new Map<
    string,
    { sockets: number; streams: number; tokens: number; time: number }
  >();
  let stopping = false;
  const state = (principal: string) => {
    let quota = usage.get(principal);
    if (!quota) {
      quota = { sockets: 0, streams: 0, tokens: 120, time: performance.now() };
      usage.set(principal, quota);
    }
    return quota;
  };
  function collect() {
    const now = performance.now();
    for (const [principal, quota] of usage)
      if (!quota.sockets && !quota.streams && now - quota.time > 2_000)
        usage.delete(principal);
  }
  const sweeper = setInterval(collect, 5_000).unref();
  const ipc = createServer(serverOptions, (req, res) => serve(req, res, false));
  const http = createServer(serverOptions, (req, res) => serve(req, res, true));

  function serve(req: IncomingMessage, res: ServerResponse, isMcp: boolean) {
    const abort = new AbortController();
    const onClose = () => abort.abort();
    res.once("close", onClose);
    const handled = handle(req, res, isMcp, abort.signal)
      .catch(() => {
        if (abort.signal.aborted) return;
        gateway.options.report?.("DEPENDENCY_FAILURE");
        if (res.headersSent) res.destroy();
        else res.writeHead(500).end();
      })
      .finally(() => {
        res.off("close", onClose);
        active.delete(handled);
      });
    active.add(handled);
  }

  async function handle(
    req: IncomingMessage,
    res: ServerResponse,
    isMcp: boolean,
    signal: AbortSignal,
  ) {
    if (!isMcp && exclusive.has(req.socket)) {
      req.socket.destroy();
      return;
    }
    if (stopping) return void res.writeHead(503, { connection: "close" }).end();
    if (isMcp && req.url !== "/mcp/assistant" && req.url !== "/mcp/worker")
      return void res.writeHead(404).end();
    const grant = gateway.options.grants.resolve(header(req, "authorization"));
    if (!grant)
      return void res
        .writeHead(401, { "www-authenticate": "Bearer", connection: "close" })
        .end();
    const bound = bindings.get(req.socket);
    const quota = state(grant.principalId);
    if (!isMcp) {
      if (bound && bound !== grant.id)
        return void res.writeHead(403, { connection: "close" }).end();
      if (!bound) {
        if (quota.sockets >= 32)
          return void res.writeHead(429, { connection: "close" }).end();
        quota.sockets += 1;
        bindings.set(req.socket, grant.id);
        req.socket.once("close", () => {
          quota.sockets -= 1;
        });
      }
    }
    const route = Object.entries(routes).find(
      ([name]) => name === req.url,
    )?.[1];
    if (isMcp) {
      const address = http.address();
      if (
        !address ||
        typeof address === "string" ||
        !mcp.preflight(req, res, grant, address.port)
      )
        return;
    } else {
      if (!route) return void res.writeHead(404).end();
      if (req.method !== "POST")
        return void res.writeHead(405, { allow: "POST" }).end();
      const accept = header(req, "accept");
      if (!accept || !media(accept, route[1]))
        return void res.writeHead(406).end();
      if (route[0] !== "json") {
        if (bound)
          return void res.writeHead(409, { connection: "close" }).end();
        exclusive.add(req.socket);
        res.setHeader("connection", "close");
      }
    }
    if (
      header(req, "content-type")?.toLowerCase().split(";")[0]?.trim() !==
      "application/json"
    )
      return void res.writeHead(415, { connection: "close" }).end();
    let incoming: unknown;
    const timer = setTimeout(() => req.destroy(), 15_000).unref();
    try {
      incoming = parseJson(await readBody(req));
    } catch (error) {
      if (signal.aborted) return;
      if (error instanceof InputLimit) {
        res.writeHead(413, { connection: "close" }).end();
      } else if (error instanceof SyntaxError || error instanceof TypeError) {
        if (isMcp)
          json(res, 400, {
            jsonrpc: "2.0",
            id: null,
            error: { code: -32700, message: "Parse error" },
          });
        else json(res, 200, protocolError(-32700, null));
      } else throw error;
      return;
    } finally {
      clearTimeout(timer);
    }
    if (!gateway.options.grants.valid(grant))
      return void res.writeHead(401, { connection: "close" }).end();
    const now = performance.now();
    const size = Math.max(1, Array.isArray(incoming) ? incoming.length : 1);
    const operations = (value: unknown) =>
      record(value) &&
      value["method"] === "batch" &&
      record(value["params"]) &&
      Array.isArray(value["params"]["operations"])
        ? value["params"]["operations"].length
        : 0;
    const cost =
      size +
      (Array.isArray(incoming)
        ? incoming.reduce<number>(
            (sum, value: unknown) => sum + operations(value),
            0,
          )
        : operations(incoming));
    quota.tokens = Math.min(
      120,
      quota.tokens + ((now - quota.time) * 60) / 1000,
    );
    quota.time = now;
    if (cost > quota.tokens) return void res.writeHead(429).end();
    quota.tokens -= cost;
    if (isMcp) return await mcp.post(req, res, incoming, grant, signal);
    if (!route) return;
    const [channel] = route;
    const output = await handleRpc(incoming, channel, async (request) => {
      if (channel === "json") return await gateway.call(request, grant, signal);
      if (quota.streams >= 8)
        return gateway.failure(request, new BusinessError("UNAVAILABLE"));
      quota.streams += 1;
      const active = AbortSignal.any([signal, grant.signal]);
      try {
        if (channel === "sse") {
          const watch = await gateway.watch(request, grant, active);
          await sendEvents(res, request, watch, active);
        } else {
          const locator = header(req, "x-runtime-file-locator");
          const file = locator
            ? mcp.file(locator, request, grant, active)
            : await gateway.file(request, grant, active);
          if (!file) throw new BusinessError("FORBIDDEN");
          await sendFile(res, request, file, active);
        }
      } catch (error) {
        if (res.headersSent || active.aborted) {
          if (!active.aborted) gateway.options.report?.("DEPENDENCY_FAILURE");
          res.destroy();
        } else return gateway.failure(request, error);
      } finally {
        quota.streams -= 1;
      }
    });
    if (!res.headersSent && !res.destroyed) {
      if (output === undefined) res.writeHead(204).end();
      else json(res, 200, output);
    }
  }

  for (const server of [ipc, http]) {
    server.on("connection", (socket: Socket) => {
      if (stopping || sockets.size >= 256) return void socket.destroy();
      sockets.add(socket);
      socket.once("close", () => {
        sockets.delete(socket);
      });
    });
    server.on("error", () => gateway.options.report?.("DEPENDENCY_FAILURE"));
  }

  let closeIpc: (() => Promise<void>) | undefined;
  let shutdown: Promise<void> | undefined;
  const stop = () =>
    (shutdown ??= (async () => {
      stopping = true;
      clearInterval(sweeper);
      gateway.options.grants.close();
      for (const socket of sockets) socket.destroy();
      await Promise.all([close(http), closeIpc?.()]);
      await abortable(
        Promise.all([mcp.close(), ...active]),
        AbortSignal.timeout(8000),
      );
    })());
  try {
    if (options.bindIpc) closeIpc = await options.bindIpc(ipc, options.ipc);
    else {
      await listen(ipc, options.ipc);
      closeIpc = () => close(ipc);
    }
    await listen(http, 0, "127.0.0.1");
    const address = http.address();
    if (!address || typeof address === "string")
      throw new Error("INVALID_MCP_ADDRESS");
    return { port: address.port, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

async function listen(server: Server, address: number | string, host?: string) {
  const ready = once(server, "listening");
  if (typeof address === "string") server.listen(address);
  else server.listen(address, host);
  await ready;
}

function close(server: Server): Promise<void> {
  if (!server.listening) return Promise.resolve();
  return new Promise((resolve, reject) =>
    server.close((error) => (error ? reject(error) : resolve())),
  );
}
