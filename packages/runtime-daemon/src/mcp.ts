import { randomBytes } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import {
  actions,
  checkRequest,
  responseChannel,
} from "@silvermoon-ai/runtime-protocol";
import type { Method, Request } from "@silvermoon-ai/runtime-protocol";
import { canonical, Gateway, uuidV7 } from "./gateway.js";
import type { FileSource, Grant } from "./gateway.js";
import { BusinessError, record, withinLimits } from "./rpc.js";
import { stagingTool } from "./worker-staging.js";

const version = "2025-11-25";
const methods = Object.keys(actions) as Method[];
const token = () => randomBytes(24).toString("base64url");
type Session = {
  grant: Grant;
  ready: boolean;
  timer: NodeJS.Timeout;
  cleanup: () => void;
};

export function json(res: ServerResponse, status: number, body: unknown) {
  res.writeHead(status, {
    "content-type": "application/json",
    "cache-control": "no-store",
  });
  res.end(JSON.stringify(body));
}

export function header(req: IncomingMessage, name: string) {
  const values = req.headersDistinct[name];
  return values?.length === 1 ? values[0] : undefined;
}

export type WorkerTools = {
  discovered(grant: Grant, tools: readonly string[]): void;
  staging(grant: Grant): boolean;
  stage(grant: Grant, signal: AbortSignal, args: unknown): Promise<unknown>;
};

export class Mcp {
  readonly #sessions = new Map<string, Session>();
  readonly #closing = new Set<Promise<void>>();
  readonly #locators = new Map<
    string,
    {
      grant: Grant;
      request: string;
      source: FileSource;
      expire: () => void;
      take: () => void;
    }
  >();

  constructor(
    readonly gateway: Gateway,
    readonly worker?: WorkerTools,
  ) {}

  preflight(
    req: IncomingMessage,
    res: ServerResponse,
    grant: Grant,
    port: number,
  ): boolean {
    if (
      req.url !== grant.actor.toLowerCase().replace(/^/, "/mcp/") ||
      grant.actor === "Observer"
    ) {
      res.writeHead(403).end();
    } else if (
      req.socket.remoteAddress !== "127.0.0.1" ||
      header(req, "host") !== `127.0.0.1:${port}` ||
      (req.headersDistinct["origin"]
        ? header(req, "origin") !== `http://127.0.0.1:${port}`
        : Object.keys(req.headers).some((name) =>
            name.startsWith("sec-fetch-"),
          ))
    ) {
      res.writeHead(403).end();
    } else if (req.method === "DELETE") {
      const session = this.#lookup(req, res, grant);
      if (session) {
        session.value.cleanup();
        res.writeHead(204).end();
      }
    } else if (req.method !== "POST") {
      res.writeHead(405, { allow: "POST, DELETE" }).end();
    } else {
      const accept = header(req, "accept");
      if (
        !accept ||
        !media(accept, "application/json") ||
        !media(accept, "text/event-stream")
      )
        res.writeHead(406).end();
      else return true;
    }
    return false;
  }

  #lookup(req: IncomingMessage, res: ServerResponse, grant: Grant) {
    const id = header(req, "mcp-session-id");
    if (!id || header(req, "mcp-protocol-version") !== version) {
      res.writeHead(400).end();
      return;
    }
    const value = this.#sessions.get(id);
    if (value?.grant !== grant || !this.gateway.options.grants.valid(grant)) {
      res.writeHead(404).end();
      return;
    }
    value.timer.refresh();
    return { id, value };
  }

  #remove(id: string, session: Session) {
    this.#sessions.delete(id);
    clearTimeout(session.timer);
  }

  async post(
    req: IncomingMessage,
    res: ServerResponse,
    body: unknown,
    grant: Grant,
    signal: AbortSignal,
  ) {
    const id =
      record(body) &&
      (typeof body["id"] === "string" ||
        (typeof body["id"] === "number" && Number.isSafeInteger(body["id"])))
        ? body["id"]
        : undefined;
    const error = (code: number, message: string, status = 200) =>
      json(res, status, {
        jsonrpc: "2.0",
        id: id ?? null,
        error: { code, message },
      });
    const result = (value: unknown) =>
      json(res, 200, { jsonrpc: "2.0", id, result: value });
    if (
      !record(body) ||
      body["jsonrpc"] !== "2.0" ||
      typeof body["method"] !== "string" ||
      (Object.hasOwn(body, "id") && id === undefined)
    )
      return error(-32600, "Invalid Request", 400);
    const params = body["params"];
    if (body["method"] === "initialize") {
      if (
        id === undefined ||
        !record(params) ||
        !record(params["capabilities"]) ||
        !record(params["clientInfo"]) ||
        typeof params["clientInfo"]["name"] !== "string" ||
        typeof params["clientInfo"]["version"] !== "string" ||
        typeof params["protocolVersion"] !== "string" ||
        req.headersDistinct["mcp-session-id"]
      )
        return error(-32602, "Invalid initialize", 400);
      if (this.#sessions.size >= 256)
        return error(-32603, "Session capacity exceeded", 429);
      const sessionId = token();
      const cleanup = () => {
        grant.signal.removeEventListener("abort", cleanup);
        this.#remove(sessionId, session);
      };
      const session = {
        grant,
        ready: false,
        timer: setTimeout(cleanup, 900_000).unref(),
        cleanup,
      };
      this.#sessions.set(sessionId, session);
      grant.signal.addEventListener("abort", cleanup, { once: true });
      res.setHeader("mcp-session-id", sessionId);
      return result({
        protocolVersion: version,
        capabilities: { tools: {} },
        serverInfo: { name: "silvermoon-runtime", version: "0.0.0" },
      });
    }
    const session = this.#lookup(req, res, grant)?.value;
    if (!session) return;
    if (id === undefined) {
      if (body["method"] === "notifications/initialized") session.ready = true;
      return void res.writeHead(202).end();
    }
    if (!session.ready) return error(-32600, "Session not initialized", 400);
    if (body["method"] === "ping") return result({});
    if (body["method"] === "tools/list") {
      if (
        params !== undefined &&
        (!record(params) || Object.hasOwn(params, "cursor"))
      )
        return error(-32602, "Invalid tool cursor");
      const tools: { name: string; inputSchema: unknown }[] = methods
        .filter(
          (method) =>
            actions[method].channel !== "sse" &&
            this.gateway.discover(grant, method),
        )
        .map((name) => ({
          name,
          inputSchema: actions[name].params.toJSONSchema(),
        }));
      if (this.worker?.staging(grant)) tools.push(stagingTool);
      this.worker?.discovered(
        grant,
        tools.map(({ name }) => name),
      );
      return result({ tools });
    }
    if (body["method"] !== "tools/call")
      return error(-32601, "Method not found");
    if (!record(params) || typeof params["name"] !== "string")
      return error(-32602, "Invalid tool");
    if (params["name"] === stagingTool.name && this.worker?.staging(grant)) {
      try {
        const source = await this.worker.stage(
          grant,
          signal,
          params["arguments"],
        );
        return result({
          structuredContent: source,
          content: [{ type: "text", text: JSON.stringify(source) }],
        });
      } catch (reason) {
        if (
          !(reason instanceof BusinessError) &&
          !signal.aborted &&
          !grant.signal.aborted
        )
          this.gateway.options.report?.("DEPENDENCY_FAILURE");
        return result({
          isError: true,
          content: [{ type: "text", text: "IPAB staging write failed" }],
        });
      }
    }
    const checked = checkRequest({
      jsonrpc: "2.0",
      id: uuidV7(),
      method: params["name"],
      params: params["arguments"] ?? {},
    });
    if (
      !checked.ok ||
      !withinLimits(checked.value) ||
      !this.gateway.discover(grant, checked.value.method)
    )
      return error(-32602, "Invalid or unavailable tool");
    const runtime = checked.value;
    const channel = responseChannel(runtime);
    if (channel === "sse") return error(-32602, "Invalid or unavailable tool");
    if (channel === "file") {
      try {
        if (this.#locators.size >= 256)
          return error(-32603, "File capacity exceeded", 429);
        const source = await this.gateway.file(runtime, grant, signal);
        if (!this.gateway.options.grants.valid(grant) || signal.aborted) {
          await source.close();
          return error(-32602, "Invalid or unavailable tool");
        }
        const locator = this.#locate(runtime, grant, source);
        return result({
          content: [
            {
              type: "resource_link",
              uri: `silvermoon-file:${locator}`,
              name: "file",
            },
          ],
        });
      } catch (reason) {
        const checked = this.gateway.failure(runtime, reason);
        return result({
          isError: true,
          content: [{ type: "text", text: checked.error.message }],
        });
      }
    }
    const response = await this.gateway.call(runtime, grant, signal, true);
    if ("error" in response)
      return result({
        isError: true,
        content: [{ type: "text", text: response.error.message }],
      });
    return result({
      structuredContent: response.result,
      content: [{ type: "text", text: JSON.stringify(response.result) }],
    });
  }

  #fileKey(request: Request) {
    return canonical([request.method, request.params]);
  }

  #locate(request: Request, grant: Grant, source: FileSource) {
    const id = token();
    const take = () => {
      this.#locators.delete(id);
      grant.signal.removeEventListener("abort", expire);
      clearTimeout(timer);
    };
    const expire = () => {
      take();
      const closing = Promise.resolve()
        .then(() => source.close())
        .catch(() => this.gateway.options.report?.("DEPENDENCY_FAILURE"));
      this.#closing.add(closing);
      void closing.then(() => this.#closing.delete(closing));
    };
    const timer = setTimeout(expire, 60_000).unref();
    grant.signal.addEventListener("abort", expire, { once: true });
    this.#locators.set(id, {
      grant,
      request: this.#fileKey(request),
      source,
      expire,
      take,
    });
    return id;
  }

  file(id: string, request: Request, grant: Grant, signal: AbortSignal) {
    this.gateway.authorize(request, grant, signal);
    const item = this.#locators.get(id);
    if (
      !item ||
      item.grant !== grant ||
      item.request !== this.#fileKey(request)
    )
      return;
    item.take();
    return item.source;
  }

  async close() {
    for (const locator of this.#locators.values()) locator.expire();
    for (const session of this.#sessions.values()) session.cleanup();
    await Promise.all(this.#closing);
  }
}

export const media = (value: string, name: string) =>
  value.split(",").some((part) => {
    const [type, ...parameters] = part.trim().toLowerCase().split(";");
    return (
      type?.trim() === name &&
      !parameters.some((param) => /^q\s*=\s*0(?:\.0*)?$/.test(param.trim()))
    );
  });
