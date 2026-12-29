import {
  businessCodes,
  checkProtocolError,
  checkTransport,
  responseChannel,
  uuidTime,
} from "@silvermoon-ai/runtime-protocol";
import type {
  ErrorCode,
  ProtocolError,
  Request,
} from "@silvermoon-ai/runtime-protocol";

const messages = {
  [-32700]: "JSON 解析失败",
  [-32600]: "无效请求",
  [-32601]: "未知动作",
  [-32602]: "无效参数或通道",
  [-32603]: "内部协议错误",
};

export function protocolError(
  code: ProtocolError["error"]["code"],
  id: string | null,
): ProtocolError {
  const error = {
    jsonrpc: "2.0",
    id,
    error: { code, message: messages[code] },
  };
  const checked = checkProtocolError(error);
  if (!checked.ok) throw new Error("INVALID_PROTOCOL_ERROR");
  return checked.value;
}

export type StaleDetails =
  | { reason: string; generation: string; rev: number }
  | { reason: string; generation: string; bundleCid: string }
  | { reason: string; version: number };

export class BusinessError extends Error {
  constructor(
    readonly code: ErrorCode,
    readonly index?: number,
    readonly stale?: StaleDetails,
  ) {
    super(code);
  }
}

export class NotDelivered extends Error {}

export function withinLimits(request: Request) {
  const bigPage = (params: Record<string, unknown>) => {
    const page = params["page"];
    return (
      record(page) && typeof page["limit"] === "number" && page["limit"] > 200
    );
  };
  return (
    !bigPage(request.params) &&
    (request.method !== "batch" ||
      (request.params.operations.length <= 64 &&
        request.params.operations.every(({ params }) => !bigPage(params))))
  );
}

export function businessError(request: Request, error: BusinessError) {
  const { code, index, stale } = error;
  return {
    jsonrpc: "2.0",
    id: request.id,
    error: {
      code: businessCodes[code],
      message: code,
      data: {
        code,
        message: code,
        details: index === undefined ? (stale ?? {}) : { index, code },
      },
    },
  };
}

export function record(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

function notification(value: unknown) {
  return (
    record(value) &&
    !Object.hasOwn(value, "id") &&
    value["jsonrpc"] === "2.0" &&
    typeof value["method"] === "string" &&
    value["method"].length > 0 &&
    (value["params"] === undefined ||
      record(value["params"]) ||
      Array.isArray(value["params"])) &&
    Object.keys(value).every((key) =>
      ["jsonrpc", "method", "params"].includes(key),
    )
  );
}

export async function handleRpc<T>(
  input: unknown,
  channel: "json" | "file" | "sse",
  call: (request: Request) => T | Promise<T>,
): Promise<T | ProtocolError | (T | ProtocolError)[] | undefined> {
  if (Array.isArray(input) && (channel !== "json" || input.length > 64))
    return protocolError(-32600, null);
  const transport = checkTransport(input);
  if (!transport.ok) return protocolError(-32600, null);
  const entries = Array.isArray(input) ? input : [input];
  const responses = await Promise.all(
    transport.value.map(async (item, index) => {
      const raw: unknown = entries[index];
      if (notification(raw)) return undefined;
      if (!item.ok) {
        const id =
          record(raw) &&
          typeof raw["id"] === "string" &&
          uuidTime(raw["id"]) !== null
            ? raw["id"]
            : null;
        if (
          !id ||
          !record(raw) ||
          raw["jsonrpc"] !== "2.0" ||
          typeof raw["method"] !== "string" ||
          !raw["method"] ||
          !Object.hasOwn(raw, "params") ||
          Object.keys(raw).some(
            (key) => !["jsonrpc", "id", "method", "params"].includes(key),
          )
        )
          return protocolError(-32600, id);
        return protocolError(
          item.issue.rule === "rpc.method" ? -32601 : -32602,
          id,
        );
      }
      const request = item.value;
      if (responseChannel(request) !== channel || !withinLimits(request))
        return protocolError(-32602, request.id);
      return await call(request);
    }),
  );
  const present = responses.filter((value) => value !== undefined);
  return present.length
    ? Array.isArray(input)
      ? present
      : present[0]
    : undefined;
}
