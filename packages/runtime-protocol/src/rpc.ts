import { z } from "zod";
import { batchErrors, checkBatchResult } from "./batch.js";
import { checkResultIdentity } from "./result-identity.js";
import {
  arrayShape,
  checkData,
  fail,
  itemAt,
  own,
  pass,
  read,
  record,
} from "./check.js";
import type { Check } from "./check.js";
import { actions, isMethod } from "./registry.js";
import type { Request, Result } from "./registry.js";
import { tagListBindings, tagListDefinitions } from "./actions.js";
import { checkBindingValues } from "./tags.js";
import * as p from "./schema.js";

const jsonrpc = z.literal("2.0");
const envelope = p.obj({
  jsonrpc,
  id: p.uuid,
  method: p.nonempty,
  params: z.unknown(),
});
const protocolCode = z.literal([-32700, -32600, -32601, -32602, -32603]);
const protocolError = p.obj({ code: protocolCode, message: p.nonempty });
const protocolEnvelope = p.obj({
  jsonrpc,
  id: p.uuid.nullable(),
  error: protocolError,
});
export type ProtocolError = z.output<typeof protocolEnvelope>;

export const businessCodes = Object.freeze({
  INVALID_ARGUMENT: -32010,
  FORBIDDEN: -32011,
  NOT_FOUND: -32012,
  STALE: -32013,
  BUSY: -32014,
  UNAVAILABLE: -32015,
  COMMIT_UNKNOWN: -32016,
  CURSOR_STALE: -32017,
  REQUEST_EXPIRED: -32018,
} as const);
const businessCode = z.enum(businessCodes);
const codeName = z.enum(
  Object.keys(businessCodes) as [
    keyof typeof businessCodes,
    ...(keyof typeof businessCodes)[],
  ],
);
const emptyDetails = p.obj({});
const batchDetails = p.obj({ index: p.uint, code: codeName });
const staleDetails = z.union([
  p.obj({ ...p.coreVersion, reason: p.nonempty }),
  p.obj({ ...p.extensionVersion, reason: p.nonempty }),
  p.obj({ version: p.uint, reason: p.nonempty }),
]);
const business = p.obj({
  code: businessCode,
  message: p.nonempty,
  data: p.obj({
    code: codeName,
    message: p.nonempty,
    details: z.union([emptyDetails, batchDetails, staleDetails]),
  }),
});
type BusinessError = z.output<typeof business>;
type ErrorResponse<E> = { jsonrpc: "2.0"; id: string; error: E };
export type Response<R extends Request = Request> =
  | { jsonrpc: "2.0"; id: string; result: Result<R["method"]> }
  | ErrorResponse<BusinessError | z.output<typeof protocolError>>;

function requestAt(input: unknown, path = ""): Check<Request> {
  const data = checkData(input, path);
  if (!data.ok) return data;
  const checked = read(envelope, input, path);
  if (!checked.ok) return checked;
  const { method, params } = checked.value;
  if (!isMethod(method))
    return fail("rpc.method", `${path}/method`, "未知 Runtime 动作");
  const result = read(actions[method].params, params, `${path}/params`);
  if (!result.ok) return result;
  // method 与 params 已由同一个注册项选择；索引后的联合无法保留这种相关性。
  return pass({ ...checked.value, method, params: result.value } as Request);
}
export const checkRequest = (input: unknown) => requestAt(input);

export function checkProtocolError(input: unknown): Check<ProtocolError> {
  const data = checkData(input);
  if (!data.ok) return data;
  const checked = read(protocolEnvelope, input);
  if (!checked.ok) return checked;
  const { id, error } = checked.value;
  if (
    error.code === -32700 ? id !== null : id === null && error.code !== -32600
  ) {
    return fail("rpc.id", "/id", "此类协议错误的关联 ID 不符合约束");
  }
  return checked;
}

export function responseChannel(request: Request): "json" | "file" | "sse" {
  switch (request.method) {
    case "role.get":
    case "template.get":
    case "checker.get":
      return request.params.read.kind === "info" ? "json" : "file";
    default: {
      const channel = actions[request.method].channel;
      return channel === "byRead" ? "json" : channel;
    }
  }
}

function checkBusiness(request: Request, input: unknown): Check<BusinessError> {
  if (
    record(input) &&
    record(input["data"]) &&
    typeof input["data"]["code"] === "string" &&
    !own(businessCodes, input["data"]["code"])
  ) {
    return fail(
      "rpc.errorUnsupported",
      "/error/data/code",
      "未登记的业务错误码",
    );
  }
  const checked = read(business, input, "/error");
  if (!checked.ok) return checked;
  const { code, data } = checked.value;
  const errors =
    request.method === "batch"
      ? batchErrors(request.params)
      : new Set(actions[request.method].errors);
  if (code !== businessCodes[data.code] || !errors.has(data.code)) {
    return fail(
      "rpc.errorCode",
      "/error/data/code",
      "错误码与整数、动作或模式不匹配",
    );
  }
  if ("index" in data.details) {
    const op =
      request.method === "batch"
        ? request.params.operations[data.details.index]
        : undefined;
    if (!op)
      return fail(
        "batch.index",
        "/error/data/details/index",
        "错误位置不在批次内",
      );
    if (
      data.code !== data.details.code ||
      !actions[op.method].errors.includes(data.details.code)
    ) {
      return fail(
        "batch.errorCode",
        "/error/data/details/code",
        "原错误码与操作或外层错误不匹配",
      );
    }
  } else if ("reason" in data.details && data.code !== "STALE") {
    return fail(
      "rpc.errorDetails",
      "/error/data/details",
      "仅 STALE 可携带当前版本",
    );
  }
  return checked;
}

const responseEnvelope = z.union([
  p.obj({ jsonrpc, id: p.uuid, result: z.json() }),
  p.obj({ jsonrpc, id: p.uuid, error: z.json() }),
]);

export function checkResponse<R extends Request>(
  request: R,
  input: unknown,
): Check<Response<R>> {
  const data = checkData(input);
  if (!data.ok) return data;
  const parsed = read(responseEnvelope, input);
  if (!parsed.ok) return parsed;
  const { id } = parsed.value;
  if (id !== request.id) return fail("rpc.id", "/id", "响应未原样回显请求 ID");
  if ("error" in parsed.value) {
    const error = parsed.value.error;
    const checked =
      record(error) && own(error, "data")
        ? checkBusiness(request, error)
        : read(protocolError, error, "/error");
    if (!checked.ok) return checked;
    if (checked.value.code === -32700)
      return fail("rpc.id", "/id", "解析错误不能关联请求 ID");
    return pass({ jsonrpc: "2.0", id, error: checked.value });
  }
  if (responseChannel(request) !== "json") {
    return fail("channel.independent", "/result", "此动作在独立通道返回成功");
  }
  const inputValue = parsed.value.result;
  const result =
    request.method === "batch"
      ? checkBatchResult(request.params, inputValue)
      : request.method === "tag.list"
        ? read(
            request.params.query.kind === "target"
              ? tagListBindings
              : tagListDefinitions,
            inputValue,
            "/result",
          )
        : read(actions[request.method].success, inputValue, "/result");
  if (!result.ok) return result;
  const generation =
    request.method === "batch"
      ? request.params.mode.kind === "write"
        ? request.params.mode.generation
        : undefined
      : actions[request.method].access === "write" &&
          "generation" in request.params
        ? request.params.generation
        : undefined;
  if (
    generation !== undefined &&
    (!record(result.value) ||
      !("generation" in result.value) ||
      result.value.generation !== generation)
  ) {
    return fail(
      "result.generation",
      "/result/generation",
      "成功结果的世代与写入请求不一致",
    );
  }
  const identity = checkResultIdentity(
    request.method,
    request.params,
    result.value,
    "/result",
    "independent",
  );
  if (!identity.ok) return identity;
  if (request.method === "tag.list" || request.method === "tag.get") {
    const raw = result.value;
    const binding = checkBindingValues(
      request.method,
      request.params,
      record(raw) && "value" in raw ? raw.value : undefined,
      "/result/value",
    );
    if (!binding.ok) return binding;
  }
  if (
    "snapshot" in request.params &&
    request.params.snapshot.kind === "fixed" &&
    record(result.value) &&
    "bundleCid" in result.value &&
    result.value.bundleCid !== request.params.snapshot.bundleCid
  ) {
    return fail(
      "rpc.snapshot",
      "/result/bundleCid",
      "结果不属于请求的固定快照",
    );
  }
  // 所选成功 Schema 来自 request.method；09、27 再按该请求缩窄。
  return pass({
    jsonrpc: "2.0",
    id,
    result: result.value as Result<R["method"]>,
  });
}

export function checkTransport(input: unknown): Check<Check<Request>[]> {
  if (!Array.isArray(input)) return pass([requestAt(input)]);
  if (!input.length) return fail("transport.empty", "", "传输数组不能为空");
  const shape = arrayShape(input);
  if (!shape.ok) return shape;
  return pass(
    Array.from({ length: input.length }, (_, i) => {
      const item = itemAt(input, i);
      return item.ok ? requestAt(item.value, `/${i}`) : item;
    }),
  );
}

export function matchResponses(
  requests: readonly Request[],
  input: unknown,
): Check<{
  matched: Check<Response>[];
  unassociated: ProtocolError[];
}> {
  if (!Array.isArray(input) || !input.length || !requests.length) {
    return fail("transport.empty", "", "关联要求非空请求及响应数组");
  }
  const shape = arrayShape(input);
  if (!shape.ok) return shape;
  const expected = new Map<string, Request>();
  for (const [i, request] of requests.entries()) {
    if (expected.has(request.id))
      return fail("transport.duplicate", `/${i}/id`, "请求 ID 重复");
    expected.set(request.id, request);
  }
  const matched = new Map<string, Check<Response>>();
  const unassociated: ProtocolError[] = [];
  for (let i = 0; i < input.length; i++) {
    const entry = itemAt(input, i);
    if (!entry.ok) return entry;
    const item = entry.value;
    const path = `/${i}`;
    const data = checkData(item, path);
    if (!data.ok) return data;
    if (!record(item)) return fail("schema.invalid", path, "响应须为具名对象");
    if (item["id"] === null) {
      const checked = checkProtocolError(item);
      if (!checked.ok)
        return fail(
          checked.issue.rule,
          path + checked.issue.path,
          checked.issue.message,
        );
      unassociated.push(checked.value);
      continue;
    }
    const id = item["id"];
    const request = typeof id === "string" ? expected.get(id) : undefined;
    if (!request)
      return fail("transport.unexpected", `${path}/id`, "响应 ID 无法关联");
    if (matched.has(request.id))
      return fail("transport.duplicate", `${path}/id`, "响应 ID 重复");
    const checked = checkResponse(request, item);
    matched.set(
      request.id,
      checked.ok
        ? checked
        : fail(
            checked.issue.rule,
            path + checked.issue.path,
            checked.issue.message,
          ),
    );
  }
  return pass({
    matched: requests.map(
      ({ id }, i) =>
        matched.get(id) ??
        fail("transport.missing", `/${i}/id`, "请求缺少关联响应"),
    ),
    unassociated,
  });
}

export function uuidTime(id: unknown): number | null {
  const parsed = p.uuid.safeParse(id);
  return parsed.success
    ? Number.parseInt(parsed.data.slice(0, 8) + parsed.data.slice(9, 13), 16)
    : null;
}
const timePolicy = p.obj({
  nowMs: p.uint,
  ttlMs: p.positive,
  futureSkewMs: p.uint,
});
export type TimePolicy = z.output<typeof timePolicy>;
export function checkTime(request: Request, policy: TimePolicy): Check<true> {
  const time = uuidTime(request.id);
  if (time === null) return fail("rpc.id", "/id", "请求 ID 不是 UUIDv7");
  const write =
    request.method === "batch"
      ? request.params.mode.kind === "write"
      : actions[request.method].access === "write";
  if (!write) return pass(true);
  const checked = read(timePolicy, policy, "/policy");
  if (!checked.ok) return checked;
  const { nowMs, ttlMs, futureSkewMs } = checked.value;
  if (time - nowMs > futureSkewMs)
    return fail("rpc.future", "/id", "请求时间超出允许偏差");
  if (nowMs - time >= ttlMs)
    return fail("REQUEST_EXPIRED", "/id", "请求已过有效期");
  return pass(true);
}
