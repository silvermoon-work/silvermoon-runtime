import { fail, own, pass, pointer, record } from "./check.js";
import type { Check } from "./check.js";
import type { Method } from "./registry.js";

type Identity = {
  request: readonly string[];
  result: readonly string[];
  wrapped?: true;
};

const identities: Partial<Record<Method, Identity>> = {
  "squad.get": { request: ["squadId"], result: ["id"] },
  "tag.get": {
    request: ["tagId"],
    result: ["definition", "id"],
    wrapped: true,
  },
  "tag.create": { request: ["tagId"], result: ["tagId"], wrapped: true },
  "task.get": { request: ["taskId"], result: ["task", "id"], wrapped: true },
  "task.create": {
    request: ["identity", "taskId"],
    result: ["taskId"],
    wrapped: true,
  },
  "task.stage.insert": {
    request: ["stageId"],
    result: ["stageId"],
    wrapped: true,
  },
  "task.stage.submission.get": {
    request: ["submissionId"],
    result: ["submissionId"],
    wrapped: true,
  },
  "adapter.get": { request: ["id"], result: ["id"] },
  "execution.get": { request: ["executionId"], result: ["id"] },
};

function at(value: unknown, path: readonly string[]): unknown {
  for (const key of path) {
    if (!record(value) || !own(value, key)) return undefined;
    value = value[key];
  }
  return value;
}

export function checkResultIdentity(
  method: Method,
  params: object,
  value: unknown,
  path: string,
  form: "independent" | "slot",
): Check<true> {
  const identity = identities[method];
  // Core 带值写可以没有补查结果；null 槽没有可匹配的身份。
  if (!identity || (form === "slot" && value === null)) return pass(true);
  const expected = at(params, identity.request);
  if (expected === undefined) return pass(true); // 自动分配任务 ID。
  const field =
    form === "independent" && identity.wrapped
      ? ["value", ...identity.result]
      : identity.result;
  return at(value, field) === expected
    ? pass(true)
    : fail(
        method === "squad.get" ? "rpc.scope" : "result.identity",
        path + pointer(field),
        "返回的目标 ID 与请求不一致",
      );
}
