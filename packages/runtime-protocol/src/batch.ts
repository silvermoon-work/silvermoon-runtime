import { z } from "zod";
import { defineBatch, ordinary } from "./actions.js";
import type { ErrorCode } from "./actions.js";
import { fail, pass, read, record, own } from "./check.js";
import { checkBindingValues, checkTagValue } from "./tags.js";
import { checkResultIdentity } from "./result-identity.js";
import * as p from "./schema.js";
import * as v from "./views.js";

type OrdinaryMethod = keyof typeof ordinary;
const operationSchemas = Object.values(ordinary).flatMap(({ method, batch }) =>
  batch
    ? [p.obj({ method: z.literal(method), params: batch.childParams })]
    : [],
);
const [firstOperation, ...otherOperations] = operationSchemas;
if (!firstOperation) throw new Error("未注册任何批次子操作");
const operation = z.discriminatedUnion("method", [
  firstOperation,
  ...otherOperations,
]);
const mode = z.discriminatedUnion("kind", [
  p.obj({ kind: z.literal("read"), snapshot: p.snapshot }),
  p.obj({ kind: z.literal("write"), generation: p.generation }),
]);
const latest = { kind: "latest" } as const;
export type Operation = z.output<typeof operation>;
type Mode = z.output<typeof mode>;

export function expand(squadId: string, mode: Mode, operation: Operation) {
  const { method, params } = operation;
  const shape = ordinary[method].params.shape;
  return {
    ...params,
    squadId,
    ...("generation" in shape && mode.kind === "write"
      ? { generation: mode.generation }
      : {}),
    ...("snapshot" in shape
      ? { snapshot: mode.kind === "read" ? mode.snapshot : latest }
      : {}),
  };
}

function assetKeys(
  method: OrdinaryMethod,
  value: Record<string, unknown>,
): string[] {
  switch (method) {
    case "role.put":
    case "role.remove":
      return [`role:${String(value["id"])}`];
    case "template.put":
    case "template.remove":
      return [`template:${String(value["id"])}`];
    case "checker.put":
    case "checker.remove":
      return [`checker:${String(value["id"])}`];
    case "wiki.put":
    case "wiki.remove":
      return [`wiki:${String(value["path"])}`];
    case "wiki.move":
      return [
        `wiki:${String(value["fromPath"])}`,
        `wiki:${String(value["toPath"])}`,
      ];
    case "tag.create":
    case "tag.update":
    case "tag.remove":
      return [`tag:${String(value["tagId"])}`];
    case "tag.set":
    case "tag.unset":
      return [
        `tag-binding:${JSON.stringify([value["tagId"], value["target"]])}`,
      ];
    default:
      return [];
  }
}

const batchParams = p
  .obj({ ...p.route, mode, operations: z.array(operation).min(1) })
  .superRefine(({ squadId, mode, operations }, ctx) => {
    const report = (rule: string, path: (string | number)[], message: string) =>
      ctx.addIssue({ code: "custom", path, message, params: { rule } });
    const first = operations[0];
    if (!first) return; // 数组 Schema 已报告空批次。
    const domain = ordinary[first.method].batch!.domain;
    const definitions = new Map<string, z.output<typeof p.tagDefinition>>();
    const assets = new Set<string>();
    let writes = false;
    for (const [index, item] of operations.entries()) {
      const action = ordinary[item.method];
      const path = ["operations", index];
      if (action.batch?.domain !== domain) {
        return report(
          "batch.domain",
          [...path, "method"],
          "一个批次只允许一个事务域",
        );
      }
      if (action.access === "write") {
        if (mode.kind === "read")
          return report("batch.mode", [...path, "method"], "读批不允许写入");
        writes = true;
      }
      const hydrated = expand(squadId, mode, item);
      // 独立 Schema 保留裁剪对象上无法复制的跨字段约束。
      const checked = action.params.safeParse(hydrated);
      if (!checked.success) {
        const key =
          checked.error.issues[0]?.path.filter(
            (part): part is string | number => typeof part !== "symbol",
          ) ?? [];
        return report(
          "schema.invalid",
          [...path, "params", ...key],
          "子操作字段不符合约束",
        );
      }
      const value = checked.data;
      if (
        mode.kind === "write" &&
        "page" in value &&
        value.page.cursor !== null
      ) {
        return report(
          "batch.cursor",
          [...path, "params", "page", "cursor"],
          "写批须从首页读取",
        );
      }
      for (const key of assetKeys(item.method, value)) {
        if (assets.has(key))
          return report("batch.asset", path, "同一资产在批次中重复写入");
        assets.add(key);
      }
      if (item.method === "tag.create") {
        const { tagId, type, description, options } =
          ordinary["tag.create"].params.parse(hydrated);
        definitions.set(tagId, { id: tagId, type, description, options });
      } else if (item.method === "tag.set") {
        const { tagId, value } = ordinary["tag.set"].params.parse(hydrated);
        const definition = definitions.get(tagId);
        if (definition && !checkTagValue(definition, value).ok) {
          return report(
            "tag.value",
            [...path, "params", "value"],
            "标签值不符合本批定义",
          );
        }
      }
    }
    if (mode.kind === "write" && !writes)
      report("batch.mode", ["mode"], "写批至少有一项写入");
    if (
      mode.kind === "read" &&
      domain === "core" &&
      mode.snapshot.kind !== "latest"
    ) {
      report("batch.snapshot", ["mode", "snapshot"], "Core 读批只支持最新快照");
    }
  });
const coreResult = p.obj({ ...p.coreVersion, results: z.array(z.json()) });
const extResult = p.obj({ ...p.extensionVersion, results: z.array(z.json()) });
export const batch = defineBatch(batchParams, z.union([coreResult, extResult]));
export type BatchParams = z.output<typeof batchParams>;

export function batchErrors(params: BatchParams): ReadonlySet<ErrorCode> {
  return new Set<ErrorCode>([
    "INVALID_ARGUMENT",
    "FORBIDDEN",
    "UNAVAILABLE",
    "NOT_FOUND",
    "STALE",
    ...(params.mode.kind === "write"
      ? (["BUSY", "COMMIT_UNKNOWN", "REQUEST_EXPIRED"] as const)
      : []),
    ...params.operations.flatMap(({ method }) => ordinary[method].errors),
  ]);
}

export function checkBatchResult(params: BatchParams, input: unknown) {
  const domain = ordinary[params.operations[0]!.method].batch!.domain;
  const result = read(
    domain === "core" ? coreResult : extResult,
    input,
    "/result",
  );
  if (!result.ok) return result;
  if (
    params.mode.kind === "read" &&
    params.mode.snapshot.kind === "fixed" &&
    "bundleCid" in result.value &&
    result.value.bundleCid !== params.mode.snapshot.bundleCid
  ) {
    return fail(
      "batch.snapshot",
      "/result/bundleCid",
      "结果不属于请求的固定快照",
    );
  }
  if (result.value.results.length !== params.operations.length) {
    return fail("batch.length", "/result/results", "结果位置与操作数不一致");
  }
  for (const [index, item] of params.operations.entries()) {
    const value = result.value.results[index];
    const path = `/result/results/${index}`;
    const query = "query" in item.params ? item.params.query : undefined;
    const tagList = item.method === "tag.list" && record(query);
    const slot = tagList
      ? query["kind"] === "target"
        ? v.tagBindings
        : v.tagDefinitions
      : ordinary[item.method].batch!.slot;
    const checked = read(slot, value, path);
    if (!checked.ok) return checked;
    const payload = checked.value;
    const identity = checkResultIdentity(
      item.method,
      { ...item.params, squadId: params.squadId },
      payload,
      path,
      "slot",
    );
    if (!identity.ok) return identity;
    if (
      params.mode.kind === "write" &&
      record(payload) &&
      ((own(payload, "next") && payload["next"] !== null) ||
        (record(payload["bindings"]) && payload["bindings"]["next"] !== null))
    ) {
      return fail("batch.cursor", path, "写批结果不得需要续页");
    }
    const binding = checkBindingValues(item.method, item.params, payload, path);
    if (!binding.ok) return binding;
  }
  return pass(result.value);
}
