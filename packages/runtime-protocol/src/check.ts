import { z } from "zod";

export type Issue = { rule: string; path: string; message: string };
export type Check<T> = { ok: true; value: T } | { ok: false; issue: Issue };
export const pass = <T>(value: T): Check<T> => ({ ok: true, value });
export const pointer = (keys: readonly PropertyKey[]) =>
  keys
    .map((key) => `/${String(key).replaceAll("~", "~0").replaceAll("/", "~1")}`)
    .join("");
export const fail = (
  rule: string,
  path: string,
  message: string,
): Check<never> => ({
  ok: false,
  issue: { rule, path, message },
});
export const own = (value: object, key: PropertyKey) =>
  Object.hasOwn(value, key);
export const record = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

export const jsonIssue = (path: string) =>
  fail("data.json", path, "只接受无访问器的 JSON 数据");
const arrayIndex = (key: PropertyKey, length: number) =>
  typeof key === "string" &&
  /^(?:0|[1-9]\d*)$/.test(key) &&
  Number(key) < length;

export function arrayShape(value: unknown[]): Check<true> {
  if (Object.getPrototypeOf(value) !== Array.prototype) return jsonIssue("");
  const extra = Reflect.ownKeys(value).find(
    (key) => key !== "length" && !arrayIndex(key, value.length),
  );
  return extra === undefined ? pass(true) : jsonIssue(pointer([extra]));
}

export function itemAt(value: unknown[], index: number): Check<unknown> {
  const desc = Object.getOwnPropertyDescriptor(value, index);
  return desc?.enumerable && own(desc, "value")
    ? pass(desc.value)
    : jsonIssue(`/${index}`);
}

export function read<S extends z.ZodType>(
  schema: S,
  input: unknown,
  prefix = "",
): Check<z.output<S>> {
  const parsed = schema.safeParse(input);
  if (parsed.success) return pass(parsed.data);
  const issue = parsed.error.issues[0];
  if (!issue) throw new Error("Schema 校验失败但未返回问题");
  const path = prefix + pointer(issue.path);
  if (issue.code === "unrecognized_keys") {
    return fail(
      "schema.extra",
      path + pointer(issue.keys.slice(0, 1)),
      "存在未声明字段",
    );
  }
  if (issue.code === "custom" && typeof issue.params?.["rule"] === "string") {
    return fail(issue.params["rule"], path, issue.message);
  }
  if (issue.code === "invalid_type") {
    let node = input;
    for (const key of issue.path) {
      node =
        typeof node === "object" && node !== null && own(node, key)
          ? Reflect.get(node, key)
          : undefined;
    }
    if (node === undefined)
      return fail("schema.required", path, "缺少必填字段");
  }
  return fail("schema.invalid", path, "字段不符合协议结构或取值约束");
}

export function checkData(input: unknown, prefix = ""): Check<true> {
  type Node = { value: unknown; path: string } | { leave: object };
  const stack: Node[] = [{ value: input, path: prefix }];
  const ancestors = new Set<object>();
  while (stack.length) {
    const node = stack.pop()!;
    if ("leave" in node) {
      ancestors.delete(node.leave);
      continue;
    }
    const { value, path } = node;
    if (
      value === null ||
      typeof value === "string" ||
      typeof value === "boolean" ||
      (typeof value === "number" && Number.isFinite(value))
    )
      continue;
    if (typeof value !== "object" || ancestors.has(value))
      return jsonIssue(path);
    const proto: unknown = Object.getPrototypeOf(value);
    const array = Array.isArray(value);
    if (
      array
        ? proto !== Array.prototype
        : proto !== Object.prototype && proto !== null
    )
      return jsonIssue(path);
    const keys = Reflect.ownKeys(value);
    if (array && keys.length !== value.length + 1) return jsonIssue(path);
    ancestors.add(value);
    stack.push({ leave: value });
    for (const key of keys) {
      if (array && key === "length") continue;
      const at = path + pointer([key]);
      if (typeof key !== "string" || (array && !arrayIndex(key, value.length)))
        return jsonIssue(at);
      if (key === "__proto__")
        return fail("schema.extra", at, "存在未声明字段");
      const desc = Object.getOwnPropertyDescriptor(value, key);
      if (!desc?.enumerable || !own(desc, "value")) return jsonIssue(at);
      stack.push({ value: desc.value, path: at });
    }
  }
  return pass(true);
}
