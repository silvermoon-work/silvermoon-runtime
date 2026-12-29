import { createHash } from "node:crypto";
import { getNodeValue, parseTree } from "jsonc-parser";
import type { Node, ParseError } from "jsonc-parser";

export class Fault extends Error {
  constructor(readonly code: string) {
    super(code);
  }
}

export function fail(code: string): never {
  throw new Fault(code);
}
export const diagnostic = (error: unknown, fallback: string) =>
  error instanceof Fault ? error.code : fallback;
export const record = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);
export const text = (value: unknown): value is string =>
  typeof value === "string" && value.trim().length > 0;
export const sha = (bytes: Uint8Array | string) =>
  createHash("sha256").update(bytes).digest("hex");
export const decode = (bytes: Uint8Array) =>
  new TextDecoder("utf-8", { fatal: true }).decode(bytes);
export const errorCode = (error: unknown) =>
  record(error) && typeof error.code === "string" ? error.code : null;

export function strictJson(bytes: Uint8Array, code: string): unknown {
  const errors: ParseError[] = [];
  let root: Node | undefined;
  try {
    root = parseTree(decode(bytes), errors, { disallowComments: true });
  } catch {
    fail(code);
  }
  if (!root || errors.length) fail(code);
  const nodes = [root];
  while (nodes.length) {
    const node = nodes.pop()!;
    if (node.type === "object") {
      const keys = new Set<string>();
      for (const prop of node.children ?? []) {
        const [key, value] = prop.children ?? [];
        if (!key || !value || keys.has(key.value)) fail(code);
        keys.add(key.value);
        nodes.push(value);
      }
    } else if (node.type === "array") {
      nodes.push(...(node.children ?? []));
    }
  }
  try {
    // JSON.parse preserves "__proto__" as data, unlike object assignment.
    return root.type === "object" || root.type === "array"
      ? JSON.parse(decode(bytes))
      : getNodeValue(root);
  } catch {
    fail(code);
  }
}

export const exact = (obj: Record<string, unknown>, keys: readonly string[]) =>
  Object.keys(obj).length === keys.length &&
  keys.every((k) => Object.hasOwn(obj, k));

export type State = "starting" | "running" | "cancelling" | "finished";
export type Observation = {
  seq: number;
  state?: State;
  phase?: string;
  diagnostic?: string;
  instance?: string;
  exitCode?: number | null;
  signal?: string | null;
  termination?: "exited" | "isolated";
  historical?: boolean;
  capabilities?: {
    version: 1;
    append: boolean;
    http: boolean;
    load: boolean;
    resume: boolean;
    options: boolean;
  };
  stopReason?: string | null;
};
export interface Handle<T> {
  readonly done: Promise<T>;
  cancel(): void;
}

export function observer(emit: ((event: Observation) => void) | undefined) {
  let seq = 0;
  return (event: Omit<Observation, "seq">) => emit?.({ seq: ++seq, ...event });
}

export function deadline(ms: number, fire: () => void) {
  if (!Number.isSafeInteger(ms) || ms < 1 || ms > 2_147_483_647)
    fail("TIMEOUT_INVALID");
  const timer = setTimeout(fire, ms);
  return () => clearTimeout(timer);
}

export const unresolved = <T>() => new Promise<T>(() => {});
