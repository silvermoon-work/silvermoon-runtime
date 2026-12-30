import { open, lstat } from "node:fs/promises";
import { parseArgs } from "node:util";
import type { ParseArgsOptionsConfig } from "node:util";
import type { Readable } from "node:stream";
import { visit } from "jsonc-parser";

export const MiB = 1024 * 1024;
export const requestBytes = MiB;
export const responseBytes = 32 * MiB;
export const fileBytes = 64 * MiB;

export class InputError extends Error {}

export class HostError extends Error {
  constructor(
    readonly code: string,
    readonly access = false,
  ) {
    super(code);
  }
}

export type Slot = {
  kind: "short" | "text" | "json" | "scope" | "number" | "positive" | "flag";
  required?: boolean;
  repeat?: boolean;
  choices?: readonly string[];
};
export type Slots = Record<string, Slot>;
type Entry = { name: string; value: string | true };

export const isInput = (slot: Slot) =>
  ["text", "json", "scope"].includes(slot.kind);
export const option = (kind: Slot["kind"], required = true): Slot => ({
  kind,
  required,
});
export const repeat = (
  kind: Slot["kind"],
  choices?: readonly string[],
): Slot => ({
  kind,
  repeat: true,
  ...(choices ? { choices } : {}),
});

export function parse(argv: string[], slots: Slots) {
  const options: ParseArgsOptionsConfig = Object.fromEntries(
    Object.entries(slots).map(([name, slot]) => [
      name,
      {
        type: slot.kind === "flag" ? "boolean" : "string",
        multiple: true,
      } as const,
    ]),
  );
  const tokenize = () =>
    parseArgs({
      args: argv,
      strict: true,
      tokens: true,
      allowPositionals: false,
      options,
    }).tokens;
  let tokens: ReturnType<typeof tokenize>;
  try {
    tokens = tokenize();
  } catch {
    throw new InputError("选项不合法或缺少值；请查看 --help。");
  }
  const entries: Entry[] = [];
  const seen = new Set<string>();
  const opts = tokens.filter((token) => token.kind === "option");
  if (
    opts.filter(({ name, value }) => value === "-" && isInput(slots[name]!))
      .length > 1
  )
    throw new InputError("每次调用最多一个选项可使用 -（标准输入）。");
  for (const { name, value } of opts) {
    const slot = slots[name]!;
    if (!slot.repeat && seen.has(name))
      throw new InputError(`--${name} 只能传一次。`);
    seen.add(name);
    if (slot.kind === "flag") {
      entries.push({ name, value: true });
      continue;
    }
    if (
      typeof value !== "string" ||
      (!isInput(slot) &&
        (value === "-" || /[\u0000-\u001f\u007f]/u.test(value))) ||
      (slot.choices && !slot.choices.includes(value)) ||
      (slot.repeat && slot.kind === "short" && value.includes(",")) ||
      (["number", "positive"].includes(slot.kind) &&
        (!/^\d+$/.test(value) ||
          !Number.isSafeInteger(Number(value)) ||
          (slot.kind === "positive" && Number(value) === 0)))
    )
      throw new InputError(`--${name} 的值不合法；请查看 --help。`);
    entries.push({ name, value });
  }
  for (const [name, slot] of Object.entries(slots))
    if (slot.required && !seen.has(name))
      throw new InputError(`缺少 --${name}。`);
  const scopes = entries.filter(({ name }) => name === "scope");
  if (scopes.length > 1 && scopes.some(({ value }) => value === "all"))
    throw new InputError("--scope all 不能与其他作用域并用。");
  return entries;
}

export function utf8(bytes: Uint8Array) {
  return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(
    bytes,
  );
}

export function strictJson(text: string): unknown {
  const keys: Set<string>[] = [];
  visit(
    text,
    {
      onObjectBegin: () => {
        keys.push(new Set());
      },
      onObjectEnd: () => {
        keys.pop();
      },
      onObjectProperty: (key) => {
        const current = keys.at(-1)!;
        if (current.has(key)) throw new InputError("JSON 不允许重复字段。");
        current.add(key);
      },
      onLiteralValue: (value: unknown) => {
        if (typeof value === "number" && !Number.isFinite(value))
          throw new InputError("JSON 数字必须有限。");
      },
      onError: () => {
        throw new InputError("JSON 格式不合法。");
      },
    },
    { disallowComments: true },
  );
  return JSON.parse(text);
}

export async function readInput(
  path: string,
  maxBytes: number,
  signal: AbortSignal,
) {
  if (!(await lstat(path)).isFile())
    throw new InputError("输入必须是普通文件。");
  const file = await open(path, "r");
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.size > maxBytes)
      throw new InputError("输入文件超限。");
    const bytes = Buffer.alloc(stat.size + 1);
    let offset = 0;
    while (offset < bytes.length) {
      signal.throwIfAborted();
      const { bytesRead } = await file.read(
        bytes,
        offset,
        bytes.length - offset,
        offset,
      );
      if (!bytesRead) break;
      offset += bytesRead;
    }
    if (offset > maxBytes || offset !== stat.size)
      throw new InputError("输入文件在读取时发生变化。");
    return bytes.subarray(0, offset);
  } finally {
    await file.close();
  }
}

async function readStdin(
  stdin: Readable,
  maxBytes: number,
  signal: AbortSignal,
) {
  if ("isTTY" in stdin && stdin.isTTY)
    throw new InputError("请使用文件或管道提供标准输入。");
  signal.throwIfAborted();
  const abort = () => stdin.destroy();
  signal.addEventListener("abort", abort, { once: true });
  try {
    const buffers: Uint8Array[] = [];
    let size = 0;
    for await (const chunk of stdin as AsyncIterable<Buffer | string>) {
      const bytes = Buffer.from(chunk);
      if ((size += bytes.length) > maxBytes)
        throw new InputError("标准输入超限。");
      buffers.push(bytes);
    }
    signal.throwIfAborted();
    return Buffer.concat(buffers, size);
  } finally {
    signal.removeEventListener("abort", abort);
  }
}

export const object = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);

export class Values {
  constructor(readonly items: { name: string; value: unknown }[]) {}

  has(name: string) {
    return this.items.some((entry) => entry.name === name);
  }
  get(name: string) {
    return this.items.find((entry) => entry.name === name)?.value;
  }
  text(name: string) {
    const value = this.get(name);
    if (typeof value !== "string") throw new InputError(`缺少 --${name}。`);
    return value;
  }
  number(name: string, fallback: number) {
    const value = this.get(name);
    return typeof value === "number" ? value : fallback;
  }
  many(name: string) {
    return this.items
      .filter((entry) => entry.name === name)
      .map(({ value }) => value);
  }
}

export async function materialize(
  entries: Entry[],
  slots: Slots,
  stdin: Readable,
  read: typeof readInput,
  signal: AbortSignal,
) {
  let remaining = requestBytes;
  const result: Values["items"] = [];
  for (const { name, value } of entries) {
    const { kind } = slots[name]!;
    if (kind === "scope" && value === "all") continue;
    let decoded: unknown = value;
    if (typeof value === "string" && isInput({ kind })) {
      try {
        const bytes =
          value === "-"
            ? await readStdin(stdin, remaining, signal)
            : await read(value, remaining, signal);
        remaining -= bytes.byteLength;
        if (remaining < 0) throw new InputError("输入超限。");
        const text = utf8(bytes);
        decoded = kind === "text" ? text : strictJson(text);
      } catch {
        signal.throwIfAborted();
        throw new InputError(
          `--${name} 必须是合规的 UTF-8 ${kind === "text" ? "文本" : "JSON"} 文件或 -。`,
        );
      }
      if (kind === "scope" && !object(decoded))
        throw new InputError(
          "--scope 的每个文件或管道必须包含一个 JSON 作用域对象。",
        );
    } else if (kind === "positive" || kind === "number")
      decoded = Number(value);
    result.push({ name, value: decoded });
  }
  return new Values(result);
}
