import { z } from "zod";
import { abortable, cancelled, ClientError, positive } from "./errors.js";

const name = z.string().refine((value) => value.trim().length > 0);
const text = z.string();
const file = z.strictObject({ path: name, size: z.int().nonnegative() });
const base = { key: name, files: z.array(file) };
const asset = { ...base, id: name, title: name };
const gate = z.discriminatedUnion("kind", [
  z.strictObject({ kind: z.literal("review"), reviewer: name }),
  z.strictObject({
    kind: z.literal("check"),
    checker: name,
    params: z.record(name, z.union([text, z.number(), z.boolean()])),
  }),
]);
const entry = z.discriminatedUnion("kind", [
  z.strictObject({
    ...asset,
    kind: z.literal("role"),
    description: text,
    promptPath: name,
    skills: z.array(z.strictObject({ id: name, path: name })),
  }),
  z.strictObject({
    ...asset,
    kind: z.literal("checker"),
    entry: name,
    parameters: z.array(
      z.strictObject({
        id: name,
        type: z.enum(["boolean", "number", "string"]),
        description: text,
      }),
    ),
  }),
  z.strictObject({
    ...asset,
    kind: z.literal("template"),
    stages: z
      .array(
        z.strictObject({
          stageId: name,
          proposer: name,
          contract: z.strictObject({ text, attachments: z.array(name) }),
          gates: z.array(gate),
        }),
      )
      .min(1),
  }),
  z.strictObject({
    ...base,
    kind: z.literal("wiki"),
    path: name,
    document: name,
  }),
]);
const manifestSchema = z.strictObject({
  format: z.literal(1),
  entries: z.array(entry).min(1),
});
export type PresetManifest = z.output<typeof manifestSchema>;
export type PresetEntry = PresetManifest["entries"][number];
export type PresetKind = PresetEntry["kind"];
export type PresetFile = {
  key: string;
  path: string;
  kind: "file" | "directory" | "link";
  read(signal: AbortSignal): Iterable<Uint8Array> | AsyncIterable<Uint8Array>;
};
export type Preset = { manifest: unknown; files: readonly PresetFile[] };
export type PresetLimits = {
  maxFiles: number;
  maxFileBytes: number;
  maxBytes: number;
  maxOperations: number;
  maxRequestBytes: number;
  maxDepth: number;
  maxManifestBytes?: number;
};
export type PreparedAsset = {
  entry: PresetEntry;
  files: ReadonlyMap<string, Uint8Array>;
};
const encoder = new TextEncoder();
const uuid = "00000000-0000-7000-8000-000000000000";
export const placeholderId = uuid;
const reserved =
  /^(?:con|prn|aux|nul|com[0-9\u00b9\u00b2\u00b3]|lpt[0-9\u00b9\u00b2\u00b3]) *(?:\.|$)/i;
const fold = (value: string) => value.normalize("NFC").toUpperCase();
export const invalid = (message: string) => new ClientError("preset", message);
export const limit = (message: string) => new ClientError("limit", message);

export function pathKey(path: string) {
  if (
    typeof path !== "string" ||
    path
      .split("/")
      .some(
        (part) =>
          !part ||
          part === "." ||
          part === ".." ||
          /[<>:"\\|?*\x00-\x1f]/.test(part) ||
          /[. ]$/.test(part) ||
          reserved.test(part),
      )
  ) {
    throw invalid("Unsafe Preset path");
  }
  return fold(path);
}

function assetId(id: string) {
  if (
    typeof id !== "string" ||
    !id.trim() ||
    id.includes("/") ||
    /^\s|\s$/.test(id) ||
    ["USER", "__PROTO__", "PROTOTYPE", "CONSTRUCTOR"].includes(fold(id))
  ) {
    throw invalid("Invalid or reserved Preset asset ID");
  }
  return pathKey(id);
}

export function validateLimits(limits: PresetLimits) {
  for (const key of [
    "maxFiles",
    "maxFileBytes",
    "maxBytes",
    "maxOperations",
    "maxRequestBytes",
    "maxDepth",
  ] as const)
    positive(limits[key], key);
  if (limits.maxManifestBytes !== undefined)
    positive(limits.maxManifestBytes, "maxManifestBytes");
}

function dataBudget(value: unknown, limits: PresetLimits) {
  const maxBytes = limits.maxManifestBytes ?? limits.maxRequestBytes;
  let bytes = 0;
  const ancestors = new Set<object>();
  const stack: ({ value: unknown; depth: number } | { leave: object })[] = [
    { value, depth: 0 },
  ];
  const count = (amount: number) => {
    bytes += amount;
    if (bytes > maxBytes) throw limit("Preset manifest byte budget exceeded");
  };
  while (stack.length) {
    const node = stack.pop()!;
    if ("leave" in node) {
      ancestors.delete(node.leave);
      continue;
    }
    if (node.depth > limits.maxDepth)
      throw limit("Preset manifest depth budget exceeded");
    const data = node.value;
    count(1);
    if (typeof data === "string") {
      count(data.length);
    } else if (
      data === null ||
      typeof data === "boolean" ||
      (typeof data === "number" && Number.isFinite(data))
    ) {
      continue;
    } else {
      if (!data || typeof data !== "object" || ancestors.has(data))
        throw invalid("Preset manifest must contain only JSON data");
      const array = Array.isArray(data);
      const proto: unknown = Object.getPrototypeOf(data);
      if (
        array
          ? proto !== Array.prototype
          : proto !== Object.prototype && proto !== null
      )
        throw invalid("Invalid Preset manifest object");
      ancestors.add(data);
      stack.push({ leave: data });
      const keys = Reflect.ownKeys(data);
      count(keys.length);
      if (array && keys.length !== data.length + 1)
        throw invalid("Sparse Preset array");
      for (const key of keys) {
        if (array && key === "length") continue;
        if (
          typeof key !== "string" ||
          ["__proto__", "constructor", "prototype"].includes(key) ||
          (array &&
            (!/^(?:0|[1-9]\d*)$/.test(key) || Number(key) >= data.length))
        )
          throw invalid("Invalid Preset manifest key");
        count(key.length);
        const desc = Object.getOwnPropertyDescriptor(data, key);
        if (!desc?.enumerable || !Object.hasOwn(desc, "value"))
          throw invalid("Preset manifest accessors are forbidden");
        stack.push({ value: desc.value, depth: node.depth + 1 });
      }
    }
  }
  if (encoder.encode(JSON.stringify(value)).length > maxBytes)
    throw limit("Preset manifest byte budget exceeded");
}

const order = { role: 0, checker: 1, template: 2, wiki: 3 } as const;
const compare = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
function paths() {
  const files = new Set<string>();
  const directories = new Map<string, string>();
  return (path: string, context: string) => {
    const canonical = pathKey(path);
    let prefix = "";
    for (const segment of path.split("/").slice(0, -1)) {
      prefix += (prefix ? "/" : "") + segment;
      const dir = fold(prefix);
      if (
        files.has(dir) ||
        (directories.has(dir) && directories.get(dir) !== prefix)
      )
        throw invalid(`File/directory collision at ${context}`);
      directories.set(dir, prefix);
    }
    if (files.has(canonical) || directories.has(canonical))
      throw invalid(`Duplicate or equivalent file at ${context}`);
    files.add(canonical);
  };
}

export function plan(
  preset: Preset,
  idMap: Readonly<Record<string, string>>,
  limits: PresetLimits,
) {
  validateLimits(limits);
  dataBudget(preset.manifest, limits);
  dataBudget(idMap, limits);
  if (!idMap || typeof idMap !== "object" || Array.isArray(idMap))
    throw invalid("Preset ID mapping must be an object");
  const parsed = manifestSchema.safeParse(preset.manifest);
  if (!parsed.success)
    throw invalid(
      `Invalid Preset manifest at ${parsed.error.issues[0]?.path.join("/") ?? ""}`,
    );
  const manifest = parsed.data;
  if (manifest.entries.length > limits.maxOperations)
    throw limit("Preset operation budget exceeded");
  const entries = new Map<string, PresetEntry>();
  const targetIds = new Set<string>();
  const wikiPaths = paths();
  const mapping = new Map<string, string>();
  const expected = new Map<string, Map<string, number>>();
  let fileCount = 0;
  let total = 0;
  for (const item of manifest.entries) {
    const id = item.kind === "wiki" ? item.path : item.id;
    if (
      !item.key.startsWith(`${item.kind}:`) ||
      item.key.length <= item.kind.length + 1 ||
      entries.has(item.key)
    )
      throw invalid(`Duplicate or invalid Preset key: ${item.key}`);
    entries.set(item.key, item);
    const mapped = Object.hasOwn(idMap, item.key) ? idMap[item.key] : id;
    if (mapped === undefined || (item.kind === "wiki" && mapped !== id))
      throw invalid(`Invalid mapping for ${item.key}`);
    if (item.kind === "wiki") wikiPaths(mapped, item.key);
    else {
      const targetKey = `${item.kind}:${assetId(mapped)}`;
      if (targetIds.has(targetKey))
        throw invalid(`Target collision at ${item.key}`);
      targetIds.add(targetKey);
    }
    mapping.set(item.key, mapped);
    const filePaths = paths();
    const files = new Map<string, number>();
    expected.set(item.key, files);
    for (const { path, size } of item.files) {
      filePaths(path, item.key);
      files.set(path, size);
      total += size;
      if (
        ++fileCount > limits.maxFiles ||
        size > limits.maxFileBytes ||
        total > limits.maxBytes
      )
        throw limit("Preset file budget exceeded");
    }
    const requireFile = (path: string) => {
      if (!files.has(path))
        throw invalid(`Missing file in ${item.key}: ${path}`);
    };
    if (item.kind === "role") {
      requireFile(item.promptPath);
      for (const skill of item.skills) requireFile(skill.path);
      unique(
        item.skills.map((skill) => skill.id),
        item.key,
      );
    } else if (item.kind === "checker") {
      requireFile(item.entry);
      unique(
        item.parameters.map((param) => param.id),
        item.key,
      );
    } else if (item.kind === "template") {
      unique(
        item.stages.map((stage) => stage.stageId),
        item.key,
      );
      for (const stage of item.stages)
        for (const path of stage.contract.attachments) requireFile(path);
    } else {
      requireFile(item.document);
      if (files.size !== 1)
        throw invalid(`Wiki entry must contain one file: ${item.key}`);
    }
  }
  for (const key of Object.keys(idMap))
    if (!entries.has(key)) throw invalid(`Unknown Preset mapping key: ${key}`);
  const inventory = new Map<string, Map<string, PresetFile>>();
  if (preset.files.length !== fileCount)
    throw invalid("Preset file inventory does not match manifest");
  for (const file of preset.files) {
    pathKey(file.path);
    if (
      file.kind !== "file" ||
      typeof file.read !== "function" ||
      !expected.get(file.key)?.has(file.path)
    )
      throw invalid(`Undeclared or unsafe file in ${file.key}`);
    const files = inventory.get(file.key) ?? new Map<string, PresetFile>();
    if (files.has(file.path)) throw invalid(`Duplicate file in ${file.key}`);
    files.set(file.path, { ...file });
    inventory.set(file.key, files);
  }
  const requireDependency = (
    from: string,
    to: string,
    kind: "role" | "checker",
  ) => {
    const target = entries.get(to);
    if (target?.kind !== kind)
      throw invalid(`Invalid ${kind} dependency: ${from} -> ${to}`);
    return mapping.get(to)!;
  };
  // The format admits only Template -> Role/Checker edges, so a wrong-kind edge cannot form a cycle.
  const ordered = [...entries.values()].sort(
    (a, b) => order[a.kind] - order[b.kind] || compare(a.key, b.key),
  );
  const rewritten = ordered.map((item): PresetEntry => {
    if (item.kind === "wiki") return item;
    const id = mapping.get(item.key)!;
    if (item.kind !== "template") return { ...item, id };
    return {
      ...item,
      id,
      stages: item.stages.map((stage) => ({
        ...stage,
        proposer: requireDependency(item.key, stage.proposer, "role"),
        gates: stage.gates.map((gate) =>
          gate.kind === "check"
            ? {
                ...gate,
                checker: requireDependency(item.key, gate.checker, "checker"),
              }
            : gate.reviewer === "user"
              ? gate
              : {
                  ...gate,
                  reviewer: requireDependency(item.key, gate.reviewer, "role"),
                },
        ),
      })),
    };
  });
  return {
    manifest,
    rewritten,
    mapping: Object.fromEntries(mapping),
    inventory,
    expected,
  };
}

function unique(values: string[], key: string) {
  if (new Set(values).size !== values.length)
    throw invalid(`Duplicate declaration in ${key}`);
}

export async function readBytes(
  source: AsyncIterable<Uint8Array> | Iterable<Uint8Array>,
  size: number,
  signal: AbortSignal,
) {
  const bytes = new Uint8Array(size);
  let offset = 0;
  const iterator = (async function* () {
    yield* source;
  })();
  try {
    while (true) {
      const part = await abortable(signal, () => iterator.next());
      if (part.done) break;
      if (
        !(part.value instanceof Uint8Array) ||
        part.value.length > size - offset
      )
        throw invalid("Preset file exceeds declared size");
      bytes.set(part.value, offset);
      offset += part.value.length;
    }
  } catch (error) {
    if (signal.aborted) void iterator.return(undefined).catch(() => undefined);
    else await iterator.return(undefined);
    throw error;
  }
  cancelled(signal);
  if (offset !== size)
    throw invalid("Preset file ended before its declared size");
  return bytes;
}

export const emptySignal = new AbortController().signal;
