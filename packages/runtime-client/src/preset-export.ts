import type { Params, Result } from "@silvermoon-ai/runtime-protocol";
import type { FileRead, RuntimeClient } from "./client.js";
import { abortable, cancelled } from "./errors.js";
import {
  emptySignal,
  invalid,
  limit,
  pathKey,
  plan,
  readBytes,
  validateLimits,
} from "./preset-model.js";
import type {
  Preset,
  PresetEntry,
  PresetFile,
  PresetLimits,
  PresetManifest,
} from "./preset-model.js";

type Asset = "role" | "checker" | "template";
type Selection =
  | { [K in Asset]: { kind: K; id: string } }[Asset]
  | { kind: "wiki"; path: string };
type Files = Result<"template.get">["value"]["files"];
type AttachmentSource =
  Result<"template.get">["value"]["stages"][number]["contract"]["attachments"][number];
export type ExportOptions = {
  squadId: string;
  selection: readonly Selection[];
  limits: PresetLimits;
  signal?: AbortSignal;
  publish(
    preset: { manifest: PresetManifest; files: readonly PresetFile[] },
    signal: AbortSignal,
  ): void | Promise<void>;
  resolveAttachment?(
    input: {
      squadId: string;
      bundleCid: string;
      templateRef: Params<"template.get">["ref"];
      source: AttachmentSource;
      files: Files;
    },
    signal: AbortSignal,
  ): string | Promise<string>;
};

export async function exportPreset(
  client: RuntimeClient,
  options: ExportOptions,
) {
  const {
    squadId,
    limits,
    signal = emptySignal,
    publish,
    resolveAttachment,
  } = options;
  cancelled(signal);
  validateLimits(limits);
  const selection = options.selection.map((item) => ({ ...item }));
  const first = selection[0];
  if (!first) throw invalid("Preset selection is empty");
  if (selection.length > limits.maxOperations)
    throw limit("Preset selection budget exceeded");
  const filter = [] as [];
  const start = {
    squadId,
    snapshot: { kind: "latest" as const },
    filter,
    page: { limit: 1, cursor: null },
  };
  const wiki = { path: "", recursive: true };
  const observed =
    first.kind === "wiki"
      ? await client.call("wiki.list", { ...start, ...wiki }, { signal })
      : first.kind === "role"
        ? await client.call("role.list", start, { signal })
        : first.kind === "checker"
          ? await client.call("checker.list", start, { signal })
          : await client.call("template.list", start, { signal });
  const { bundleCid, generation } = observed;
  const snapshot = { kind: "fixed" as const, bundleCid };
  const fixed = { squadId, snapshot };
  const query = { ...fixed, filter };
  const fileRange = { kind: "all" as const };
  const info = { kind: "info" as const };
  const entries = new Map<string, PresetEntry>();
  const references = new Map<string, string>();
  const files: PresetFile[] = [];
  let total = 0;
  const checkVersion = (value: { generation: string; bundleCid: string }) => {
    if (value.generation !== generation || value.bundleCid !== bundleCid)
      throw invalid("Preset read did not return the pinned version");
  };
  const addEntry = (item: PresetEntry, ref: string) => {
    if (entries.has(item.key) && references.get(item.key) !== ref)
      throw invalid(`Multiple frozen versions for ${item.key}`);
    if (!entries.has(item.key) && entries.size >= limits.maxOperations)
      throw limit("Preset operation budget exceeded");
    entries.set(item.key, item);
    references.set(item.key, ref);
  };
  const loadFile = async (
    itemKey: string,
    path: string,
    size: number,
    open: () => Promise<FileRead>,
  ) => {
    pathKey(path);
    if (
      files.length >= limits.maxFiles ||
      size > limits.maxFileBytes ||
      size > limits.maxBytes - total
    )
      throw limit("Preset file budget exceeded");
    const opened = await open();
    try {
      if (opened.meta.size !== size)
        throw invalid(
          `File size differs from Preset listing: ${itemKey}/${path}`,
        );
      const bytes = await readBytes(opened.bytes, size, signal);
      files.push({
        key: itemKey,
        path,
        kind: "file",
        read: () => [bytes.slice()],
      });
      total += size;
    } finally {
      await opened.close();
    }
  };
  const copyFiles = async (
    item: PresetEntry,
    open: (path: string) => Promise<FileRead>,
  ) => {
    for (const { path, size } of item.files)
      await loadFile(item.key, path, size, () => open(path));
  };
  const fileEntries = (list: Files) => {
    const paths = new Set<string>();
    for (const { path } of list) {
      const key = pathKey(path);
      if (paths.has(key)) throw invalid("Duplicate asset file path");
      paths.add(key);
    }
    return list.flatMap(({ kind, path, size }) =>
      kind === "file" ? [{ path, size }] : [],
    );
  };
  async function index<T>(
    source: AsyncIterable<{
      response: { bundleCid: string; generation: string };
      items: T[];
    }>,
    keyFor: (item: T) => string | undefined,
  ) {
    const indexed = new Map<string, T | null>();
    for await (const { response, items } of source) {
      checkVersion(response);
      for (const item of items) {
        const key = keyFor(item);
        if (key !== undefined) indexed.set(key, indexed.has(key) ? null : item);
      }
    }
    return indexed;
  }
  const page = { limit: 100, signal };
  const roleIndex = () =>
    index(client.pages("role.list", query, page), (p) => p.id);
  const checkerIndex = () =>
    index(client.pages("checker.list", query, page), (p) => p.id);
  const templateIndex = () =>
    index(client.pages("template.list", query, page), (p) => p.id);
  const wikiIndex = () =>
    index(client.pages("wiki.list", { ...query, ...wiki }, page), (p) =>
      p.kind === "document" ? p.path : undefined,
    );
  let roles: Awaited<ReturnType<typeof roleIndex>> | undefined;
  let checkers: Awaited<ReturnType<typeof checkerIndex>> | undefined;
  let templates: Awaited<ReturnType<typeof templateIndex>> | undefined;
  let documents: Awaited<ReturnType<typeof wikiIndex>> | undefined;
  const byId = <T>(items: ReadonlyMap<string, T | null>, id: string) => {
    const match = items.get(id);
    if (!match) throw invalid(`Missing or ambiguous fixed resource: ${id}`);
    return match;
  };
  async function role(id: string) {
    const key = `role:${id}`;
    if (entries.has(key)) return key;
    const { ref } = byId((roles ??= await roleIndex()), id);
    const result = await client.call(
      "role.get",
      { ...fixed, ref, read: info },
      { signal },
    );
    checkVersion(result);
    if (result.value.id !== id) throw invalid(`Role detail ID mismatch: ${id}`);
    const item = {
      ...result.value,
      kind: "role" as const,
      key,
      files: fileEntries(result.value.files),
    };
    addEntry(item, ref);
    await copyFiles(item, (path) =>
      client.call(
        "role.get",
        { ...fixed, ref, read: { kind: "file", path } },
        { signal },
      ),
    );
    return key;
  }
  const frozenCheckers = new Map<string, string>();
  async function checker(ref: Params<"checker.get">["ref"], id?: string) {
    const remembered = frozenCheckers.get(ref);
    if (remembered !== undefined) {
      if (id !== undefined && remembered !== `checker:${id}`)
        throw invalid(`Checker detail ID mismatch: ${id}`);
      return remembered;
    }
    const result = await client.call(
      "checker.get",
      { ...fixed, ref, read: info },
      { signal },
    );
    checkVersion(result);
    if (id !== undefined && result.value.id !== id)
      throw invalid(`Checker detail ID mismatch: ${id}`);
    const key = `checker:${result.value.id}`;
    const item = {
      ...result.value,
      kind: "checker" as const,
      key,
      files: fileEntries(result.value.files),
    };
    addEntry(item, ref);
    frozenCheckers.set(ref, key);
    await copyFiles(item, (path) =>
      client.call(
        "checker.get",
        { ...fixed, ref, read: { kind: "file", path } },
        { signal },
      ),
    );
    return key;
  }
  async function template(id: string) {
    const key = `template:${id}`;
    if (entries.has(key)) return;
    const { ref } = byId((templates ??= await templateIndex()), id);
    const result = await client.call(
      "template.get",
      { ...fixed, ref, read: info },
      { signal },
    );
    checkVersion(result);
    if (result.value.id !== id)
      throw invalid(`Template detail ID mismatch: ${id}`);
    const stages: Extract<PresetEntry, { kind: "template" }>["stages"] = [];
    const listed = fileEntries(result.value.files);
    const listedFiles = new Set(listed.map((file) => file.path));
    for (const stage of result.value.stages) {
      const proposer = await role(stage.proposer);
      const gates: (typeof stages)[number]["gates"] = [];
      for (const gate of stage.gates) {
        if (gate.kind === "dependency")
          throw invalid(
            `Nonportable task dependency in ${key}/${stage.stageId}`,
          );
        if (gate.kind === "review")
          gates.push({
            ...gate,
            reviewer:
              gate.reviewer === "user" ? "user" : await role(gate.reviewer),
          });
        else
          gates.push({
            kind: "check",
            checker: await checker(gate.checkerRef),
            params: gate.params,
          });
      }
      const attachments: string[] = [];
      for (const source of stage.contract.attachments) {
        if (!resolveAttachment)
          throw invalid(`No authorized attachment mapping for ${key}`);
        const path = await abortable(signal, () =>
          resolveAttachment(
            {
              squadId,
              bundleCid,
              templateRef: ref,
              source,
              files: structuredClone(result.value.files),
            },
            signal,
          ),
        );
        if (!listedFiles.has(path))
          throw invalid(
            `Attachment mapping not present in fixed file listing for ${key}`,
          );
        attachments.push(path);
      }
      stages.push({
        stageId: stage.stageId,
        proposer,
        gates,
        contract: { text: stage.contract.text, attachments },
      });
    }
    const item = {
      kind: "template" as const,
      key,
      id,
      files: listed,
      stages,
      title: result.value.title,
    };
    addEntry(item, ref);
    await copyFiles(item, (path) =>
      client.call(
        "template.get",
        { ...fixed, ref, read: { kind: "file", path } },
        { signal },
      ),
    );
  }
  for (const selected of selection) {
    if (selected.kind === "role") await role(selected.id);
    else if (selected.kind === "checker") {
      const { ref } = byId((checkers ??= await checkerIndex()), selected.id);
      await checker(ref, selected.id);
    } else if (selected.kind === "template") await template(selected.id);
    else {
      const { path } = selected;
      pathKey(path);
      const key = `wiki:${path}`;
      if (entries.has(key)) continue;
      const { ref } = byId((documents ??= await wikiIndex()), path);
      const document = "document";
      const opened = await client.call(
        "wiki.get",
        { ...fixed, path, range: fileRange },
        { signal },
      );
      try {
        if (opened.meta.ref !== ref)
          throw invalid(`Wiki reference differs from fixed listing: ${path}`);
        const { size } = opened.meta;
        addEntry(
          {
            kind: "wiki",
            key,
            path,
            document,
            files: [{ path: document, size }],
          },
          ref,
        );
        await loadFile(key, document, size, () => Promise.resolve(opened));
      } finally {
        await opened.close();
      }
    }
  }
  const preset: Preset = {
    manifest: { format: 1, entries: [...entries.values()] },
    files,
  };
  const { manifest } = plan(preset, {}, limits);
  cancelled(signal);
  await publish({ manifest, files }, signal);
  return { bundleCid, generation, manifest };
}
