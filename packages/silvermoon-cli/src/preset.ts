import {
  lstat,
  mkdir,
  mkdtemp,
  open,
  readdir,
  realpath,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import {
  basename,
  dirname,
  isAbsolute,
  join,
  relative,
  resolve,
  sep,
} from "node:path";
import { Socket } from "node:net";
import { ClientError } from "@silvermoon-ai/runtime-client";
import type {
  ExportOptions,
  ImportOptions,
  Preset,
  PresetEntry,
  PresetFile,
  PresetLimits,
  RuntimeClient,
} from "@silvermoon-ai/runtime-client";
import { frames, inheritedFrames } from "./frames.js";
import {
  HostError,
  InputError,
  MiB,
  object,
  readInput,
  requestBytes,
  strictJson,
  utf8,
} from "./inputs.js";

export const limits = {
  maxManifestBytes: MiB,
  maxFiles: 1024,
  maxFileBytes: 16 * MiB,
  maxBytes: 64 * MiB,
  maxDepth: 32,
  maxOperations: 128,
  maxRequestBytes: requestBytes,
} satisfies PresetLimits;
export const cidMax = 128;
export const cidPattern = /^[a-zA-Z0-9]{1,128}$/;
const reserved =
  /^(?:con|prn|aux|nul|com[0-9\u00b9\u00b2\u00b3]|lpt[0-9\u00b9\u00b2\u00b3]) *(?:[.]|$)/i;
const partIsSafe = (part: string) =>
  !!part &&
  part !== "." &&
  part !== ".." &&
  !/[<>:"\\|?*\x00-\x1f]/.test(part) &&
  !/[. ]$/.test(part) &&
  !reserved.test(part);
export function pathKey(path: string) {
  if (!path.split("/").every(partIsSafe))
    throw new InputError("Preset 路径不安全。");
  return path.normalize("NFC").toUpperCase();
}

export function openSource(env: NodeJS.ProcessEnv, signal: AbortSignal) {
  if (env.SILVERMOON_SOURCE_FD !== "3")
    throw new HostError("SOURCE_UNAVAILABLE");
  let closeChannel: () => void | Promise<void>;
  let channel: ReturnType<typeof frames>;
  try {
    if (process.platform === "win32") {
      const inherited = inheritedFrames(3);
      channel = inherited.wire;
      closeChannel = inherited.close;
    } else {
      const stream = new Socket({ fd: 3, readable: true, writable: true });
      channel = frames(stream);
      closeChannel = () => {
        stream.destroy();
      };
    }
  } catch {
    throw new HostError("SOURCE_UNAVAILABLE");
  }
  let sequence = 0;
  let closing: Promise<void> | undefined;
  function close() {
    return (closing ??= Promise.resolve().then(closeChannel));
  }
  const abort = () => {
    void close().catch(() => undefined);
  };
  signal.addEventListener("abort", abort, { once: true });
  if (signal.aborted) abort();
  async function ask(fields: Record<string, unknown>) {
    const timer = setTimeout(abort, 30_000).unref();
    try {
      const seq = ++sequence;
      await channel.write({ seq, ...fields });
      const reply = await channel.read();
      if (!object(reply) || reply.seq !== seq || reply.ok !== true)
        throw new HostError("SOURCE_REJECTED");
      return reply.value;
    } catch (error) {
      if (error instanceof HostError) throw error;
      throw new HostError("SOURCE_UNAVAILABLE");
    } finally {
      clearTimeout(timer);
    }
  }
  return {
    async upload(
      kind: PresetEntry["kind"],
      files: ReadonlyMap<string, Uint8Array>,
    ) {
      await ask({
        op: "begin",
        kind,
        files: [...files].map(([path, bytes]) => ({
          path,
          size: bytes.byteLength,
        })),
      });
      let index = 0;
      for (const data of files.values()) {
        for (let offset = 0; offset < data.byteLength; offset += 65_536) {
          const bytes = Buffer.from(
            data.subarray(offset, offset + 65_536),
          ).toString("base64");
          await ask({ op: "chunk", index, bytes });
        }
        index++;
      }
      const value = await ask({ op: "seal" });
      if (
        !object(value) ||
        value.kind !== "cid" ||
        typeof value.cid !== "string" ||
        !cidPattern.test(value.cid)
      )
        throw new HostError("SOURCE_FRAME_INVALID");
      return { kind: "cid" as const, cid: value.cid };
    },
    async attachment(
      input: Parameters<NonNullable<ExportOptions["resolveAttachment"]>>[0],
    ) {
      const value = await ask({ op: "attachment", input });
      if (
        typeof value !== "string" ||
        !input.files.some(
          (entry) => entry.kind === "file" && entry.path === value,
        )
      )
        throw new HostError("ATTACHMENT_UNVERIFIED");
      return value;
    },
    async close(retain = false) {
      try {
        if (!closing) await ask({ op: "release", retain });
      } finally {
        signal.removeEventListener("abort", abort);
        await close();
      }
    },
  };
}

function beneath(root: string, child: string) {
  const rel = relative(root, child);
  return (
    !!rel && rel !== ".." && !rel.startsWith(`..${sep}`) && !isAbsolute(rel)
  );
}

async function load(path: string, signal: AbortSignal): Promise<Preset> {
  const stat = await lstat(path);
  if (!stat.isDirectory() || stat.isSymbolicLink())
    throw new InputError("Preset 必须是非链接目录。");
  const root = await realpath(path);
  const manifest = strictJson(
    utf8(
      await readInput(
        join(root, "manifest.json"),
        limits.maxManifestBytes,
        signal,
      ),
    ),
  );
  if (
    !object(manifest) ||
    !Array.isArray(manifest.entries) ||
    manifest.entries.length > limits.maxOperations
  )
    throw new InputError("Preset 清单格式或条目数不合法。");
  const top = await readdir(root);
  const indexed = top.includes("entries");
  if (
    top.some(
      (name) =>
        !(
          indexed
            ? ["manifest.json", "entries"]
            : ["manifest.json", "roles", "migration-reference"]
        ).includes(name),
    )
  )
    throw new InputError("Preset 根目录含未声明条目或混用布局。");
  async function directory(name: string) {
    signal.throwIfAborted();
    const info = await lstat(name);
    if (
      !info.isDirectory() ||
      info.isSymbolicLink() ||
      !beneath(root, await realpath(name))
    )
      throw new InputError("Preset 目录不能是链接或超出源目录。");
  }
  if (!indexed && top.includes("migration-reference"))
    await directory(join(root, "migration-reference"));
  const container = join(root, indexed ? "entries" : "roles");
  const hasContainer = top.includes(indexed ? "entries" : "roles");
  if (hasContainer) await directory(container);
  const entryDirs = new Map<string, string>();
  const aliases = new Set<string>();
  for (const [index, raw] of manifest.entries.entries()) {
    const entry: unknown = raw;
    if (
      !object(entry) ||
      typeof entry.key !== "string" ||
      !Array.isArray(entry.files)
    )
      throw new InputError("Preset 条目不合法。");
    if (!indexed && entry.kind !== "role") {
      if (entry.files.length)
        throw new InputError("该条目的文件需要 entries 布局。");
      continue;
    }
    const id = indexed ? String(index) : entry.id;
    if (typeof id !== "string" || id.includes("/") || !partIsSafe(id))
      throw new InputError("Preset 条目目录名不合法。");
    const key = pathKey(id);
    if (aliases.has(key)) throw new InputError("Preset 条目目录名冲突。");
    aliases.add(key);
    if (indexed && entry.files.length === 0) continue;
    entryDirs.set(id, entry.key);
  }
  const dirs = hasContainer ? await readdir(container) : [];
  if (dirs.length !== entryDirs.size || dirs.some((dir) => !entryDirs.has(dir)))
    throw new InputError("Preset 目录与清单不一致。");
  const files: PresetFile[] = [];
  let nodes = 0;
  let total = 0;
  async function walk(key: string, dir: string, prefix: string, depth: number) {
    if (depth > limits.maxDepth) throw new InputError("Preset 目录层级超限。");
    await directory(dir);
    const seen = new Set<string>();
    for (const name of await readdir(dir)) {
      if (++nodes > 4096) throw new InputError("Preset 目录节点数超限。");
      const rel = `${prefix}${name}`;
      const folded = pathKey(rel);
      if (seen.has(folded) || /^(\.CHECKERS|ASSET\.JSON)(?:\/|$)/.test(folded))
        throw new InputError("Preset 文件名冲突或使用了保留名。");
      seen.add(folded);
      const full = join(dir, name);
      const info = await lstat(full, { bigint: true });
      if (info.isSymbolicLink()) throw new InputError("Preset 不允许链接。");
      if (info.isDirectory()) {
        await walk(key, full, `${rel}/`, depth + 1);
        continue;
      }
      if (
        !info.isFile() ||
        info.nlink !== 1n ||
        !beneath(root, await realpath(full))
      )
        throw new InputError("Preset 只允许源目录内的普通文件。");
      const size = Number(info.size);
      if (
        size > limits.maxFileBytes ||
        (total += size) > limits.maxBytes ||
        files.length >= limits.maxFiles
      )
        throw new InputError("Preset 文件大小或数量超限。");
      files.push({
        key,
        path: rel,
        kind: "file",
        async *read(active) {
          active.throwIfAborted();
          if (!beneath(root, await realpath(full)))
            throw new InputError("Preset 文件已变更。");
          const again = await lstat(full, { bigint: true });
          if (!again.isFile() || again.isSymbolicLink())
            throw new InputError("Preset 文件已变更。");
          const handle = await open(full, "r");
          try {
            const opened = await handle.stat({ bigint: true });
            if (
              !opened.isFile() ||
              opened.nlink !== 1n ||
              opened.ino !== info.ino ||
              opened.dev !== info.dev ||
              opened.size !== info.size ||
              opened.mtimeNs !== info.mtimeNs
            )
              throw new InputError("Preset 文件已变更。");
            const stream = handle.createReadStream({
              autoClose: false,
              signal: active,
            });
            for await (const chunk of stream as AsyncIterable<Buffer>)
              yield chunk;
            if ((await handle.stat({ bigint: true })).mtimeNs !== info.mtimeNs)
              throw new InputError("Preset 文件已变更。");
          } finally {
            await handle.close();
          }
        },
      });
    }
  }
  for (const [dir, key] of entryDirs)
    await walk(key, join(container, dir), "", 1);
  return { manifest, files };
}

const counts = (entries: readonly Pick<PresetEntry, "kind">[]) => {
  const summary = { role: 0, checker: 0, template: 0, wiki: 0 };
  for (const { kind } of entries) summary[kind]++;
  return summary;
};

export async function presetImport(
  client: RuntimeClient,
  from: string,
  target: ImportOptions["target"],
  source: ReturnType<typeof openSource>,
  signal: AbortSignal,
) {
  let preset: Preset;
  try {
    preset = await load(resolve(from), signal);
  } catch (error) {
    signal.throwIfAborted();
    if (error instanceof InputError) throw error;
    throw new InputError("无法读取合规的 Preset 目录或清单。");
  }
  const schema: PresetEntry["kind"][] = [];
  const result = await client.importPreset({
    target,
    preset,
    limits,
    signal,
    maxSourceCidLength: cidMax,
    async prepareSource({ entry, files }) {
      schema.push(entry.kind);
      const content =
        entry.kind === "wiki"
          ? new Map([["document", files.get(entry.document)!]])
          : new Map([
              ...files,
              ["asset.json", Buffer.from(JSON.stringify(entry))],
            ]);
      try {
        return await source.upload(entry.kind, content);
      } catch (cause) {
        throw new ClientError("transport", "Source upload failed", { cause });
      }
    },
  });
  return { ...result, summary: counts(schema.map((kind) => ({ kind }))) };
}

async function absent(target: string) {
  try {
    await lstat(target);
    throw new HostError("PRESET_OUTPUT_EXISTS");
  } catch (error) {
    if (!(error instanceof Error && "code" in error && error.code === "ENOENT"))
      throw error;
  }
}

export async function presetExport(
  client: Pick<RuntimeClient, "exportPreset">,
  squadId: string,
  selection: ExportOptions["selection"],
  out: string,
  source: () => ReturnType<typeof openSource>,
  signal: AbortSignal,
) {
  const target = resolve(out);
  try {
    await absent(target);
  } catch (cause) {
    throw cause instanceof HostError
      ? cause
      : new HostError("PRESET_OUTPUT_FAILED");
  }
  let summary = counts([]);
  const result = await client.exportPreset({
    squadId,
    selection,
    limits,
    signal,
    async resolveAttachment(input) {
      try {
        return await source().attachment(input);
      } catch (cause) {
        throw new ClientError("transport", "Preset attachment unavailable", {
          cause,
        });
      }
    },
    async publish({ manifest, files }, active) {
      let temp: string | undefined;
      try {
        const parent = dirname(target);
        const info = await lstat(parent);
        if (
          !info.isDirectory() ||
          info.isSymbolicLink() ||
          relative(parent, await realpath(parent))
        )
          throw new HostError("PRESET_OUTPUT_FAILED");
        temp = await mkdtemp(join(parent, `.${basename(target)}-`));
        const destinations = new Map(
          manifest.entries.map((entry, index) => [entry.key, index]),
        );
        for (const file of files) {
          active.throwIfAborted();
          pathKey(file.path);
          const dest = join(
            temp,
            "entries",
            String(destinations.get(file.key)),
            ...file.path.split("/"),
          );
          await mkdir(dirname(dest), { recursive: true, mode: 0o700 });
          const handle = await open(dest, "wx", 0o600);
          try {
            for await (const chunk of file.read(active)) {
              active.throwIfAborted();
              await handle.writeFile(chunk);
            }
          } finally {
            await handle.close();
          }
        }
        await writeFile(
          join(temp, "manifest.json"),
          `${JSON.stringify(manifest, null, 2)}\n`,
          { flag: "wx", mode: 0o600 },
        );
        await absent(target);
        active.throwIfAborted();
        await rename(temp, target);
        temp = undefined;
        summary = counts(manifest.entries);
      } catch (cause) {
        if (active.aborted)
          throw new ClientError("cancelled", "Preset publication cancelled");
        throw new ClientError("transport", "Preset publication failed", {
          cause:
            cause instanceof HostError
              ? cause
              : new HostError("PRESET_OUTPUT_FAILED"),
        });
      } finally {
        if (temp) await rm(temp, { recursive: true, force: true });
      }
    },
  });
  return {
    bundleCid: result.bundleCid,
    generation: result.generation,
    summary,
  };
}
