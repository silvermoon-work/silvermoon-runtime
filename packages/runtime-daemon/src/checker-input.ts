import { createHash } from "node:crypto";
import { compare, Content, safePath } from "./application-content.js";
import { parseJson } from "./input.js";
import type { RootClient } from "./private-publisher.js";
import { BusinessError, record } from "./rpc.js";

type FrozenTree = { path: string; cid: string };
export type CheckerTrees = { checker: FrozenTree; artifact: FrozenTree };
type File = { path: string; kind: "file"; bytes: Buffer; digest: string };
const maxCheckerBytes = 1024 * 1024;
const maxArtifactBytes = 4 * 1024 * 1024;
const sha = (bytes: Uint8Array | string) =>
  createHash("sha256").update(bytes).digest("hex");
const invalid = (): never => {
  throw new BusinessError("UNAVAILABLE");
};
const file = (path: string, bytes: Buffer): File => ({
  path,
  kind: "file",
  bytes,
  digest: sha(bytes),
});

export function fileDigest(files: readonly Pick<File, "path" | "digest">[]) {
  return sha(
    JSON.stringify(
      [...files]
        .sort((a, b) => compare(a.path, b.path))
        .map(({ path, digest }) => [path, digest]),
    ),
  );
}

async function tree(content: Content, { path, cid }: FrozenTree) {
  const absolute = `/${safePath(path)}`;
  const node = await content.stat(absolute);
  if (
    !node ||
    node.cid !== cid ||
    (node.kind !== "bundle" && node.kind !== "directory")
  )
    return invalid();
  const entries = await content.walk(absolute);
  if (
    entries.length > 1024 ||
    new Set(entries.map(({ path }) => path)).size !== entries.length ||
    entries.some(({ kind }) => kind !== "file" && kind !== "directory")
  )
    return invalid();
  return { absolute, files: entries.filter(({ kind }) => kind === "file") };
}

async function readFile(
  content: Content,
  absolute: string,
  entry: { path: string; cid: string },
  limit: number,
) {
  const { root, cid, signal } = content;
  signal.throwIfAborted();
  const rootFile = await root.downloadFile({
    target: { root: cid, path: `${absolute}/${entry.path}` },
    signal,
  });
  try {
    const length = rootFile.contentLength;
    if (
      rootFile.rootCid !== cid ||
      rootFile.nodeCid !== entry.cid ||
      rootFile.status !== 200 ||
      !Number.isSafeInteger(length) ||
      length < 0 ||
      length > limit
    )
      return invalid();
    const bytes = Buffer.alloc(length);
    let offset = 0;
    for await (const chunk of rootFile.stream) {
      signal.throwIfAborted();
      if (!(chunk instanceof Uint8Array) || offset + chunk.length > length)
        return invalid();
      bytes.set(chunk, offset);
      offset += chunk.length;
    }
    return offset === length ? bytes : invalid();
  } finally {
    rootFile.stream.destroy();
  }
}

export async function readCheckerInput(
  root: RootClient,
  rootCid: string,
  source: CheckerTrees,
  signal: AbortSignal,
) {
  const content = new Content(root, rootCid, signal);
  const bundle = await tree(content, source.checker);
  const metadata = bundle.files.find(({ path }) => path === "asset.json");
  if (!metadata) return invalid();
  const raw = await readFile(content, bundle.absolute, metadata, 64 * 1024);
  const manifest = parseJson(raw);
  if (
    !record(manifest) ||
    manifest.kind !== "checker" ||
    manifest.id !== source.checker.path.split("/").at(-2) ||
    typeof manifest.entry !== "string" ||
    !Array.isArray(manifest.files) ||
    !Array.isArray(manifest.parameters)
  )
    return invalid();
  const declared = new Map<string, number>();
  for (const entry of manifest.files) {
    if (
      !record(entry) ||
      typeof entry.path !== "string" ||
      declared.has(safePath(entry.path)) ||
      entry.path === "asset.json" ||
      entry.path === "checker.json" ||
      typeof entry.size !== "number" ||
      !Number.isSafeInteger(entry.size) ||
      entry.size < 0
    )
      return invalid();
    declared.set(entry.path, entry.size);
  }
  if (
    !declared.has(manifest.entry) ||
    declared.size !== bundle.files.length - 1
  )
    return invalid();
  const parameters = new Map<
    string,
    { type: "string" | "boolean" | "number"; required: false }
  >();
  for (const parameter of manifest.parameters) {
    if (
      !record(parameter) ||
      typeof parameter.id !== "string" ||
      !parameter.id.trim() ||
      (parameter.type !== "boolean" &&
        parameter.type !== "string" &&
        parameter.type !== "number") ||
      parameters.has(parameter.id)
    )
      return invalid();
    parameters.set(parameter.id, { type: parameter.type, required: false });
  }
  const checker = [
    file(
      "checker.json",
      Buffer.from(
        JSON.stringify({
          version: 1,
          entry: manifest.entry,
          parameters: Object.fromEntries(parameters),
        }),
      ),
    ),
  ];
  let remaining = maxCheckerBytes - checker[0]!.bytes.length;
  for (const entry of bundle.files) {
    if (entry === metadata) continue;
    const size = declared.get(entry.path);
    if (size === undefined || size > remaining) return invalid();
    const bytes = await readFile(content, bundle.absolute, entry, size);
    if (bytes.length !== size) return invalid();
    remaining -= size;
    checker.push(file(entry.path, bytes));
  }
  const artifact = await tree(content, source.artifact);
  const input: File[] = [];
  remaining = maxArtifactBytes;
  for (const entry of artifact.files) {
    const bytes = await readFile(content, artifact.absolute, entry, remaining);
    remaining -= bytes.length;
    input.push(file(entry.path, bytes));
  }
  return {
    checker,
    checkerRef: fileDigest(checker),
    input,
    artifactDigest: fileDigest(input),
  };
}
