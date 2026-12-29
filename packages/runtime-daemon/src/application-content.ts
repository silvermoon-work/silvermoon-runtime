import { randomUUID } from "node:crypto";
import { buffer } from "node:stream/consumers";
import type { Call } from "./gateway.js";
import { canonical } from "./gateway.js";
import type { Change, RootClient } from "./private-publisher.js";
import { parseJson } from "./input.js";
import { BusinessError } from "./rpc.js";

type Page = { limit: number; cursor: string | null };
export type FrozenSource = {
  source: { kind: "cid"; cid: string } | { kind: "ipab"; path: string };
  snapshot: string;
  cid: string;
};

const missing = (error: unknown) =>
  error instanceof Error &&
  "code" in error &&
  error.code === "content.notFound";

export function safePath(path: string) {
  if (
    path.length > 4096 ||
    path
      .split("/")
      .some(
        (part) =>
          !part ||
          part === "." ||
          part === ".." ||
          /[<>:"\\|?*\x00-\x1f]|[. ]$/u.test(part) ||
          /^(?:con|prn|aux|nul|com[0-9\u00b9\u00b2\u00b3]|lpt[0-9\u00b9\u00b2\u00b3]) *(?:\.|$)/iu.test(
            part,
          ) ||
          Buffer.byteLength(part) > 255,
      )
  )
    throw new BusinessError("INVALID_ARGUMENT");
  return path;
}

export function safeId(id: string) {
  if (id.includes("/")) throw new BusinessError("INVALID_ARGUMENT");
  return safePath(id);
}

export const compare = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
export const subtree = (path: string, parent: string) =>
  path === parent || path.startsWith(`${parent}/`);

export class Pagination {
  readonly #issued = new Map<
    string,
    { key: string; offset: number; expires: number }
  >();

  page<T>(
    items: readonly T[],
    page: Page,
    call: Call,
    version: unknown,
    slot?: number,
  ) {
    const { request, grant } = call;
    const { page: _page, ...params } =
      request.params as typeof request.params & { page?: Page };
    const key = canonical([
      grant.actor,
      grant.principalId,
      grant.squadIds,
      grant.methods,
      grant.actor === "Worker"
        ? grant.dispatch.dispatchId
        : grant.actor === "Observer"
          ? (grant.taskIds ?? null)
          : null,
      request.method,
      params,
      version,
      slot,
    ]);
    const now = Date.now();
    let offset = 0;
    if (page.cursor !== null) {
      const state = this.#issued.get(page.cursor);
      if (!state || state.key !== key || state.expires <= now)
        throw new BusinessError("CURSOR_STALE");
      offset = state.offset;
    }
    const end = offset + page.limit;
    let next: string | null = null;
    if (end < items.length) {
      if (this.#issued.size >= 4096) {
        const oldest = this.#issued.keys().next();
        if (!oldest.done) this.#issued.delete(oldest.value);
      }
      next = randomUUID();
      this.#issued.set(next, { key, offset: end, expires: now + 300_000 });
    }
    return { items: items.slice(offset, end), next };
  }
}

export class Content {
  #remaining = 20_000;
  #remainingJsonBytes = 32 * 1024 * 1024;
  constructor(
    readonly root: RootClient,
    public cid: string,
    readonly signal: AbortSignal,
  ) {}

  #step(amount = 1) {
    this.signal.throwIfAborted();
    this.#remaining -= amount;
    if (this.#remaining < 0) throw new BusinessError("UNAVAILABLE");
  }

  async stat(path: string, root = this.cid) {
    this.#step();
    try {
      const node = await this.root.content.inspect({ target: { path, root } });
      if (node.rootCid !== root) throw new BusinessError("UNAVAILABLE");
      return { kind: node.node.kind, cid: node.cid };
    } catch (error) {
      if (missing(error)) return null;
      throw error;
    }
  }

  async list(path: string, root = this.cid) {
    const entries = [];
    let after: string | null = null;
    do {
      this.#step();
      const result = await this.root.content.list({
        target: { path, root },
        after,
        limit: 200,
      });
      if (
        result.rootCid !== root ||
        (result.next !== null && result.next === after)
      )
        throw new BusinessError("UNAVAILABLE");
      this.#step(result.entries.length);
      entries.push(...result.entries);
      after = result.next;
    } while (after !== null);
    return entries.sort((a, b) => compare(a.name, b.name));
  }

  async walk(path: string, root = this.cid, recursive = true) {
    type Entry = Awaited<ReturnType<Content["list"]>>[number] & {
      path: string;
    };
    const entries: Entry[] = [];
    const visit = async (directory: string, prefix: string, depth: number) => {
      if (depth > 32) throw new BusinessError("UNAVAILABLE");
      for (const entry of await this.list(directory, root)) {
        safeId(entry.name);
        const relative = `${prefix}${entry.name}`;
        entries.push({ ...entry, path: relative });
        if (recursive && entry.kind === "directory")
          await visit(
            `${directory === "/" ? "" : directory}/${entry.name}`,
            `${relative}/`,
            depth + 1,
          );
      }
    };
    await visit(path, "", 0);
    return entries;
  }

  async json(
    path: string,
    root = this.cid,
    maxBytes = 1_048_576,
  ): Promise<unknown> {
    this.#step();
    const file = await this.root.downloadFile({ target: { path, root } });
    try {
      if (
        file.rootCid !== root ||
        file.status !== 200 ||
        file.contentLength > maxBytes ||
        file.contentLength > this.#remainingJsonBytes
      )
        throw new BusinessError("UNAVAILABLE");
      this.#remainingJsonBytes -= file.contentLength;
      return parseJson(await buffer(file.stream));
    } finally {
      file.stream.destroy();
    }
  }

  async write(changes: Change[]) {
    if (!changes.length) return;
    this.#step(changes.length);
    try {
      const next = await this.root.content.commit({
        expectedHead: this.cid,
        changes,
      });
      if (next.previousHead !== this.cid)
        throw new BusinessError("UNAVAILABLE");
      this.cid = next.headCid;
    } catch (error) {
      if (
        error instanceof Error &&
        "code" in error &&
        error.code === "content.pathConflict"
      )
        throw new BusinessError("STALE");
      throw error;
    }
  }

  async upload(value: unknown) {
    this.#step();
    return (await this.root.uploadFile(Buffer.from(JSON.stringify(value)))).cid;
  }

  async preserve(path: string, cid: string) {
    const prior = await this.stat(path);
    if (!prior) await this.write([bind(path, cid)]);
    else if (prior.cid !== cid) throw new BusinessError("UNAVAILABLE");
  }
}

const expect = (cid?: string) =>
  cid === undefined
    ? { kind: "absent" as const }
    : { kind: "equal" as const, cid };
export const bind = (path: string, cid: string, prior?: string): Change => ({
  kind: "bind",
  path,
  cid,
  expect: expect(prior),
});
export const remove = (path: string, cid: string): Change => ({
  kind: "remove",
  path,
  expect: expect(cid),
});
