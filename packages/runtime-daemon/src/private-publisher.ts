import { createHash } from "node:crypto";
import type { Readable } from "node:stream";
import { connectPublicationHome } from "./managed-host.js";
import type { PrivatePublicationHost } from "./publication.js";
import type { Pair } from "./publication-store.js";
import { BusinessError } from "./rpc.js";

type Target = { path: string; root: string | null };
type Condition = { kind: "any" | "absent" } | { kind: "equal"; cid: string };
export type Change = { path: string; expect: Condition } & (
  { kind: "bind"; cid: string } | { kind: "remove" }
);
type NodeKind = "block" | "file" | "directory" | "bundle";
export type RootClient = {
  content: {
    snapshot(): Promise<{ headCid: string; cursor: string }>;
    inspect(input: { target: Target }): Promise<{
      cid: string;
      rootCid: string;
      node: { kind: NodeKind };
    }>;
    list(input: {
      target: Target;
      after: string | null;
      limit: number;
    }): Promise<{
      cid: string;
      rootCid: string;
      entries: { name: string; cid: string; kind: NodeKind }[];
      next: string | null;
    }>;
    probe(input: { cids: string[] }): Promise<{ states: string[] }>;
    commit(input: { expectedHead: string | null; changes: Change[] }): Promise<{
      headCid: string;
      previousHead: string;
      cursor: string;
    }>;
  };
  uploadFile(
    bytes: Uint8Array,
  ): Promise<{ cid: string; protectedUntil: string }>;
  uploadCar(
    bytes: Uint8Array | Readable,
  ): Promise<{ cid: string; protectedUntil: string }>;
  downloadCar(input: {
    target: Target;
  }): Promise<{ rootCid: string; nodeCid: string; stream: Readable }>;
  downloadFile(input: {
    target: Target;
    range?: { start: number; end: number };
    signal?: AbortSignal;
  }): Promise<{
    rootCid: string;
    nodeCid: string;
    stream: Readable;
    status: 200 | 206;
    contentLength: number;
  }>;
};
export type Draft = {
  client: RootClient;
  release(): Promise<void>;
  renew(ttlMs: number): Promise<{ expiresAt: string }>;
};

const code = (error: unknown) =>
  error instanceof Error && "code" in error ? error.code : undefined;
const condition = (cid: string | null): Condition =>
  cid === null ? { kind: "absent" } : { kind: "equal", cid };
const bind = (path: string, cid: string, old: string | null): Change => ({
  path,
  kind: "bind",
  cid,
  expect: condition(old),
});

function segment(id: string) {
  if (
    !id ||
    id.length > 200 ||
    !/^[a-zA-Z0-9._-]+$/.test(id) ||
    id === "." ||
    id === ".."
  )
    throw new BusinessError("INVALID_ARGUMENT");
  return id;
}

// CARv1 containing a DAG-PB UnixFS empty directory.
export function emptyDirectoryCar() {
  const block = Buffer.from([0x0a, 0x02, 0x08, 0x01]);
  const cid = Buffer.concat([
    Buffer.from([1, 0x70, 0x12, 0x20]),
    createHash("sha256").update(block).digest(),
  ]);
  const header = Buffer.concat([
    Buffer.from("a265726f6f747381d82a582500", "hex"),
    cid,
    Buffer.from("6776657273696f6e01", "hex"),
  ]);
  return Buffer.concat([
    Buffer.from([header.length]),
    header,
    Buffer.from([cid.length + block.length]),
    cid,
    block,
  ]);
}

export async function openPrivatePublisher(
  input: Parameters<typeof connectPublicationHome>[0],
) {
  const route = await connectPublicationHome(input);
  try {
    const { identity, snapshot, content: privateContent } = route;
    const homePath = `/homes/${segment(identity.homeId)}`;
    const business = (scope: string) => `${homePath}/squads/${segment(scope)}`;
    const control = (scope: string) => `${homePath}/control/${segment(scope)}`;
    const fence = (scope: string) => `${control(scope)}/fence`;
    const pin = (scope: string, attempt: string) =>
      `${control(scope)}/pins/${segment(attempt)}`;
    async function at(path: string, root: string) {
      try {
        const item = await privateContent.content.inspect({
          target: { path, root },
        });
        if (item.rootCid !== root) throw new Error("PRIVATE_SNAPSHOT_MISMATCH");
        return item.cid;
      } catch (error) {
        if (code(error) === "content.notFound") return null;
        throw error;
      }
    }
    let tail = Promise.resolve();
    const commit = (changes: Change[], expectedHead: string | null = null) => {
      const next = tail.then(async () => {
        const head = await snapshot();
        try {
          await route.commit({ expectedHead: expectedHead ?? head, changes });
          return true;
        } catch (error) {
          if (
            code(error) === "content.pathConflict" ||
            code(error) === "content.headConflict"
          )
            return false;
          throw error;
        }
      });
      tail = next.then(
        () => undefined,
        () => undefined,
      );
      return next;
    };
    async function verify(probe?: "temporary-root") {
      const head = await snapshot();
      if (probe === "temporary-root") {
        const draft = await privateContent.createTemporaryRoot({
          cid: head,
          ttlMs: 300_000,
        });
        await draft.release();
        route.assertActive();
      }
    }
    const publisher = {
      identity,
      verify,
      assertActive: route.assertActive,
      revoked: route.revoked,
      async pair(scope: string, root?: string) {
        root ??= await route.head();
        const [official, token] = await Promise.all([
          at(business(scope), root),
          at(fence(scope), root),
        ]);
        return { root: official, fence: token };
      },
      async token(value: string) {
        await verify();
        return (await privateContent.uploadFile(Buffer.from(value))).cid;
      },
      async protect(scope: string, attempt: string, candidate: string) {
        const path = pin(scope, attempt);
        if (
          !(await commit([bind(path, candidate, null)])) &&
          (await at(path, await route.head())) !== candidate
        )
          throw new Error("CANDIDATE_PROTECTION_CONFLICT");
      },
      async protected(scope: string, attempt: string, candidate: string) {
        return (
          (await at(pin(scope, attempt), await route.head())) === candidate
        );
      },
      async complete(candidate: string) {
        return (
          (await privateContent.content.probe({ cids: [candidate] }))
            .states[0] === "complete"
        );
      },
      async unprotect(scope: string, attempt: string, candidate: string) {
        const path = pin(scope, attempt);
        if (
          !(await commit([
            { kind: "remove", path, expect: condition(candidate) },
          ])) &&
          (await at(path, await route.head())) !== null
        )
          throw new Error("CANDIDATE_UNPROTECT_CONFLICT");
      },
      publish(scope: string, before: Pair, after: Pair) {
        if (!after.root || !after.fence)
          throw new Error("INVALID_PUBLICATION_PAIR");
        return commit([
          bind(business(scope), after.root, before.root),
          bind(fence(scope), after.fence, before.fence),
        ]);
      },
      async cancel(scope: string, before: Pair, after: string) {
        const head = await route.head();
        const [root, token] = await Promise.all([
          at(business(scope), head),
          at(fence(scope), head),
        ]);
        if (root !== before.root || token !== before.fence)
          return { root, fence: token };
        return commit([bind(fence(scope), after, before.fence)], head);
      },
      stop: route.stop,
      homePath,
      snapshot,
      resolve: at,
      readFile: (root: string, path: string) =>
        privateContent.downloadFile({ target: { root, path } }),
      reader(root: string): RootClient {
        const target = ({ path }: Target) => ({ root, path });
        const deny = () => Promise.reject(new BusinessError("FORBIDDEN"));
        return {
          content: {
            snapshot: async () => ({ headCid: root, cursor: root }),
            inspect: ({ target: path }) =>
              privateContent.content.inspect({ target: target(path) }),
            list: (input) =>
              privateContent.content.list({
                ...input,
                target: target(input.target),
              }),
            probe: deny,
            commit: deny,
          },
          downloadFile: ({ target: path, ...options }) =>
            privateContent.downloadFile({ ...options, target: target(path) }),
          downloadCar: deny,
          uploadFile: deny,
          uploadCar: deny,
        };
      },
      async list(root: string, path = "/", expected = root) {
        const entries = [];
        const seen = new Set<string>();
        let after: string | null = null;
        do {
          const page = await privateContent.content.list({
            target: { root, path },
            after,
            limit: 200,
          });
          if (
            page.rootCid !== root ||
            page.cid !== expected ||
            (page.next !== null && seen.has(page.next))
          )
            throw new Error("INVALID_PRIVATE_PAGE");
          entries.push(...page.entries);
          after = page.next;
          if (after !== null) seen.add(after);
        } while (after !== null);
        return entries;
      },
      async pins(scope: string): Promise<{ name: string; cid: string }[]> {
        const cid = await at(`${control(scope)}/pins`, await route.head());
        return cid === null ? [] : publisher.list(cid);
      },
      async importSource(cid: string, draft: RootClient) {
        await verify();
        const source = await privateContent.downloadCar({
          target: { root: cid, path: "/" },
        });
        try {
          if (
            source.rootCid !== cid ||
            source.nodeCid !== cid ||
            (await draft.uploadCar(source.stream)).cid !== cid
          )
            throw new BusinessError("UNAVAILABLE");
        } finally {
          source.stream.destroy();
        }
      },
      async draft(base: string | null) {
        await verify();
        const ttlMs = 300_000;
        const cid =
          base ?? (await privateContent.uploadCar(emptyDirectoryCar())).cid;
        if (base === null) await verify();
        const draft = await privateContent.createTemporaryRoot({ cid, ttlMs });
        let valid = true;
        let renewal: Promise<unknown> | undefined;
        const timer = setInterval(() => {
          if (renewal || !valid) return;
          renewal = verify()
            .then(() => draft.renew(ttlMs))
            .catch(() => {
              valid = false;
              input.report("DEPENDENCY_FAILURE");
            })
            .finally(() => {
              renewal = undefined;
            });
        }, ttlMs / 2).unref();
        return {
          client: {
            downloadCar: (input) => draft.client.downloadCar(input),
            downloadFile: (input) => draft.client.downloadFile(input),
            content: {
              snapshot: () => draft.client.content.snapshot(),
              inspect: (input) => draft.client.content.inspect(input),
              list: (input) => draft.client.content.list(input),
              probe: (input) => draft.client.content.probe(input),
              async commit(change) {
                await verify();
                return draft.client.content.commit(change);
              },
            },
            async uploadFile(bytes) {
              await verify();
              return draft.client.uploadFile(bytes);
            },
            async uploadCar(bytes) {
              await verify();
              return draft.client.uploadCar(bytes);
            },
          } satisfies RootClient,
          async candidate() {
            if (!valid) throw new BusinessError("UNAVAILABLE");
            await verify();
            return (await draft.client.content.snapshot()).headCid;
          },
          async release() {
            clearInterval(timer);
            await renewal;
            await draft.release();
          },
        };
      },
    } satisfies PrivatePublicationHost & Record<string, unknown>;
    return publisher;
  } catch (error) {
    input.report("DEPENDENCY_FAILURE");
    await route.stop().catch(() => input.report("DEPENDENCY_FAILURE"));
    if (error instanceof BusinessError) throw error;
    throw new BusinessError("UNAVAILABLE");
  }
}
