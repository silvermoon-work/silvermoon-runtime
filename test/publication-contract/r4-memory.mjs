import { emptyDirectoryCar } from "../../packages/runtime-daemon/dist/private-publisher.js";
import { BusinessError } from "../../packages/runtime-daemon/dist/rpc.js";
import { memoryPublisher } from "./memory.mjs";

const deny = async () => {
  throw new BusinessError("FORBIDDEN");
};

export function withMemoryStaging(host, hasStaged) {
  return {
    ...host,
    async draft(base) {
      const draft = await host.draft(base);
      const client = draft.client;
      return {
        ...draft,
        // The CID names a shared immutable memory tree; no actual CAR is transferred.
        client: {
          ...client,
          async downloadCar(input) {
            const { root, path } = input.target;
            if (path !== "/" || !hasStaged(root))
              return client.downloadCar(input);
            assert.equal(await draft.candidate(), root);
            return {
              rootCid: root,
              nodeCid: root,
              stream: Readable.from([Buffer.from(root)]),
            };
          },
          async uploadCar(input) {
            if (!(input instanceof Readable)) return client.uploadCar(input);
            const raw = Buffer.concat(await input.toArray());
            const cid = raw.toString();
            if (!hasStaged(cid)) return client.uploadCar(raw);
            const node = await client.content.inspect({
              target: { root: cid, path: "/" },
            });
            assert.equal(node.cid, cid);
            return { cid };
          },
        },
      };
    },
  };
}

export function managedMemoryPublisher(root) {
  const snapshot = async () => (await root.content.snapshot()).headCid;
  const readFile = (cid, path) =>
    root.downloadFile({ target: { root: cid, path } });
  async function resolve(path, cid) {
    try {
      return (await root.content.inspect({ target: { root: cid, path } })).cid;
    } catch (error) {
      if (error.code !== "content.notFound") throw error;
      return null;
    }
  }
  return {
    ...memoryPublisher(root),
    identity: {
      owner: "runtime",
      homeId: "contract",
      deviceId: "memory-contract",
      rootId: "memory-private-root",
    },
    snapshot,
    resolve,
    readFile,
    async list(cid) {
      const entries = [];
      let after = null;
      do {
        const page = await root.content.list({
          target: { root: cid, path: "/" },
          after,
          limit: 200,
        });
        entries.push(...page.entries);
        after = page.next;
      } while (after !== null);
      return entries;
    },
    reader(cid) {
      const fixed = ({ path }) => ({ path, root: cid });
      return {
        content: {
          snapshot: async () => ({ headCid: cid, cursor: cid }),
          inspect: ({ target }) =>
            root.content.inspect({ target: fixed(target) }),
          list: (input) =>
            root.content.list({ ...input, target: fixed(input.target) }),
          commit: deny,
          probe: deny,
        },
        downloadFile: ({ target, ...options }) =>
          root.downloadFile({ ...options, target: fixed(target) }),
        downloadCar: deny,
        uploadCar: deny,
        uploadFile: deny,
      };
    },
    async importSource(cid, draft) {
      // Memory drafts share immutable nodes; only the real suite transfers CAR bytes.
      if (
        (await draft.content.inspect({ target: { root: cid, path: "/" } }))
          .cid !== cid
      )
        throw new BusinessError("UNAVAILABLE");
    },
    async draft(base) {
      const cid = base ?? (await root.uploadCar(emptyDirectoryCar())).cid;
      const draft = await root.createTemporaryRoot({ cid, ttlMs: 300_000 });
      return {
        client: draft.client,
        candidate: async () => (await draft.client.content.snapshot()).headCid,
        release: draft.release,
      };
    },
  };
}
import assert from "node:assert/strict";
import { Readable } from "node:stream";
