import { emptyDirectoryCar } from "../../packages/runtime-daemon/dist/private-publisher.js";
import { BusinessError } from "../../packages/runtime-daemon/dist/rpc.js";
import { memoryPublisher } from "./memory.mjs";

const deny = async () => {
  throw new BusinessError("FORBIDDEN");
};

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
