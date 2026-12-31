import { createHash, randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { BusinessError } from "../../packages/runtime-daemon/dist/rpc.js";
import { makeFixture } from "./fixture.mjs";
import { coreBundle, emptyDirectory, fileCids, treeCids } from "./samples.mjs";

const absent = { kind: "absent" };
const reset = Symbol("reset cursor epoch");
const rawCodec = [0x55];
const dagJsonCodec = [0xa9, 0x02];
const expect = (cid) => (cid === null ? absent : { kind: "equal", cid });
const bind = (path, cid, old) => ({
  kind: "bind",
  path,
  cid,
  expect: expect(old),
});
const sorted = (entries) =>
  [...entries].sort(([a], [b]) =>
    Buffer.compare(Buffer.from(a), Buffer.from(b)),
  );

function cid(codec, bytes) {
  const alphabet = "abcdefghijklmnopqrstuvwxyz234567";
  const digest = Buffer.concat([
    Buffer.from([1, ...codec, 0x12, 0x20]),
    createHash("sha256").update(bytes).digest(),
  ]);
  let value = 0;
  let bits = 0;
  let encoded = "b";
  for (const byte of digest) {
    value = (value << 8) | byte;
    bits += 8;
    while (bits >= 5) encoded += alphabet[(value >>> (bits -= 5)) & 31];
  }
  if (bits) encoded += alphabet[(value << (5 - bits)) & 31];
  return encoded;
}

function fail(code) {
  throw Object.assign(new Error(code), { code });
}

function segments(path) {
  if (path === "/") return [];
  const parts = path.slice(1).split("/");
  if (!path.startsWith("/") || parts.some((s) => !s || s === "." || s === ".."))
    fail("protocol.invalidRequest");
  return parts;
}

function ttl(value = 300_000) {
  if (!Number.isInteger(value) || value < 1000 || value > 900_000)
    fail("protocol.invalidRequest");
  return value;
}

export function memoryRoot(clock, carFixtures = []) {
  const empty = emptyDirectory.root;
  const nodes = new Map([[empty, { kind: "directory", entries: new Map() }]]);
  const samples = new Map([
    [empty, { bytes: Buffer.from(emptyDirectory.carHex, "hex"), tree: [] }],
  ]);
  // Only pre-characterized CARs are supported; edited trees are not serialized.
  for (const { root, bytes, tree } of carFixtures) {
    samples.set(root, {
      bytes: Buffer.from(bytes),
      tree: tree.map(([id, node]) => [
        id,
        {
          kind: node.kind,
          ...(node.entries ? { entries: new Map(node.entries) } : {}),
          ...(node.bytes ? { bytes: Buffer.from(node.bytes) } : {}),
        },
      ]),
    });
  }
  const protectedUntil = () => new Date(clock.now() + 1_800_000).toISOString();
  const nodeAt = (id, table) => {
    const node = table.get(id) ?? nodes.get(id);
    if (!node) fail("content.notFound");
    return node;
  };
  function lookup(root, path, table = nodes) {
    let id = root;
    for (const part of path) {
      id = nodeAt(id, table).entries?.get(part);
      if (!id) return null;
    }
    return id;
  }
  function update(old, path, next, staged) {
    const [part, ...rest] = path;
    const node = nodeAt(old, staged);
    if (node.kind !== "directory") fail("content.pathConflict");
    const entries = new Map(node.entries);
    const prior = entries.get(part);
    const replacement = rest.length
      ? update(prior ?? empty, rest, next, staged)
      : next;
    if (replacement) entries.set(part, replacement);
    else entries.delete(part);
    const key = JSON.stringify(sorted(entries));
    const id = entries.size
      ? (treeCids.get(key) ?? cid(dagJsonCodec, Buffer.from(key)))
      : empty;
    staged.set(id, { kind: "directory", entries });
    return id;
  }

  function makeRoot(initial, alive) {
    let headCid = initial;
    let epoch = randomUUID();
    let revision = 0;
    const cursor = () => `${epoch}:${revision}`;
    function locate({ root, path }) {
      alive();
      const rootCid = root ?? headCid;
      const id = lookup(rootCid, segments(path));
      return { rootCid, cid: id, node: nodeAt(id, nodes) };
    }
    return {
      [reset]() {
        epoch = randomUUID();
        revision = 0;
      },
      content: {
        async snapshot() {
          alive();
          return { headCid, cursor: cursor() };
        },
        async inspect({ target }) {
          const item = locate(target);
          return {
            ...item,
            node: {
              kind: item.node.kind,
              ...(item.node.kind === "file"
                ? { size: String(item.node.bytes.length) }
                : {}),
            },
          };
        },
        async list({ target, after, limit }) {
          const item = locate(target);
          if (!item.node.entries) fail("content.notDirectory");
          const entries = sorted(item.node.entries)
            .filter(
              ([name]) =>
                after === null ||
                Buffer.compare(Buffer.from(name), Buffer.from(after)) > 0,
            )
            .map(([name, id]) => ({
              name,
              cid: id,
              kind: nodeAt(id, nodes).kind,
            }));
          const page = entries.slice(0, limit);
          return {
            cid: item.cid,
            rootCid: item.rootCid,
            entries: page,
            next: entries.length > limit ? page.at(-1).name : null,
          };
        },
        async probe({ cids }) {
          alive();
          return {
            states: cids.map((id) => (nodes.has(id) ? "complete" : "missing")),
          };
        },
        async commit({ expectedHead, changes }) {
          alive();
          const previousHead = headCid;
          if (expectedHead !== null && expectedHead !== previousHead)
            fail("content.headConflict");
          const staged = new Map();
          let next = headCid;
          for (const change of changes) {
            const path = segments(change.path);
            if (!path.length) fail("protocol.invalidRequest");
            const old = lookup(next, path, staged);
            if (
              (change.expect.kind === "absent" && old !== null) ||
              (change.expect.kind === "equal" && old !== change.expect.cid)
            )
              fail("content.pathConflict");
            if (
              change.kind === "bind" &&
              !nodes.has(change.cid) &&
              !staged.has(change.cid)
            )
              fail("content.notFound");
            if (change.kind === "remove" && old === null) continue;
            next = update(
              next,
              path,
              change.kind === "bind" ? change.cid : null,
              staged,
            );
          }
          for (const [id, node] of staged) nodes.set(id, node);
          if (next !== headCid) revision++;
          headCid = next;
          return { previousHead, headCid, cursor: cursor() };
        },
      },
      async uploadFile(source) {
        alive();
        const bytes = Buffer.from(source);
        const key = bytes.toString("utf8");
        const id =
          (bytes.equals(Buffer.from(key)) && fileCids.get(key)) ||
          cid(rawCodec, bytes);
        nodes.set(id, { kind: "file", bytes });
        return { cid: id, protectedUntil: protectedUntil() };
      },
      async uploadCar(source) {
        alive();
        const bytes =
          source instanceof Readable
            ? Buffer.concat(await source.toArray())
            : Buffer.from(source);
        alive();
        for (const [id, sample] of samples) {
          if (!sample.bytes.equals(bytes)) continue;
          for (const [key, node] of sample.tree) nodes.set(key, node);
          return { cid: id, protectedUntil: protectedUntil() };
        }
        throw new Error("Uncharacterized CAR fixture");
      },
      async downloadCar({ target }) {
        const { rootCid, cid: nodeCid } = locate(target);
        const car = samples.get(nodeCid);
        if (!car) throw new Error("Uncharacterized CAR fixture");
        return {
          rootCid,
          nodeCid,
          stream: Readable.from([Buffer.from(car.bytes)]),
        };
      },
      async downloadFile({ target, range, signal }) {
        if (signal?.aborted) fail("ABORT_ERR");
        const { rootCid, cid: nodeCid, node } = locate(target);
        if (!node.bytes) fail("content.wrongKind");
        if (range && (range.start < 0 || range.end < range.start))
          fail("protocol.invalidRange");
        if (range && range.start >= node.bytes.length)
          fail("content.unsatisfiedRange");
        const bytes = Buffer.from(
          range ? node.bytes.subarray(range.start, range.end + 1) : node.bytes,
        );
        return {
          rootCid,
          nodeCid,
          stream: Readable.from([bytes], { signal }),
          status: range ? 206 : 200,
          contentLength: bytes.length,
        };
      },
    };
  }

  return {
    ...makeRoot(empty, () => {}),
    async createTemporaryRoot({ cid, ttlMs }) {
      const base = cid === null ? empty : cid;
      nodeAt(base, nodes);
      let end = clock.now() + ttl(ttlMs);
      let released = false;
      function alive() {
        if (released || clock.now() >= end) fail("temporaryRoot.gone");
      }
      return {
        client: makeRoot(base, alive),
        async renew(ttlMs) {
          alive();
          end = Math.max(end, clock.now() + ttl(ttlMs));
          return { expiresAt: new Date(end).toISOString() };
        },
        async release() {
          released = true;
        },
      };
    },
  };
}

export function memoryPublisher(root) {
  const segment = (value) => {
    if (
      !/^[a-zA-Z0-9._-]{1,200}$/.test(value) ||
      value === "." ||
      value === ".."
    )
      throw new BusinessError("INVALID_ARGUMENT");
    return value;
  };
  const control = (scope) => `/homes/contract/control/${segment(scope)}`;
  const official = (scope) => `/homes/contract/squads/${segment(scope)}`;
  const fence = (scope) => `${control(scope)}/fence`;
  const pin = (scope, attempt) => `${control(scope)}/pins/${segment(attempt)}`;
  const head = async () => (await root.content.snapshot()).headCid;
  async function at(path, id) {
    try {
      return (await root.content.inspect({ target: { path, root: id } })).cid;
    } catch (error) {
      if (error.code !== "content.notFound") throw error;
      return null;
    }
  }
  const pairAt = async (scope, id) => ({
    root: await at(official(scope), id),
    fence: await at(fence(scope), id),
  });
  let tail = Promise.resolve();
  function commit(changes, expectedHead) {
    const next = tail.then(async () => {
      const base = expectedHead ?? (await head());
      try {
        await root.content.commit({ changes, expectedHead: base });
        return true;
      } catch (error) {
        if (
          error.code === "content.pathConflict" ||
          error.code === "content.headConflict"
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
  }
  return {
    async verify(probe) {
      await head();
      if (probe === "temporary-root") {
        await (
          await root.createTemporaryRoot({ cid: null, ttlMs: 300_000 })
        ).release();
      }
    },
    async pair(scope) {
      return pairAt(scope, await head());
    },
    async token(value) {
      return (await root.uploadFile(Buffer.from(value))).cid;
    },
    async pins(scope) {
      const path = `${control(scope)}/pins`;
      const id = await at(path, await head());
      if (id === null) return [];
      const result = [];
      let after = null;
      do {
        const page = await root.content.list({
          target: { root: id, path: "/" },
          after,
          limit: 200,
        });
        result.push(...page.entries);
        after = page.next;
      } while (after !== null);
      return result;
    },
    async protected(scope, attempt, candidate) {
      return (await at(pin(scope, attempt), await head())) === candidate;
    },
    async complete(candidate) {
      return (
        (await root.content.probe({ cids: [candidate] })).states[0] ===
        "complete"
      );
    },
    async protect(scope, attempt, candidate) {
      const path = pin(scope, attempt);
      if (
        !(await commit([bind(path, candidate, null)])) &&
        (await at(path, await head())) !== candidate
      )
        throw new Error("CANDIDATE_PROTECTION_CONFLICT");
    },
    async unprotect(scope, attempt, candidate) {
      const path = pin(scope, attempt);
      if (
        !(await commit([
          { kind: "remove", path, expect: expect(candidate) },
        ])) &&
        (await at(path, await head())) !== null
      )
        throw new Error("CANDIDATE_UNPROTECT_CONFLICT");
    },
    async publish(scope, before, after) {
      if (!after.root || !after.fence)
        throw new Error("INVALID_PUBLICATION_PAIR");
      return commit([
        bind(official(scope), after.root, before.root),
        bind(fence(scope), after.fence, before.fence),
      ]);
    },
    async cancel(scope, before, after) {
      const id = await head();
      const pair = await pairAt(scope, id);
      if (pair.root !== before.root || pair.fence !== before.fence) return pair;
      return commit([bind(fence(scope), after, before.fence)], id);
    },
    async stop() {},
  };
}

export function memoryFactory() {
  let now = Date.UTC(2026, 0, 1);
  const clock = {
    wallTolerance: 0,
    now: () => now,
    reach(timestamp) {
      if (timestamp < now) throw new Error("Memory clock cannot go backwards");
      now = timestamp;
    },
    before(timestamp) {
      clock.reach(timestamp - 1);
    },
  };
  const raw = memoryRoot(clock, [
    {
      root: coreBundle.root,
      bytes: Buffer.from(coreBundle.carHex, "hex"),
      tree: [
        [
          coreBundle.root,
          { kind: "directory", entries: [["squad.json", coreBundle.file]] },
        ],
        [
          coreBundle.file,
          { kind: "file", bytes: Buffer.from(coreBundle.text) },
        ],
      ],
    },
  ]);
  return makeFixture({
    clock,
    async connect({ initialize, wrapRoot }) {
      if (!initialize) raw[reset]();
      return {
        raw,
        publisher: memoryPublisher(wrapRoot(raw)),
        peer: () => raw,
      };
    },
  });
}
