import assert from "node:assert/strict";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { Readable } from "node:stream";
import { openPublication } from "../../packages/runtime-daemon/dist/publication.js";
import { coreBundle, editedHeads, fileCids } from "./samples.mjs";

const blank = { root: null, fence: null };
const any = { kind: "any" };
const absent = { kind: "absent" };
const equal = (cid) => ({ kind: "equal", cid });
const bind = (path, cid, expect = any) => ({ kind: "bind", path, cid, expect });
const remove = (path, expect = any) => ({ kind: "remove", path, expect });
const target = (path, root = null) => ({ path, root });
const inspect = (root, path, cid) =>
  root.content.inspect({ target: target(path, cid) });
const commit = (root, changes, expectedHead = null) =>
  root.content.commit({ changes, expectedHead });
const emptyDraft = (root) =>
  root.createTemporaryRoot({ cid: null, ttlMs: 300_000 });
const emptyCid = async (root) =>
  (await (await emptyDraft(root)).client.content.snapshot()).headCid;
const upload = async (root, text) =>
  (await root.uploadFile(Buffer.from(text))).cid;
const missing = `bafkreiaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa`;

async function failure(operation, expected) {
  let observed;
  await assert.rejects(operation, (error) => {
    observed = error.code ?? error.message;
    return observed === expected;
  });
  return observed;
}

async function bytes(stream) {
  try {
    return Buffer.concat(await stream.toArray());
  } finally {
    stream.destroy();
  }
}

function assertCid(cid) {
  assert.match(cid, /^(b[a-z2-7]+|Qm[1-9A-HJ-NP-Za-km-z]{44})$/);
}

async function immutableNodeVector({ root }, record) {
  const cases = [
    { step: "directory-first", text: "contract-file", fileFirst: false },
    { step: "file-first", text: "second", fileFirst: true },
  ];
  const read = async (client, path, cid) =>
    bytes((await client.downloadFile({ target: target(path, cid) })).stream);

  for (const { step, text, fileFirst } of cases) {
    const builder = await emptyDraft(root);
    const leaf = await upload(builder.client, text);
    assert.equal(leaf, fileCids.get(text));
    const payload = JSON.stringify([["z", leaf]]);
    const state = await builder.client.content.snapshot();
    let file;
    if (fileFirst) {
      file = await upload(root, payload);
      assert.equal((await read(root, "/", file)).toString(), payload);
    }

    const { headCid: directory } = await commit(
      builder.client,
      [bind("/z", leaf, absent)],
      state.headCid,
    );
    const observer = await root.createTemporaryRoot({
      cid: directory,
      ttlMs: 300_000,
    });
    const check = async () => {
      const item = await inspect(observer.client, "/", directory);
      assert.equal(item.node.kind, "directory", `${step}: immutable node kind`);
      assert.deepEqual(
        await observer.client.content.list({
          target: target("/", directory),
          after: null,
          limit: 1,
        }),
        {
          rootCid: directory,
          cid: directory,
          entries: [{ name: "z", cid: leaf, kind: "file" }],
          next: null,
        },
      );
      assert.equal((await inspect(observer.client, "/z", directory)).cid, leaf);
      assert.equal(
        (await read(observer.client, "/z", directory)).toString(),
        text,
      );
      return item.node.kind;
    };
    const before = await check();
    const next = await commit(
      builder.client,
      [bind("/later", leaf, absent)],
      directory,
    );
    if (!fileFirst) file = await upload(root, payload);
    const after = await check();
    assert.notEqual(file, directory);
    assert.equal((await inspect(root, "/", file)).node.kind, "file");
    const contents = (await read(root, "/", file)).toString();
    assert.equal(contents, payload);
    assert.deepEqual(await builder.client.content.snapshot(), {
      headCid: next.headCid,
      cursor: next.cursor,
    });
    assert.equal((await observer.client.content.snapshot()).headCid, directory);
    record(step, { before, after, leaf, contents });
  }
}

async function rootVector(f, record) {
  const { root, clock } = f;
  const directory = await emptyCid(root);
  assertCid(directory);
  const data = Buffer.from("contract-file");
  const uploaded = await root.uploadFile(data);
  const { cid: a } = uploaded;
  assertCid(a);
  assert.ok(Date.parse(uploaded.protectedUntil) > clock.now());
  data.fill(0);
  const b = await upload(root, "second");
  const original = await root.content.snapshot();
  const first = await commit(root, [bind("/a", a, absent), bind("/b", b)]);
  assert.equal(first.headCid, editedHeads[0]);
  assert.equal(first.previousHead, original.headCid);
  assert.notEqual(first.cursor, original.cursor);
  assert.notEqual(first.headCid, original.headCid);
  assert.deepEqual(await root.content.snapshot(), {
    headCid: first.headCid,
    cursor: first.cursor,
  });
  assert.deepEqual(await inspect(root, "/a"), {
    cid: a,
    rootCid: first.headCid,
    node: { kind: "file", size: "13" },
  });
  const request = root.content.list({
    target: target("/"),
    after: null,
    limit: 1,
  });
  const second = await commit(
    root,
    [bind("/a", b, equal(a)), bind("/c", a)],
    first.headCid,
  );
  assert.equal(second.headCid, editedHeads[1]);
  const page = await request;
  assert.deepEqual(page, {
    cid: first.headCid,
    rootCid: first.headCid,
    entries: [{ name: "a", cid: a, kind: "file" }],
    next: "a",
  });
  const tail = await root.content.list({
    target: target("/", first.headCid),
    after: page.next,
    limit: 1,
  });
  assert.deepEqual(tail, {
    cid: first.headCid,
    rootCid: first.headCid,
    entries: [{ name: "b", cid: b, kind: "file" }],
    next: null,
  });
  const empty = await root.content.list({
    target: target("/", directory),
    after: null,
    limit: 1,
  });
  assert.deepEqual(empty, {
    cid: directory,
    rootCid: directory,
    entries: [],
    next: null,
  });
  assert.equal((await inspect(root, "/a", first.headCid)).cid, a);
  assert.equal((await inspect(root, "/a")).cid, b);
  const notFound = await failure(
    inspect(root, "/c", first.headCid),
    "content.notFound",
  );
  const probes = (
    await root.content.probe({ cids: [a, missing, directory, a] })
  ).states;
  assert.deepEqual(probes, ["complete", "missing", "complete", "complete"]);
  const full = await root.downloadFile({ target: target("/a", first.headCid) });
  const range = await root.downloadFile({
    target: target("/", a),
    range: { start: 1, end: 3 },
  });
  assert.equal(full.rootCid, first.headCid);
  assert.equal(full.nodeCid, a);
  assert.equal(range.rootCid, a);
  assert.equal(range.nodeCid, a);
  const transfers = await Promise.all(
    [full, range].map(async (item) => ({
      status: item.status,
      size: item.contentLength,
      bytes: (await bytes(item.stream)).toString(),
    })),
  );
  assert.deepEqual(transfers, [
    { status: 200, size: 13, bytes: "contract-file" },
    { status: 206, size: 3, bytes: "ont" },
  ]);
  const abort = new AbortController();
  abort.abort();
  const aborted = await failure(
    root.downloadFile({ target: target("/", a), signal: abort.signal }),
    "ABORT_ERR",
  );
  const transferErrors = [
    await failure(
      root.downloadFile({
        target: target("/", a),
        range: { start: 99, end: 101 },
      }),
      "content.unsatisfiedRange",
    ),
    await failure(
      root.downloadFile({
        target: target("/", a),
        range: { start: 3, end: 1 },
      }),
      "protocol.invalidRange",
    ),
    await failure(
      root.downloadFile({ target: target("/", directory) }),
      "content.wrongKind",
    ),
  ];
  const car = await root.downloadCar({ target: target("/", directory) });
  assert.equal(car.rootCid, directory);
  assert.equal(car.nodeCid, directory);
  const carBytes = await bytes(car.stream);
  assert.equal(
    (await root.uploadCar(Readable.from([carBytes]))).cid,
    directory,
  );
  record("snapshot-pagination-transfer", {
    a,
    b,
    directory,
    probes,
    notFound,
    aborted,
    transferErrors,
    transfers,
    car: carBytes.toString("hex"),
  });

  assert.deepEqual(
    (await root.content.probe({ cids: [coreBundle.root] })).states,
    ["missing"],
  );
  const bundleBytes = Buffer.from(coreBundle.carHex, "hex");
  const bundle = await root.uploadCar(Readable.from([bundleBytes]));
  assert.equal(bundle.cid, coreBundle.root);
  assert.ok(Date.parse(bundle.protectedUntil) > clock.now());
  const manifest = await inspect(root, "/squad.json", bundle.cid);
  assert.deepEqual(manifest, {
    cid: coreBundle.file,
    rootCid: coreBundle.root,
    node: { kind: "file", size: String(Buffer.byteLength(coreBundle.text)) },
  });
  const manifestFile = await root.downloadFile({
    target: target("/squad.json", bundle.cid),
  });
  const text = (await bytes(manifestFile.stream)).toString();
  assert.equal(text, coreBundle.text);
  const bundleCar = await root.downloadCar({ target: target("/", bundle.cid) });
  assert.equal(bundleCar.rootCid, bundle.cid);
  assert.equal(bundleCar.nodeCid, bundle.cid);
  const exported = await bytes(bundleCar.stream);
  assert.deepEqual(exported, bundleBytes);
  assert.equal((await root.uploadCar(exported)).cid, bundle.cid);
  record("core-bundle-car", { manifest, revision: JSON.parse(text).rev });

  const base = await root.content.snapshot();
  assert.equal(base.headCid, second.headCid);
  const failures = [];
  for (const [changes, head, code] of [
    [[bind("/a", missing, absent)], first.headCid, "content.headConflict"],
    [[bind("/new", a), bind("/a", b, absent)], null, "content.pathConflict"],
    [[bind("/a", a, equal(a))], null, "content.pathConflict"],
    [[remove("/a", absent)], null, "content.pathConflict"],
    [[remove("/a", equal(a))], null, "content.pathConflict"],
    [[bind("/new", missing)], null, "content.notFound"],
  ]) {
    failures.push(await failure(commit(root, changes, head), code));
    assert.deepEqual(await root.content.snapshot(), base);
    assert.equal((await inspect(root, "/a")).cid, b);
    assert.equal((await inspect(root, "/b")).cid, b);
    assert.equal((await inspect(root, "/c")).cid, a);
    await failure(inspect(root, "/new"), "content.notFound");
  }
  const removed = await commit(root, [
    remove("/a", equal(b)),
    remove("/b"),
    remove("/missing", absent),
  ]);
  assert.equal(removed.headCid, editedHeads[2]);
  await failure(inspect(root, "/a"), "content.notFound");
  await failure(inspect(root, "/b"), "content.notFound");
  const raceBase = await root.content.snapshot();
  let winner;
  f.inject("commit", "barrier", {
    effect: async () => {
      winner = await commit(f.peer, [bind("/winner", b)], raceBase.headCid);
    },
  });
  const loser = await failure(
    commit(root, [bind("/loser", a)], raceBase.headCid),
    "content.headConflict",
  );
  assert.deepEqual(await root.content.snapshot(), {
    headCid: winner.headCid,
    cursor: winner.cursor,
  });
  assert.equal(winner.headCid, editedHeads[3]);
  assert.equal((await inspect(root, "/winner")).cid, b);
  await failure(inspect(root, "/loser"), "content.notFound");
  record("atomic-cas", { failures, loser });

  f.inject("commit", "before");
  const before = await root.content.snapshot();
  const unsent = await failure(commit(root, [bind("/ack", a)]), "INJECTED");
  assert.deepEqual(await root.content.snapshot(), before);
  f.inject("commit", "afterCommit");
  const lost = await failure(commit(root, [bind("/ack", a)]), "INJECTED");
  const after = await root.content.snapshot();
  assert.equal(after.headCid, editedHeads[4]);
  assert.notEqual(after.cursor, before.cursor);
  await f.reconnect();
  const reconnected = await f.root.content.snapshot();
  assert.equal(reconnected.headCid, after.headCid);
  const cursorShape = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}:\d+$/;
  assert.match(after.cursor, cursorShape);
  assert.match(reconnected.cursor, cursorShape);
  assert.notEqual(reconnected.cursor.split(":")[0], after.cursor.split(":")[0]);
  assert.equal((await inspect(f.root, "/ack")).cid, a);
  await failure(inspect(f.root, "/ack", before.headCid), "content.notFound");
  record("root-reconnect", { unsent, lost, committed: a });
}

async function hostVector(f, record) {
  const { root, host } = f;
  const candidate = await emptyCid(root);
  const other = await upload(root, "other");
  const fence = await host.token("publish-fence");
  const next = await host.token("cancel-fence");
  assert.equal(await host.token("publish-fence"), fence);
  assert.equal(await upload(root, "publish-fence"), fence);
  assert.notEqual(fence, next);
  await host.verify("temporary-root");
  assert.deepEqual(await host.pair("squad"), blank);
  assert.equal(await host.complete(candidate), true);
  assert.equal(await host.complete(missing), false);
  await host.protect("squad", "attempt", candidate);
  await host.protect("squad", "attempt", candidate);
  const pins = [{ name: "attempt", cid: candidate, kind: "directory" }];
  const protectedHead = await root.content.snapshot();
  const errors = [
    await failure(
      host.protect("squad", "attempt", other),
      "CANDIDATE_PROTECTION_CONFLICT",
    ),
    await failure(
      host.unprotect("squad", "attempt", other),
      "CANDIDATE_UNPROTECT_CONFLICT",
    ),
  ];
  assert.deepEqual(await host.pins("squad"), pins);
  assert.deepEqual(await root.content.snapshot(), protectedHead);
  assert.equal(await host.protected("squad", "attempt", candidate), true);
  assert.equal(await host.protected("squad", "attempt", other), false);
  assert.deepEqual(await host.pins("other"), []);
  errors.push(
    await failure(
      async () =>
        host.publish("squad", blank, { root: candidate, fence: null }),
      "INVALID_PUBLICATION_PAIR",
    ),
  );
  const pair = { root: candidate, fence };
  const officialPath = "/homes/contract/squads/squad";
  const fencePath = "/homes/contract/control/squad/fence";
  const base = { root: other, fence: await host.token("race-base") };
  const initialOffset = f.calls("commit");
  assert.equal(await host.publish("squad", blank, base), true);
  assert.deepEqual(f.commitsSince(initialOffset), [
    {
      expectedHead: protectedHead.headCid,
      changes: [
        bind(officialPath, base.root, absent),
        bind(fencePath, base.fence, absent),
      ],
    },
  ]);
  const { headCid: raceHead } = await root.content.snapshot();
  const alternate = {
    root: await upload(root, "second"),
    fence: await host.token("race-alternate"),
  };
  const raceOffset = f.calls("commit");
  const racers = await Promise.all([
    host.publish("squad", base, pair),
    host.publish("squad", base, alternate),
  ]);
  assert.deepEqual(racers, [true, false]);
  const publishedHead = await root.content.snapshot();
  assert.deepEqual(await host.pair("squad"), pair);
  assert.deepEqual(
    f.commitsSince(raceOffset),
    [pair, alternate].map(({ root, fence }, index) => ({
      expectedHead: index === 0 ? raceHead : publishedHead.headCid,
      changes: [
        bind(officialPath, root, equal(base.root)),
        bind(fencePath, fence, equal(base.fence)),
      ],
    })),
  );
  assert.equal(await host.publish("squad", { root: null, fence }, pair), false);
  assert.equal(
    await host.publish("squad", { root: candidate, fence: null }, pair),
    false,
  );
  assert.deepEqual(await host.cancel("squad", blank, next), pair);
  assert.deepEqual(await root.content.snapshot(), publishedHead);
  let winner;
  f.inject("commit", "barrier", {
    effect: async () => {
      winner = await commit(f.peer, [bind("/outside", other)]);
    },
  });
  const raced = await host.cancel("squad", pair, next);
  assert.equal(raced, false);
  assert.deepEqual(await root.content.snapshot(), {
    headCid: winner.headCid,
    cursor: winner.cursor,
  });
  assert.deepEqual(await host.pair("squad"), pair);
  const beforeDrift = await root.content.snapshot();
  const cancelOffset = f.calls("commit");
  f.inject("commit", "barrier", {
    effect: async () => {
      const drift = await commit(
        f.peer,
        [bind(officialPath, other, equal(candidate))],
        beforeDrift.headCid,
      );
      assert.deepEqual(await host.pair("squad"), { root: other, fence });
      winner = drift;
    },
  });
  const rootRaced = await host.cancel("squad", pair, next);
  assert.equal(rootRaced, false);
  assert.deepEqual(f.commitsSince(cancelOffset), [
    {
      expectedHead: beforeDrift.headCid,
      changes: [bind(fencePath, next, equal(fence))],
    },
  ]);
  assert.deepEqual(await host.pair("squad"), { root: other, fence });
  assert.equal((await root.content.snapshot()).headCid, winner.headCid);
  await commit(
    f.peer,
    [bind(officialPath, candidate, equal(other))],
    winner.headCid,
  );
  assert.deepEqual(await host.pins("squad"), pins);
  assert.deepEqual(await host.pair("other"), blank);
  const canceled = await host.cancel("squad", pair, next);
  assert.equal(canceled, true);
  const after = { root: candidate, fence: next };
  const canceledHead = await root.content.snapshot();
  assert.deepEqual(await host.pair("squad"), after);
  assert.equal(
    await host.publish("squad", pair, { root: other, fence }),
    false,
  );
  assert.deepEqual(await root.content.snapshot(), canceledHead);
  await host.unprotect("squad", "attempt", candidate);
  const cleaned = await root.content.snapshot();
  await host.unprotect("squad", "attempt", candidate);
  assert.deepEqual(await root.content.snapshot(), cleaned);
  assert.deepEqual(await host.pins("squad"), []);
  record("publish-cancel-pins", {
    errors,
    racers,
    raced,
    rootRaced,
    canceled,
    pins,
    pair,
    after,
  });
}

async function leaseVector(f, record) {
  const { root, clock } = f;
  const existing = await upload(root, "other");
  const { headCid: privateHead } = await commit(root, [
    bind("/existing", existing, absent),
  ]);
  const base = await emptyCid(root);
  const draft = (ttlMs) => root.createTemporaryRoot({ cid: null, ttlMs });
  const left = await draft(300_000);
  const right = await draft(300_000);
  assert.notEqual(privateHead, base);
  await failure(inspect(left.client, "/existing"), "content.notFound");
  const inherited = await root.createTemporaryRoot({
    cid: privateHead,
    ttlMs: 300_000,
  });
  assert.equal((await inspect(inherited.client, "/existing")).cid, existing);
  await inherited.release();
  const invalid = await failure(draft(999), "protocol.invalidRequest");
  // H6's single kernel advances its cursor for draft writes too.
  const file = await upload(left.client, "draft-only");
  await commit(left.client, [bind("/draft", file)]);
  assert.equal((await inspect(left.client, "/draft")).cid, file);
  assert.equal((await right.client.content.snapshot()).headCid, base);
  await failure(inspect(right.client, "/draft"), "content.notFound");
  assert.equal((await root.content.snapshot()).headCid, privateHead);
  const initial = Date.parse((await left.renew(300_000)).expiresAt);
  const short = Date.parse((await left.renew(1000)).expiresAt);
  assert.ok(Number.isFinite(initial) && short >= initial - clock.wallTolerance);
  const extended = Date.parse((await left.renew(400_000)).expiresAt);
  assert.ok(extended > initial + 50_000);
  await left.release();
  await left.release();
  const replacement = await draft(1000);
  const expiry = Date.parse((await replacement.renew(1000)).expiresAt);
  assert.ok(expiry > clock.now());
  await replacement.client.content.snapshot();
  const gone = "temporaryRoot.gone";
  const released = await failure(left.client.content.snapshot(), gone);
  f.inject("renew", "before");
  const renewFailed = await failure(replacement.renew(300_000), "INJECTED");
  await clock.before(expiry);
  await replacement.client.content.snapshot();
  await clock.reach(expiry);
  const expired = [
    await failure(commit(replacement.client, [bind("/draft", file)]), gone),
    await failure(replacement.renew(1000), gone),
  ];
  await clock.reach(expiry + 1);
  assert.equal(
    await failure(replacement.client.content.snapshot(), gone),
    gone,
  );
  await replacement.release();
  await replacement.release();
  assert.equal((await right.client.content.snapshot()).headCid, base);
  assert.equal((await root.content.snapshot()).headCid, privateHead);
  record("draft-life", { invalid, released, renewFailed, expired, file, base });
}

async function recoveryVector(f, record) {
  const candidate = await emptyCid(f.root);
  const other = await upload(f.root, "divergent fence");
  let initialized = false;
  const attempts = new Set();
  const tokens = new Set();
  const open = () => {
    const publication = openPublication({
      home: f.home,
      homeId: "contract",
      host: f.host,
      initialize: !initialized,
    });
    initialized = true;
    return publication;
  };
  for (const mode of [
    "published",
    "cleanup-retry",
    "unsent",
    "cancel-before",
    "cancel-ack",
    "cancel-pair",
    "root-only",
    "unpinned",
    "incomplete",
    "continuity",
    "unhealthy",
  ]) {
    const scope = mode;
    let builds = 0;
    const input = {
      scope,
      key: scope,
      fingerprint: "same-request",
      timestamp: 100,
      retainUntil: 200,
      authorize() {},
      async build() {
        builds++;
        return {
          candidate,
          generation: scope,
          result: { value: 42 },
          facts: [
            { table: "notes", key: "fact", version: 1, value: "published" },
          ],
        };
      },
    };
    const sends = f.calls("publish");
    const first = open();
    const health = mode === "unhealthy";
    const published = mode === "published" || mode === "cleanup-retry";
    let firstCode;
    try {
      await first.recover();
      if (health) f.inject("verify", "before");
      else f.inject("publish", published ? "afterCommit" : "before");
      firstCode = await failure(
        first.execute(input),
        health ? "UNAVAILABLE" : "COMMIT_UNKNOWN",
      );
    } finally {
      await first.close();
    }

    const pins = await f.host.pins(scope);
    assert.equal(pins.length, health ? 0 : 1);
    if (!health) {
      assert.match(
        pins[0].name,
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
      );
      assert.ok(!attempts.has(pins[0].name), `reused attempt for ${scope}`);
      attempts.add(pins[0].name);
      assert.equal(pins[0].cid, candidate);
    }
    if (mode === "root-only")
      await f.host.publish(scope, blank, { root: candidate, fence: other });
    if (mode === "unpinned")
      await f.host.unprotect(scope, pins[0].name, candidate);
    if (mode === "incomplete") {
      f.inject("complete", "observeMissing");
    }
    if (mode === "continuity") f.inject("verify", "before", { nth: 2 });
    if (mode === "cleanup-retry") f.inject("unprotect", "before");
    const retryCancel = mode === "cancel-before" || mode === "cancel-ack";
    if (retryCancel)
      f.inject("cancel", mode === "cancel-ack" ? "afterCommit" : "before");
    if (mode === "cancel-pair") {
      f.inject("cancel", "barrier", {
        async effect() {
          assert.equal(
            await f.host.publish(scope, blank, {
              root: candidate,
              fence: other,
            }),
            true,
          );
        },
      });
    }
    if (mode === "published") await f.reconnect();
    let restart = open();
    let persistedCancel;
    const quarantines = {
      "root-only": "unexpected-pair",
      "cancel-pair": "unexpected-pair",
      unpinned: "candidate-unverified",
      incomplete: "candidate-unverified",
      continuity: "continuity-unverified",
    };
    let replay;
    const pairReads = f.pairReads(scope);
    try {
      await restart.recover();
      if (mode === "cancel-pair")
        assert.equal(
          f.pairReads(scope) - pairReads,
          1,
          "use the returned Pair, not a second read",
        );
      if (retryCancel || mode === "cleanup-retry") {
        using interrupted = new DatabaseSync(join(f.home, "runtime.sqlite"), {
          readOnly: true,
        });
        const row = interrupted
          .prepare("SELECT cancel, cleanup, state FROM requests WHERE key=?")
          .get(scope);
        assert.equal(row.state, retryCancel ? "unknown" : "committed");
        assert.ok(row.cleanup || retryCancel);
        if (retryCancel) {
          assertCid(row.cancel);
          persistedCancel = row.cancel;
          assert.ok(restart.blocked(scope));
        }
        assert.equal((await f.host.pins(scope)).length, 1);
        await restart.close();
        restart = open();
        await restart.recover();
      }
      if (published) {
        replay = await restart.execute(input);
        assert.deepEqual(replay, { value: 42 });
        assert.equal(restart.factVersion("notes", scope, "fact"), 1);
      } else if (!health) {
        replay = await failure(
          restart.execute(input),
          quarantines[mode] ? "COMMIT_UNKNOWN" : "UNAVAILABLE",
        );
        assert.equal(restart.factVersion("notes", scope, "fact"), 0);
      }
      const state = restart.checkpoint(scope);
      if (!quarantines[mode])
        assert.deepEqual(
          { root: state.root, fence: state.fence },
          await f.host.pair(scope),
        );
      assert.equal(builds, health ? 0 : 1);
      assert.equal(
        f.calls("publish") - sends,
        health ? 0 : ["root-only", "cancel-pair"].includes(mode) ? 2 : 1,
      );
    } finally {
      await restart.close();
    }
    using db = new DatabaseSync(join(f.home, "runtime.sqlite"), {
      readOnly: true,
    });
    const row = db
      .prepare(
        "SELECT state, attempt, fence, cancel, cancel_value, cleanup FROM requests WHERE key=?",
      )
      .get(scope);
    const squad = db
      .prepare("SELECT quarantine FROM squad_state WHERE scope=?")
      .get(scope);
    const quarantine = squad?.quarantine ?? null;
    assert.equal(quarantine, quarantines[mode] ?? null);
    const expected = health
      ? undefined
      : published
        ? "committed"
        : quarantine
          ? "unknown"
          : "failed";
    assert.equal(row?.state, expected);
    const pair = await f.host.pair(scope);
    if (row) {
      assert.equal(row.attempt, pins[0].name);
      assertCid(row.fence);
      assert.ok(
        !tokens.has(row.fence),
        `reused publication fence for ${scope}`,
      );
      tokens.add(row.fence);
      if (published)
        assert.deepEqual(pair, { root: candidate, fence: row.fence });
      if (expected === "failed") {
        if (retryCancel) assert.equal(row.cancel, persistedCancel);
        assert.notEqual(row.cancel, row.fence);
        assert.ok(
          !tokens.has(row.cancel),
          `reused cancellation fence for ${scope}`,
        );
        tokens.add(row.cancel);
        assert.equal(await f.host.token(row.cancel_value), row.cancel);
        assert.deepEqual(pair, { root: null, fence: row.cancel });
        assert.equal(
          await f.host.publish(scope, blank, {
            root: candidate,
            fence: row.fence,
          }),
          false,
        );
      }
    }
    const pinCount = (await f.host.pins(scope)).length;
    assert.equal(pinCount, quarantine && mode !== "unpinned" ? 1 : 0);
    record(mode, {
      firstCode,
      replay,
      state: row?.state ?? null,
      quarantine,
      builds,
      pinCount,
      cleanup: row?.cleanup ?? null,
    });
  }
}

export async function runVectors(
  makeCase,
  { caseId, onResult = () => {} } = {},
) {
  const result = [];
  for (const [id, execute] of [
    ["root", rootVector],
    ["immutable-node", immutableNodeVector],
    ["host", hostVector],
    ["lease", leaseVector],
    ["recovery", recoveryVector],
  ]) {
    if (caseId && caseId !== id) continue;
    const fixture = await makeCase();
    try {
      await execute(fixture, (step, outcome) => {
        const row = { id, step, outcome };
        result.push(row);
        onResult(`${id}/${step}`);
      });
    } catch (error) {
      throw new Error(`contract vector ${id}`, { cause: error });
    } finally {
      await fixture.dispose();
    }
  }
  assert.ok(result.length, "no contract steps executed");
  return result;
}

export function compareVectors(memory, real) {
  assert.ok(memory.length > 0, "empty comparison");
  assert.deepEqual(
    memory.map(({ id, step }) => [id, step]),
    real.map(({ id, step }) => [id, step]),
  );
  for (const [i, row] of memory.entries())
    assert.deepEqual(row.outcome, real[i].outcome, `${row.id}/${row.step}`);
}
