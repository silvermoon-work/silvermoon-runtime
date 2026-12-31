import assert from "node:assert/strict";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { Readable } from "node:stream";
import { emptyDirectoryCar } from "../../packages/runtime-daemon/dist/private-publisher.js";
import { openPublication } from "../../packages/runtime-daemon/dist/publication.js";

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
const seed = async (root) => (await root.uploadCar(emptyDirectoryCar())).cid;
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

async function rootVector(f, record) {
  const { root, clock } = f;
  const directory = await seed(root);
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
    node: { kind: "file" },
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
    transfers,
    car: carBytes.toString("hex"),
  });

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
  await commit(root, [
    remove("/a", equal(b)),
    remove("/b"),
    remove("/missing", absent),
  ]);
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
  assert.notEqual(after.cursor, before.cursor);
  await f.reconnect();
  assert.deepEqual(await f.root.content.snapshot(), after);
  assert.equal((await inspect(f.root, "/ack")).cid, a);
  await failure(inspect(f.root, "/ack", before.headCid), "content.notFound");
  record("root-reconnect", { unsent, lost, committed: a });
}

async function hostVector(f, record) {
  const { root, host } = f;
  const candidate = await seed(root);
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
  const pins = [{ name: "attempt", cid: candidate }];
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
  const racers = await Promise.all([
    host.publish("squad", blank, pair),
    host.publish("squad", blank, pair),
  ]);
  assert.deepEqual(racers.sort(), [false, true]);
  const publishedHead = await root.content.snapshot();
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
    canceled,
    pins,
    pair,
    after,
  });
}

async function leaseVector(f, record) {
  const { root, clock } = f;
  const base = await seed(root);
  const draft = (ttlMs) => root.createTemporaryRoot({ cid: base, ttlMs });
  const left = await draft(300_000);
  const right = await draft(300_000);
  const privateHead = await root.content.snapshot();
  const file = await upload(left.client, "draft-only");
  await commit(left.client, [bind("/draft", file)]);
  assert.equal((await inspect(left.client, "/draft")).cid, file);
  assert.equal((await right.client.content.snapshot()).headCid, base);
  await failure(inspect(right.client, "/draft"), "content.notFound");
  assert.deepEqual(await root.content.snapshot(), privateHead);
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
  assert.match(left.handle, /^private\./);
  assert.match(replacement.handle, /^private\./);
  assert.notEqual(left.handle, replacement.handle);
  f.inject("renew", "before");
  const renewFailed = await failure(replacement.renew(300_000), "INJECTED");
  if (clock.before) {
    clock.before(expiry);
    await replacement.client.content.snapshot();
  }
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
  assert.deepEqual(await root.content.snapshot(), privateHead);
  record("draft-life", { released, renewFailed, expired, file, base });
}

async function recoveryVector(f, record) {
  const candidate = await seed(f.root);
  const other = await upload(f.root, "divergent fence");
  let initialized = false;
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
    "unsent",
    "cancel-before",
    "cancel-ack",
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
    let firstCode;
    try {
      await first.recover();
      if (health) f.inject("verify", "before");
      else f.inject("publish", mode === "published" ? "afterCommit" : "before");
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
      assert.match(pins[0].name, /^[a-f0-9-]{36}$/);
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
    if (mode.startsWith("cancel-"))
      f.inject("cancel", mode === "cancel-ack" ? "afterCommit" : "before");
    if (mode === "published") await f.reconnect();
    const restart = open();
    const quarantines = {
      "root-only": "unexpected-pair",
      unpinned: "candidate-unverified",
      incomplete: "candidate-unverified",
      continuity: "continuity-unverified",
    };
    let replay;
    try {
      await restart.recover();
      if (mode.startsWith("cancel-")) {
        assert.ok(restart.blocked(scope));
        assert.equal((await f.host.pins(scope)).length, 1);
        await restart.recover();
      }
      if (mode === "published") {
        replay = await restart.execute(input);
        assert.deepEqual(replay, { value: 42 });
        assert.equal(restart.factVersion("notes", scope, "fact"), 1);
      } else if (!health) {
        replay = await failure(
          restart.execute(input),
          quarantines[mode] ? "COMMIT_UNKNOWN" : "UNAVAILABLE",
        );
        assert.equal(restart.factVersion("notes", scope, "fact"), null);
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
        health ? 0 : mode === "root-only" ? 2 : 1,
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
      : mode === "published"
        ? "committed"
        : quarantine
          ? "unknown"
          : "failed";
    assert.equal(row?.state, expected);
    const pair = await f.host.pair(scope);
    if (row) {
      assert.equal(row.attempt, pins[0].name);
      assertCid(row.fence);
      if (mode === "published")
        assert.deepEqual(pair, { root: candidate, fence: row.fence });
      if (expected === "failed") {
        assert.notEqual(row.cancel, row.fence);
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
