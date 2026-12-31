import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFileSync, writeFileSync, writeSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { restoreIndexes } from "../packages/runtime-daemon/dist/derived-index.js";
import { openPublication } from "../packages/runtime-daemon/dist/publication.js";

const request = {
  key: "request",
  scope: "squad",
  fingerprint: "request",
  timestamp: 100,
  retainUntil: 200,
  authorize() {},
};
const empty = {
  root: null,
  fence: null,
  pin: null,
  builds: 0,
  sends: 0,
  swaps: 0,
  cancels: 0,
};

function fakeHost(home, cut = () => {}, fault = "") {
  const file = join(home, "host.json");
  const read = () => JSON.parse(readFileSync(file, "utf8"));
  const write = (value) => writeFileSync(file, JSON.stringify(value));
  const update = (values) => write({ ...read(), ...values });
  const same = (value, { root, fence }) =>
    value.root === root && value.fence === fence;
  return {
    read,
    update,
    verify: async () => {},
    async pair() {
      const { root, fence } = read();
      return { root, fence };
    },
    async protect(_scope, name, cid) {
      cut("pin-before");
      if (fault === "delay-pin") throw new Error("D binding delayed");
      update({ pin: { name, cid } });
      cut("pin-after");
      if (fault === "pin-ack") throw new Error("D ACK lost");
    },
    protected: async (_scope, name, cid) =>
      read().pin?.name === name && read().pin?.cid === cid,
    complete: async (cid) => read().pin?.cid === cid || read().root === cid,
    async unprotect(_scope, name, cid) {
      cut("unlink-before");
      if (await this.protected(_scope, name, cid)) update({ pin: null });
      cut("unlink-after");
    },
    pins: async () => (read().pin ? [read().pin] : []),
    token: async (value) => value,
    async publish(_scope, before, after) {
      update({ sends: read().sends + 1 });
      cut("send");
      if (!same(read(), before)) return false;
      cut("switch-before");
      update({ root: after.root, fence: after.fence, swaps: read().swaps + 1 });
      cut("switch-after");
      if (fault === "publish-ack") throw new Error("P/F ACK lost");
      return true;
    },
    async cancel(_scope, before, fence) {
      if (!same(read(), before)) return false;
      cut("cancel-before");
      update({ fence, cancels: read().cancels + 1 });
      cut("cancel-after");
      return true;
    },
  };
}

function interceptSql(cut) {
  const prepare = DatabaseSync.prototype.prepare;
  const exec = DatabaseSync.prototype.exec;
  const pending = new WeakMap();
  const mutations = [
    ["INSERT INTO requests", "received", true],
    ["UPDATE requests SET base=", "protect-intent", true],
    ["UPDATE requests SET state='prepared'", "prepared", true],
    ["UPDATE requests SET state='committed'", "finish", true],
    ["UPDATE requests SET state='unknown'", "unknown", false],
    ["UPDATE requests SET cancel=", "x", false],
    ["UPDATE requests SET cleanup=0", "cleaned", false],
    ["DELETE FROM requests", "watermark", true],
    ["INSERT INTO partitions", "index", true],
  ];
  DatabaseSync.prototype.prepare = function (sql) {
    const statement = prepare.call(this, sql);
    const mutation = mutations.find(([prefix]) =>
      sql.trimStart().startsWith(prefix),
    );
    if (!mutation) return statement;
    const [, name, transaction] = mutation;
    const run = statement.run;
    statement.run = (...args) => {
      cut(`${name}-before`);
      const result = run.apply(statement, args);
      if (transaction) pending.set(this, name);
      cut(`${name}-after`);
      return result;
    };
    return statement;
  };
  DatabaseSync.prototype.exec = function (sql) {
    const name = sql === "COMMIT" && pending.get(this);
    if (name) cut(`${name}-commit-before`);
    const result = exec.call(this, sql);
    if (name) {
      pending.delete(this);
      cut(`${name}-commit-after`);
    }
    return result;
  };
}

async function child(home, phase, point, fault) {
  const cut = (name) => {
    if (point !== name) return;
    writeSync(1, `${name}\n`);
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
  };
  interceptSql(cut);
  const host = fakeHost(home, cut, fault);
  const journal = openPublication({
    home,
    homeId: "matrix",
    host,
    initialize: phase === "write",
  });
  try {
    await recover(journal, host, home, phase === "index");
    if (phase === "write") {
      try {
        await journal.execute({
          ...request,
          async build() {
            host.update({ builds: host.read().builds + 1 });
            cut("draft");
            return {
              candidate: fault === "local" ? null : "candidate",
              generation: fault === "local" ? null : "generation",
              result: 42,
              facts: [
                { table: "notes", key: "note", version: 1, value: "private" },
              ],
            };
          },
        });
        cut("response");
      } catch (error) {
        if (!["COMMIT_UNKNOWN", "UNAVAILABLE"].includes(error.code))
          throw error;
      }
    } else if (phase === "expire") await journal.maintain(400, 200);
  } finally {
    await journal.close();
  }
}

async function recover(journal, host, home, index = false) {
  await journal.recover(async (blocked) => {
    assert.equal(blocked(request.scope), false);
    assert.equal(journal.blocked(request.scope), true);
    await assert.rejects(journal.execute(request), { code: "UNAVAILABLE" });
    if (index)
      await restoreIndexes({
        home,
        pair: host.pair,
        scopes: journal.scopes(),
        resolve: async (path) => (path === "/tasks" ? "tasks-cid" : null),
        list: async () => [{ name: "task" }],
      });
  });
}

async function run(home, phase, point = "-", fault = "-") {
  const proc = spawn(
    process.execPath,
    [
      fileURLToPath(import.meta.url),
      "--fixture-child",
      home,
      phase,
      point,
      fault,
    ],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  const exit = once(proc, "exit");
  let errors = "";
  proc.stderr.setEncoding("utf8").on("data", (chunk) => {
    errors += chunk;
  });
  if (point !== "-") {
    const lines = createInterface({ input: proc.stdout });
    try {
      assert.equal(
        await Promise.race([
          once(lines, "line").then(([line]) => line),
          exit.then(([code]) => `exited ${code}: ${errors}`),
        ]),
        point,
      );
    } finally {
      proc.kill("SIGKILL");
      lines.close();
      await exit;
    }
  } else assert.deepEqual(await exit, [0, null], errors);
}

async function fixture(fn) {
  const home = await mkdtemp(join(tmpdir(), "sm-crash-matrix-"));
  const host = fakeHost(home);
  writeFileSync(join(home, "host.json"), JSON.stringify(empty));
  try {
    await fn(home, host);
  } finally {
    await rm(home, { recursive: true, force: true });
  }
}

function facts(home) {
  using db = new DatabaseSync(join(home, "runtime.sqlite"), { readOnly: true });
  return {
    row: db.prepare("SELECT * FROM requests").get(),
    delta: db.prepare("SELECT count(*) AS n FROM notes").get().n,
    watermark: db.prepare("SELECT expired_through FROM home_meta").get()
      .expired_through,
  };
}

async function check(home, host, expected, local = false) {
  for (let boot = 0; boot < 2; boot++) {
    const journal = openPublication({ home, homeId: "matrix", host });
    try {
      await recover(journal, host, home);
      const { row, delta } = facts(home);
      assert.equal(
        row?.state,
        expected === "fresh" || expected === "expired" ? undefined : expected,
      );
      assert.equal(
        delta,
        expected === "committed" || expected === "expired" ? 1 : 0,
      );
      assert.equal(host.read().pin, null);
      assert.deepEqual(await host.pair(request.scope), {
        root: journal.checkpoint(request.scope).root,
        fence: journal.checkpoint(request.scope).fence,
      });
      const retry = { ...request, build: () => assert.fail("rebuilt") };
      if (expected === "committed") {
        assert.equal(await journal.execute(retry), 42);
        assert.equal(host.read().swaps, local ? 0 : 1);
        assert.equal(host.read().sends, local ? 0 : 1);
      } else if (expected !== "fresh") {
        await assert.rejects(journal.execute(retry), {
          code: expected === "expired" ? "REQUEST_EXPIRED" : "UNAVAILABLE",
        });
        if (row?.cancel) {
          assert.equal(host.read().cancels, 1);
          assert.equal(host.read().fence, row.cancel);
          // A delayed request carrying K cannot win after X has consumed K.
          assert.equal(
            await host.publish(request.scope, JSON.parse(row.base), {
              root: row.candidate,
              fence: row.fence,
            }),
            false,
          );
        }
      } else assert.equal(host.read().builds, 0);
      if (expected !== "fresh") assert.ok(host.read().builds <= 1);
    } finally {
      await journal.close();
    }
  }
}

function registerWriterCrash(point, outcome) {
  test(`AC-08: kill writer at ${point}`, () =>
    fixture(async (home, host) => {
      await run(home, "write", point);
      const { sends, swaps } = host.read();
      await check(home, host, outcome);
      assert.equal(host.read().swaps, swaps);
      assert.equal(
        sends,
        ["send", "switch-before"].includes(point) || outcome === "committed"
          ? 1
          : 0,
      );
    }));
}

export function registerCrashSmoke() {
  registerWriterCrash("switch-after", "committed");
}

if (process.argv[2] === "--fixture-child") {
  await child(...process.argv.slice(3));
} else if (import.meta.main) {
  const cases = {
    fresh: ["received-before", "received-after", "received-commit-before"],
    failed: [
      "received-commit-after",
      "draft",
      "protect-intent-commit-before",
      "protect-intent-commit-after",
      "pin-before",
      "pin-after",
      "prepared-after",
      "prepared-commit-before",
      "prepared-commit-after",
      "send",
      "switch-before",
    ],
    committed: [
      "switch-after",
      "finish-before",
      "finish-after",
      "finish-commit-before",
      "finish-commit-after",
      "unlink-before",
      "unlink-after",
      "cleaned-before",
      "cleaned-after",
      "response",
    ],
  };
  for (const [outcome, points] of Object.entries(cases))
    for (const point of points) registerWriterCrash(point, outcome);

  for (const point of ["unknown-before", "unknown-after"])
    test(`AC-08: kill after lost P/F ACK at ${point}`, () =>
      fixture(async (home, host) => {
        await run(home, "write", point, "publish-ack");
        await check(home, host, "committed");
      }));

  for (const fault of ["pin-ack", "delay-pin"])
    test(`AC-08/10: ${fault} never sends P/F and reclaims D`, () =>
      fixture(async (home, host) => {
        await run(home, "write", "-", fault);
        const row = facts(home).row;
        if (fault === "delay-pin")
          host.update({ pin: { name: row.attempt, cid: row.candidate } });
        await run(home, "expire");
        assert.equal(host.read().sends, 0);
        assert.equal(host.read().pin, null);
        assert.equal(facts(home).watermark, 200);
      }));

  for (const point of ["x-before", "x-after", "cancel-before", "cancel-after"])
    test(`AC-08: crash a second process at ${point}`, () =>
      fixture(async (home, host) => {
        await run(home, "write", "send");
        await run(home, "recover", point);
        const { row, delta } = facts(home);
        assert.equal(row.state, "prepared");
        assert.equal(delta, 0);
        assert.equal(host.read().pin.cid, "candidate");
        assert.equal(
          host.read().fence,
          point === "cancel-after" ? row.cancel : null,
        );
        await check(home, host, "failed");
        assert.equal(host.read().swaps, 0);
      }));

  for (const phase of ["expire", "index"]) {
    const boundary = phase === "expire" ? "watermark" : "index";
    for (const side of ["before", "after"])
      test(`AC-10/11: kill around ${boundary} commit (${side})`, () =>
        fixture(async (home, host) => {
          await run(home, "write", "response");
          await run(home, phase, `${boundary}-commit-${side}`);
          if (phase === "expire") {
            const { watermark, row } = facts(home);
            assert.equal(watermark, side === "before" ? -1 : 200);
            assert.equal(
              row?.state,
              side === "before" ? "committed" : undefined,
            );
            await run(home, phase);
            await check(home, host, "expired");
          } else {
            const partitions = () => {
              using db = new DatabaseSync(join(home, "derived.sqlite"), {
                readOnly: true,
              });
              return db
                .prepare("SELECT source_cid FROM partitions ORDER BY path")
                .all();
            };
            assert.equal(partitions().length, side === "before" ? 0 : 6);
            await run(home, phase);
            assert.equal(partitions().length, 6);
            assert.equal(
              partitions().filter(
                ({ source_cid }) => source_cid === "tasks-cid",
              ).length,
              1,
            );
            await check(home, host, "committed");
          }
        }));
  }

  for (const side of ["before", "after"])
    test(`AC-06/08: pure local delta and receipt at finish commit (${side})`, () =>
      fixture(async (home, host) => {
        await run(home, "write", `finish-commit-${side}`, "local");
        await check(
          home,
          host,
          side === "before" ? "failed" : "committed",
          true,
        );
        assert.deepEqual(await host.pair(request.scope), {
          root: null,
          fence: null,
        });
        assert.equal(host.read().sends, 0);
      }));
}
