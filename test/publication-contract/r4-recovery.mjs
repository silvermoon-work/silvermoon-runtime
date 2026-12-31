import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { uuidV7 } from "../../packages/runtime-daemon/dist/gateway.js";
import { managedMemoryPublisher } from "./r4-memory.mjs";
import { memoryRoot } from "./memory.mjs";
import { openLightRuntime } from "./r4-runtime.mjs";

const sourcePath = "/fixture-source";
const bind = (path, cid, prior = null) => ({
  path,
  cid,
  kind: "bind",
  expect: prior ? { kind: "equal", cid: prior } : { kind: "absent" },
});
const inspect = (root, path, cid = null) =>
  root.content.inspect({ target: { root: cid, path } });

export async function publicationRecovery(fault) {
  const home = await mkdtemp(join(tmpdir(), "sm-r4-"));
  const now = Date.now();
  const clock = { now: () => now };
  const root = memoryRoot(clock);
  const host = managedMemoryPublisher(root);
  const entered = Promise.withResolvers();
  const proceed = Promise.withResolvers();
  const reports = [];
  let runtime;
  let squadId;
  let armed = false;
  let publications = 0;
  let sourceResolutions = 0;
  let competingFence;
  let pending;
  const openHost = async () => ({
    ...host,
    async publish(scope, before, after) {
      if (!armed) return host.publish(scope, before, after);
      assert.equal(scope, squadId);
      publications++;
      if (fault === "ack") {
        entered.resolve(true);
        await proceed.promise;
        assert.equal(await host.publish(scope, before, after), true);
        throw new Error("test: publication acknowledgement lost");
      }
      competingFence = (await root.uploadFile(Buffer.from("competing fence")))
        .cid;
      await root.content.commit({
        expectedHead: null,
        changes: [
          bind(
            `/homes/contract/control/${scope}/fence`,
            competingFence,
            before.fence,
          ),
        ],
      });
      return host.publish(scope, before, after);
    },
  });
  const report = (code) => reports.push(code);
  async function open(initialize) {
    runtime = await openLightRuntime({
      home,
      clock,
      openHost,
      report,
      config: {
        initialize,
        authorizeSource(_call, source, fixed) {
          if (!fixed) sourceResolutions++;
          return source.kind === "ipab" && source.path === sourcePath;
        },
      },
    });
    return runtime.bootId;
  }

  function issue(squadIds) {
    return runtime.grants.issue({
      actor: "Assistant",
      principalId: "application-recovery",
      squadIds,
      methods: ["squad.create", "wiki.put", "wiki.list", "runtime.status"],
      expiresAt: now + 120_000,
    }).grant;
  }

  async function source(bytes, prior) {
    const { cid } = await root.uploadFile(Buffer.from(bytes));
    await root.content.commit({
      expectedHead: null,
      changes: [bind(sourcePath, cid, prior)],
    });
    return cid;
  }

  async function close() {
    const current = runtime;
    runtime = undefined;
    await current?.close();
  }

  try {
    const oldBoot = await open(true);
    const created = await runtime.call(issue([]), "squad.create", {
      name: "publication recovery",
      description: "",
    });
    assert.ok(created.result, JSON.stringify(created));
    squadId = created.result.value.id;
    let grant = issue([squadId]);
    const before = await host.pair(squadId);
    const original = await source("original source content");
    const id = uuidV7(now);
    const params = {
      squadId,
      generation: created.result.generation,
      path: "result.md",
      expectedRef: null,
      source: { kind: "ipab", path: sourcePath },
    };
    const write = (requestId = id, payload = params) =>
      runtime.call(grant, "wiki.put", payload, requestId);
    assert.equal(
      (await write(uuidV7(now + 120_000))).error?.data.code,
      "INVALID_ARGUMENT",
    );
    armed = true;
    pending = write();
    if (fault === "ack") {
      try {
        assert.equal(
          await Promise.race([
            entered.promise,
            pending.then((reply) => {
              throw new Error(JSON.stringify(reply));
            }),
          ]),
          true,
        );
        assert.equal((await write()).error?.data.code, "BUSY");
        assert.equal(
          (await write(id, { ...params, path: "other.md" })).error?.data.code,
          "INVALID_ARGUMENT",
        );
        assert.deepEqual(await host.pair(squadId), before);
      } finally {
        proceed.resolve();
      }
    }
    const failed = await pending;
    armed = false;
    assert.equal(
      failed.error?.data.code,
      fault === "ack" ? "COMMIT_UNKNOWN" : "STALE",
    );
    assert.equal(publications, 1);
    assert.equal(sourceResolutions, 1);
    const after = await host.pair(squadId);
    if (fault === "cas") {
      assert.deepEqual(after, { root: before.root, fence: competingFence });
      assert.deepEqual(await host.pins(squadId), []);
      return;
    }

    assert.notEqual(after.root, before.root);
    assert.notEqual(after.fence, before.fence);
    assert.equal((await write(uuidV7(now))).error?.data.code, "COMMIT_UNKNOWN");
    await source("replacement source content", original);
    await close();
    assert.notEqual(await open(false), oldBoot);
    grant = issue([squadId]);
    const replay = await write();
    assert.ok(replay.result, JSON.stringify(replay));
    assert.equal(replay.result.bundleCid, after.root);
    assert.deepEqual(await write(), replay);
    assert.equal(publications, 1);
    assert.equal(sourceResolutions, 1);
    assert.deepEqual(await host.pair(squadId), after);
    assert.equal(
      (await inspect(root, "/wiki/result.md", after.root)).cid,
      original,
    );
    assert.deepEqual(await host.pins(squadId), []);
    assert.ok(reports.includes("COMMIT_UNKNOWN"));
  } finally {
    try {
      proceed.resolve();
      await pending;
    } finally {
      try {
        await close();
      } finally {
        await rm(home, { recursive: true, force: true });
      }
    }
  }
}
