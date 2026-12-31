import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { after, before, test } from "node:test";
import { pathToFileURL } from "node:url";
import { uuidV7 } from "../packages/runtime-daemon/dist/gateway.js";
import { startDaemon } from "../packages/runtime-daemon/dist/index.js";
import { openPrivatePublisher } from "../packages/runtime-daemon/dist/private-publisher.js";
import { openPublication } from "../packages/runtime-daemon/dist/publication.js";
import { createCliLauncher } from "../scripts/launch-cli.mjs";
import { registerGuardedSmoke } from "./guarded-execution.mjs";
import { registerCrashSmoke } from "./publication-crash.mjs";
import {
  channel,
  registerNativeHostSmoke,
  rpc,
  versionEvents,
} from "./publication-host.mjs";
import { publicationKernelOptions } from "./publication-kernel.mjs";
import {
  factIdentity,
  fixtureHostFactories,
  hostClient,
  L1Host,
} from "./publication-managed-fixture.mjs";

const core = await import(
  pathToFileURL(
    join(process.env.SM_CORE, "packages", "core", "dist", "index.js"),
  ).href
);
const { createGatewayRequestHandler } = await import(
  pathToFileURL(
    join(process.env.SM_IPAB, "packages", "gateway", "dist", "index.js"),
  ).href
);
const report = (code) => process.stderr.write(`${code}\n`);
const page = { limit: 20, cursor: null };
let root, host, stateDir, ipc, boot;
const starts = { attempted: 0, succeeded: 0 };
const running = new Set();
const daemons = new Set();

before(async () => {
  root = await realpath(await mkdtemp(join(tmpdir(), "sm-p-")));
  stateDir = join(root, "ipab");
  await hostClient.ensureSecureDirectory(stateDir);
  host = new L1Host({
    stateDir,
    initTrust: true,
    maintenanceIntervalMs: 0,
    ...(await publicationKernelOptions(process.env.SM_IPAB)),
  });
  starts.attempted++;
  boot = await host.start();
  starts.succeeded++;
  assert.equal(boot.kernel.abiVersion, "2.0.0");
  const identity = host.getStore().getWorkspace();
  assert.ok(identity.kernelPid > 0);
  assert.ok(identity.kernelBoot);
  ipc = new hostClient.L1IpcClient({ stateDir });
});

after(async () => {
  if (!root) return;
  const failures = [];
  const clean = async (fn) => {
    try {
      await fn();
    } catch (error) {
      failures.push(error);
    }
  };
  await clean(async () => {
    for (const daemon of daemons) await clean(() => stop(daemon));
    for (const publisher of running) await clean(() => publisher.stop());
    const identity = host.getStore().getWorkspace();
    assert.equal((await ipc.hostStatus()).workbenchRunId, boot.workbenchRunId);
    assert.deepEqual(starts, { attempted: 1, succeeded: 1 });
    console.log(
      `P-06 Host=${starts.succeeded}/${starts.attempted} kernelPid=${identity.kernelPid} kernelBoot=${identity.kernelBoot}; native crash fixtures use isolated processes`,
    );
  });
  await clean(() => host?.stop());
  await clean(() => rm(root, { force: true, recursive: true, maxRetries: 10 }));
  if (failures.length)
    throw new AggregateError(failures, "Publication smoke cleanup failed");
  console.log("P-06 cleanup: completed");
});

async function home(name) {
  const path = join(root, name);
  await hostClient.ensureSecureDirectory(path);
  await hostClient.ensureSecureDirectory(join(path, "run"));
  return { path, id: randomUUID() };
}

async function start(home, factories, initialize, authorizeSource) {
  const daemon = await startDaemon({
    home: home.path,
    publication: {
      homeId: home.id,
      host: factories,
      core,
      initialize,
      authorizeSource,
    },
    recover: async () => {},
    stopExecutions: async () => {},
    report,
  });
  daemons.add(daemon);
  return daemon;
}

async function stop(daemon) {
  await daemon.stop();
  daemons.delete(daemon);
}

async function assertRemoteDenied() {
  const server = createServer(
    createGatewayRequestHandler({
      hostApi: host.getHostApi(),
      connections: {
        beginRequest: async () => ({
          principal: { deviceId: "fixture" },
          tracked: { controller: new AbortController() },
          release() {},
        }),
      },
    }),
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const reply = await fetch(
      `http://127.0.0.1:${server.address().port}/v1/local/private/content/commit`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "{}",
        signal: AbortSignal.timeout(5_000),
      },
    );
    assert.equal(reply.status, 403);
    assert.match(await reply.text(), /PRIVATE_LOCAL_ONLY/);
  } finally {
    const closed = once(server, "close");
    server.close();
    server.closeAllConnections();
    await closed;
  }
}

const token = (daemon, squadIds, methods, principalId = randomUUID()) =>
  daemon.grants.issue({
    actor: "Assistant",
    principalId,
    squadIds,
    methods,
    expiresAt: Date.now() + 60_000,
  }).token;
const requests = (home, candidate) => {
  using db = new DatabaseSync(join(home.path, "runtime.sqlite"), {
    readOnly: true,
  });
  return db
    .prepare(
      "SELECT state, cleanup, fence, attempt FROM requests WHERE candidate = ?",
    )
    .all(candidate)
    .map((row) => ({ ...row }));
};

test("P-01–P-05 managed publication smoke", { timeout: 65_000 }, async (t) => {
  const shared = () => ipc.content.snapshot().then(({ headCid }) => headCid);
  const main = await shared();
  const a = await home("a");
  const b = await home("b");
  const base = fixtureHostFactories(stateDir);
  const privateContent = ipc.localContent.private;
  const published = [],
    handoff = [];
  const nativeIdentity = host.getStore().getWorkspace();
  let fault;
  let recordDrafts = false;
  let bHead;
  let bState;
  let cid;
  const factories = {
    ...base,
    connectManagedHome: fixtureHostFactories(stateDir, (client) => {
      const decorate = (binding) => ({
        ...binding,
        async commit(input) {
          const business = input.changes.find(({ path }) =>
            /^\/homes\/[^/]+\/squads\/[^/]+$/.test(path),
          );
          const result = await binding.commit(input);
          if (
            recordDrafts &&
            input.changes.some(({ path }) => path.includes("/pins/"))
          )
            handoff.push("pin");
          if (business) {
            published.push(business.cid);
            if (fault) {
              fault = false;
              client.close();
              throw new Error(
                "test: persisted switch, response intentionally discarded",
              );
            }
          }
          return result;
        },
      });
      return {
        initialize: async (...args) =>
          decorate(await client.initialize(...args)),
        resume: async (...args) => decorate(await client.resume(...args)),
        close: () => client.close(),
      };
    }).connectManagedHome,
    async openLocalContent() {
      const local = await base.openLocalContent();
      return {
        ...local,
        content: {
          ...local.content,
          async createTemporaryRoot(input) {
            const draft = await local.content.createTemporaryRoot(input);
            if (!recordDrafts) return draft;
            handoff.push("draft");
            return {
              ...draft,
              async release() {
                assert.ok(
                  handoff.includes("pin"),
                  "Released Core draft before durable pin",
                );
                await draft.release();
                handoff.push("release");
              },
            };
          },
        },
      };
    },
  };
  let stashed = "";
  const launcher = createCliLauncher({
    home: a.path,
    report,
    authorizeAttachment: () => false,
    privateContent: {
      ...privateContent,
      async createTemporaryRoot(input) {
        const draft = await privateContent.createTemporaryRoot(input);
        cliLeases++;
        return {
          ...draft,
          async release() {
            await draft.release();
            cliLeases--;
          },
        };
      },
    },
  });
  let cliLeases = 0;
  const authorize = (call, source, frozen) =>
    launcher.authorizeSource(call, source, frozen) ||
    (source.kind === "cid" && source.cid === stashed);
  let first = await start(a, factories, true, authorize);
  const second = await start(b, base, true);
  const create = async (daemon, name) => {
    const reply = await rpc(
      daemon.addresses.ipc,
      token(daemon, [], ["squad.create"]),
      "squad.create",
      { name, description: "" },
    );
    assert.ok(reply.result, JSON.stringify(reply));
    return reply.result;
  };
  let alpha, beta, alphaHead;
  const kernel = host.getKernelClient();
  const at = (identity, path) =>
    kernel.content.inspect({ target: { rootId: identity.rootId, path } });
  const identityA = factIdentity(a.path);
  const identityB = factIdentity(b.path);
  const verifyIsolation = async () => {
    assert.equal(await shared(), main);
    assert.equal(
      (await kernel.root.inspect({ rootId: identityB.rootId })).headCid,
      bHead,
    );
    assert.deepEqual(readState(b), bState);
    for (const [own, other] of [
      [identityA, identityB],
      [identityB, identityA],
    ]) {
      await assert.rejects(at(own, `/homes/${other.homeId}`), {
        code: "content.notFound",
      });
    }
    const identity = host.getStore().getWorkspace();
    assert.equal(identity.kernelPid, nativeIdentity.kernelPid);
    assert.equal(identity.kernelBoot, nativeIdentity.kernelBoot);
  };
  const inspect = (root, path) =>
    privateContent.content.inspect({ target: { root, path } });
  const methods = [
    "squad.get",
    "squad.list",
    "wiki.put",
    "wiki.get",
    "wiki.move",
    "runtime.subscribe",
  ];
  const issue = () =>
    token(
      first,
      [alpha.value.id, beta.value.id, unloaded.value.id],
      methods,
      "publication-smoke",
    );
  const call = (method, params, id) =>
    rpc(
      first.addresses.ipc,
      issue(),
      method,
      { squadId: alpha.value.id, ...params },
      id,
    );
  let unloaded;
  try {
    await t.test(
      "P-01 same Host: Home exclusivity, cross-root rejection and unchanged main",
      async () => {
        const lock = await start(a, base, false).then(
          async (duplicate) => {
            await stop(duplicate);
            assert.fail("Accepted second Home writer");
          },
          (error) => error,
        );
        assert.match(lock.code ?? lock.message, /HOME|BUSY|LOCK|UNAVAILABLE/i);
        [alpha, beta] = await Promise.all([
          create(first, "Alpha"),
          create(second, "Beta"),
        ]);
        unloaded = await create(first, "Unloaded");
        assert.notEqual(identityA.rootId, identityB.rootId);
        assert.equal(identityA.deviceId, identityB.deviceId);
        assert.notEqual(alpha.value.id, beta.value.id);
        bHead = (await kernel.root.inspect({ rootId: identityB.rootId }))
          .headCid;
        bState = readState(b);
        alphaHead = readState(a).find(
          ({ scope }) => scope === alpha.value.id,
        ).root;
        assert.equal(
          (await at(identityA, `/homes/${a.id}/squads/${alpha.value.id}`)).cid,
          alphaHead,
        );
        assert.equal(
          (await at(identityB, `/homes/${b.id}/squads/${beta.value.id}`)).cid,
          bState.find(({ scope }) => scope === beta.value.id).root,
        );
        const cross = await call("squad.get", { squadId: beta.value.id });
        assert.ok(
          ["NOT_FOUND", "FORBIDDEN", "UNAVAILABLE"].includes(
            cross.error?.data?.code,
          ),
          JSON.stringify(cross),
        );
        await verifyIsolation();
      },
    );

    await t.test(
      "P-02/P-05 Core draft, durable handoff, IPC subscription and CLI private source",
      async () => {
        const stream = await channel(
          first.addresses.ipc,
          issue(),
          "/events",
          "text/event-stream",
          "runtime.subscribe",
          { squadId: alpha.value.id },
        );
        const events = versionEvents(stream);
        try {
          assert.deepEqual((await events.next()).value, {
            event: "bundle",
            data: { cid: alphaHead },
          });
          assert.equal((await events.next()).value.event, "runtime");
          const listing = await rpc(
            first.addresses.ipc,
            issue(),
            "squad.list",
            { page },
          );
          assert.equal(
            listing.result.items.find(({ id }) => id === unloaded.value.id)
              .runtimeStatus,
            "unloaded",
          );
          const cli = async (argv, body = "") => {
            const principal = randomUUID();
            const { child, finished } = launcher.launch({
              principal,
              token: token(
                first,
                [alpha.value.id],
                ["wiki.put", "wiki.get"],
                principal,
              ),
              argv: [...argv, "--squad", alpha.value.id, "--json"],
              stdio: ["pipe", "pipe", "pipe"],
            });
            const output = [],
              errors = [];
            child.stdout.on("data", (bytes) => output.push(bytes));
            child.stderr.on("data", (bytes) => errors.push(bytes));
            child.stdin.end(body);
            try {
              const [[exit]] = await Promise.all([
                once(child, "close", { signal: AbortSignal.timeout(20_000) }),
                finished,
              ]);
              assert.equal(exit, 0, Buffer.concat(errors).toString());
              return JSON.parse(Buffer.concat(output).toString());
            } finally {
              if (child.exitCode === null && child.signalCode === null) {
                const closed = once(child, "close");
                child.kill("SIGKILL");
                await closed;
              }
              await finished;
            }
          };
          recordDrafts = true;
          const put = await cli(
            [
              "wiki",
              "put",
              "--path",
              "smoke.md",
              "--body",
              "-",
              "--create-only",
              "--generation",
              alpha.generation,
            ],
            "R5 real CLI private source",
          );
          recordDrafts = false;
          assert.equal(cliLeases, 0);
          assert.equal(handoff[0], "draft");
          assert.ok(handoff.indexOf("pin") < handoff.indexOf("release"));
          assert.ok(handoff.indexOf("pin") >= 0);
          assert.ok(handoff.indexOf("release") >= 0);
          const bundle = published.at(-1);
          assert.deepEqual((await events.next()).value, {
            event: "bundle",
            data: { cid: bundle },
          });
          cid = (await inspect(bundle, "/wiki/smoke.md")).cid;
          assert.equal(requests(a, bundle)[0].state, "committed");
          const got = await cli([
            "wiki",
            "get",
            "--path",
            "smoke.md",
            "--bundle-cid",
            bundle,
          ]);
          assert.equal(
            Buffer.from(got.data.content, "base64").toString(),
            "R5 real CLI private source",
          );
          const moved = await call("wiki.move", {
            generation: alpha.generation,
            fromPath: "smoke.md",
            toPath: "moved.md",
            expectedRef: put.data.value,
          });
          assert.ok(moved.result, JSON.stringify(moved));
          assert.equal((await inspect(bundle, "/wiki/smoke.md")).cid, cid);
          assert.equal(
            (await inspect(moved.result.bundleCid, "/wiki/moved.md")).cid,
            cid,
          );
        } finally {
          stream.destroy();
          await events.return();
        }
        await verifyIsolation();
      },
    );

    await t.test(
      "P-03 simultaneous real P/F compare-and-swap has exactly one winner",
      async () => {
        // Use a dedicated Home: competing writers must not bypass the live daemon's ownership lock.
        const isolated = await home("race");
        await start(isolated, base, true).then(stop);
        const identity = factIdentity(isolated.path);
        const open = (factories = base) =>
          openPrivatePublisher({
            factories,
            intent: { kind: "resume", expected: identity },
            verifyOwner: async () => {},
            report,
          });
        const publisher = await open();
        running.add(publisher);
        const scope = randomUUID();
        const before = await publisher.pair(scope);
        const ready = Promise.withResolvers();
        let count = 0;
        const next = await Promise.all(
          [0, 1].map(async (index) => {
            const draft = await publisher.draft(null);
            try {
              const { cid } = await draft.client.uploadFile(
                Buffer.from(`candidate ${index}`),
              );
              await draft.client.content.commit({
                expectedHead: await draft.candidate(),
                changes: [
                  {
                    path: "/marker",
                    kind: "bind",
                    cid,
                    expect: { kind: "absent" },
                  },
                ],
              });
              const root = await draft.candidate();
              const id = randomUUID();
              const fence = await publisher.token(id);
              return { draft, pair: { root, fence } };
            } catch (error) {
              await draft.release();
              throw error;
            }
          }),
        );
        try {
          const outcomes = await Promise.all(
            next.map(async (entry) => {
              if (++count === 2) ready.resolve();
              await ready.promise;
              return publisher.publish(scope, before, entry.pair);
            }),
          );
          assert.deepEqual([...outcomes].sort(), [false, true]);
          const winner = next[outcomes.indexOf(true)];
          assert.deepEqual(await publisher.pair(scope), winner.pair);
          assert.ok((await inspect(winner.pair.root, "/marker")).cid);
          assert.deepEqual(await publisher.pins(scope), []);
          assert.equal(
            requests(isolated, next[outcomes.indexOf(false)].pair.root).length,
            0,
          );
          await assertRemoteDenied();
          await publisher.stop();
          running.delete(publisher);
          let endpoint = "https://127.0.0.1";
          const observed = {
            ...base,
            async openLocalContent() {
              const route = await base.openLocalContent();
              return {
                ...route,
                async verify() {
                  return { ...(await route.verify()), endpoint };
                },
              };
            },
          };
          await assert.rejects(open(observed), { code: "UNAVAILABLE" });
          endpoint = ipc.endpoint;
          const bound = await open(observed);
          running.add(bound);
          let sends = 0;
          const journal = openPublication({
            home: isolated.path,
            homeId: storedHomeId(isolated),
            report,
            host: {
              ...bound,
              async token(value) {
                const token = await bound.token(value);
                endpoint = "https://127.0.0.1";
                return token;
              },
              async publish(...args) {
                sends++;
                return bound.publish(...args);
              },
            },
          });
          const fresh = randomUUID();
          try {
            await journal.recover();
            await assert.rejects(
              journal.execute({
                key: "revoked-write",
                scope: fresh,
                fingerprint: "smoke-request",
                timestamp: 100,
                retainUntil: 200,
                authorize() {},
                async build() {
                  return {
                    candidate: winner.pair.root,
                    generation: uuidV7(),
                    result: null,
                  };
                },
              }),
              { code: "UNAVAILABLE" },
            );
            assert.equal(sends, 0);
            assert.equal(bound.revoked.aborted, true);
          } finally {
            await journal.close();
            await bound.stop();
            running.delete(bound);
          }
          endpoint = ipc.endpoint;
          const reopened = await open();
          try {
            assert.deepEqual(await reopened.pair(fresh), {
              root: null,
              fence: null,
            });
            assert.deepEqual(await reopened.pair(scope), winner.pair);
          } finally {
            await reopened.stop();
          }
        } finally {
          await Promise.all(next.map(({ draft }) => draft.release()));
          await publisher.stop();
          running.delete(publisher);
        }
        await verifyIsolation();
      },
    );

    await t.test(
      "P-04 real switch loses ACK, then reconciles durable receipt without re-publishing",
      async () => {
        stashed = cid;
        const request = uuidV7();
        const params = {
          generation: alpha.generation,
          path: "ack.md",
          source: { kind: "cid", cid },
          expectedRef: null,
        };
        const count = published.length;
        fault = true;
        const lost = await call("wiki.put", params, request);
        assert.equal(
          lost.error?.data?.code,
          "COMMIT_UNKNOWN",
          JSON.stringify(lost),
        );
        assert.equal(published.length, count + 1);
        const switched = published.at(-1);
        assert.equal(
          (await at(identityA, `/homes/${a.id}/squads/${alpha.value.id}`)).cid,
          switched,
        );
        const active = requests(a, switched);
        assert.equal(active.length, 1);
        assert.ok(["unknown", "prepared"].includes(active[0].state));
        assert.equal(active[0].cleanup, 1);
        const pinPath = `/homes/${a.id}/control/${alpha.value.id}/pins/${active[0].attempt}`;
        assert.equal((await at(identityA, pinPath)).cid, switched);
        assert.equal((await inspect(switched, "/wiki/ack.md")).cid, cid);
        const oldBoot = first.addresses.bootId;
        await stop(first);
        first = await start(a, factories, false, authorize);
        assert.notEqual(first.addresses.bootId, oldBoot);
        const replay = await call("wiki.put", params, request);
        assert.equal(
          replay.result?.bundleCid,
          switched,
          JSON.stringify(replay),
        );
        assert.deepEqual(await call("wiki.put", params, request), replay);
        assert.deepEqual(requests(a, switched), [
          { ...active[0], state: "committed", cleanup: 0 },
        ]);
        const checkpoint = readState(a).find(
          ({ scope }) => scope === alpha.value.id,
        );
        assert.equal(checkpoint.root, switched);
        assert.equal(checkpoint.fence, active[0].fence);
        await assert.rejects(at(identityA, pinPath), {
          code: "content.notFound",
        });
        assert.equal(published.length, count + 1);
        assert.equal((await inspect(switched, "/wiki/ack.md")).cid, cid);
        await verifyIsolation();
      },
    );
  } finally {
    await stop(first);
    await stop(second);
  }
});

function readState(home) {
  using db = new DatabaseSync(join(home.path, "runtime.sqlite"), {
    readOnly: true,
  });
  return db.prepare("SELECT * FROM squad_state ORDER BY scope").all();
}

function storedHomeId(home) {
  using db = new DatabaseSync(join(home.path, "runtime.sqlite"), {
    readOnly: true,
  });
  return db.prepare("SELECT home_id FROM home_meta").get().home_id;
}

registerNativeHostSmoke(() => ({ host, stateDir }));
registerGuardedSmoke();
registerCrashSmoke();
