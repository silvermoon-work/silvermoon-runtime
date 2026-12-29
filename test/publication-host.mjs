import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { createServer, request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import wabtFactory from "wabt";
import { startCheck } from "../dist/checker.js";
import { startDaemon } from "../packages/runtime-daemon/dist/index.js";
import { uuidV7 } from "../packages/runtime-daemon/dist/gateway.js";
import { restoreIndexes } from "../packages/runtime-daemon/dist/derived-index.js";
import { acquireHome } from "../packages/runtime-daemon/dist/home.js";
import { openPrivatePublisher } from "../packages/runtime-daemon/dist/private-publisher.js";
import { openPublication } from "../packages/runtime-daemon/dist/publication.js";
import { getCheckerFixtureSupervisor } from "./execution-fixtures.mjs";

async function load(env, ...path) {
  const root = process.env[env];
  if (!root) throw new Error(`Missing pinned checkout: ${env}`);
  return import(pathToFileURL(join(root, ...path)).href);
}

const { L1Host } = await load(
  "SM_IPAB",
  "packages",
  "host",
  "dist",
  "index.js",
);
const { L1IpcClient, ensureSecureDirectory } = await load(
  "SM_IPAB",
  "packages",
  "host-client",
  "dist",
  "index.js",
);
const { createGatewayRequestHandler } = await load(
  "SM_IPAB",
  "packages",
  "gateway",
  "dist",
  "index.js",
);
const { SilvermoonCore, abiVersion } = await load(
  "SM_CORE",
  "packages",
  "core",
  "dist",
  "index.js",
);
assert.equal(abiVersion, "0.2.0");
const homeId = "fixture";
const report = (code) => process.stderr.write(`${code}\n`);
const options = { initTrust: true, maintenanceIntervalMs: 0 };
const factories = {
  createStateDirectory: ensureSecureDirectory,
  createHost: (stateDir) => new L1Host({ stateDir, ...options }),
  createClient: (stateDir) => new L1IpcClient({ stateDir }),
};

async function checkRestrictedChecker() {
  const wabt = await wabtFactory();
  const module = wabt.parseWat(
    "fixture.wat",
    `(module
    (import "runtime" "publish" (func))
    (memory (export "memory") 1 1)
    (func (export "alloc") (param i32) (result i32) i32.const 16)
    (func (export "check") (param i32 i32) (result i64) i64.const 0))`,
  );
  const digest = (data) => createHash("sha256").update(data).digest("hex");
  const checker = [
    ["check.wasm", Buffer.from(module.toBinary({}).buffer)],
    [
      "checker.json",
      Buffer.from('{"version":1,"entry":"check.wasm","parameters":{}}'),
    ],
  ].map(([path, bytes]) => ({
    path,
    bytes,
    kind: "file",
    digest: digest(bytes),
  }));
  module.destroy();
  const checkerRef = digest(
    JSON.stringify(checker.map(({ path, digest }) => [path, digest])),
  );
  const handle = startCheck(
    {
      binding: {
        executionId: "test-check",
        submissionId: 1,
        gateId: "gate",
        artifactDigest: "fixture",
      },
      checkerRef,
      checker,
      input: [],
      parameters: {},
      timeoutMs: 10_000,
      authorized: (ref) => ref === checkerRef,
      verifyArtifact: () => true,
      isCurrent: () => true,
    },
    await getCheckerFixtureSupervisor(),
  );
  assert.deepEqual(await handle.done, {
    kind: "error",
    diagnostic: "ISOLATION",
  });
}

async function fixture(fn) {
  const root = await mkdtemp(join(tmpdir(), "sm-host-"));
  const home = join(root, "home");
  try {
    await ensureSecureDirectory(home);
    await ensureSecureDirectory(join(home, "run"));
    const physical = await realpath(home);
    await fn(physical, join(physical, "publication-host"));
  } finally {
    await rm(root, { force: true, recursive: true });
  }
}

function rpc(socketPath, token, method, params, id = uuidV7()) {
  return new Promise((resolve, reject) => {
    const req = request(
      {
        socketPath,
        agent: false,
        path: "/rpc",
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          accept: "application/json",
          "content-type": "application/json",
        },
      },
      (res) => {
        let text = "";
        res.setEncoding("utf8");
        res.on("data", (chunk) => {
          text += chunk;
        });
        res.on("end", () => {
          if (!text) {
            resolve({ httpStatus: res.statusCode });
            return;
          }
          try {
            resolve(JSON.parse(text));
          } catch (error) {
            reject(error);
          }
        });
        res.on("error", reject);
      },
    );
    req.on("error", reject);
    req.end(JSON.stringify({ jsonrpc: "2.0", id, method, params }));
  });
}

function attached(host) {
  return {
    ...factories,
    createHost: () => ({
      start: async () => {},
      stop: async () => {},
      getEndpoint: () => host.getEndpoint(),
    }),
  };
}

async function fixedHost(home, stateDir, fn) {
  await ensureSecureDirectory(stateDir);
  const host = new L1Host({ stateDir, ...options });
  try {
    const status = await host.start();
    assert.equal(status.kernel?.implementation.version, "0.3.1-rc.1");
    const publisher = await openPrivatePublisher({
      home,
      homeId,
      factories: attached(host),
      initialize: true,
      report,
    });
    await fn(host, publisher);
  } finally {
    await host.stop();
  }
}

const write = {
  key: "original-request",
  scope: "squad",
  fingerprint: "request",
  timestamp: 100,
  retainUntil: 200,
  authorize() {},
};

async function crashingWriter(home, endpoint) {
  const owner = await acquireHome(home);
  const publisher = await openPrivatePublisher({
    home,
    homeId,
    initialize: false,
    report,
    factories: {
      ...factories,
      createHost: () => ({
        start: async () => {},
        stop: async () => {},
        getEndpoint: () => endpoint,
      }),
    },
  });
  const journal = openPublication({
    home,
    homeId,
    initialize: true,
    report,
    host: {
      ...publisher,
      async verify(probe) {
        await owner.verify();
        await publisher.verify(probe);
      },
      async publish(...args) {
        assert.equal(await publisher.publish(...args), true);
        setInterval(() => {}, 1 << 30);
        process.send("swapped");
        return new Promise(() => {});
      },
    },
  });
  await journal.recover();
  await journal.execute({
    ...write,
    async build() {
      const draft = await publisher.draft(null);
      const value = await draft.client.uploadFile(
        Buffer.from("synthetic business"),
      );
      await draft.client.content.commit({
        expectedHead: await draft.candidate(),
        changes: [
          {
            path: "/business",
            kind: "bind",
            cid: value.cid,
            expect: { kind: "absent" },
          },
        ],
      });
      return {
        candidate: await draft.candidate(),
        generation: uuidV7(),
        result: { stored: true },
        facts: [
          {
            table: "executions",
            key: "synthetic",
            version: 1,
            value: { status: "done" },
          },
        ],
        release: draft.release,
      };
    },
  });
}

if (process.argv[2] === "--crash-writer") {
  await crashingWriter(process.argv[3], process.argv[4]);
} else {
  test(
    "H1/H5: private daemon publication, real Core update, no shared changes",
    { timeout: 100_000 },
    () =>
      fixture(async (home, stateDir) => {
        let host;
        const config = {
          home,
          recover: async () => {},
          stopExecutions: async () => {},
          admitWorker: () => true,
          report,
          application: { authorize: () => true },
          publication: {
            homeId,
            initialize: true,
            host: {
              ...factories,
              createHost(dir) {
                host = factories.createHost(dir);
                return host;
              },
              createClient(dir) {
                const ipc = factories.createClient(dir);
                const route = ipc.localContent.private;
                const create = route.createTemporaryRoot;
                route.createTemporaryRoot = async (input) => {
                  temporaryRoots++;
                  if (temporaryRootsUnavailable)
                    throw new Error("synthetic temporary root quota exhausted");
                  if (rollbackBarrier?.cid === input.cid) {
                    rollbackBarrier.entered.resolve();
                    await rollbackBarrier.resume.promise;
                  }
                  return create(input);
                };
                return ipc;
              },
            },
            authorizeRollback: () => true,
            authorizeSource: (_call, source, fixed) =>
              source.kind === "ipab" &&
              source.path === "/fixture" &&
              (fixed === undefined || fixed.cid === fixtureCid),
            async build({ call, root, frozen }) {
              assert.equal(root.localContent, undefined);
              const core = new SilvermoonCore({ root });
              const { name, generation } = call.request.params;
              if (call.request.method === "task.stage.setContract") {
                attachmentBuilds++;
                assert.equal(frozen[0].cid, fixtureCid);
                return { result: { generation, rev: 1 } };
              }
              if (call.request.method === "wiki.put") {
                assert.equal(frozen[0].cid, fixtureCid);
                // Change the input name after the original CID has been frozen/imported.
                await privateClient.content.commit({
                  expectedHead: null,
                  changes: [
                    {
                      path: "/fixture",
                      kind: "remove",
                      expect: { kind: "equal", cid: fixtureCid },
                    },
                  ],
                });
                const { headCid } = await root.content.snapshot();
                const candidate = await root.content.commit({
                  expectedHead: headCid,
                  changes: Array.from({ length: 950 }, (_, index) => ({
                    path: `/wiki/${String(index).padStart(4, "0")}-${"x".repeat(240)}`,
                    kind: "bind",
                    expect: { kind: "absent" },
                    cid: frozen[0].cid,
                  })),
                });
                const edge = await core.query({
                  type: "stat",
                  path: `wiki/0949-${"x".repeat(240)}`,
                });
                assert.equal(edge.cid, fixtureCid);
                return {
                  result: {
                    generation,
                    bundleCid: candidate.headCid,
                    value: "wiki:fixture",
                  },
                };
              }
              await core.apply({
                actor: { kind: "assistant" },
                expectedGeneration: generation,
                action: { type: "squad.setName", name },
              });
              const after = await core.query({ type: "squad.get" });
              return {
                result: { rev: after.rev, generation: after.generation },
              };
            },
          },
        };
        let privateClient;
        let fixtureCid;
        let rollbackBarrier;
        let attachmentBuilds = 0;
        let temporaryRoots = 0;
        let temporaryRootsUnavailable = false;
        const daemon = await startDaemon(config);
        try {
          await assert.rejects(startDaemon(config), /HOME_IN_USE/);
          const client = factories.createClient(stateDir);
          const shared = await client.content.snapshot();
          const controller = new AbortController();
          const events = await client.openEvents({
            topics: ["content.headChanged"],
            sessions: "*",
            lastEventId: shared.cursor,
            signal: controller.signal,
          });
          const received = [];
          const read = (async () => {
            try {
              for await (const event of events.bytes)
                received.push(Buffer.from(event).toString());
            } catch (error) {
              if (!controller.signal.aborted) throw error;
            }
          })();
          try {
            const issue = (squadIds) =>
              daemon.grants.issue({
                actor: "Assistant",
                principalId: "fixture",
                methods: [
                  "squad.create",
                  "squad.setName",
                  "squad.get",
                  "wiki.put",
                  "batch",
                  "task.activate",
                  "task.stage.setContract",
                  "policy.get",
                  "policy.put",
                ],
                expiresAt: Date.now() + 60_000,
                squadIds,
              });
            const params = { name: "before", description: "" };
            const first = issue([]);
            const id = uuidV7();
            const created = await rpc(
              daemon.addresses.ipc,
              first.token,
              "squad.create",
              params,
              id,
            );
            assert.ok(created.result, JSON.stringify(created));
            assert.deepEqual(
              await rpc(
                daemon.addresses.ipc,
                first.token,
                "squad.create",
                params,
                id.toUpperCase(),
              ),
              { ...created, id: id.toUpperCase() },
            );
            const {
              generation,
              value: { id: squadId },
            } = created.result;
            const second = issue([squadId]);
            const workerSpec = {
              actor: "Worker",
              principalId: "test-worker",
              methods: ["squad.setName", "note.save"],
              expiresAt: Date.now() + 60_000,
              squadIds: [squadId],
              dispatch: {
                squadId,
                generation,
                dispatchId: uuidV7(),
                executionId: uuidV7(),
                runtimeId: daemon.addresses.bootId,
                taskId: "fixture-task",
                stageId: "fixture-stage",
                role: "dev",
                active: true,
                expectedTaskRev: 1,
                assignment: { kind: "proposal" },
                createdBacklogIds: new Set(),
              },
            };
            const worker = daemon.grants.issue(workerSpec);
            const deniedHostMethod = await rpc(
              daemon.addresses.ipc,
              worker.token,
              "content.commit",
              {},
            );
            assert.equal(deniedHostMethod.error?.code, -32601);
            await checkRestrictedChecker();
            assert.equal(
              (
                await rpc(daemon.addresses.ipc, worker.token, "squad.setName", {
                  squadId,
                  generation,
                  name: "not authorized",
                })
              ).error?.data?.code,
              "FORBIDDEN",
            );
            const path = `/homes/${homeId}/squads/${squadId}`;
            privateClient = client.localContent.private;
            const initial = await privateClient.content.inspect({
              target: { path, root: null },
            });
            assert.notEqual(initial.cid, initial.rootCid);
            assert.notEqual(
              (await client.content.probe({ cids: [initial.cid] })).states[0],
              "complete",
            );
            const renamed = await rpc(
              daemon.addresses.ipc,
              second.token,
              "squad.setName",
              { squadId, generation, name: "after" },
            );
            assert.deepEqual(renamed.result, { generation, rev: 1 });
            assert.deepEqual(
              (
                await rpc(daemon.addresses.ipc, second.token, "squad.get", {
                  squadId,
                })
              ).result,
              {
                id: squadId,
                generation,
                rev: 1,
                name: "after",
                description: "",
              },
            );
            const renamedRoot = await privateClient.content.snapshot();
            const policy = {
              concurrency: 2,
              defaultBinding: null,
              roleBindings: {},
            };
            const rootsBeforeLocalCalls = temporaryRoots;
            temporaryRootsUnavailable = true;
            assert.equal(
              (
                await rpc(daemon.addresses.ipc, second.token, "squad.get", {
                  squadId,
                })
              ).result?.name,
              "after",
            );
            const policyResult = await rpc(
              daemon.addresses.ipc,
              second.token,
              "policy.put",
              { squadId, expectedVersion: 0, ...policy },
            );
            assert.deepEqual(policyResult.result, { version: 1, ...policy });
            assert.deepEqual(
              (
                await rpc(daemon.addresses.ipc, second.token, "policy.get", {
                  squadId,
                })
              ).result,
              policyResult.result,
            );
            assert.deepEqual(
              await privateClient.content.snapshot(),
              renamedRoot,
            );
            assert.deepEqual(
              (
                await rpc(daemon.addresses.ipc, worker.token, "note.save", {
                  squadId,
                  text: "local only",
                })
              ).result,
              { version: 1 },
            );
            assert.deepEqual(
              await privateClient.content.snapshot(),
              renamedRoot,
            );
            assert.equal(temporaryRoots - rootsBeforeLocalCalls, 0);
            temporaryRootsUnavailable = false;
            fixtureCid = (
              await privateClient.uploadFile(Buffer.from("fixture input"))
            ).cid;
            await privateClient.content.commit({
              expectedHead: null,
              changes: [
                {
                  path: "/fixture",
                  kind: "bind",
                  cid: fixtureCid,
                  expect: { kind: "absent" },
                },
              ],
            });
            const wikiParams = {
              squadId,
              generation,
              path: "fixture",
              expectedRef: null,
              source: { kind: "ipab", path: "/fixture" },
            };
            const contract = {
              text: "",
              attachments: [{ kind: "ipab", path: "/denied" }],
            };
            const stage = { taskId: "fixture-task", stageId: "impl", contract };
            const batch = {
              squadId,
              mode: { kind: "write", generation },
              operations: [{ method: "task.stage.setContract", params: stage }],
            };
            for (const [method, args] of [
              ["task.stage.setContract", { squadId, generation, ...stage }],
              ["batch", batch],
              [
                "task.activate",
                {
                  squadId,
                  generation,
                  taskId: stage.taskId,
                  plan: {
                    kind: "inline",
                    stages: [
                      { stageId: "impl", proposer: "dev", contract, gates: [] },
                    ],
                  },
                },
              ],
            ]) {
              const denied = await rpc(
                daemon.addresses.ipc,
                second.token,
                method,
                args,
              );
              assert.equal(
                denied.error?.data?.code,
                "FORBIDDEN",
                JSON.stringify(denied),
              );
            }
            assert.equal(attachmentBuilds, 0);
            const attachmentId = uuidV7();
            const attachment = {
              squadId,
              generation,
              ...stage,
              contract: { text: "", attachments: [wikiParams.source] },
            };
            const setContract = () =>
              rpc(
                daemon.addresses.ipc,
                second.token,
                "task.stage.setContract",
                attachment,
                attachmentId,
              );
            const originalAttachment = await setContract();
            assert.deepEqual(originalAttachment.result, { generation, rev: 1 });
            const wikiId = uuidV7();
            const wiki = await rpc(
              daemon.addresses.ipc,
              second.token,
              "wiki.put",
              wikiParams,
              wikiId,
            );
            assert.equal(
              wiki.result?.value,
              "wiki:fixture",
              JSON.stringify(wiki),
            );
            assert.deepEqual(await setContract(), originalAttachment);
            assert.equal(attachmentBuilds, 1);
            assert.deepEqual(
              await rpc(
                daemon.addresses.ipc,
                second.token,
                "wiki.put",
                wikiParams,
                wikiId,
              ),
              wiki,
            );
            daemon.grants.revoke(first.grant.id);
            assert.equal(
              (
                await rpc(
                  daemon.addresses.ipc,
                  first.token,
                  "squad.create",
                  params,
                  id,
                )
              ).httpStatus,
              401,
            );
            const published = await privateClient.content.list({
              target: { path, root: null },
              after: null,
              limit: 20,
            });
            assert.deepEqual(
              published.entries.map((entry) => entry.name),
              ["squad.json", "wiki"],
            );
            const entered = Promise.withResolvers();
            const resume = Promise.withResolvers();
            rollbackBarrier = { cid: initial.cid, entered, resume };
            const rollback = daemon.rollback({
              id: uuidV7(),
              scope: squadId,
              generation,
              target: initial.cid,
            });
            try {
              await Promise.race([entered.promise, rollback]);
              await assert.rejects(
                daemon.executions.start(
                  squadId,
                  "rollback-only",
                  [],
                  process.execPath,
                  ["--version"],
                ),
                { code: "COMMIT_UNKNOWN" },
              );
              assert.throws(
                () => daemon.grants.issue(workerSpec),
                /WORKER_ISOLATION_UNAVAILABLE/,
              );
            } finally {
              resume.resolve();
            }
            const rolledBack = await rollback;
            rollbackBarrier = undefined;
            assert.notEqual(rolledBack.generation, generation);
            const rolledDraft = await privateClient.createTemporaryRoot({
              cid: rolledBack.bundleCid,
            });
            try {
              const core = new SilvermoonCore({ root: rolledDraft.client });
              const result = await core.query({ type: "squad.get" });
              assert.equal(result.generation, rolledBack.generation);
              assert.equal(result.name, "before");
            } finally {
              await rolledDraft.release();
            }
            const nextWrite = await rpc(
              daemon.addresses.ipc,
              second.token,
              "squad.setName",
              {
                squadId,
                generation: rolledBack.generation,
                name: "after rollback",
              },
            );
            assert.deepEqual(nextWrite.result, {
              generation: rolledBack.generation,
              rev: 1,
            });
            assert.throws(
              () => daemon.grants.issue(workerSpec),
              /WORKER_ISOLATION_UNAVAILABLE/,
            );
            assert.deepEqual(
              (
                await rpc(daemon.addresses.ipc, second.token, "policy.get", {
                  squadId,
                })
              ).result,
              policyResult.result,
            );
            assert.equal(
              (
                await rpc(daemon.addresses.ipc, worker.token, "note.save", {
                  squadId,
                  text: "late",
                })
              ).httpStatus,
              401,
            );
            assert.equal(
              (
                await rpc(daemon.addresses.ipc, second.token, "squad.setName", {
                  squadId,
                  generation,
                  name: "expired generation",
                })
              ).error?.data?.code,
              "STALE",
            );
            assert.deepEqual(await client.content.snapshot(), shared);
            assert.doesNotMatch(received.join(""), /content\.headChanged/);
          } finally {
            controller.abort();
            events.cancel();
            await read;
          }
        } finally {
          await daemon.stop();
          assert.ok(host);
        }
      }),
  );

  test(
    "H2/H3/H5: real P/F atomic conflict, stale request, durable pin and remote denial",
    { timeout: 100_000 },
    () =>
      fixture(async (home, stateDir) => {
        let candidate;
        let protectedOnly;
        await fixedHost(home, stateDir, async (host, publisher) => {
          const client = factories.createClient(stateDir);
          const shared = await client.content.snapshot();
          const snapshot = await publisher.pair("squad");
          const draft = await publisher.draft(null);
          try {
            candidate = await draft.candidate();
            await publisher.protect("squad", "attempt", candidate);
            const fence = await publisher.token(randomUUID());
            const next = await publisher.token(randomUUID());
            assert.equal(
              await publisher.cancel("squad", snapshot, fence),
              true,
            );
            assert.equal(
              await publisher.publish("squad", snapshot, {
                root: candidate,
                fence: next,
              }),
              false,
            );
            assert.deepEqual(await publisher.pair("squad"), {
              root: null,
              fence,
            });
            assert.equal(
              await publisher.publish(
                "squad",
                { root: null, fence },
                { root: candidate, fence: next },
              ),
              true,
            );
            const unused = await publisher.token(randomUUID());
            assert.equal(
              await publisher.publish(
                "squad",
                { root: null, fence: next },
                { root: candidate, fence: unused },
              ),
              false,
            );
            assert.deepEqual(await publisher.pair("squad"), {
              root: candidate,
              fence: next,
            });
            assert.deepEqual(
              await publisher.cancel("squad", { root: null, fence }, unused),
              { root: candidate, fence: next },
            );
            const unpublished = await publisher.draft(candidate);
            try {
              const { cid } = await unpublished.client.uploadFile(
                Buffer.from("only reachable through D"),
              );
              await unpublished.client.content.commit({
                expectedHead: candidate,
                changes: [
                  {
                    path: "/retained",
                    kind: "bind",
                    cid,
                    expect: { kind: "absent" },
                  },
                ],
              });
              protectedOnly = await unpublished.candidate();
              await publisher.protect(
                "squad",
                "protection-only",
                protectedOnly,
              );
              assert.notEqual(protectedOnly, candidate);
            } finally {
              await unpublished.release();
            }
          } finally {
            await draft.release();
          }
          for (const invalid of [
            {
              endpoint: "https://127.0.0.1",
              localContent: client.localContent,
            },
            { endpoint: host.getEndpoint() },
          ]) {
            await assert.rejects(
              openPrivatePublisher({
                home,
                homeId,
                initialize: false,
                report,
                factories: { ...attached(host), createClient: () => invalid },
              }),
              { code: "UNAVAILABLE" },
            );
          }
          const remote = createServer(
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
          remote.listen(0, "127.0.0.1");
          await once(remote, "listening");
          try {
            const res = await fetch(
              `http://127.0.0.1:${remote.address().port}/v1/local/private/content/commit`,
              {
                method: "POST",
                headers: { "content-type": "application/json" },
                body: "{}",
              },
            );
            assert.equal(res.status, 403);
            assert.match(await res.text(), /PRIVATE_LOCAL_ONLY/);
          } finally {
            await new Promise((resolve) => remote.close(resolve));
          }
          assert.deepEqual(await client.content.snapshot(), shared);
        });
        await fixedHost(home, stateDir, async (_host, publisher) => {
          assert.equal(
            await publisher.protected(
              "squad",
              "protection-only",
              protectedOnly,
            ),
            true,
          );
          assert.equal(await publisher.complete(protectedOnly), true);
          assert.equal((await publisher.pair("squad")).root, candidate);
          await publisher.unprotect("squad", "protection-only", protectedOnly);
          assert.equal(
            await publisher.protected(
              "squad",
              "protection-only",
              protectedOnly,
            ),
            false,
          );
        });
      }),
  );

  test(
    "H5: reconnect and prepared writes reject lost private route or changed endpoint",
    { timeout: 100_000 },
    () =>
      fixture((home, stateDir) =>
        fixedHost(home, stateDir, async (host, publisher) => {
          const ipc = factories.createClient(stateDir);
          const shared = await ipc.content.snapshot();
          const local = attached(host);
          let routeLost = false;
          const route = ipc.localContent.private;
          const client = {
            endpoint: ipc.endpoint,
            localContent: {
              private: {
                ...route,
                createTemporaryRoot(input) {
                  if (routeLost)
                    throw new Error("synthetic private route loss");
                  return route.createTemporaryRoot(input);
                },
              },
            },
          };
          const open = () =>
            openPrivatePublisher({
              home,
              homeId,
              initialize: false,
              report,
              factories: { ...local, createClient: () => client },
            });
          const draft = await publisher.draft(null);
          const candidate = await draft.candidate();
          try {
            for (const [mode, scope] of [
              ["route", "one"],
              ["endpoint", "two"],
            ]) {
              const loseBinding = () => {
                if (mode === "route") routeLost = true;
                else client.endpoint = "https://127.0.0.1";
              };
              const restoreBinding = () => {
                routeLost = false;
                client.endpoint = ipc.endpoint;
              };
              loseBinding();
              await assert.rejects(open(), { code: "UNAVAILABLE" });
              restoreBinding();
              const bound = await open();
              const before = await publisher.pair(scope);
              let sends = 0;
              const journal = openPublication({
                home,
                homeId,
                initialize: mode === "route",
                report,
                host: {
                  ...bound,
                  async token(value) {
                    const token = await bound.token(value);
                    loseBinding();
                    return token;
                  },
                  async publish(...args) {
                    sends++;
                    return bound.publish(...args);
                  },
                },
              });
              try {
                await journal.recover();
                await assert.rejects(
                  journal.execute({
                    ...write,
                    key: scope,
                    scope,
                    async build() {
                      return { candidate, generation: uuidV7(), result: null };
                    },
                  }),
                  { code: "UNAVAILABLE" },
                );
                assert.equal(sends, 0);
                assert.deepEqual(await publisher.pair(scope), before);
                assert.equal((await publisher.pins(scope)).length, 1);
                restoreBinding();
                await journal.recover();
                assert.equal(journal.blocked(scope), true);
                assert.deepEqual(await publisher.pair(scope), before);
              } finally {
                restoreBinding();
                await journal.close();
                await bound.stop();
              }
            }
            assert.deepEqual(await ipc.content.snapshot(), shared);
          } finally {
            await draft.release();
          }
        }),
      ),
  );

  for (const divergent of [false, true]) {
    test(
      `H4: ${divergent ? "observed divergence stays fenced" : "recover the original delta once"} after actual Host switch`,
      { timeout: 100_000 },
      () =>
        fixture((home, stateDir) =>
          fixedHost(home, stateDir, async (host, publisher) => {
            const child = fork(fileURLToPath(import.meta.url), [
              "--crash-writer",
              home,
              host.getEndpoint(),
            ]);
            const closed = once(child, "exit");
            try {
              assert.equal(
                await Promise.race([
                  once(child, "message").then(([message]) => message),
                  closed.then(([code]) => `exited ${code}`),
                ]),
                "swapped",
              );
            } finally {
              child.kill("SIGKILL");
              await closed;
            }
            const published = await publisher.pair(write.scope);
            const ipc = factories.createClient(stateDir);
            const path = `/homes/${homeId}/squads/${write.scope}`;
            if (divergent)
              await ipc.localContent.private.content.commit({
                expectedHead: null,
                changes: [
                  {
                    path,
                    kind: "remove",
                    expect: { kind: "equal", cid: published.root },
                  },
                ],
              });
            const owner = await acquireHome(home);
            try {
              for (let boot = 0; boot < 2; boot++) {
                const journal = openPublication({
                  home,
                  homeId,
                  host: publisher,
                  report,
                });
                try {
                  const retry = {
                    ...write,
                    build() {
                      assert.fail("replayed");
                    },
                  };
                  await journal.recover(async (blocked) => {
                    assert.equal(blocked(write.scope), divergent);
                    if (!divergent)
                      assert.deepEqual(journal.checkpoint(write.scope), {
                        ...published,
                        generation: journal.checkpoint(write.scope).generation,
                      });
                    await assert.rejects(journal.execute(retry), {
                      code: "UNAVAILABLE",
                    });
                    await restoreIndexes({
                      home,
                      scopes: journal
                        .scopes()
                        .filter((scope) => !blocked(scope)),
                      pair: publisher.pair,
                      resolve: publisher.resolve,
                      list: publisher.list,
                    });
                  });
                  if (divergent)
                    await assert.rejects(journal.execute(retry), {
                      code: "COMMIT_UNKNOWN",
                    });
                  else
                    assert.deepEqual(await journal.execute(retry), {
                      stored: true,
                    });
                  assert.equal(
                    (await publisher.pins(write.scope)).length,
                    divergent ? 1 : 0,
                  );
                  if (divergent && boot === 0)
                    await ipc.localContent.private.content.commit({
                      expectedHead: null,
                      changes: [
                        {
                          path,
                          kind: "bind",
                          expect: { kind: "absent" },
                          cid: published.root,
                        },
                      ],
                    });
                  const db = new DatabaseSync(join(home, "runtime.sqlite"), {
                    readOnly: true,
                  });
                  try {
                    assert.equal(
                      db.prepare("SELECT count(*) AS n FROM executions").get()
                        .n,
                      divergent ? 0 : 1,
                    );
                    assert.equal(
                      db.prepare("SELECT state FROM requests").get().state,
                      divergent ? "prepared" : "committed",
                    );
                    assert.equal(
                      db.prepare("SELECT cleanup FROM requests").get().cleanup,
                      divergent ? 1 : 0,
                    );
                  } finally {
                    db.close();
                  }
                } finally {
                  await journal.close();
                }
              }
            } finally {
              await owner.release();
            }
          }),
        ),
    );
  }
}
