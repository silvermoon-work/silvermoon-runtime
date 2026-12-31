import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import {
  copyFile,
  mkdir,
  mkdtemp,
  readdir,
  realpath,
  rm,
  writeFile,
  readFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { DatabaseSync } from "node:sqlite";
import {
  migratePublicationBinding,
  startDaemon,
} from "../packages/runtime-daemon/dist/index.js";
import { createClient } from "../packages/runtime-client/dist/index.js";
import { connect } from "../packages/silvermoon-cli/dist/ipc.js";
import { canonical } from "../packages/runtime-daemon/dist/gateway.js";
import {
  factIdentity,
  fixtureHostFactories,
  hostClient,
  L1Host,
} from "./publication-managed-fixture.mjs";
import { publicationKernelOptions } from "./publication-kernel.mjs";

const core = await import(
  pathToFileURL(
    join(process.env.SM_CORE, "packages", "core", "dist", "index.js"),
  ).href
);

if (process.argv[2] === "--resume-child") {
  const [, , , home, homeId, stateDir] = process.argv;
  await startDaemon({
    home,
    publication: { homeId, host: fixtureHostFactories(stateDir), core },
    recover: async () => {},
    stopExecutions: async () => {},
    report: () => {},
  });
  process.send("ready");
} else
  test(
    "R1 shares one real H6 Host, rejects a swapped fact store and resumes after Host restart",
    { timeout: 120_000 },
    async (t) => {
      const sandbox = await mkdtemp(join(tmpdir(), "sm-r1-"));
      const stateDir = join(await realpath(sandbox), "ipab");
      const homeA = join(sandbox, "a");
      const homeB = join(sandbox, "b");
      const foreign = join(sandbox, "foreign");
      const ids = [randomUUID(), randomUUID()];
      const running = new Set();
      const options = await publicationKernelOptions(process.env.SM_IPAB);
      let host;
      const counts = { initialize: 0, resume: 0 };
      const bindings = new Map();
      const factories = fixtureHostFactories(stateDir, (client) => ({
        ...client,
        close: () => client.close(),
        async initialize(...args) {
          counts.initialize++;
          const binding = await client.initialize(...args);
          bindings.set(binding.identity.homeId, binding);
          return binding;
        },
        async resume(...args) {
          counts.resume++;
          const binding = await client.resume(...args);
          bindings.set(binding.identity.homeId, binding);
          return binding;
        },
      }));
      async function start(home, homeId, initialize = false) {
        const daemon = await startDaemon({
          home,
          publication: { homeId, initialize, host: factories, core },
          recover: async () => {},
          stopExecutions: async () => {},
          report: () => {},
        });
        running.add(daemon);
        return daemon;
      }
      async function stop(daemon) {
        await daemon.stop();
        running.delete(daemon);
      }
      async function startHost() {
        host = new L1Host({ stateDir, ...options });
        const status = await host.start();
        assert.equal(status.kernel.abiVersion, "2.0.0");
        return status;
      }
      async function invoke(daemon, home, squadIds, method, params) {
        const issued = daemon.grants.issue({
          actor: "Assistant",
          principalId: "r1-fixture",
          squadIds,
          methods: ["squad.create", "squad.get"],
          expiresAt: Date.now() + 60_000,
        });
        const transport = await connect(home, {
          SILVERMOON_PRINCIPAL: "r1-fixture",
          SILVERMOON_TOKEN: issued.token,
        });
        return createClient({ transport }).call(method, params);
      }
      try {
        await Promise.all(
          [homeA, homeB, foreign].map(async (path) => {
            await hostClient.ensureSecureDirectory(path);
            await hostClient.ensureSecureDirectory(join(path, "run"));
          }),
        );
        await hostClient.ensureSecureDirectory(stateDir);
        const status = await startHost();
        const ipc = new hostClient.L1IpcClient({ stateDir });
        const original = [
          (await ipc.content.snapshot()).headCid,
          (await ipc.localContent.private.content.snapshot()).headCid,
        ];
        await assert.rejects(start(homeA, ids[0]), { code: "UNAVAILABLE" });
        const a = await start(homeA, ids[0], true);
        const b = await start(homeB, ids[1], true);
        const [identityA, identityB] = [
          factIdentity(homeA),
          factIdentity(homeB),
        ];
        assert.notEqual(identityA.rootId, identityB.rootId);
        assert.equal(identityA.deviceId, identityB.deviceId);
        const write = (daemon, home, name) =>
          invoke(daemon, home, [], "squad.create", { name, description: "" });
        const [first, second] = await Promise.all([
          write(a, homeA, "Alpha"),
          write(b, homeB, "Beta"),
        ]);
        assert.notEqual(first.value.id, second.value.id);
        const sameScope = "same-scope";
        const isolated = await Promise.all(
          [
            [identityA, first, identityB],
            [identityB, second, identityA],
          ].map(async ([identity, own, other]) => {
            const binding = bindings.get(identity.homeId);
            const paths = (homeId, scope) => [
              `/homes/${homeId}/squads/${scope}`,
              `/homes/${homeId}/control/${scope}/fence`,
            ];
            const ownPaths = paths(identity.homeId, sameScope);
            const sentinels = await Promise.all(
              paths(identity.homeId, own.value.id).map(
                async (path) => (await binding.inspect(path)).cid,
              ),
            );
            await binding.commit({
              expectedHead: (await binding.snapshot()).headCid,
              changes: ownPaths.map((path, i) => ({
                kind: "bind",
                path,
                cid: sentinels[i],
                expect: { kind: "absent" },
              })),
            });
            const kernel = host.getKernelClient();
            const at = (path) =>
              kernel.content.inspect({
                target: { rootId: identity.rootId, path },
              });
            for (const [i, path] of ownPaths.entries())
              assert.equal((await at(path)).cid, sentinels[i]);
            for (const path of [
              `/homes/${other.homeId}`,
              ...paths(other.homeId, sameScope),
            ])
              await assert.rejects(at(path), { code: "content.notFound" });
            const fenceDir = `/homes/${identity.homeId}/control/${sameScope}`;
            return {
              binding,
              sentinels,
              cleanup: [
                [ownPaths[0], sentinels[0]],
                [fenceDir, (await at(fenceDir)).cid],
              ],
            };
          }),
        );
        for (const index of [0, 1])
          assert.notEqual(
            isolated[0].sentinels[index],
            isolated[1].sentinels[index],
          );
        await Promise.all(
          isolated.map(async ({ binding, cleanup }) =>
            binding.commit({
              expectedHead: (await binding.snapshot()).headCid,
              changes: cleanup.map(([path, cid]) => ({
                kind: "remove",
                path,
                expect: { kind: "equal", cid },
              })),
            }),
          ),
        );
        for (const [identity, own, other] of [
          [identityA, first, identityB],
          [identityB, second, identityA],
        ]) {
          const kernel = host.getKernelClient();
          const prefix = `/homes/${identity.homeId}`;
          const at = (path) =>
            kernel.content.inspect({
              target: { rootId: identity.rootId, path },
            });
          assert.equal(
            (await at(`${prefix}/squads/${own.value.id}`)).cid.length > 0,
            true,
          );
          assert.equal(
            (await at(`${prefix}/control/${own.value.id}/fence`)).cid.length >
              0,
            true,
          );
          await assert.rejects(at(`/homes/${other.homeId}`), {
            code: "content.notFound",
          });
        }
        await stop(a);
        const disconnected =
          await fixtureHostFactories(stateDir).connectManagedHome();
        let old;
        try {
          old = await disconnected.resume(identityA);
        } finally {
          disconnected.close();
        }
        assert.equal(
          (await ipc.hostStatus()).workbenchRunId,
          status.workbenchRunId,
        );
        await write(b, homeB, "Beta Again");
        await copyFile(
          join(homeA, "runtime.sqlite"),
          join(foreign, "runtime.sqlite"),
        );
        await assert.rejects(start(foreign, ids[1]), { code: "UNAVAILABLE" });
        assert.deepEqual((await readdir(foreign)).sort(), [
          "run",
          "runtime.sqlite",
        ]);
        assert.equal(counts.initialize, 2);
        assert.equal(counts.resume, 0);
        const observed = await ipc.hostStatus();
        const child = fork(
          fileURLToPath(import.meta.url),
          ["--resume-child", homeA, ids[0], stateDir],
          { execArgv: [] },
        );
        const exited = once(child, "exit");
        try {
          assert.equal(
            await Promise.race([
              once(child, "message", {
                signal: AbortSignal.timeout(20_000),
              }).then(([message]) => message),
              exited.then(([code]) => `exited ${code}`),
            ]),
            "ready",
          );
          await assert.rejects(start(homeA, ids[0]), {
            message: "HOME_IN_USE",
          });
          await assert.rejects(start(foreign, ids[0]), { code: "UNAVAILABLE" });
        } finally {
          child.kill("SIGKILL");
          await exited;
        }
        await write(b, homeB, "Beta After Abnormal Exit");
        const afterExit = await ipc.hostStatus();
        assert.equal(afterExit.workbenchRunId, observed.workbenchRunId);
        assert.equal(afterExit.watchdog.pid, observed.watchdog.pid);
        const resumed = await start(homeA, ids[0]);
        const fresh = bindings.get(identityA.homeId);
        const resumedHead = (await fresh.snapshot()).headCid;
        const staleWrite = {
          expectedHead: resumedHead,
          changes: [
            {
              kind: "bind",
              path: `/homes/${identityA.homeId}/squads/stale`,
              cid: isolated[0].sentinels[0],
              expect: { kind: "absent" },
            },
          ],
        };
        await assert.rejects(old.commit(staleWrite), { code: "LEASE_REVOKED" });
        assert.equal((await fresh.snapshot()).headCid, resumedHead);
        await write(resumed, homeA, "Alpha Again");
        await stop(resumed);
        const client =
          await fixtureHostFactories(stateDir).connectManagedHome();
        try {
          const released = await client.resume(identityA);
          await released.release();
          const reacquired = await client.resume(identityA);
          const head = (await reacquired.snapshot()).headCid;
          await assert.rejects(
            released.commit({ ...staleWrite, expectedHead: head }),
            { code: "LEASE_REVOKED" },
          );
          assert.equal((await reacquired.snapshot()).headCid, head);
          await reacquired.release();
        } finally {
          client.close();
        }
        await stop(b);

        await host.stop();
        const restarted = await startHost();
        assert.notEqual(restarted.workbenchRunId, status.workbenchRunId);
        assert.notEqual(
          restarted.kernel.cursor.split(":")[0],
          status.kernel.cursor.split(":")[0],
        );
        const aAfter = await start(homeA, ids[0]);
        assert.deepEqual(factIdentity(homeA), identityA);
        assert.equal(
          (
            await invoke(aAfter, homeA, [first.value.id], "squad.get", {
              squadId: first.value.id,
            })
          ).name,
          "Alpha",
        );
        await write(aAfter, homeA, "Alpha After Host Restart");
        assert.equal(counts.initialize, 2);
        assert.equal(counts.resume, 3);
        assert.deepEqual(
          [
            (await ipc.content.snapshot()).headCid,
            (await ipc.localContent.private.content.snapshot()).headCid,
          ],
          original,
        );
        assert.ok(!(await readdir(homeA)).includes("publication-host"));
        await stop(aAfter);
        const legacy = join(sandbox, "legacy");
        await hostClient.ensureSecureDirectory(legacy);
        await hostClient.ensureSecureDirectory(join(legacy, "run"));
        await mkdir(join(legacy, "publication-host"), { mode: 0o700 });
        const sentinel = join(legacy, "publication-host", "preserve");
        await writeFile(sentinel, "old store");
        const dbPath = join(legacy, "runtime.sqlite");
        await copyFile(join(homeA, "runtime.sqlite"), dbPath);
        const oldDeviceId = "legacy-device";
        let scopes;
        {
          using db = new DatabaseSync(dbPath);
          scopes = db
            .prepare(
              "SELECT scope,generation,root,fence FROM squad_state ORDER BY scope",
            )
            .all();
          db.prepare("UPDATE home_meta SET home_id=?").run(
            canonical([ids[0], oldDeviceId]),
          );
        }
        const before = await readFile(dbPath);
        const { headCid } = await host
          .getKernelClient()
          .root.inspect({ rootId: identityA.rootId });
        const manifest = {
          homeId: ids[0],
          oldDeviceId,
          expectedIdentity: identityA,
          sourceHead: headCid,
          targetHead: headCid,
          scopes,
          pins: [],
        };
        await assert.rejects(start(legacy, ids[0]), {
          message: "PUBLICATION_BINDING_MIGRATION_REQUIRED",
        });
        const [scope] = scopes;
        const changedScope = (change) => [
          { ...scope, ...change },
          ...scopes.slice(1),
        ];
        for (const [field, change] of [
          ["device", { oldDeviceId: "wrong-source" }],
          ["missing scope", { scopes: scopes.slice(1) }],
          [
            "extra scope",
            { scopes: [...scopes, { ...scope, scope: "extra-scope" }] },
          ],
          [
            "generation",
            { scopes: changedScope({ generation: "wrong-generation" }) },
          ],
          ["fence", { scopes: changedScope({ fence: "wrong-fence" }) }],
          [
            "pin",
            {
              pins: [
                {
                  scope: scope.scope,
                  attempt: "missing",
                  candidate: scope.root,
                },
              ],
            },
          ],
        ]) {
          await t.test(`rejects migration with wrong ${field}`, async () => {
            await assert.rejects(
              migratePublicationBinding({
                home: legacy,
                host: factories,
                manifest: { ...manifest, ...change },
              }),
              { message: "PUBLICATION_MIGRATION_MISMATCH" },
            );
            assert.deepEqual(await readFile(dbPath), before);
            assert.equal(
              (
                await host
                  .getKernelClient()
                  .root.inspect({ rootId: identityA.rootId })
              ).headCid,
              headCid,
            );
          });
        }
        assert.equal(
          await migratePublicationBinding({
            home: legacy,
            host: factories,
            manifest,
          }),
          "migrated",
        );
        assert.deepEqual(factIdentity(legacy), identityA);
        {
          using db = new DatabaseSync(dbPath, { readOnly: true });
          assert.deepEqual(
            db
              .prepare(
                "SELECT scope,generation,root,fence FROM squad_state ORDER BY scope",
              )
              .all(),
            scopes,
          );
        }
        assert.equal(await readFile(sentinel, "utf8"), "old store");
        const migrated = await start(legacy, ids[0]);
        await write(migrated, legacy, "After Migration");
        console.log(
          "R1: kernel ABI 2.0.0; shared Host, separate roots, changed run/boot, unchanged public/default HEADs; explicit migration preserves facts",
        );
      } finally {
        try {
          await Promise.all([...running].map(stop));
        } finally {
          await host?.stop();
          await rm(sandbox, { recursive: true, force: true, maxRetries: 10 });
        }
      }
    },
  );
