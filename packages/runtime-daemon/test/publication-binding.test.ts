import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { constants, DatabaseSync } from "node:sqlite";
import { expect, test } from "vitest";
import { canonical } from "../src/gateway.js";
import {
  connectPublicationHome,
  decodeBinding,
  type HostFactories,
  type Identity,
} from "../src/managed-host.js";
import { managedPublication } from "../src/managed-publication.js";
import { publicationIntent } from "../src/publication-binding.js";
import { migratePublicationBinding } from "../src/publication-migration.js";
import { openFactStore, switchFactBinding } from "../src/publication-store.js";
import { makeTestHome } from "./fixtures/home.js";

test("R1 rejects a foreign fact store before changing its journal mode", async () => {
  const home = await mkdtemp(join(tmpdir(), "sm-foreign-facts-"));
  const filename = join(home, "runtime.sqlite");
  try {
    openFactStore(home, "original-binding", true).close();
    {
      using db = new DatabaseSync(filename);
      db.exec("PRAGMA journal_mode=DELETE");
    }
    const before = await readFile(filename);

    expect(() => openFactStore(home, "foreign-binding", false)).toThrow(
      "FACT_SCHEMA_OR_BINDING_INVALID",
    );
    expect(await readFile(filename)).toEqual(before);
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});

const identity = Object.freeze({
  owner: "runtime",
  homeId: "home",
  deviceId: "device",
  rootId: "root",
} satisfies Identity);
const unavailable = () => Promise.reject(new Error("unexpected content call"));

test("R1 rejects every fact mutation after a live database rebind", async () => {
  const home = await mkdtemp(join(tmpdir(), "sm-live-rebind-"));
  const encoded = canonical([identity.homeId, identity]);
  const store = openFactStore(home, encoded, true);
  try {
    const base = { root: null, fence: null, generation: null };
    const plan = {
      candidate: "candidate",
      generation: "generation",
      result: null,
    };
    for (const key of ["prepared", "terminal"]) {
      store.claim({
        key,
        scope: key,
        timestamp: 100,
        retainUntil: 200,
        fingerprint: key,
        attempt: key,
        inputs: null,
      });
      store.protect(key, base, plan.candidate);
      store.prepare(key, "fence", plan);
      const current = store.entry(key);
      if (!current) throw new Error("Missing seeded request");
      if (key === "terminal")
        store.finish(
          current,
          { root: plan.candidate, fence: "fence", generation: plan.generation },
          plan,
        );
    }
    using db = new DatabaseSync(join(home, "runtime.sqlite"));
    db.prepare("UPDATE home_meta SET home_id=?").run(
      canonical([identity.homeId, { ...identity, rootId: "another-root" }]),
    );
    const facts = () =>
      ["home_meta", "squad_state", "requests", "protection_gc"].map((table) =>
        db.prepare(`SELECT * FROM ${table}`).all(),
      );
    const before = facts();
    const errors: unknown[] = [];
    for (const write of [
      () => store.quarantine("prepared", "checkpoint-mismatch"),
      () => store.unknown("prepared"),
      () => store.cancel("prepared", "cancel", "value"),
      () => store.cleaned("terminal"),
    ]) {
      try {
        write();
        errors.push(null);
      } catch (error) {
        errors.push(error instanceof Error ? error.message : error);
      }
    }
    expect({ facts: facts(), errors }).toEqual({
      facts: before,
      errors: Array.from({ length: 4 }, () => "FACT_SCHEMA_OR_BINDING_INVALID"),
    });
  } finally {
    store.close();
    await rm(home, { recursive: true, force: true });
  }
});

test.each([
  { initialize: "false" },
  { initialize: 1 },
  { initialize: null },
  { initialize: true, recoverInitialization: "false" },
  { initialize: true, recoverInitialization: 0 },
  { initialize: true, recoverInitialization: null },
  { recoverInitialization: true },
  { initialize: false, recoverInitialization: true },
])(
  "R1 rejects invalid initialization options before intent: %j",
  async (options) => {
    const home = await mkdtemp(join(tmpdir(), "sm-invalid-init-"));
    try {
      await expect(
        publicationIntent({
          home,
          homeId: identity.homeId,
          ...(options as Pick<
            Parameters<typeof publicationIntent>[0],
            "initialize" | "recoverInitialization"
          >),
        }),
      ).rejects.toMatchObject({ code: "UNAVAILABLE" });
      expect(await readdir(home)).toEqual([]);
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  },
);

test("R1 accepts only the configured Home's exact canonical persistent identity", () => {
  const valid = canonical([identity.homeId, identity]);
  expect(decodeBinding(valid, identity.homeId)).toEqual(identity);
  for (const encoded of [
    canonical(["other", identity]),
    canonical([identity.homeId, { ...identity, homeId: "other" }]),
    canonical([identity.homeId, { ...identity, owner: "local" }]),
    canonical([identity.homeId, { ...identity, rootId: "main" }]),
    canonical([identity.homeId, { ...identity, deviceId: "" }]),
    canonical([identity.homeId, { ...identity, instanceId: "old" }]),
    valid + "\n",
  ]) {
    expect(() => decodeBinding(encoded, identity.homeId)).toThrow(
      "UNAVAILABLE",
    );
  }
});
function fakeHost() {
  const calls = {
    initialize: [] as string[],
    resume: 0,
    release: 0,
    close: 0,
    drafts: 0,
    commits: 0,
  };
  const flags = {
    dropped: false,
    workbenchRunId: "boot",
    headCid: "head",
    deviceId: identity.deviceId,
    expiresAt: null as string | null,
    resumeError: null as string | null,
    probe: (cid: string) => (cid ? "complete" : "missing"),
  };
  const paths = new Map<string, string>();
  const binding = {
    identity,
    snapshot: async () => ({
      rootId: identity.rootId,
      expiresAt: flags.expiresAt,
      headCid: flags.headCid,
      cursor: "kernel:1",
    }),
    async commit() {
      calls.commits++;
      return unavailable();
    },
    async release() {
      calls.release++;
    },
  };
  const host: HostFactories = {
    async connectManagedHome() {
      return {
        async initialize(_, id) {
          calls.initialize.push(id);
          if (flags.dropped) throw new Error("reply lost");
          return binding;
        },
        async resume() {
          calls.resume++;
          if (flags.resumeError)
            throw Object.assign(new Error("resume rejected"), {
              code: flags.resumeError,
            });
          return binding;
        },
        close() {
          calls.close++;
        },
      };
    },
    async openLocalContent() {
      return {
        content: {
          content: {
            inspect: async ({ target }) => {
              const cid = paths.get(target.path);
              if (cid && "root" in target && target.root)
                return {
                  cid,
                  rootCid: target.root,
                  node: { kind: "directory" },
                };
              throw Object.assign(new Error("missing"), {
                code: "content.notFound",
              });
            },
            list: unavailable,
            probe: async ({ cids }) => ({ states: cids.map(flags.probe) }),
          },
          downloadCar: unavailable,
          downloadFile: unavailable,
          uploadFile: unavailable,
          uploadCar: unavailable,
          createTemporaryRoot: async () => {
            calls.drafts++;
            return {
              client: {
                content: {
                  snapshot: unavailable,
                  inspect: unavailable,
                  list: unavailable,
                  probe: unavailable,
                  commit: unavailable,
                },
                downloadCar: unavailable,
                downloadFile: unavailable,
                uploadFile: unavailable,
                uploadCar: unavailable,
              },
              release: async () => {},
              renew: unavailable,
            };
          },
        },
        verify: async () => ({
          endpoint:
            process.platform === "win32"
              ? "\\\\.\\pipe\\ipab-host-a-b"
              : "/tmp/ipab-r1.sock",
          stateDir: tmpdir(),
          stateHash: "state",
          workbenchRunId: flags.workbenchRunId,
          deviceId: flags.deviceId,
          shutdownFence: false,
          kernel: {
            abiVersion: "2.0.0",
            deviceId: flags.deviceId,
            cursor: "kernel:0",
          },
        }),
      };
    },
  };
  return { host, calls, flags, binding, paths };
}

test.each([
  "missing mapping",
  "missing root",
  "temporary",
  "wrong device",
] as const)(
  "R1 resume fails closed on %s without initializing or writing",
  async (kind) => {
    const home = await mkdtemp(join(tmpdir(), "sm-resume-refuse-"));
    const { host, calls, flags } = fakeHost();
    const file = join(home, "runtime.sqlite");
    try {
      openFactStore(home, canonical([identity.homeId, identity]), true).close();
      const before = await readFile(file);
      if (kind === "missing mapping") flags.resumeError = "HOME_NOT_FOUND";
      if (kind === "missing root") flags.resumeError = "HOME_IDENTITY_MISMATCH";
      if (kind === "temporary") flags.expiresAt = "2026-12-31T12:00:00Z";
      if (kind === "wrong device") flags.deviceId = "wrong-device";
      await expect(
        managedPublication(
          home,
          { homeId: identity.homeId, host },
          () => {},
          async () => {},
          "test",
        ),
      ).rejects.toMatchObject({ code: "UNAVAILABLE" });
      expect(calls).toMatchObject({
        initialize: [],
        drafts: 0,
        commits: 0,
        close: 1,
        resume: kind === "wrong device" ? 0 : 1,
      });
      expect(await readdir(home)).toEqual(["runtime.sqlite"]);
      expect(await readFile(file)).toEqual(before);
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  },
);

test.each([
  "missing",
  "foreign-fence",
  "received-divergence",
  "torn-pending",
  "published",
  "canceled",
] as const)(
  "R1 resume checks each scope at a fixed HEAD before opening writes (%s)",
  async (kind) => {
    const home = await mkdtemp(join(tmpdir(), "sm-resume-pair-"));
    const file = join(home, "runtime.sqlite");
    const { host, calls, paths } = fakeHost();
    const store = openFactStore(
      home,
      canonical([identity.homeId, identity]),
      true,
    );
    function setPair(scope: string, root: string | null, fence: string) {
      if (root) paths.set(`/homes/home/squads/${scope}`, root);
      paths.set(`/homes/home/control/${scope}/fence`, fence);
    }
    try {
      for (const scope of ["stable", "checked"]) {
        const base = {
          root: `${scope}-root`,
          fence: `${scope}-fence`,
          generation: "gen",
        };
        const plan = {
          candidate: base.root,
          generation: base.generation,
          result: null,
        };
        store.claim({
          key: scope,
          scope,
          timestamp: 100,
          retainUntil: 200,
          fingerprint: scope,
          attempt: scope,
          inputs: null,
        });
        const entry = store.entry(scope);
        if (!entry) throw new Error("Missing seeded request");
        store.finish(entry, base, plan);
      }
      setPair("stable", "stable-root", "stable-fence");
      if (kind === "received-divergence") {
        setPair("checked", "checked-root", "checked-fence");
        store.claim({
          key: "received",
          scope: "new-scope",
          timestamp: 101,
          retainUntil: 200,
          fingerprint: "received",
          attempt: "received",
          inputs: null,
        });
        setPair("new-scope", "unexpected-root", "unexpected-fence");
      }
      if (kind === "foreign-fence") setPair("checked", null, "foreign");
      if (
        kind === "published" ||
        kind === "canceled" ||
        kind === "torn-pending"
      ) {
        store.claim({
          key: "pending",
          scope: "checked",
          timestamp: 101,
          retainUntil: 200,
          fingerprint: "pending",
          attempt: "attempt",
          inputs: null,
        });
        store.protect("pending", store.checkpoint("checked"), "next-root");
        store.prepare("pending", "next-fence", {
          candidate: "next-root",
          generation: "next-gen",
          result: null,
        });
        if (kind === "canceled") {
          store.cancel("pending", "cancel-fence", "cancel-value");
          setPair("checked", "checked-root", "cancel-fence");
          const open = host.openLocalContent;
          host.openLocalContent = async () => {
            const port = await open();
            return {
              ...port,
              content: {
                ...port.content,
                uploadFile: async () => ({
                  cid: "cancel-fence",
                  protectedUntil: "2026-12-31T12:00:00Z",
                }),
              },
            };
          };
        } else
          setPair(
            "checked",
            "next-root",
            kind === "published" ? "next-fence" : "checked-fence",
          );
        paths.set("/homes/home/control/checked/pins/attempt", "next-root");
      }
    } finally {
      store.close();
    }
    const before = await readFile(file);
    const names = await readdir(home);
    const start = () =>
      managedPublication(
        home,
        { homeId: identity.homeId, host },
        () => {},
        async () => {},
        "test",
      );
    try {
      if (kind === "published" || kind === "canceled") {
        await (await start()).close();
        using db = new DatabaseSync(file, { readOnly: true });
        expect(
          db.prepare("SELECT state FROM requests WHERE key='pending'").get()
            ?.state,
        ).toBe(kind === "published" ? "committed" : "failed");
      } else {
        await expect(
          start().then(async (runtime) => runtime.close()),
        ).rejects.toMatchObject({ code: "UNAVAILABLE" });
        expect(calls.drafts).toBe(0);
        expect(await readdir(home)).toEqual(names);
        expect(await readFile(file)).toEqual(before);
      }
      expect(calls.initialize).toHaveLength(0);
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  },
);

test("R1 retries a lost initialization only with explicit recovery and the original intent", async () => {
  const home = await mkdtemp(join(tmpdir(), "sm-binding-init-"));
  const { host, calls, flags } = fakeHost();
  const start = (initialize = false, recoverInitialization = false) =>
    managedPublication(
      home,
      { homeId: identity.homeId, host, initialize, recoverInitialization },
      () => {},
      async () => {},
      "test",
    );
  try {
    flags.dropped = true;
    await expect(start(true)).rejects.toMatchObject({ code: "UNAVAILABLE" });
    expect(await readdir(home)).toEqual(["publication-init.json"]);
    await expect(start()).rejects.toMatchObject({ code: "UNAVAILABLE" });
    await expect(start(true)).rejects.toMatchObject({ code: "UNAVAILABLE" });
    expect(calls.initialize).toHaveLength(1);
    expect(calls.resume).toBe(0);
    flags.dropped = false;
    await (await start(true, true)).close();
    expect(calls.initialize).toEqual([
      calls.initialize[0],
      calls.initialize[0],
    ]);
    expect(await readdir(home)).not.toContain("publication-init.json");
    await (await start()).close();
    expect(calls.resume).toBe(1);
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});

test("R1 rejects a missing fact store with leftover sidecars without connecting", async () => {
  const home = await mkdtemp(join(tmpdir(), "sm-binding-sidecar-"));
  const { host, calls } = fakeHost();
  const sidecar = join(home, "runtime.sqlite-wal");
  try {
    await writeFile(sidecar, "unresolved", { mode: 0o600 });
    for (const initialize of [false, true])
      await expect(
        managedPublication(
          home,
          { homeId: identity.homeId, host, initialize },
          () => {},
          async () => {},
          "test",
        ),
      ).rejects.toMatchObject({ code: "UNAVAILABLE" });
    expect(await readdir(home)).toEqual(["runtime.sqlite-wal"]);
    expect(await readFile(sidecar, "utf8")).toBe("unresolved");
    expect(calls.initialize).toHaveLength(0);
    expect(calls.resume).toBe(0);
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});

test("R1 revokes a binding on run drift and closes even a half-open connection", async () => {
  const { host, calls, flags, binding } = fakeHost();
  const input = {
    intent: { kind: "resume", expected: identity } as const,
    factories: host,
    verifyOwner: async () => {},
    report: () => {},
  };
  const running = await connectPublicationHome(input);
  flags.workbenchRunId = "different";
  await expect(running.snapshot()).rejects.toMatchObject({
    code: "UNAVAILABLE",
  });
  expect(() => running.commit({ expectedHead: "head", changes: [] })).toThrow(
    "UNAVAILABLE",
  );
  expect(calls.close).toBe(1);
  expect(running.revoked.aborted).toBe(true);

  Object.assign(binding, { identity: { ...identity, rootId: "another-root" } });
  await expect(connectPublicationHome(input)).rejects.toMatchObject({
    code: "UNAVAILABLE",
  });
  expect(calls.close).toBe(2);
  expect(calls.release).toBe(1);
});

test("R1 normal shutdown lets release finish if an authoritative read is still pending", async () => {
  const { host, calls, binding } = fakeHost();
  const connection = await connectPublicationHome({
    intent: { kind: "resume", expected: identity },
    factories: host,
    verifyOwner: async () => {},
    report: () => {},
  });
  const original = binding.snapshot;
  const readStarted = Promise.withResolvers<void>();
  const releaseRead = Promise.withResolvers<void>();
  const released = Promise.withResolvers<void>();
  binding.snapshot = async () => {
    readStarted.resolve();
    await releaseRead.promise;
    return original();
  };
  binding.release = () => released.promise;
  const result = connection.head();
  await readStarted.promise;
  const closing = connection.stop();
  releaseRead.resolve();
  await expect(result).rejects.toMatchObject({ code: "UNAVAILABLE" });
  expect(calls.close).toBe(0);
  released.resolve();
  await closing;
  expect(calls.close).toBe(1);
});

test("R1 offline migration leaves a mismatched or unquiesced store unchanged", async () => {
  const home = await makeTestHome("sm-binding-migrate-");
  const path = join(home, "runtime.sqlite");
  const { host, calls } = fakeHost();
  const manifest = {
    homeId: identity.homeId,
    oldDeviceId: "legacy",
    expectedIdentity: identity,
    sourceHead: "head",
    targetHead: "head",
    scopes: [],
    pins: [],
  };
  const old = canonical([identity.homeId, "legacy"]);
  const saved = () => {
    using db = new DatabaseSync(path, { readOnly: true });
    return db.prepare("SELECT home_id, expired_through FROM home_meta").get();
  };
  try {
    openFactStore(home, old, true).close();
    await expect(
      migratePublicationBinding({
        home,
        host,
        manifest: {
          ...manifest,
          sourceHead: "wrong",
          targetHead: "wrong",
        },
      }),
    ).rejects.toThrow("PUBLICATION_MIGRATION_MISMATCH");
    expect(saved()?.home_id).toBe(old);
    expect(calls.initialize).toHaveLength(0);
    const beforeCommit = await readFile(path);
    let deniedCommit = false;
    expect(() =>
      switchFactBinding(home, old, "would-be-new", (db) => {
        db.setAuthorizer((action, operation) => {
          if (
            action === constants.SQLITE_TRANSACTION &&
            operation === "COMMIT"
          ) {
            deniedCommit = true;
            return constants.SQLITE_DENY;
          }
          return constants.SQLITE_OK;
        });
      }),
    ).toThrow(/not authorized/i);
    expect(deniedCommit).toBe(true);
    expect(saved()?.home_id).toBe(old);
    expect(await readFile(path)).toEqual(beforeCommit);
    const journal = openFactStore(home, old, false);
    try {
      journal.claim({
        key: "pending",
        scope: "scope",
        fingerprint: "request",
        timestamp: 100,
        retainUntil: 200,
        attempt: "attempt",
        inputs: null,
      });
    } finally {
      journal.close();
    }
    await expect(
      migratePublicationBinding({ home, host, manifest }),
    ).rejects.toThrow("PUBLICATION_MIGRATION_NOT_QUIESCENT");
    expect(saved()?.home_id).toBe(old);
    {
      using db = new DatabaseSync(path);
      db.exec("DELETE FROM requests WHERE key='pending'");
    }
    expect(await migratePublicationBinding({ home, host, manifest })).toBe(
      "migrated",
    );
    expect(saved()).toEqual({
      home_id: canonical([identity.homeId, identity]),
      expired_through: -1,
    });
    expect(await migratePublicationBinding({ home, host, manifest })).toBe(
      "already-migrated",
    );
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});

test.each([
  "incomplete history",
  "final HEAD drift",
  "cleanup pending",
] as const)(
  "R1 refuses offline migration with %s and preserves facts",
  async (kind) => {
    const home = await makeTestHome("sm-binding-migrate-refuse-");
    const file = join(home, "runtime.sqlite");
    const old = canonical([identity.homeId, "legacy"]);
    const { host, calls, flags } = fakeHost();
    try {
      openFactStore(home, old, true).close();
      {
        using db = new DatabaseSync(file);
        db.prepare("INSERT INTO published_roots VALUES (?,?)").run(
          "scope",
          "historical-cid",
        );
        if (kind === "cleanup pending")
          db.exec(`INSERT INTO requests(key,scope,fingerprint,t,retain_until,attempt,inputs,state,cleanup)
            VALUES('terminal','scope','terminal',100,200,'attempt','null','committed',1)`);
      }
      const before = await readFile(file);
      const probed: string[] = [];
      flags.probe = (cid) => {
        probed.push(cid);
        if (kind === "final HEAD drift") flags.headCid = "different-head";
        return kind === "incomplete history" ? "missing" : "complete";
      };
      await expect(
        migratePublicationBinding({
          home,
          host,
          manifest: {
            homeId: identity.homeId,
            oldDeviceId: "legacy",
            expectedIdentity: identity,
            sourceHead: "head",
            targetHead: "head",
            scopes: [],
            pins: [],
          },
        }),
      ).rejects.toThrow(
        kind === "cleanup pending"
          ? "PUBLICATION_MIGRATION_NOT_QUIESCENT"
          : "PUBLICATION_MIGRATION_MISMATCH",
      );
      expect(probed).toEqual(
        kind === "cleanup pending" ? [] : ["historical-cid"],
      );
      expect(calls).toMatchObject({ initialize: [], drafts: 0, commits: 0 });
      expect(await readFile(file)).toEqual(before);
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  },
);
