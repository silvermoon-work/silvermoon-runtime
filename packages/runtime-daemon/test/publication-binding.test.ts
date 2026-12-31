import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { expect, test } from "vitest";
import { canonical } from "../src/gateway.js";
import {
  connectPublicationHome,
  decodeBinding,
  type HostFactories,
  type Identity,
} from "../src/managed-host.js";
import { managedPublication } from "../src/managed-publication.js";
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
  const calls = { initialize: [] as string[], resume: 0, release: 0, close: 0 };
  const flags = { dropped: false, workbenchRunId: "boot", headCid: "head" };
  const binding = {
    identity,
    snapshot: async () => ({
      rootId: identity.rootId,
      expiresAt: null,
      headCid: flags.headCid,
      cursor: "kernel:1",
    }),
    commit: unavailable,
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
            inspect: async () => {
              throw Object.assign(new Error("missing"), {
                code: "content.notFound",
              });
            },
            list: unavailable,
            probe: unavailable,
          },
          downloadCar: unavailable,
          downloadFile: unavailable,
          uploadFile: unavailable,
          uploadCar: unavailable,
          createTemporaryRoot: async () => ({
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
          }),
        },
        verify: async () => ({
          endpoint:
            process.platform === "win32"
              ? "\\\\.\\pipe\\ipab-host-a-b"
              : "/tmp/ipab-r1.sock",
          stateDir: tmpdir(),
          stateHash: "state",
          workbenchRunId: flags.workbenchRunId,
          deviceId: identity.deviceId,
          shutdownFence: false,
          kernel: {
            abiVersion: "2.0.0",
            deviceId: identity.deviceId,
            cursor: "kernel:0",
          },
        }),
      };
    },
  };
  return { host, calls, flags, binding };
}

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
    expect(() =>
      switchFactBinding(home, old, "would-be-new", () => {
        throw new Error("final verification failed");
      }),
    ).toThrow("final verification failed");
    expect(saved()?.home_id).toBe(old);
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
