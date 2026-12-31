import { lstat } from "node:fs/promises";
import { join } from "node:path";
import { buffer } from "node:stream/consumers";
import { canonical } from "./gateway.js";
import { acquireHome } from "./home.js";
import {
  stableIdentity,
  type HostFactories,
  type Identity,
} from "./managed-host.js";
import { openPrivatePublisher } from "./private-publisher.js";
import {
  migrationFacts,
  readFactStore,
  switchFactBinding,
  type Checkpoint,
} from "./publication-store.js";
import { record } from "./rpc.js";

type Scope = Checkpoint & { scope: string };
type Pin = { scope: string; attempt: string; candidate: string };
export type PublicationMigrationManifest = Readonly<{
  homeId: string;
  oldDeviceId: string;
  expectedIdentity: Identity;
  sourceHead: string;
  targetHead: string;
  scopes: readonly Scope[];
  pins: readonly Pin[];
}>;

function requireMatch(match: unknown): asserts match {
  if (!match) throw new Error("PUBLICATION_MIGRATION_MISMATCH");
}

const same = (left: unknown, right: unknown) =>
  canonical(left) === canonical(right);
const validKey = (key: string) =>
  /^[a-zA-Z0-9._-]{1,200}$/.test(key) && key !== "." && key !== "..";
const order = (a: string, b: string) => (a < b ? -1 : a === b ? 0 : 1);

export async function migratePublicationBinding(input: {
  home: string;
  host: HostFactories;
  manifest: PublicationMigrationManifest;
  report?: (code: "DEPENDENCY_FAILURE") => void;
}) {
  const {
    homeId,
    oldDeviceId,
    sourceHead,
    targetHead,
    expectedIdentity,
    scopes,
    pins,
  } = structuredClone(input.manifest);
  const expected = stableIdentity(expectedIdentity, homeId);
  requireMatch(
    oldDeviceId.trim() && sourceHead.trim() && sourceHead === targetHead,
  );
  const checkpoints = [...scopes].sort((a, b) => order(a.scope, b.scope));
  const expectedPins = new Map<string, string>();
  const old = canonical([homeId, oldDeviceId]);
  const next = canonical([homeId, expected]);
  requireMatch(
    new Set(checkpoints.map(({ scope }) => scope)).size === checkpoints.length,
  );
  for (const { scope, attempt, candidate } of pins) {
    requireMatch(validKey(scope) && validKey(attempt) && candidate.trim());
    const key = canonical([scope, attempt]);
    requireMatch(!expectedPins.has(key));
    expectedPins.set(key, candidate);
  }
  for (const { scope, root, fence, generation } of checkpoints)
    requireMatch(
      validKey(scope) &&
        (root === null
          ? generation === null
          : root.trim() && generation?.trim() && fence?.trim()),
    );

  const owner = await acquireHome(input.home);
  const report = input.report ?? (() => {});
  try {
    const path = join(owner.home, "runtime.sqlite");
    const identity = await lstat(path, { bigint: true });
    const facts = readFactStore(owner.home, (db, encoded) => {
      requireMatch(encoded === old || encoded === next);
      return { encoded, ...migrationFacts(db) };
    });
    requireMatch(same(facts.scopes, checkpoints));
    const protection = new Map(
      facts.pins.map(({ scope, attempt, candidate }) => [
        canonical([scope, attempt]),
        candidate,
      ]),
    );
    for (const [key, cid] of expectedPins)
      requireMatch(protection.get(key) === cid);

    const publisher = await openPrivatePublisher({
      intent: { kind: "resume", expected },
      factories: input.host,
      verifyOwner: owner.verify,
      report,
    });
    try {
      requireMatch((await publisher.snapshot()) === targetHead);
      async function list(path: string) {
        const cid = await publisher.resolve(path, targetHead);
        return cid === null ? [] : publisher.list(targetHead, path, cid);
      }
      const base = publisher.homePath;
      const business = await list(`${base}/squads`);
      requireMatch(
        same(
          business
            .map(({ name, cid }) => ({ name, cid }))
            .sort((a, b) => order(a.name, b.name)),
          checkpoints
            .filter(({ root }) => root !== null)
            .map(({ scope, root }) => ({ name: scope, cid: root })),
        ),
      );
      const controls = await list(`${base}/control`);
      const byScope = new Map(checkpoints.map((scope) => [scope.scope, scope]));
      const unreadPins = new Map(expectedPins);
      for (const { name } of controls) {
        requireMatch(validKey(name) && byScope.has(name));
        const prefix = `${base}/control/${name}`;
        for (const item of await list(prefix)) {
          requireMatch(item.name === "fence" || item.name === "pins");
          if (item.name === "pins") {
            for (const { name: attempt, cid } of await list(`${prefix}/pins`)) {
              const key = canonical([name, attempt]);
              requireMatch(unreadPins.get(key) === cid);
              unreadPins.delete(key);
            }
          }
        }
      }
      requireMatch(unreadPins.size === 0);
      const cids = new Set(expectedPins.values());
      for (const { root } of facts.roots) {
        requireMatch(typeof root === "string" && root.trim());
        cids.add(root);
      }
      for (const { scope, root, fence, generation } of checkpoints) {
        requireMatch(
          same(await publisher.pair(scope, targetHead), { root, fence }),
        );
        if (fence !== null) cids.add(fence);
        if (root !== null) {
          cids.add(root);
          const file = await publisher.readFile(root, "/squad.json");
          requireMatch(file.rootCid === root);
          const manifest: unknown = JSON.parse(
            (await buffer(file.stream)).toString("utf8"),
          );
          requireMatch(record(manifest) && manifest.generation === generation);
        }
      }
      for (const cid of cids) requireMatch(await publisher.complete(cid));
      const current = await lstat(path, { bigint: true });
      requireMatch(
        current.ino === identity.ino && current.dev === identity.dev,
      );
      requireMatch((await publisher.snapshot()) === targetHead);
      if (facts.encoded === next) return "already-migrated" as const;
      switchFactBinding(owner.home, old, next, (db) => {
        publisher.assertActive();
        const { encoded: _, ...original } = facts;
        requireMatch(same(migrationFacts(db), original));
      });
      return "migrated" as const;
    } finally {
      await publisher.stop();
    }
  } finally {
    await owner.release();
  }
}
