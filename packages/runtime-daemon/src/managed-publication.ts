import { lstat } from "node:fs/promises";
import { join } from "node:path";
import {
  type Call,
  type PublicationDriver,
  canonical,
  uuidV7,
} from "./gateway.js";
import {
  openPrivatePublisher,
  type HostFactories,
  type RootClient,
} from "./private-publisher.js";
import { openPublication } from "./publication.js";
import type { FactWrite } from "./publication-store.js";
import { BusinessError, record } from "./rpc.js";
import { restoreIndexes } from "./derived-index.js";

type Source = { kind: "cid"; cid: string } | { kind: "ipab"; path: string };
type Frozen = { source: Source; snapshot: string; cid: string };

export type PublicationConfig = {
  homeId: string;
  initialize?: boolean;
  host: HostFactories;
  ttlMs?: number;
  futureSkewMs?: number;
  authorizeSource?(
    call: Call,
    source: Source,
    fixed?: Readonly<Frozen>,
  ): boolean;
  build?(input: {
    call: Call;
    root: RootClient;
    scope: string;
    frozen: readonly Frozen[];
  }): Promise<{ result: unknown; facts?: readonly FactWrite[] }>;
  restore?(blocked: (scope: string) => boolean): Promise<void>;
};

function sources(value: unknown): Source[] {
  if (Array.isArray(value)) return value.flatMap(sources);
  if (!record(value)) return [];
  if (value["kind"] === "ipab" && typeof value["path"] === "string")
    return [{ kind: "ipab", path: value["path"] }];
  if (value["kind"] === "cid" && typeof value["cid"] === "string")
    return [{ kind: "cid", cid: value["cid"] }];
  return Object.values(value).flatMap(sources);
}

function frozen(value: unknown): Frozen[] {
  if (!Array.isArray(value)) throw new Error("INVALID_FROZEN_INPUT");
  return value.map((item) => {
    if (
      !record(item) ||
      typeof item["snapshot"] !== "string" ||
      typeof item["cid"] !== "string"
    )
      throw new Error("INVALID_FROZEN_INPUT");
    const input = sources(item["source"]);
    if (input.length !== 1 || canonical(input[0]) !== canonical(item["source"]))
      throw new Error("INVALID_FROZEN_INPUT");
    const source = input[0];
    if (!source) throw new Error("INVALID_FROZEN_INPUT");
    return { source, snapshot: item["snapshot"], cid: item["cid"] };
  });
}

export async function managedPublication(
  home: string,
  config: PublicationConfig,
  report: (code: "DEPENDENCY_FAILURE" | "COMMIT_UNKNOWN") => void,
  verifyOwner: () => Promise<void>,
) {
  const ttlMs = config.ttlMs ?? 86_400_000;
  const futureSkewMs = config.futureSkewMs ?? 60_000;
  if (
    !Number.isSafeInteger(ttlMs) ||
    ttlMs <= 0 ||
    ttlMs > 604_800_000 ||
    !Number.isSafeInteger(futureSkewMs) ||
    futureSkewMs < 0 ||
    futureSkewMs > 300_000 ||
    !/^[a-zA-Z0-9_-]{1,128}$/.test(config.homeId)
  )
    throw new BusinessError("UNAVAILABLE");
  if (config.initialize) {
    for (const name of ["runtime.sqlite", "publication-host"]) {
      await lstat(join(home, name)).then(
        () => {
          throw new BusinessError("UNAVAILABLE");
        },
        (error: unknown) => {
          if (!(
            error instanceof Error &&
            "code" in error &&
            error.code === "ENOENT"
          ))
            throw error;
        },
      );
    }
    await config.host.createStateDirectory(join(home, "publication-host"));
  }
  const host = await openPrivatePublisher({
    home,
    homeId: config.homeId,
    initialize: config.initialize === true,
    factories: config.host,
    report,
  });
  let publication: ReturnType<typeof openPublication> | undefined;
  try {
    const journal = openPublication({
      home,
      homeId: canonical([config.homeId, host.identity]),
      host: {
        ...host,
        async verify() {
          await verifyOwner();
          await host.verify();
        },
      },
      initialize: config.initialize === true,
      report,
    });
    publication = journal;
    await journal.recover(async (blocked) => {
      await config.restore?.(blocked);
      await restoreIndexes({
        home,
        scopes: journal.scopes().filter((scope) => !blocked(scope)),
        pair: host.pair,
        resolve: host.resolve,
        list: host.list,
      });
    });
    const driver: PublicationDriver = {
      execute: journal.execute,
      blocked: journal.blocked,
      scope: journal.scope,
      drain: journal.drain,
      ttlMs,
      futureSkewMs,
      async freeze(call) {
        const all = sources(call.request.params);
        if (!all.length) return [];
        await host.verify();
        const snapshot = await host.snapshot();
        return Promise.all(
          all.map(async (source): Promise<Frozen> => {
            if (!config.authorizeSource?.(call, source))
              throw new BusinessError("FORBIDDEN");
            const cid =
              source.kind === "cid"
                ? source.cid
                : await host.resolve(source.path, snapshot);
            if (!cid) throw new BusinessError("NOT_FOUND");
            const fixed = { source, snapshot, cid };
            if (!config.authorizeSource(call, source, fixed))
              throw new BusinessError("FORBIDDEN");
            return fixed;
          }),
        );
      },
      authorizeInputs(call, inputs) {
        for (const fixed of frozen(inputs))
          if (!config.authorizeSource?.(call, fixed.source, fixed))
            throw new BusinessError("FORBIDDEN");
      },
      async build(call, scope, base, inputs) {
        const { request, grant } = call;
        if (request.method === "policy.put") {
          const version = journal.factVersion("policies", scope, "policy");
          const {
            expectedVersion,
            squadId: _scope,
            ...policy
          } = request.params;
          if (version !== expectedVersion) throw new BusinessError("STALE");
          const result = { ...policy, version: version + 1 };
          return {
            candidate: base.root,
            generation: base.generation,
            result,
            facts: [
              {
                table: "policies",
                key: "policy",
                value: result,
                version: result.version,
              },
            ],
          };
        }
        if (request.method === "note.save") {
          if (grant.actor !== "Worker") throw new BusinessError("FORBIDDEN");
          const { taskId, role, generation } = grant.dispatch;
          if (base.generation !== generation) throw new BusinessError("STALE");
          const key = canonical([generation, taskId, role]);
          const version = journal.factVersion("notes", scope, key) + 1;
          return {
            candidate: base.root,
            generation,
            result: { version },
            facts: [
              { table: "notes", key, value: request.params.text, version },
            ],
          };
        }
        if (request.method !== "squad.create" && (!base.root || !config.build))
          throw new BusinessError(base.root ? "UNAVAILABLE" : "NOT_FOUND");
        const draft = await host.draft(base.root);
        try {
          const inputsByPosition = frozen(inputs);
          for (const cid of new Set(inputsByPosition.map((item) => item.cid)))
            await host.importSource(cid, draft.client);
          if (request.method === "squad.create") {
            if (base.root) throw new BusinessError("STALE");
            const generation = uuidV7();
            const { name, description } = request.params;
            const manifest = await draft.client.uploadFile(
              Buffer.from(
                JSON.stringify({
                  generation,
                  rev: 0,
                  name,
                  description,
                }),
              ),
            );
            const seed = await draft.candidate();
            await draft.client.content.commit({
              expectedHead: seed,
              changes: [
                {
                  path: "/squad.json",
                  kind: "bind",
                  cid: manifest.cid,
                  expect: { kind: "absent" },
                },
              ],
            });
            return {
              candidate: await draft.candidate(),
              generation,
              result: { generation, rev: 0, value: { id: scope, name } },
              release: draft.release,
            };
          }
          if (!config.build) throw new BusinessError("UNAVAILABLE");
          const plan = await config.build({
            call,
            scope,
            root: draft.client,
            frozen: inputsByPosition,
          });
          return {
            ...plan,
            generation: base.generation,
            candidate: await draft.candidate(),
            release: draft.release,
          };
        } catch (error) {
          await draft.release().catch(() => report("DEPENDENCY_FAILURE"));
          throw error;
        }
      },
    };
    return {
      driver,
      async close() {
        await journal.close();
        await host.stop();
      },
    };
  } catch (error) {
    await publication?.close();
    await host.stop();
    throw error;
  }
}
