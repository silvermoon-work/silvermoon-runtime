import { lstat } from "node:fs/promises";
import { join } from "node:path";
import { buffer } from "node:stream/consumers";
import { uuidTime } from "@silvermoon-ai/runtime-protocol";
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
import { parseJson } from "./input.js";
import { SquadVersions } from "./versions.js";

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
  authorizeRollback?(input: Readonly<Rollback>): boolean;
};

export type Rollback = {
  id: string;
  scope: string;
  generation: string;
  target: string;
};

async function manifest(
  file: Awaited<ReturnType<RootClient["downloadFile"]>>,
  cid: string,
) {
  try {
    if (
      file.rootCid !== cid ||
      file.status !== 200 ||
      file.contentLength > 262_144
    )
      throw new BusinessError("UNAVAILABLE");
    const data = parseJson(await buffer(file.stream));
    if (
      !record(data) ||
      typeof data["generation"] !== "string" ||
      typeof data["name"] !== "string" ||
      typeof data["description"] !== "string" ||
      typeof data["rev"] !== "number" ||
      data["rev"] < 0 ||
      !Number.isSafeInteger(data["rev"])
    )
      throw new BusinessError("UNAVAILABLE");
    return {
      ...data,
      generation: data["generation"],
      rev: data["rev"],
      name: data["name"],
      description: data["description"],
    };
  } finally {
    file.stream.destroy();
  }
}

function sourceValue(value: unknown): Source | undefined {
  if (!record(value)) return undefined;
  if (value["kind"] === "ipab" && typeof value["path"] === "string")
    return { kind: "ipab", path: value["path"] };
  if (value["kind"] === "cid" && typeof value["cid"] === "string")
    return { kind: "cid", cid: value["cid"] };
  return undefined;
}

function sources({ request }: Call): Source[] {
  function attachments(contract: unknown): unknown[] {
    if (!record(contract) || !Array.isArray(contract["attachments"]))
      throw new BusinessError("INVALID_ARGUMENT");
    return contract["attachments"];
  }
  const params =
    request.method === "batch"
      ? request.params.operations.map((op) => op.params)
      : [request.params];
  return params.flatMap((item) => {
    const inputs: unknown[] = [];
    if ("source" in item) inputs.push(item.source);
    if ("contract" in item) inputs.push(...attachments(item.contract));
    if ("plan" in item && record(item.plan) && item.plan["kind"] === "inline") {
      const stages = item.plan["stages"];
      if (!Array.isArray(stages)) throw new BusinessError("INVALID_ARGUMENT");
      for (const stage of stages) {
        if (!record(stage)) throw new BusinessError("INVALID_ARGUMENT");
        inputs.push(...attachments(stage["contract"]));
      }
    }
    return inputs.map((value) => {
      const source = sourceValue(value);
      if (!source) throw new BusinessError("INVALID_ARGUMENT");
      return source;
    });
  });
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
    const source = sourceValue(item["source"]);
    if (!source || canonical(source) !== canonical(item["source"]))
      throw new Error("INVALID_FROZEN_INPUT");
    return { source, snapshot: item["snapshot"], cid: item["cid"] };
  });
}

export async function managedPublication(
  home: string,
  config: PublicationConfig,
  report: (code: "DEPENDENCY_FAILURE" | "COMMIT_UNKNOWN") => void,
  verifyOwner: () => Promise<void>,
  runtimeId: string,
) {
  await verifyOwner();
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
        async verify(probe) {
          await verifyOwner();
          await host.verify(probe);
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
    const versions = new Map<string, SquadVersions>();
    const updateVersion = (scope: string, localChanged: boolean) => {
      const source = versions.get(scope);
      if (!source) return;
      if (localChanged) source.runtimeChanged();
      void source.checkRoot().catch(() => report("DEPENDENCY_FAILURE"));
    };
    const driver: PublicationDriver = {
      execute: journal.execute,
      blocked: journal.blocked,
      scope: journal.scope,
      drain: journal.drain,
      ttlMs,
      futureSkewMs,
      watch({ request }) {
        if (!("squadId" in request.params))
          throw new BusinessError("INVALID_ARGUMENT");
        const { squadId } = request.params;
        if (journal.blocked(squadId)) throw new BusinessError("UNAVAILABLE");
        if (!journal.checkpoint(squadId).root)
          throw new BusinessError("NOT_FOUND");
        const prior = versions.get(squadId);
        if (prior) return prior;
        const source = new SquadVersions(
          runtimeId,
          () => {
            const { root } = journal.checkpoint(squadId);
            if (!root || journal.blocked(squadId))
              throw new BusinessError("UNAVAILABLE");
            return root;
          },
          () => report("DEPENDENCY_FAILURE"),
        );
        versions.set(squadId, source);
        return source;
      },
      committed({ request }, scope) {
        updateVersion(
          scope,
          request.method === "policy.put" || request.method === "note.save",
        );
      },
      async read({ request }) {
        if (request.method !== "squad.get" && request.method !== "policy.get")
          throw new BusinessError("UNAVAILABLE");
        const { squadId } = request.params;
        if (journal.blocked(squadId)) throw new BusinessError("UNAVAILABLE");
        if (request.method === "policy.get" && journal.busy(squadId))
          throw new BusinessError("UNAVAILABLE");
        await verifyOwner();
        await host.verify();
        const { root } = await host.pair(squadId);
        if (!root) throw new BusinessError("NOT_FOUND");
        if (request.method === "policy.get") {
          if (journal.busy(squadId)) throw new BusinessError("UNAVAILABLE");
          return (
            journal.fact("policies", squadId, "policy")?.value ?? {
              version: 0,
              concurrency: 1,
              defaultBinding: null,
              roleBindings: {},
            }
          );
        }
        const data = await manifest(
          await host.readFile(root, "/squad.json"),
          root,
        );
        return {
          id: squadId,
          name: data.name,
          description: data.description,
          generation: data.generation,
          rev: data.rev,
        };
      },
      async freeze(call) {
        const all = sources(call);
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
        if (request.method !== "squad.create" && !base.root)
          throw new BusinessError("NOT_FOUND");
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
          const candidate = await draft.candidate();
          if (
            (
              await manifest(
                await draft.client.downloadFile({
                  target: { path: "/squad.json", root: candidate },
                }),
                candidate,
              )
            ).generation !== base.generation
          )
            throw new BusinessError("STALE");
          return {
            ...plan,
            generation: base.generation,
            candidate,
            release: draft.release,
          };
        } catch (error) {
          await draft.release().catch(() => report("DEPENDENCY_FAILURE"));
          throw error;
        }
      },
    };
    let maintenance: Promise<void> | undefined;
    const timer = setInterval(() => {
      if (maintenance) return;
      maintenance = journal
        .maintain(Date.now(), ttlMs)
        .catch(() => {
          report("DEPENDENCY_FAILURE");
        })
        .finally(() => {
          maintenance = undefined;
        });
    }, 60_000).unref();
    return {
      driver,
      generation: (scope: string) => journal.checkpoint(scope).generation,
      async rollback(
        input: Rollback,
        isolate: (scope: string) => Promise<void>,
      ) {
        const intent = { ...input };
        const timestamp = uuidTime(intent.id);
        const authorize = () => {
          if (!config.authorizeRollback?.(intent))
            throw new BusinessError("FORBIDDEN");
          if (timestamp === null || timestamp > Date.now() + futureSkewMs)
            throw new BusinessError("INVALID_ARGUMENT");
          if (timestamp <= Date.now() - ttlMs)
            throw new BusinessError("REQUEST_EXPIRED");
        };
        authorize();
        if (timestamp === null) throw new BusinessError("INVALID_ARGUMENT");
        return journal.execute({
          key: canonical(["maintenance", intent.id.toLowerCase()]),
          fingerprint: canonical([
            intent.scope,
            intent.generation,
            intent.target,
          ]),
          scope: intent.scope,
          timestamp,
          retainUntil: timestamp + ttlMs,
          generation: intent.generation,
          authorize,
          afterCommit: () => updateVersion(intent.scope, false),
          async build() {
            if (!journal.belongs(intent.scope, intent.target))
              throw new BusinessError("NOT_FOUND");
            if (!(await host.complete(intent.target)))
              throw new BusinessError("UNAVAILABLE");
            await isolate(intent.scope);
            const draft = await host.draft(intent.target);
            try {
              const prior = await manifest(
                await draft.client.downloadFile({
                  target: { path: "/squad.json", root: intent.target },
                }),
                intent.target,
              );
              const generation = uuidV7();
              const data = await draft.client.uploadFile(
                Buffer.from(
                  JSON.stringify({
                    ...prior,
                    generation,
                  }),
                ),
              );
              await draft.client.content.commit({
                expectedHead: intent.target,
                changes: [
                  {
                    path: "/squad.json",
                    kind: "bind",
                    expect: { kind: "any" },
                    cid: data.cid,
                  },
                ],
              });
              const candidate = await draft.candidate();
              return {
                candidate,
                generation,
                result: { generation, bundleCid: candidate },
                release: draft.release,
              };
            } catch (error) {
              await draft.release().catch(() => report("DEPENDENCY_FAILURE"));
              throw error;
            }
          },
        });
      },
      async close() {
        clearInterval(timer);
        await maintenance;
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
