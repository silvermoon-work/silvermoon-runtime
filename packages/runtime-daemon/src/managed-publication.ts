import { createHash } from "node:crypto";
import { lstat } from "node:fs/promises";
import { join } from "node:path";
import { buffer } from "node:stream/consumers";
import { actions, uuidTime } from "@silvermoon-ai/runtime-protocol";
import {
  type Call,
  type Grant,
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
import {
  createApplication,
  type ExecutionFact,
  type ExecutionLaunch,
  type ProposalTarget,
  type CheckerTarget,
  type StoredExecution,
} from "./application.js";
import type { CoreModule } from "./application-core.js";
import { Content, safeId, safePath } from "./application-content.js";
import { ref } from "./application-extension.js";
import { readTreeEvidence } from "./process-host.js";
import { RunnerWakeup } from "./runner.js";
import { fileDigest, readCheckerInput } from "./checker-input.js";
import type { BusinessSpec, Executions } from "./executions.js";
import type { CheckResult } from "../../../dist/checker.js";

type Source = { kind: "cid"; cid: string } | { kind: "ipab"; path: string };
type Frozen = { source: Source; snapshot: string; cid: string };
type SourcePosition = { source: Source; index?: number };
type WorkerDispatch = Extract<Grant, { actor: "Worker" }>["dispatch"];

const checkerFingerprint = (value: unknown) =>
  createHash("sha256").update(canonical(value)).digest("hex");

const receiptKey = (
  generation: string,
  executionId: string,
  dispatchId: string,
) => canonical(["terminal-receipt", generation, executionId, dispatchId]);

const nativeId =
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
function decodeLaunch(value: unknown): ExecutionLaunch {
  if (!record(value)) throw new BusinessError("UNAVAILABLE");
  const { monitorId, leaseId, identity } = value;
  if (
    typeof monitorId !== "string" ||
    !nativeId.test(monitorId) ||
    typeof leaseId !== "string" ||
    !nativeId.test(leaseId)
  )
    throw new BusinessError("UNAVAILABLE");
  if (identity === undefined) return { monitorId, leaseId };
  if (!record(identity)) throw new BusinessError("UNAVAILABLE");
  const { pid, created } = identity;
  if (
    typeof pid !== "number" ||
    !Number.isSafeInteger(pid) ||
    pid <= 0 ||
    typeof created !== "string" ||
    !/^[1-9]\d{0,19}$/.test(created)
  )
    throw new BusinessError("UNAVAILABLE");
  return { monitorId, leaseId, identity: { pid, created } };
}

function terminatesDispatch(method: Call["request"]["method"]) {
  return (
    method === "task.stage.submission.propose" ||
    method === "task.stage.submission.review" ||
    method === "task.raiseAndon"
  );
}

export type PublicationConfig = {
  homeId: string;
  initialize?: boolean;
  host: HostFactories;
  core?: CoreModule;
  runner?: boolean;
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
  validatePolicy?(policy: unknown): boolean;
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

function sources({ request }: Call): SourcePosition[] {
  function attachments(contract: unknown): unknown[] {
    if (!record(contract) || !Array.isArray(contract["attachments"]))
      throw new BusinessError("INVALID_ARGUMENT");
    return contract["attachments"];
  }
  const params =
    request.method === "batch"
      ? request.params.operations.map((op) => op.params)
      : [request.params];
  return params.flatMap((item, index) => {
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
      return request.method === "batch" ? { source, index } : { source };
    });
  });
}

function sourceError(error: unknown, index: number | undefined): never {
  if (index !== undefined && error instanceof BusinessError)
    throw new BusinessError(error.code, index);
  throw error;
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
  cancelExecution?: (id: string) => Promise<void>,
  revokeExecution?: (id: string) => void,
  isLoaded: (id: string) => boolean = () => false,
  startBusiness?: (
    scope: string,
    generation: string,
    id: string,
    keys: readonly string[],
    spec: BusinessSpec,
  ) => ReturnType<Executions["startBusiness"]>,
) {
  await verifyOwner();
  if (config.runner && !config.core) throw new BusinessError("UNAVAILABLE");
  if (
    config.core &&
    (config.core.abiVersion !== "0.2.0" ||
      typeof config.core.SilvermoonCore !== "function" ||
      config.build)
  )
    throw new BusinessError("UNAVAILABLE");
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
    const versionSource = (scope: string) => {
      const prior = versions.get(scope);
      if (prior) return prior;
      const source = new SquadVersions(
        runtimeId,
        async () => {
          const { root } = await host.pair(scope);
          if (!root || journal.blocked(scope))
            throw new BusinessError("UNAVAILABLE");
          return root;
        },
        () => report("DEPENDENCY_FAILURE"),
      );
      versions.set(scope, source);
      return source;
    };
    const updateVersion = (scope: string, localChanged: boolean) => {
      const source = versionSource(scope);
      if (localChanged) source.runtimeChanged();
      void source.checkRoot().catch(() => report("DEPENDENCY_FAILURE"));
    };
    const defaultPolicy = {
      version: 0,
      concurrency: 1,
      defaultBinding: null,
      roleBindings: {},
    };
    const policy = (scope: string) => {
      const checked = actions["policy.get"].success.safeParse(
        journal.fact("policies", scope, "policy")?.value ?? defaultPolicy,
      );
      if (!checked.success) throw new BusinessError("UNAVAILABLE");
      return checked.data;
    };
    const executionFacts = (scope: string): StoredExecution[] =>
      journal.facts("executions", scope).map(({ key, value }) => {
        if (!record(value)) throw new BusinessError("UNAVAILABLE");
        const {
          generation,
          dispatchId,
          role,
          andonRev,
          revoked,
          isolated,
          reusable,
          sideEffectsVerified,
          launch,
          ...view
        } = value;
        const parsed = actions["execution.get"].success.safeParse(view);
        if (
          !parsed.success ||
          parsed.data.id !== key ||
          typeof generation !== "string" ||
          (dispatchId !== undefined && typeof dispatchId !== "string") ||
          (role !== undefined && typeof role !== "string") ||
          (andonRev !== undefined &&
            (typeof andonRev !== "number" ||
              !Number.isSafeInteger(andonRev))) ||
          (revoked !== undefined && typeof revoked !== "boolean") ||
          (isolated !== undefined && typeof isolated !== "boolean") ||
          (reusable !== undefined && typeof reusable !== "boolean") ||
          (sideEffectsVerified !== undefined &&
            typeof sideEffectsVerified !== "boolean")
        )
          throw new BusinessError("UNAVAILABLE");
        return {
          ...parsed.data,
          generation,
          ...(dispatchId === undefined ? {} : { dispatchId }),
          ...(role === undefined ? {} : { role }),
          ...(andonRev === undefined ? {} : { andonRev }),
          ...(revoked === undefined ? {} : { revoked }),
          ...(isolated === undefined ? {} : { isolated }),
          ...(reusable === undefined ? {} : { reusable }),
          ...(sideEffectsVerified === undefined ? {} : { sideEffectsVerified }),
          ...(launch === undefined ? {} : { launch: decodeLaunch(launch) }),
        };
      });
    const readFacts = (scope: string, bundleCid: string) => ({
      policy: policy(scope),
      executions: executionFacts(scope),
      version: {
        bundleCid,
        runtimeId,
        executionRev: versionSource(scope).revision,
      },
    });
    const created = (grant: Grant) => {
      if (grant.actor !== "Worker") return new Set<string>();
      return new Set(
        journal
          .facts("sessions", grant.dispatch.squadId)
          .flatMap(({ key, value }) =>
            typeof value === "string" &&
            key ===
              canonical(["createdBacklog", grant.dispatch.dispatchId, value])
              ? [value]
              : [],
          ),
      );
    };
    const app =
      config.core &&
      createApplication({
        core: config.core,
        scopes: journal.scopes,
        loaded: isLoaded,
        created,
        factVersion: (scope, table, key) =>
          journal.factVersion(table, scope, key),
        async open(call, scope, fixed) {
          if (journal.blocked(scope)) throw new BusinessError("UNAVAILABLE");
          await verifyOwner();
          await host.verify();
          const { root } = await host.pair(scope);
          if (!root) throw new BusinessError("NOT_FOUND");
          if (
            fixed &&
            fixed !== root &&
            (!journal.belongs(scope, fixed) || !(await host.complete(fixed)))
          )
            throw new BusinessError(
              ("page" in call.request.params &&
                call.request.params.page.cursor !== null) ||
                (call.request.method === "batch" &&
                  call.request.params.operations.some(
                    ({ params }) =>
                      record(params) &&
                      record(params["page"]) &&
                      typeof params["page"]["cursor"] === "string",
                  ))
                ? "CURSOR_STALE"
                : "STALE",
            );
          if (journal.blocked(scope)) throw new BusinessError("UNAVAILABLE");
          const cid = fixed ?? root;
          if (journal.busy(scope) && journal.checkpoint(scope).root !== root)
            throw new BusinessError("UNAVAILABLE");
          call.signal.throwIfAborted();
          return { cid, root: host.reader(cid), facts: readFacts(scope, cid) };
        },
      });
    const recoveryHeld = (scope: string) => {
      const { generation } = journal.checkpoint(scope);
      return executionFacts(scope).some(
        (entry) =>
          entry.generation === generation &&
          entry.launch !== undefined &&
          entry.status === "cancelling" &&
          entry.isolated === false,
      );
    };
    const workerCurrent = (dispatch: WorkerDispatch) => {
      if (dispatch.runtimeId !== runtimeId) return false;
      if (!app) return true;
      if (recoveryHeld(dispatch.squadId)) return false;
      const found = executionFacts(dispatch.squadId).find(
        ({ id }) => id === dispatch.executionId,
      );
      return (
        !!found &&
        found.status === "running" &&
        !found.revoked &&
        found.generation === dispatch.generation &&
        found.taskId === dispatch.taskId &&
        found.stageId === dispatch.stageId &&
        found.dispatchId === dispatch.dispatchId &&
        found.role === dispatch.role
      );
    };
    if (app) {
      app.application.createdBacklogIds = created;
      const authorize = app.application.authorize;
      app.application.authorize = (grant, method, params) =>
        (grant.actor !== "Worker" || workerCurrent(grant.dispatch)) &&
        authorize(grant, method, params);
      const discover = app.application.discover;
      app.application.discover = (grant, method) =>
        (grant.actor !== "Worker" || workerCurrent(grant.dispatch)) &&
        discover?.(grant, method) === true;
    }
    const launchDirectory = join(home, "run", "launches");
    // Publication recovery has already resolved prepared writes; no grant or
    // process from this boot has started yet.
    if (app) {
      for (const scope of journal.scopes()) {
        if (journal.blocked(scope)) continue;
        const { generation, root } = journal.checkpoint(scope);
        if (!generation || !root) continue;
        const timestamp = Date.now();
        const facts: FactWrite[] = [];
        for (const prior of executionFacts(scope)) {
          if (
            prior.generation !== generation ||
            prior.status === "finished" ||
            !prior.launch
          )
            continue;
          const { identity, monitorId } = prior.launch;
          const empty =
            identity !== undefined &&
            (await readTreeEvidence(
              { directory: launchDirectory, id: monitorId },
              identity,
            ).catch(() => {
              report("DEPENDENCY_FAILURE");
              return "unknown";
            })) === "empty";
          const receipt =
            prior.kind === "worker" && prior.dispatchId
              ? journal.fact(
                  "sessions",
                  scope,
                  receiptKey(generation, prior.id, prior.dispatchId),
                )?.value
              : undefined;
          const confirmed =
            record(receipt) &&
            typeof receipt["requestId"] === "string" &&
            uuidTime(receipt["requestId"]) !== null &&
            (receipt["method"] === "task.stage.submission.propose" ||
              receipt["method"] === "task.stage.submission.review" ||
              receipt["method"] === "task.raiseAndon");
          const finished = empty && confirmed;
          const failure = !empty
            ? {
                code: "PROCESS_CLEANUP_UNCONFIRMED",
                message:
                  "Recovery could not confirm the original process tree is empty",
              }
            : !confirmed
              ? {
                  code: "EXECUTION_RECEIPT_MISSING",
                  message:
                    "Recovery found no committed terminal execution receipt",
                }
              : null;
          const diagnostics = prior.diagnostics.filter(
            ({ code }) =>
              code !== "PROCESS_CLEANUP_UNCONFIRMED" &&
              code !== "EXECUTION_RECEIPT_MISSING",
          );
          const next: StoredExecution = {
            ...prior,
            revoked: true,
            isolated: empty,
            ...(empty ? {} : { reusable: false }),
            status: finished ? "finished" : "cancelling",
            finishedAt: finished ? timestamp : null,
            result: failure
              ? { kind: "error", code: failure.code }
              : { kind: "completed" },
            diagnostics: failure ? [...diagnostics, failure] : diagnostics,
          };
          if (canonical(next) !== canonical(prior))
            facts.push({
              table: "executions",
              key: prior.id,
              value: next,
              version: journal.factVersion("executions", scope, prior.id) + 1,
            });
        }
        if (!facts.length) continue;
        await journal.execute({
          key: canonical(["execution-recovery", runtimeId, scope]),
          fingerprint: canonical(facts),
          scope,
          generation,
          timestamp,
          retainUntil: timestamp + ttlMs,
          authorize() {},
          async build(base) {
            if (base.root !== root) throw new BusinessError("STALE");
            return { candidate: root, generation, result: null, facts };
          },
        });
      }
    }
    const checker =
      config.runner && startBusiness
        ? await import("../../../dist/checker.js")
        : undefined;
    const checks = new Map<
      string,
      {
        scope: string;
        target: CheckerTarget;
        cancel: AbortController;
        done: Promise<void>;
      }
    >();
    let stoppingRunner = false;
    function publishExecutionChanges(
      scope: string,
      facts: readonly FactWrite[],
    ) {
      if (!facts.length) return;
      updateVersion(scope, true);
      runner?.wake(scope);
      for (const { key, table, value } of facts) {
        if (
          table !== "executions" ||
          !record(value) ||
          value.status !== "cancelling"
        )
          continue;
        revokeExecution?.(key);
        const check = checks.get(key);
        if (check) check.cancel.abort();
        else
          void cancelExecution?.(key).catch(() => report("DEPENDENCY_FAILURE"));
      }
    }
    const runner =
      app && config.runner
        ? new RunnerWakeup(
            async (scope) => {
              if (
                stoppingRunner ||
                journal.blocked(scope) ||
                recoveryHeld(scope)
              )
                return;
              await verifyOwner();
              await host.verify();
              const { root } = await host.pair(scope);
              if (!root) return;
              if (checker) {
                for (const check of checks.values())
                  if (
                    check.scope === scope &&
                    !(await app.checkCurrent(host.reader(root), check.target))
                  )
                    check.cancel.abort();
                for (const target of await app.checkerTargets(
                  host.reader(root),
                )) {
                  if (stoppingRunner) return;
                  await scheduleCheck(scope, root, target);
                }
              }
              for (const target of await app.proposalTargets(host.reader(root)))
                if (!stoppingRunner && bindingMissing(scope, target))
                  await stopUnbound(scope, target);
            },
            () => report("DEPENDENCY_FAILURE"),
          )
        : undefined;
    const writeExecution = (
      scope: string,
      value: StoredExecution,
    ): FactWrite => ({
      table: "executions",
      key: value.id,
      value,
      version: journal.factVersion("executions", scope, value.id) + 1,
    });
    const activeExecutions = (scope: string, generation: string) =>
      executionFacts(scope).filter(
        (execution) =>
          execution.generation === generation &&
          execution.status !== "finished",
      );
    async function scheduleCheck(
      scope: string,
      root: string,
      target: CheckerTarget,
    ) {
      if (!app || !checker || !startBusiness) return;
      const { generation, taskId, stageId } = target;
      const timestamp = Date.now();
      const id = uuidV7(timestamp);
      const value: ExecutionFact = {
        id,
        generation,
        taskId,
        stageId,
        kind: "check",
        status: "starting",
        startedAt: timestamp,
        finishedAt: null,
        result: { kind: "pending" },
        diagnostics: [],
      };
      const claimed = await journal.execute({
        key: canonical(["checker-start", id]),
        fingerprint: checkerFingerprint(target),
        scope,
        generation,
        timestamp,
        retainUntil: timestamp + ttlMs,
        authorize() {},
        afterCommit: (plan) => publishExecutionChanges(scope, plan.facts ?? []),
        async build(base) {
          const active = activeExecutions(scope, generation);
          if (
            !base.root ||
            stoppingRunner ||
            recoveryHeld(scope) ||
            active.length >= policy(scope).concurrency ||
            active.some(
              (execution) =>
                execution.taskId === taskId && execution.kind === "check",
            ) ||
            !(await app.checkCurrent(host.reader(base.root), target))
          )
            return { candidate: base.root, generation, result: false };
          return {
            candidate: base.root,
            generation,
            result: true,
            facts: [writeExecution(scope, value)],
          };
        },
      });
      if (claimed !== true) return;
      const cancel = new AbortController();
      if (stoppingRunner) cancel.abort();
      let resourceBusy = false;
      const done = Promise.resolve()
        .then(async () => {
          let result: CheckResult;
          const watchdog = new AbortController();
          const timeout = setTimeout(() => watchdog.abort(), 20_000);
          try {
            const watcher = AbortSignal.any([cancel.signal, watchdog.signal]);
            const input = await readCheckerInput(
              host.reader(root),
              root,
              target,
              watcher,
            );
            watcher.throwIfAborted();
            const handle = checker.startCheck(
              {
                ...input,
                binding: {
                  executionId: id,
                  gateId: target.gateId,
                  submissionId: target.submissionId,
                  artifactDigest: input.artifactDigest,
                },
                parameters: target.parameters,
                timeoutMs: 10_000,
                authorized: (ref) => ref === input.checkerRef,
                verifyArtifact: (files) =>
                  fileDigest(files) === input.artifactDigest,
                isCurrent: () =>
                  !watcher.aborted &&
                  activeExecutions(scope, generation).some(
                    (item) => item.id === id && !item.revoked,
                  ),
              },
              {
                start: async (spec) => {
                  watcher.throwIfAborted();
                  try {
                    return await startBusiness(scope, generation, id, [], spec);
                  } catch (error) {
                    resourceBusy =
                      error instanceof BusinessError && error.code === "BUSY";
                    throw error;
                  }
                },
              },
            );
            const cancelCheck = () => handle.cancel();
            watcher.addEventListener("abort", cancelCheck, { once: true });
            try {
              const unknown = new Promise<CheckResult>((resolve) => {
                watchdog.signal.addEventListener(
                  "abort",
                  () =>
                    resolve({
                      kind: "error",
                      diagnostic: "PROCESS_CLEANUP_UNCONFIRMED",
                    }),
                  { once: true },
                );
              });
              result = await Promise.race([handle.done, unknown]);
            } finally {
              watcher.removeEventListener("abort", cancelCheck);
            }
          } catch {
            result = cancel.signal.aborted
              ? { kind: "cancelled" }
              : { kind: "error", diagnostic: "CHECK_INPUT_UNAVAILABLE" };
          } finally {
            clearTimeout(timeout);
          }
          await settleCheck(scope, id, target, result, resourceBusy);
        })
        .catch(() => report("DEPENDENCY_FAILURE"))
        .finally(() => checks.delete(id));
      checks.set(id, { scope, target, cancel, done });
    }
    async function settleCheck(
      scope: string,
      id: string,
      target: CheckerTarget,
      result: CheckResult,
      resourceBusy: boolean,
    ) {
      if (!app || !checker) throw new BusinessError("UNAVAILABLE");
      const { generation, taskId } = target;
      const timestamp = Date.now();
      const key = canonical(["checker-terminal", id]);
      await journal.execute({
        key,
        fingerprint: checkerFingerprint(result),
        scope,
        generation,
        timestamp,
        retainUntil: timestamp + ttlMs,
        authorize() {},
        afterCommit: (plan) => {
          if (resourceBusy) {
            updateVersion(scope, !!plan.facts?.length);
            setTimeout(() => runner?.wake(scope), 1000).unref();
          } else publishExecutionChanges(scope, plan.facts ?? []);
        },
        async build(base) {
          const prior = activeExecutions(scope, generation).find(
            (item) => item.id === id,
          );
          if (!base.root || !prior)
            return { candidate: base.root, generation, result: null };
          const launch = prior.launch;
          const isolated =
            !launch ||
            (launch.identity !== undefined &&
              (await readTreeEvidence(
                { directory: launchDirectory, id: launch.monitorId },
                launch.identity,
              ).catch(() => {
                report("DEPENDENCY_FAILURE");
                return "unknown";
              })) === "empty");
          const current =
            !prior.revoked &&
            (await app.checkCurrent(host.reader(base.root), target));
          const outcome: CheckResult = !isolated
            ? { kind: "error", diagnostic: "PROCESS_CLEANUP_UNCONFIRMED" }
            : !current || resourceBusy || stoppingRunner
              ? { kind: "cancelled" }
              : result;
          const diagnostic =
            outcome.kind === "error" ? outcome.diagnostic : undefined;
          const next: StoredExecution = {
            ...prior,
            isolated,
            revoked: true,
            reusable: isolated,
            sideEffectsVerified: isolated,
            status: isolated ? "finished" : "cancelling",
            finishedAt: isolated ? timestamp : null,
            result: checker.projectCheckResult(outcome),
            diagnostics: diagnostic
              ? [
                  {
                    code: diagnostic,
                    message:
                      "Checker execution did not produce an authorized verdict",
                  },
                ]
              : [],
          };
          if (!current || outcome.kind === "cancelled")
            return {
              candidate: base.root,
              generation,
              result: null,
              facts: [writeExecution(scope, next)],
            };
          const draft = await host.draft(base.root);
          try {
            if (outcome.kind === "decision")
              await app.signCheck(
                draft.client,
                target,
                outcome.verdict,
                outcome.reason,
              );
            else {
              try {
                next.andonRev = await app.raiseRunnerAndon(
                  draft.client,
                  target,
                  outcome.diagnostic,
                );
              } catch (error) {
                if (!(error instanceof BusinessError) || error.code !== "STALE")
                  throw error;
                await draft.release();
                return {
                  candidate: base.root,
                  generation,
                  result: null,
                  facts: [
                    writeExecution(scope, {
                      ...next,
                      status: "cancelling",
                      finishedAt: null,
                    }),
                  ],
                };
              }
            }
            const siblings = activeExecutions(scope, generation)
              .filter((entry) => entry.id !== id && entry.taskId === taskId)
              .filter(
                (entry) =>
                  next.andonRev !== undefined ||
                  (outcome.kind === "decision" &&
                    outcome.verdict === "fail" &&
                    entry.stageId === target.stageId),
              );
            return {
              candidate: await draft.candidate(),
              generation,
              result: null,
              release: draft.release,
              facts: [
                writeExecution(scope, next),
                ...siblings.map((entry) =>
                  writeExecution(scope, {
                    ...entry,
                    status: "cancelling",
                    revoked: true,
                    ...(next.andonRev === undefined
                      ? {}
                      : { andonRev: next.andonRev }),
                  }),
                ),
              ],
            };
          } catch (error) {
            await draft.release().catch(() => report("DEPENDENCY_FAILURE"));
            throw error;
          }
        },
      });
    }
    function bindingMissing(scope: string, target: ProposalTarget) {
      const currentPolicy = policy(scope);
      return (
        currentPolicy.defaultBinding === null &&
        !Object.hasOwn(currentPolicy.roleBindings, target.role)
      );
    }
    async function stopUnbound(scope: string, target: ProposalTarget) {
      if (!app) throw new BusinessError("UNAVAILABLE");
      const { generation, taskId, stageId, role } = target;
      const timestamp = Date.now();
      const id = uuidV7(timestamp);
      try {
        await journal.execute({
          key: canonical(["runner-preflight", id]),
          fingerprint: canonical(target),
          scope,
          generation,
          timestamp,
          retainUntil: timestamp + ttlMs,
          authorize() {},
          afterCommit(plan) {
            if (!plan.facts?.length) return;
            updateVersion(scope, true);
            runner?.wake(scope);
          },
          async build(base) {
            const active = executionFacts(scope).filter(
              (entry) =>
                entry.generation === generation && entry.status !== "finished",
            );
            if (
              !base.root ||
              recoveryHeld(scope) ||
              active.length >= policy(scope).concurrency ||
              active.some((entry) => entry.taskId === taskId) ||
              !bindingMissing(scope, target) ||
              !(await app.proposalTargets(host.reader(base.root))).some(
                (current) => canonical(current) === canonical(target),
              )
            )
              return { candidate: base.root, generation, result: null };
            const draft = await host.draft(base.root);
            try {
              const andonRev = await app.raiseRunnerAndon(
                draft.client,
                target,
                "BINDING_MISSING",
              );
              const value: ExecutionFact = {
                id,
                taskId,
                stageId,
                generation,
                role,
                dispatchId: id,
                kind: "worker",
                status: "finished",
                startedAt: null,
                finishedAt: timestamp,
                result: { kind: "error", code: "BINDING_MISSING" },
                diagnostics: [
                  {
                    code: "BINDING_MISSING",
                    message: "No applicable Worker binding",
                  },
                ],
                andonRev,
                revoked: true,
                isolated: true,
                reusable: true,
                sideEffectsVerified: true,
              };
              return {
                candidate: await draft.candidate(),
                generation,
                result: null,
                facts: [{ table: "executions", key: id, value, version: 1 }],
                release: draft.release,
              };
            } catch (error) {
              await draft.release().catch(() => report("DEPENDENCY_FAILURE"));
              throw error;
            }
          },
        });
      } catch (error) {
        if (!(error instanceof BusinessError) || error.code !== "STALE")
          throw error;
        // A generation change already schedules a scan of the new root.
      }
    }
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
        return versionSource(squadId);
      },
      committed(_call, scope, plan) {
        runner?.wake(scope);
        const changes = plan.facts?.filter(
          ({ table }) => table === "policies" || table === "executions",
        );
        if (changes?.length) publishExecutionChanges(scope, changes);
        else updateVersion(scope, false);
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
          return policy(squadId);
        }
        if (app) {
          const { name, description, generation, rev } = await app.verifySquad(
            host.reader(root),
          );
          return { id: squadId, name, description, generation, rev };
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
        if (
          app &&
          "squadId" in call.request.params &&
          recoveryHeld(call.request.params.squadId)
        )
          throw new BusinessError("BUSY");
        const all = sources(call);
        if (all.length) await host.verify();
        const snapshot = all.length ? await host.snapshot() : "";
        const found: Frozen[] = [];
        for (const { source, index } of all) {
          try {
            if (source.kind === "ipab" && source.path !== "/")
              safePath(source.path.slice(1));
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
            found.push(fixed);
          } catch (error) {
            sourceError(error, index);
          }
        }
        return app
          ? {
              sources: found,
              taskId: call.request.method === "task.create" ? uuidV7() : "",
            }
          : found;
      },
      authorizeInputs(call, inputs) {
        const positions = sources(call);
        const entries = frozen(record(inputs) ? inputs["sources"] : inputs);
        if (entries.length !== positions.length)
          throw new BusinessError("UNAVAILABLE");
        for (const [position, fixed] of entries.entries()) {
          const { source, index } = positions[position]!;
          if (canonical(source) !== canonical(fixed.source))
            throw new BusinessError("UNAVAILABLE");
          if (!config.authorizeSource?.(call, fixed.source, fixed))
            throw new BusinessError("FORBIDDEN", index);
        }
      },
      async build(call, scope, base, inputs) {
        const { request, grant } = call;
        if (request.method !== "squad.create" && !base.root)
          throw new BusinessError("NOT_FOUND");
        const receipt =
          app && grant.actor === "Worker" && terminatesDispatch(request.method)
            ? receiptKey(
                grant.dispatch.generation,
                grant.dispatch.executionId,
                grant.dispatch.dispatchId,
              )
            : undefined;
        // The journal returns a committed same-key replay before this point.
        if (receipt && journal.fact("sessions", scope, receipt))
          throw new BusinessError("STALE");
        if (request.method === "policy.put") {
          const version = journal.factVersion("policies", scope, "policy");
          const {
            expectedVersion,
            squadId: _scope,
            ...replacement
          } = request.params;
          if (version !== expectedVersion)
            throw new BusinessError("STALE", undefined, {
              version,
              reason: "policy-version",
            });
          if (
            config.validatePolicy
              ? !config.validatePolicy(replacement)
              : app &&
                (replacement.defaultBinding !== null ||
                  Object.keys(replacement.roleBindings).length !== 0)
          )
            throw new BusinessError("INVALID_ARGUMENT");
          const current = policy(scope);
          if (
            app &&
            canonical({ ...replacement, version }) === canonical(current)
          )
            return {
              candidate: base.root,
              generation: base.generation,
              result: current,
            };
          const result = { ...replacement, version: version + 1 };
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
          if (!workerCurrent(grant.dispatch))
            throw new BusinessError("FORBIDDEN");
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
        if (
          request.method !== "squad.create" &&
          (!base.root || (!config.build && !app))
        )
          throw new BusinessError(base.root ? "UNAVAILABLE" : "NOT_FOUND");
        if (
          app &&
          request.method === "task.resolveAndon" &&
          executionFacts(scope).some(
            (entry) =>
              entry.generation === base.generation &&
              entry.taskId === request.params.taskId &&
              (entry.status !== "finished" ||
                (entry.andonRev !== undefined &&
                  (!entry.isolated ||
                    !entry.reusable ||
                    !entry.sideEffectsVerified))),
          )
        )
          throw new BusinessError("BUSY");
        const draft = await host.draft(base.root);
        try {
          const inputsByPosition = frozen(
            record(inputs) ? inputs["sources"] : inputs,
          );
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
            if (app) {
              const verified = await app.verifySquad(draft.client);
              if (
                verified["generation"] !== generation ||
                verified["rev"] !== 0
              )
                throw new BusinessError("UNAVAILABLE");
            }
            return {
              candidate: await draft.candidate(),
              generation,
              result: { generation, rev: 0, value: { id: scope, name } },
              release: draft.release,
            };
          }
          const plan =
            app && base.root
              ? await app.build({
                  call,
                  root: draft.client,
                  draftCid: await draft.candidate(),
                  frozen: inputsByPosition,
                  facts: readFacts(scope, base.root),
                  taskId:
                    record(inputs) && typeof inputs["taskId"] === "string"
                      ? inputs["taskId"]
                      : "",
                })
              : await config.build?.({
                  call,
                  scope,
                  root: draft.client,
                  frozen: inputsByPosition,
                });
          if (!plan) throw new BusinessError("UNAVAILABLE");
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
            ...(receipt
              ? {
                  facts: [
                    ...(plan.facts ?? []),
                    {
                      table: "sessions" as const,
                      key: receipt,
                      value: { method: request.method, requestId: request.id },
                      version: 1,
                    },
                  ],
                }
              : {}),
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
    const resolveRoleAt = async (
      scope: string,
      root: string,
      roleId: string,
      signal: AbortSignal,
    ) => {
      const entry = await new Content(host.reader(root), root, signal).stat(
        `/roles/${safeId(roleId)}`,
      );
      if (!entry) throw new BusinessError("NOT_FOUND");
      if (entry.kind !== "directory" && entry.kind !== "bundle")
        throw new BusinessError("UNAVAILABLE");
      return {
        ref: ref("role", scope, roleId, entry.cid),
        cid: entry.cid,
        bundleCid: root,
      };
    };
    const stopRunner = async () => {
      stoppingRunner = true;
      for (const check of checks.values()) check.cancel.abort();
      await runner?.stop();
      await Promise.all([...checks.values()].map(({ done }) => done));
    };
    return {
      driver,
      application: app?.application,
      launchDirectory,
      startRunner: () => runner?.start(journal.scopes()),
      stopRunner,
      workerCurrent,
      async recordLaunch(
        scope: string,
        generation: string,
        id: string,
        input: ExecutionLaunch,
        signal: AbortSignal,
      ) {
        if (!app) throw new BusinessError("UNAVAILABLE");
        const launch = decodeLaunch(input);
        const timestamp = Date.now();
        await journal.execute({
          key: canonical(["execution-launch", uuidV7(timestamp)]),
          fingerprint: canonical([id, launch]),
          scope,
          generation,
          timestamp,
          retainUntil: timestamp + ttlMs,
          authorize: () => signal.throwIfAborted(),
          async build(base) {
            if (recoveryHeld(scope)) throw new BusinessError("BUSY");
            const prior = executionFacts(scope).find(
              (entry) => entry.id === id,
            );
            if (
              !base.root ||
              !prior ||
              prior.generation !== generation ||
              prior.status !== "starting" ||
              prior.revoked ||
              (launch.identity
                ? !prior.launch ||
                  prior.launch.identity !== undefined ||
                  prior.launch.monitorId !== launch.monitorId ||
                  prior.launch.leaseId !== launch.leaseId
                : prior.launch !== undefined)
            )
              throw new BusinessError("STALE");
            const check = checks.get(id);
            if (check) {
              check.cancel.signal.throwIfAborted();
              if (
                !(await app.checkCurrent(host.reader(base.root), check.target))
              )
                throw new BusinessError("STALE");
            } else await app.verifyDispatch(host.reader(base.root), prior);
            return {
              candidate: base.root,
              generation,
              result: null,
              facts: [
                {
                  table: "executions",
                  key: id,
                  value: { ...prior, launch },
                  version: journal.factVersion("executions", scope, id) + 1,
                },
              ],
            };
          },
        });
      },
      async resolveRole(scope: string, roleId: string, signal: AbortSignal) {
        if (!app || journal.blocked(scope))
          throw new BusinessError("UNAVAILABLE");
        await verifyOwner();
        await host.verify();
        const { root } = await host.pair(scope);
        if (!root) throw new BusinessError("NOT_FOUND");
        return resolveRoleAt(scope, root, roleId, signal);
      },
      async recordExecution(scope: string, input: ExecutionFact) {
        if (!app) throw new BusinessError("UNAVAILABLE");
        const timestamp = Date.now();
        const value = structuredClone(input);
        const {
          generation,
          dispatchId,
          role,
          andonRev,
          revoked,
          isolated,
          reusable,
          sideEffectsVerified,
          ...visible
        } = value;
        const { id } = visible;
        if (!actions["execution.get"].success.safeParse(visible).success)
          throw new BusinessError("INVALID_ARGUMENT");
        if (
          uuidTime(generation) === null ||
          (value.kind === "worker" && (!dispatchId || !role)) ||
          (andonRev !== undefined && !Number.isSafeInteger(andonRev)) ||
          [revoked, isolated, reusable, sideEffectsVerified].some(
            (item) => item !== undefined && typeof item !== "boolean",
          )
        )
          throw new BusinessError("INVALID_ARGUMENT");
        let binding: Awaited<ReturnType<typeof resolveRoleAt>> | undefined;
        await journal.execute({
          key: canonical(["execution", uuidV7(timestamp)]),
          fingerprint: canonical(value),
          scope,
          generation,
          timestamp,
          retainUntil: timestamp + ttlMs,
          authorize() {},
          afterCommit: (plan) => {
            if (
              plan.facts?.length &&
              (value.revoked ||
                value.status === "cancelling" ||
                value.status === "finished")
            )
              revokeExecution?.(id);
            updateVersion(scope, !!plan.facts?.length);
            if (plan.facts?.length) runner?.wake(scope);
          },
          async build(base) {
            if (!base.root) throw new BusinessError("NOT_FOUND");
            const prior = executionFacts(scope).find(
              (entry) => entry.id === id,
            );
            if (
              prior &&
              (prior.generation !== generation ||
                prior.taskId !== value.taskId ||
                prior.stageId !== value.stageId ||
                prior.dispatchId !== value.dispatchId ||
                prior.role !== value.role)
            )
              throw new BusinessError("INVALID_ARGUMENT");
            if (
              prior &&
              ((prior.status === "finished" && value.status !== "finished") ||
                (prior.status === "cancelling" &&
                  value.status !== "cancelling" &&
                  value.status !== "finished") ||
                (prior.status === "running" && value.status === "starting"))
            )
              throw new BusinessError("INVALID_ARGUMENT");
            if (
              prior?.launch &&
              (value.status === "finished" || value.isolated || value.reusable)
            ) {
              const { monitorId, identity } = prior.launch;
              if (
                !identity ||
                (await readTreeEvidence(
                  { directory: launchDirectory, id: monitorId },
                  identity,
                )) !== "empty"
              )
                throw new BusinessError("BUSY");
            }
            if (
              (!prior || prior.status === "starting") &&
              (value.status === "starting" || value.status === "running")
            ) {
              if (recoveryHeld(scope)) throw new BusinessError("BUSY");
              await app.verifyDispatch(host.reader(base.root), value);
              if (!prior && value.kind === "worker" && role)
                binding = await resolveRoleAt(
                  scope,
                  base.root,
                  role,
                  AbortSignal.timeout(10_000),
                );
              if (
                value.kind === "worker" &&
                executionFacts(scope).some(
                  (entry) =>
                    entry.id !== id &&
                    entry.generation === generation &&
                    entry.taskId === value.taskId &&
                    entry.role === role &&
                    entry.status !== "finished",
                )
              )
                throw new BusinessError("BUSY");
            }
            const next: StoredExecution = {
              ...value,
              ...(prior?.launch === undefined ? {} : { launch: prior.launch }),
              ...(prior?.revoked
                ? {
                    revoked: true,
                    ...(prior.andonRev === undefined
                      ? {}
                      : { andonRev: prior.andonRev }),
                  }
                : {}),
            };
            if (prior && canonical(prior) === canonical(next))
              return { candidate: base.root, generation, result: null };
            return {
              candidate: base.root,
              generation,
              result: null,
              facts: [
                {
                  table: "executions",
                  key: id,
                  value: next,
                  version: journal.factVersion("executions", scope, id) + 1,
                },
              ],
            };
          },
        });
        return binding;
      },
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
          if (app && recoveryHeld(intent.scope))
            throw new BusinessError("BUSY");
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
          afterCommit: () => {
            updateVersion(intent.scope, false);
            runner?.wake(intent.scope);
          },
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
        await stopRunner();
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
