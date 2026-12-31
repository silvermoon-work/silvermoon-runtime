import { createHash } from "node:crypto";
import { realpath } from "node:fs/promises";
import { join, resolve } from "node:path";
import { buffer } from "node:stream/consumers";
import { actions, uuidTime } from "@silvermoon-ai/runtime-protocol";
import {
  type Call,
  type Grant,
  type Grants,
  type PublicationDriver,
  canonical,
  uuidV7,
} from "./gateway.js";
import { openPrivatePublisher, type RootClient } from "./private-publisher.js";
import {
  validHomeId,
  type HostFactories,
  type OpenIntent,
} from "./managed-host.js";
import { publicationIntent } from "./publication-binding.js";
import { openPublication, resumePairMatches } from "./publication.js";
import { readFactStore, type FactWrite } from "./publication-store.js";
import { BusinessError, record } from "./rpc.js";
import { restoreIndexes } from "./derived-index.js";
import { parseJson } from "./input.js";
import { SquadVersions } from "./versions.js";
import {
  createApplication,
  type ExecutionFact,
  type ExecutionLaunch,
  type CheckerTarget,
  type WorkerTarget,
  type StoredExecution,
} from "./application.js";
import type { CoreModule } from "./application-core.js";
import { Content, safeId, safePath } from "./application-content.js";
import { ref } from "./application-extension.js";
import { readTreeEvidence } from "./process-host.js";
import { RunnerWakeup } from "./runner.js";
import { fileDigest, readCheckerInput } from "./checker-input.js";
import type { BusinessSpec, Executions } from "./executions.js";
import { abortable } from "./supervisor.js";
import type { CheckResult } from "../../../dist/checker.js";
import type { History, WorkerResult } from "../../../dist/worker.js";
import type { WorkerTools } from "./mcp.js";
import {
  stagingTool,
  writeStagedFile,
  type WorkerDraft,
} from "./worker-staging.js";

type Source = { kind: "cid"; cid: string } | { kind: "ipab"; path: string };
type Frozen = { source: Source; snapshot: string; cid: string };
type SourcePosition = { source: Source; index?: number };
type WorkerDispatch = Extract<Grant, { actor: "Worker" }>["dispatch"];

const checkerFingerprint = (value: unknown) =>
  createHash("sha256").update(canonical(value)).digest("hex");
const executionBasis = (target: WorkerTarget | CheckerTarget) => {
  const { taskRev, ...basis } = target;
  return checkerFingerprint(
    "assignment" in target && target.assignment.kind === "proposal"
      ? { ...basis, taskRev }
      : basis,
  );
};

const receiptKey = (
  generation: string,
  executionId: string,
  dispatchId: string,
) => canonical(["terminal-receipt", generation, executionId, dispatchId]);
const workerBasisKey = (id: string) => canonical(["worker-basis", id]);
const checkerBasisKey = (id: string) => canonical(["checker-basis", id]);
const workerHistoryKey = (target: WorkerTarget) =>
  canonical([
    "worker-history",
    target.generation,
    target.taskId,
    target.stageId,
    target.role,
    target.assignment.kind,
    checkerFingerprint(target.context.upstream),
    ...(target.assignment.kind === "review"
      ? [target.assignment.submissionId, target.assignment.gateId]
      : []),
  ]);
function decodeWorkerHistory(value: unknown): History | undefined {
  if (value === undefined || value === null) return undefined;
  if (
    !record(value) ||
    typeof value["compatibility"] !== "string" ||
    typeof value["sessionId"] !== "string"
  )
    throw new BusinessError("UNAVAILABLE");
  return {
    compatibility: value["compatibility"],
    sessionId: value["sessionId"],
  };
}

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
  recoverInitialization?: boolean;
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
  verifyWorkerEffects?(
    execution: Readonly<ExecutionFact>,
    signal: AbortSignal,
  ): Promise<boolean>;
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

type PublicationReport = (
  code: "DEPENDENCY_FAILURE" | "COMMIT_UNKNOWN",
) => void;
type ManagedHost = Awaited<ReturnType<typeof openPrivatePublisher>>;
type ManagedRuntime = {
  verifyOwner: () => Promise<void>;
  runtimeId: string;
  cancelExecution?: (id: string) => Promise<void>;
  revokeExecution?: (id: string) => void;
  isLoaded?: (id: string) => boolean;
  readExecutionEvidence?: (
    location: Parameters<typeof readTreeEvidence>[0],
    execution: { id: string; launch: ExecutionLaunch },
  ) => Promise<boolean>;
  startBusiness?: (
    scope: string,
    generation: string,
    id: string,
    keys: readonly string[],
    spec: BusinessSpec,
  ) => ReturnType<Executions["startBusiness"]>;
  workerHost?: {
    grants: Grants;
    endpoint(): string | undefined;
    hasExecutionLease(id: string): boolean;
    confirmIsolation(id: string, leaseId: string): void;
  };
};

export function managedPublication(
  home: string,
  config: PublicationConfig,
  report: PublicationReport,
  verifyOwner: ManagedRuntime["verifyOwner"],
  runtimeId: ManagedRuntime["runtimeId"],
  cancelExecution?: ManagedRuntime["cancelExecution"],
  revokeExecution?: ManagedRuntime["revokeExecution"],
  isLoaded?: ManagedRuntime["isLoaded"],
  startBusiness?: ManagedRuntime["startBusiness"],
  workerHost?: ManagedRuntime["workerHost"],
) {
  return assembleManagedPublication(
    home,
    config,
    report,
    {
      verifyOwner,
      runtimeId,
      ...(cancelExecution === undefined ? {} : { cancelExecution }),
      ...(revokeExecution === undefined ? {} : { revokeExecution }),
      ...(isLoaded === undefined ? {} : { isLoaded }),
      ...(startBusiness === undefined ? {} : { startBusiness }),
      ...(workerHost === undefined ? {} : { workerHost }),
    },
    (intent) =>
      openPrivatePublisher({
        intent,
        factories: config.host,
        verifyOwner,
        report,
      }),
  );
}

export async function assembleManagedPublication(
  home: string,
  config: Omit<PublicationConfig, "host">,
  report: PublicationReport,
  {
    verifyOwner,
    runtimeId,
    cancelExecution,
    revokeExecution,
    isLoaded = () => false,
    readExecutionEvidence = async (location, { launch }) =>
      launch.identity !== undefined &&
      (await readTreeEvidence(location, launch.identity)) === "empty",
    startBusiness,
    workerHost,
  }: ManagedRuntime,
  openHost: (intent: OpenIntent) => Promise<ManagedHost>,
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
    !validHomeId(config.homeId)
  )
    throw new BusinessError("UNAVAILABLE");
  const opening = await publicationIntent({ ...config, home }).catch(
    (error: unknown) => {
      report("DEPENDENCY_FAILURE");
      if (
        error instanceof Error &&
        error.message === "PUBLICATION_BINDING_MIGRATION_REQUIRED"
      )
        throw error;
      throw new BusinessError("UNAVAILABLE");
    },
  );
  const host = await openHost(opening.intent);
  let publication: ReturnType<typeof openPublication> | undefined;
  try {
    const encoded = canonical([config.homeId, host.identity]);
    const head = await host.snapshot();
    if (opening.saved) {
      const { checkpoints, pending } = opening.saved;
      const byScope = new Map(checkpoints.map((row) => [row.scope, row]));
      const inFlight = new Map<string, (typeof pending)[number]>();
      for (const entry of pending) {
        if (inFlight.has(entry.scope)) throw new BusinessError("UNAVAILABLE");
        inFlight.set(entry.scope, entry);
        if (!byScope.has(entry.scope))
          byScope.set(entry.scope, {
            scope: entry.scope,
            root: null,
            fence: null,
            generation: null,
          });
      }
      for (const [scope, checkpoint] of byScope) {
        const pair = await host.pair(scope, head);
        if (!resumePairMatches(checkpoint, pair, inFlight.get(scope)))
          throw new BusinessError("UNAVAILABLE");
      }
      if (
        opening.saved.encoded !== encoded ||
        !readFactStore(
          home,
          (_, current, fileId) =>
            current === encoded && fileId === opening.saved?.fileId,
        )
      )
        throw new BusinessError("UNAVAILABLE");
    }
    await verifyOwner();
    if ((await host.snapshot()) !== head)
      throw new BusinessError("UNAVAILABLE");
    const journal = openPublication({
      home,
      homeId: encoded,
      host,
      initialize: opening.intent.kind === "initialize",
      report,
    });
    publication = journal;
    if (readFactStore(home, (_, current) => current) !== encoded)
      throw new BusinessError("UNAVAILABLE");
    await opening.clear();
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
    const bindingFor = (value: ReturnType<typeof policy>, role: string) =>
      (Object.hasOwn(value.roleBindings, role)
        ? value.roleBindings[role]
        : null) ?? value.defaultBinding;
    const executionFacts = (scope: string): StoredExecution[] =>
      journal.facts("executions", scope).map(({ key, value }) => {
        if (!record(value)) throw new BusinessError("UNAVAILABLE");
        const {
          generation,
          dispatchId,
          role,
          roleCid,
          andonRev,
          revoked,
          expectedCancellation,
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
          (roleCid !== undefined && typeof roleCid !== "string") ||
          (andonRev !== undefined &&
            (typeof andonRev !== "number" ||
              !Number.isSafeInteger(andonRev))) ||
          (revoked !== undefined && typeof revoked !== "boolean") ||
          (expectedCancellation !== undefined &&
            typeof expectedCancellation !== "boolean") ||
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
          ...(roleCid === undefined ? {} : { roleCid }),
          ...(andonRev === undefined ? {} : { andonRev }),
          ...(revoked === undefined ? {} : { revoked }),
          ...(expectedCancellation === undefined
            ? {}
            : { expectedCancellation }),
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
    const startupIsolation = new Set<string>();
    const pendingIsolation = new Set<string>();
    const recoveryHeld = (scope: string) => {
      const { generation } = journal.checkpoint(scope);
      return executionFacts(scope).some(
        (entry) =>
          entry.generation === generation &&
          startupIsolation.has(entry.id) &&
          entry.status === "cancelling" &&
          entry.isolated === false,
      );
    };
    const workers = new Map<
      string,
      {
        scope: string;
        target: WorkerTarget;
        bindingKey: string;
        cancel: AbortController;
        active: boolean;
        roleCid?: string;
        grant?: Grant;
        draft?: WorkerDraft;
        discovered?: (tools: readonly string[]) => void;
        done: Promise<void>;
      }
    >();
    const bindingCurrent = (run: NonNullable<ReturnType<typeof workers.get>>) =>
      canonical(bindingFor(policy(run.scope), run.target.role)) ===
      run.bindingKey;
    const workerCurrent = (dispatch: WorkerDispatch) => {
      if (dispatch.runtimeId !== runtimeId) return false;
      if (!app) return true;
      if (recoveryHeld(dispatch.squadId)) return false;
      const found = executionFacts(dispatch.squadId).find(
        ({ id }) => id === dispatch.executionId,
      );
      const run = workers.get(dispatch.executionId);
      return (
        !!found &&
        found.status === "running" &&
        !found.revoked &&
        found.generation === dispatch.generation &&
        found.taskId === dispatch.taskId &&
        found.stageId === dispatch.stageId &&
        found.dispatchId === dispatch.dispatchId &&
        found.role === dispatch.role &&
        (!run || bindingCurrent(run))
      );
    };
    const access = (grant: Grant) => {
      if (
        grant.actor !== "Worker" ||
        grant.signal.aborted ||
        !workerCurrent(grant.dispatch)
      )
        return undefined;
      const run = workers.get(grant.dispatch.executionId);
      return run?.grant === grant ? run : undefined;
    };
    const workerTools: WorkerTools = {
      discovered(grant, tools) {
        access(grant)?.discovered?.(tools);
      },
      staging(grant) {
        return !!access(grant)?.draft;
      },
      stage(grant, signal, args) {
        const run = access(grant);
        if (!run?.active || !run.draft) throw new BusinessError("FORBIDDEN");
        return writeStagedFile(run.draft, grant, signal, args);
      },
    };
    if (app) {
      app.application.createdBacklogIds = created;
      const authorize = app.application.authorize;
      app.application.authorize = (grant, method, params) => {
        if (grant.actor === "Worker") {
          if (!workerCurrent(grant.dispatch)) return false;
          if (workers.has(grant.dispatch.executionId)) {
            const run = access(grant);
            if (!run?.active) return false;
            if (
              method === "artifact.list" ||
              method === "artifact.read" ||
              method === "task.stage.submission.get"
            ) {
              const { assignment, context, stageId, taskId } = run.target;
              if (
                ![
                  ...context.upstream,
                  {
                    taskId,
                    stageId,
                    submissionId:
                      assignment.kind === "review"
                        ? assignment.submissionId
                        : assignment.baseSubmissionId,
                  },
                ].some(
                  (entry) =>
                    entry.submissionId !== null &&
                    entry.taskId === params["taskId"] &&
                    entry.stageId === params["stageId"] &&
                    entry.submissionId === params["submissionId"],
                )
              )
                return false;
            }
          }
        }
        return authorize(grant, method, params);
      };
      const discover = app.application.discover;
      app.application.discover = (grant, method) =>
        (grant.actor !== "Worker" || workerCurrent(grant.dispatch)) &&
        discover?.(grant, method) === true;
    }
    const launchDirectory = join(home, "run", "launches");
    const workerTargetCurrent = async (
      root: string,
      run: NonNullable<ReturnType<typeof workers.get>>,
    ) => {
      return (
        !!app &&
        !run.cancel.signal.aborted &&
        bindingCurrent(run) &&
        (await app.workerCurrent(host.reader(root), run.target))
      );
    };
    const checker =
      config.runner && startBusiness
        ? await import("../../../dist/checker.js")
        : undefined;
    const worker =
      config.runner && startBusiness && workerHost
        ? await import("../../../dist/worker.js")
        : undefined;
    const adapters = worker
      ? new (await import("../../../dist/adapters.js")).AdapterDirectory(home)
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
        if (value.isolated === false) pendingIsolation.add(scope);
        const check = checks.get(key);
        workers.get(key)?.cancel.abort();
        if (check) check.cancel.abort();
        else if (!workers.has(key))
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
              for (const [id, run] of workers)
                if (
                  run.scope === scope &&
                  !journal.fact(
                    "sessions",
                    scope,
                    receiptKey(run.target.generation, id, id),
                  ) &&
                  !(await workerTargetCurrent(root, run))
                )
                  run.cancel.abort();
              for (const target of await app.workerTargets(host.reader(root))) {
                if (stoppingRunner) return;
                await scheduleWorker(scope, target);
              }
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
    const treeEmpty = async ({ id, launch }: StoredExecution) => {
      if (!launch) return true;
      if (
        !(await readExecutionEvidence(
          { directory: launchDirectory, id: launch.monitorId },
          { id, launch },
        ).catch(() => {
          report("DEPENDENCY_FAILURE");
          return false;
        }))
      )
        return false;
      workerHost?.confirmIsolation(id, launch.leaseId);
      return true;
    };
    const workerReceipt = (scope: string, entry: StoredExecution) => {
      if (entry.kind !== "worker" || !entry.dispatchId) return undefined;
      const receipt = journal.fact(
        "sessions",
        scope,
        receiptKey(entry.generation, entry.id, entry.dispatchId),
      )?.value;
      return record(receipt) &&
        typeof receipt["requestId"] === "string" &&
        uuidTime(receipt["requestId"]) !== null &&
        (receipt["method"] === "task.stage.submission.propose" ||
          receipt["method"] === "task.stage.submission.review" ||
          receipt["method"] === "task.raiseAndon")
        ? receipt
        : undefined;
    };
    const stopSiblings = (
      scope: string,
      entry: StoredExecution,
      andonRev?: number,
    ) =>
      activeExecutions(scope, entry.generation)
        .filter(
          (other) =>
            other.id !== entry.id &&
            other.taskId === entry.taskId &&
            (andonRev !== undefined || other.stageId === entry.stageId),
        )
        .map((other) =>
          writeExecution(scope, {
            ...other,
            status: "cancelling",
            revoked: true,
            expectedCancellation: true,
            ...(andonRev === undefined ? {} : { andonRev }),
          }),
        );
    async function executionAndon(
      scope: string,
      root: string,
      next: StoredExecution,
      code: string,
    ) {
      const { generation } = next;
      if (!app) throw new BusinessError("UNAVAILABLE");
      const basis = await app.taskIsolationBasis(host.reader(root), next);
      if (!basis)
        return {
          candidate: root,
          generation,
          result: null,
          facts: [writeExecution(scope, next)],
        };
      if (basis.andonRev !== undefined)
        return {
          candidate: root,
          generation,
          result: null,
          facts: [writeExecution(scope, { ...next, andonRev: basis.andonRev })],
        };
      const draft = await host.draft(root);
      try {
        const andonRev = await app.raiseRunnerAndon(draft.client, basis, code);
        return {
          candidate: await draft.candidate(),
          generation,
          result: null,
          release: draft.release,
          handoff: draft.handoff,
          facts: [
            writeExecution(scope, { ...next, andonRev }),
            ...stopSiblings(scope, next, andonRev),
          ],
        };
      } catch (error) {
        await draft.release().catch(() => report("DEPENDENCY_FAILURE"));
        throw error;
      }
    }
    async function scheduleWorker(scope: string, target: WorkerTarget) {
      if (!app || !worker || !adapters || !workerHost || !startBusiness) return;
      const { generation, taskId, stageId, role } = target;
      const timestamp = Date.now();
      const id = uuidV7(timestamp);
      const historyKey = workerHistoryKey(target);
      const currentPolicy = policy(scope);
      const bound = bindingFor(currentPolicy, role);
      const value: ExecutionFact = {
        id,
        generation,
        taskId,
        stageId,
        role,
        dispatchId: id,
        kind: "worker",
        status: "starting",
        startedAt: timestamp,
        finishedAt: null,
        result: { kind: "pending" },
        diagnostics: [],
      };
      const claimed = await journal.execute({
        key: canonical(["worker-start", id]),
        fingerprint: checkerFingerprint(target),
        scope,
        generation,
        timestamp,
        retainUntil: timestamp + ttlMs,
        authorize() {},
        afterCommit: (plan) => updateVersion(scope, !!plan.facts?.length),
        async build(base) {
          const active = activeExecutions(scope, generation);
          if (
            !base.root ||
            stoppingRunner ||
            recoveryHeld(scope) ||
            policy(scope).version !== currentPolicy.version ||
            active.length >= currentPolicy.concurrency ||
            active.some(
              (entry) =>
                entry.taskId === taskId &&
                (entry.role === role || entry.status === "cancelling"),
            ) ||
            !(await app.workerCurrent(host.reader(base.root), target))
          )
            return { candidate: base.root, generation, result: false };
          const previous = journal.fact("sessions", scope, historyKey);
          return {
            candidate: base.root,
            generation,
            result: {
              root: base.root,
              bulletins: await app.workerBulletins(host.reader(base.root)),
              history:
                target.assignment.kind === "proposal" &&
                target.assignment.baseSubmissionId === null
                  ? null
                  : (previous?.value ?? null),
            },
            facts: [
              writeExecution(scope, value),
              ...(previous?.value
                ? [
                    {
                      table: "sessions" as const,
                      key: historyKey,
                      version:
                        journal.factVersion("sessions", scope, historyKey) + 1,
                      value: null,
                    },
                  ]
                : []),
              {
                table: "sessions",
                key: workerBasisKey(id),
                version: 1,
                value: {
                  basis: executionBasis(target),
                },
              },
            ],
          };
        },
      });
      if (claimed === false) return;
      if (
        !record(claimed) ||
        typeof claimed["root"] !== "string" ||
        !Array.isArray(claimed["bulletins"])
      )
        throw new BusinessError("UNAVAILABLE");
      const dispatchRoot = claimed["root"];
      const bulletins = claimed["bulletins"];
      const run: NonNullable<ReturnType<typeof workers.get>> = {
        scope,
        target,
        bindingKey: canonical(bound),
        cancel: new AbortController(),
        active: false,
        done: Promise.resolve(),
      };
      workers.set(id, run);
      if (stoppingRunner) run.cancel.abort();
      const receipt = () => workerReceipt(scope, value);
      const isCurrent = () =>
        !run.cancel.signal.aborted &&
        !journal.blocked(scope) &&
        bindingCurrent(run) &&
        activeExecutions(scope, generation).some(
          (entry) => entry.id === id && !entry.revoked,
        );
      const terminal =
        target.assignment.kind === "proposal"
          ? "task.stage.submission.propose"
          : "task.stage.submission.review";
      run.done = (async () => {
        let result: WorkerResult | undefined;
        let fault: string | undefined;
        let busy = false;
        let prompted = false;
        const stopDeadline = AbortSignal.timeout(45_000);
        try {
          const history = decodeWorkerHistory(claimed["history"]);
          const binding = worker.resolveBinding(bound, null);
          const adapter = await adapters.resolve(binding.adapter);
          const signal = AbortSignal.any([run.cancel.signal, stopDeadline]);
          const reader = host.reader(dispatchRoot);
          const content = new Content(reader, dispatchRoot, signal);
          const rolePath = `/roles/${safeId(role)}`;
          const roleBundle = await content.stat(rolePath);
          if (!roleBundle) throw new Error("ROLE_INVALID");
          run.roleCid = roleBundle.cid;
          const asset = await content.json(`${rolePath}/asset.json`);
          if (
            !record(asset) ||
            asset["kind"] !== "role" ||
            asset["id"] !== role ||
            typeof asset["promptPath"] !== "string" ||
            !Array.isArray(asset["skills"])
          )
            throw new Error("ROLE_INVALID");
          const readText = async (path: string) => {
            const file = await reader.downloadFile({
              target: { root: dispatchRoot, path },
              signal,
            });
            try {
              if (
                file.rootCid !== dispatchRoot ||
                file.status !== 200 ||
                file.contentLength > 262_144
              )
                throw new Error("ROLE_INVALID");
              return new TextDecoder("utf-8", { fatal: true }).decode(
                await buffer(file.stream),
              );
            } finally {
              file.stream.destroy();
            }
          };
          const rolePrompt = [
            await readText(`${rolePath}/${safePath(asset["promptPath"])}`),
          ];
          for (const skill of asset["skills"]) {
            if (!record(skill) || typeof skill["path"] !== "string")
              throw new Error("ROLE_INVALID");
            rolePrompt.push(
              await readText(`${rolePath}/${safePath(skill["path"])}`),
            );
          }
          if (target.assignment.kind === "proposal")
            rolePrompt.push(
              "IPAB Skill: use ipab.stage.put with a relative path and canonical base64 bytes. " +
                "It updates only this dispatch's private draft. Submit the last returned Source " +
                "through task.stage.submission.propose; saving a file is not a submission.",
            );
          const contractPath = `/${safePath(target.context.contract.path)}`;
          if (
            (await content.stat(contractPath))?.cid !==
            target.context.contract.digest
          )
            throw new Error("CONTRACT_INVALID");
          const contract = await content.json(`${contractPath}/contract.json`);
          const note = journal.fact(
            "notes",
            scope,
            canonical([generation, taskId, role]),
          )?.value;
          signal.throwIfAborted();
          const handle = worker.startWorker(
            {
              executionId: id,
              key: { squadId: scope, generation, taskId, roleId: role },
              adapter,
              binding,
              cwd: target.cwd,
              scope: [terminal],
              ...(history ? { history } : {}),
              rolePrompt: rolePrompt.join("\n\n"),
              prompt: JSON.stringify({
                squadId: scope,
                executionId: id,
                assignment: { ...target.assignment, taskId, stageId, role },
                basis: { generation, taskRev: target.taskRev },
                ...target.context,
                bulletins,
                contract,
                cwd: target.cwd,
                note: typeof note === "string" ? note : "",
              }),
              timeoutMs: 35_000,
              isCurrent,
              authorizePermission: async () => false,
            },
            {
              start: async (spec) => {
                try {
                  return await startBusiness(
                    scope,
                    generation,
                    id,
                    [
                      `cwd:${await realpath(resolve(spec.cwd)).then((path) =>
                        process.platform === "win32"
                          ? path.toLowerCase()
                          : path,
                      )}`,
                    ],
                    spec,
                  );
                } catch (error) {
                  busy =
                    error instanceof BusinessError && error.code === "BUSY";
                  throw error;
                }
              },
            },
            {
              prepare: async () => {
                const url = workerHost.endpoint();
                if (!url || !isCurrent()) throw new Error("MCP_DENIED");
                if (target.assignment.kind === "proposal") {
                  run.draft = await host.draft(
                    target.context.submission?.digest ?? null,
                  );
                }
                await journal.execute({
                  key: canonical(["worker-ready", id]),
                  fingerprint: id,
                  scope,
                  generation,
                  timestamp,
                  retainUntil: timestamp + ttlMs,
                  authorize: () => signal.throwIfAborted(),
                  afterCommit: (plan) =>
                    updateVersion(scope, !!plan.facts?.length),
                  async build(base) {
                    const prior = activeExecutions(scope, generation).find(
                      (entry) => entry.id === id,
                    );
                    if (
                      !base.root ||
                      !prior ||
                      !isCurrent() ||
                      !(await workerTargetCurrent(base.root, run))
                    )
                      throw new BusinessError("STALE");
                    return {
                      candidate: base.root,
                      generation,
                      result: null,
                      facts: [
                        writeExecution(scope, { ...prior, status: "running" }),
                      ],
                    };
                  },
                });
                const discovery = Promise.withResolvers<boolean>();
                run.discovered = (tools) => {
                  if (
                    tools.includes(terminal) &&
                    (!run.draft || tools.includes(stagingTool.name))
                  )
                    discovery.resolve(true);
                };
                const { grant, token } = workerHost.grants.issue({
                  actor: "Worker",
                  principalId: `execution:${id}`,
                  squadIds: [scope],
                  expiresAt: Date.now() + 40_000,
                  methods: [
                    terminal,
                    "task.get",
                    "task.stage.submission.get",
                    "artifact.list",
                    "artifact.read",
                    "note.save",
                    "task.raiseAndon",
                  ],
                  dispatch: {
                    dispatchId: id,
                    executionId: id,
                    runtimeId,
                    squadId: scope,
                    generation,
                    taskId,
                    stageId,
                    role,
                    expectedTaskRev: target.taskRev,
                    active: true,
                    createdBacklogIds: new Set(),
                    upstream: target.context.upstream,
                    assignment:
                      target.assignment.kind === "proposal"
                        ? { kind: "proposal" }
                        : { ...target.assignment, taskId, stageId },
                  },
                });
                run.grant = grant;
                const close = () => {
                  run.active = false;
                  workerHost.grants.revoke(grant.id);
                };
                return {
                  url,
                  headers: [
                    { name: "Authorization", value: `Bearer ${token}` },
                  ],
                  refreshed: true,
                  confirm: async (abort) => {
                    const stopped = () => discovery.resolve(false);
                    abort.addEventListener("abort", stopped, { once: true });
                    try {
                      if (abort.aborted || !(await discovery.promise))
                        return false;
                      const { root } = await host.pair(scope);
                      return (
                        !!root &&
                        !abort.aborted &&
                        (await workerTargetCurrent(root, run))
                      );
                    } finally {
                      abort.removeEventListener("abort", stopped);
                    }
                  },
                  activate() {
                    if (!isCurrent() || !workerHost.grants.valid(grant))
                      throw new Error("MCP_DENIED");
                    run.active = true;
                    prompted = true;
                  },
                  close,
                  revoke: async () => close(),
                };
              },
              lookup: async () =>
                receipt()
                  ? "confirmed"
                  : journal.blocked(scope)
                    ? "unknown"
                    : "absent",
            },
          );
          const stop = () => handle.cancel();
          const unknown = Promise.withResolvers<undefined>();
          const timedOut = () => {
            stop();
            unknown.resolve(undefined);
          };
          run.cancel.signal.addEventListener("abort", stop, { once: true });
          stopDeadline.addEventListener("abort", timedOut, { once: true });
          if (run.cancel.signal.aborted) stop();
          try {
            result = await Promise.race([handle.done, unknown.promise]);
            if (!result) fault = "PROCESS_CLEANUP_UNCONFIRMED";
          } finally {
            run.cancel.signal.removeEventListener("abort", stop);
            stopDeadline.removeEventListener("abort", timedOut);
          }
        } catch (error) {
          const message = error instanceof Error ? error.message : "";
          fault = [
            "BINDING_MISSING",
            "ADAPTER_MISSING",
            "CONFIG_READ",
            "CONFIG_INVALID",
            "ROLE_INVALID",
            "CONTRACT_INVALID",
          ].includes(message)
            ? message
            : "WORKER_PREFLIGHT_FAILED";
        } finally {
          run.active = false;
          if (run.grant) workerHost.grants.revoke(run.grant.id);
        }
        try {
          await settleWorker(
            scope,
            id,
            target,
            fault ?? result?.diagnostics[0] ?? "EXECUTION_RECEIPT_MISSING",
            busy,
            prompted,
            result?.receipt === "confirmed" ? result.history : null,
          );
        } finally {
          await run.draft?.release();
        }
      })()
        .catch(() => report("DEPENDENCY_FAILURE"))
        .finally(() => workers.delete(id));
    }
    async function settleWorker(
      scope: string,
      id: string,
      target: WorkerTarget,
      diagnostic: string,
      busy: boolean,
      prompted: boolean,
      history: History | null = null,
    ) {
      if (!app) throw new BusinessError("UNAVAILABLE");
      const { generation } = target;
      const timestamp = Date.now();
      await journal.execute({
        key: canonical(["worker-terminal", id]),
        fingerprint: canonical([diagnostic, busy, prompted]),
        scope,
        generation,
        timestamp,
        retainUntil: timestamp + ttlMs,
        authorize() {},
        afterCommit(plan) {
          if (busy) {
            updateVersion(scope, !!plan.facts?.length);
            setTimeout(() => runner?.wake(scope), 1000).unref();
          } else publishExecutionChanges(scope, plan.facts ?? []);
        },
        async build(base) {
          const prior = activeExecutions(scope, generation).find(
            (entry) => entry.id === id,
          );
          if (!base.root || !prior)
            return {
              candidate: base.root,
              generation,
              result: null,
            };
          const isolated = await treeEmpty(prior);
          const receipt = workerReceipt(scope, prior);
          const confirmed = !!receipt;
          const current =
            !prior.revoked &&
            (await app.workerCurrent(host.reader(base.root), target));
          const cancelled =
            busy || prior.expectedCancellation || (!current && !confirmed);
          const code = !isolated ? "PROCESS_CLEANUP_UNCONFIRMED" : diagnostic;
          const roleCid = workers.get(id)?.roleCid;
          const next: StoredExecution = {
            ...prior,
            ...(roleCid === undefined ? {} : { roleCid }),
            isolated,
            revoked: true,
            reusable: isolated,
            sideEffectsVerified: isolated && !prompted,
            status: isolated ? "finished" : "cancelling",
            finishedAt: isolated ? timestamp : null,
            result:
              isolated && confirmed
                ? { kind: "completed" }
                : isolated && cancelled
                  ? { kind: "cancelled" }
                  : { kind: "error", code },
            diagnostics:
              isolated && (confirmed || cancelled)
                ? []
                : [
                    {
                      code,
                      message:
                        "Worker execution did not safely complete its assignment",
                    },
                  ],
          };
          // A receipt can advance the stage, but it does not prove process isolation.
          if (
            prior.andonRev === undefined &&
            !prior.expectedCancellation &&
            ((!isolated && (confirmed || current)) ||
              (isolated && current && !confirmed && !cancelled))
          )
            return executionAndon(scope, base.root, next, code);
          return {
            candidate: base.root,
            generation,
            result: null,
            facts: [
              writeExecution(scope, next),
              ...(history &&
              isolated &&
              prior.andonRev === undefined &&
              record(receipt) &&
              receipt["method"] !== "task.raiseAndon"
                ? [
                    {
                      table: "sessions" as const,
                      key: workerHistoryKey(target),
                      value: history,
                      version:
                        journal.factVersion(
                          "sessions",
                          scope,
                          workerHistoryKey(target),
                        ) + 1,
                    },
                  ]
                : []),
            ],
          };
        },
      });
    }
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
        afterCommit: (plan) => updateVersion(scope, !!plan.facts?.length),
        async build(base) {
          const active = activeExecutions(scope, generation);
          if (
            !base.root ||
            stoppingRunner ||
            recoveryHeld(scope) ||
            active.length >= policy(scope).concurrency ||
            active.some(
              (execution) =>
                execution.taskId === taskId &&
                (execution.kind === "check" ||
                  execution.status === "cancelling"),
            ) ||
            !(await app.checkCurrent(host.reader(base.root), target))
          )
            return { candidate: base.root, generation, result: false };
          return {
            candidate: base.root,
            generation,
            result: true,
            facts: [
              writeExecution(scope, value),
              {
                table: "sessions",
                key: checkerBasisKey(id),
                version: 1,
                value: executionBasis(target),
              },
            ],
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
      const { generation } = target;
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
          const isolated = await treeEmpty(prior);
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
          if (current && diagnostic)
            return executionAndon(scope, base.root, next, diagnostic);
          if (!current || outcome.kind === "cancelled")
            return {
              candidate: base.root,
              generation,
              result: null,
              facts: [writeExecution(scope, next)],
            };
          const draft = await host.draft(base.root);
          try {
            if (outcome.kind !== "decision")
              throw new BusinessError("UNAVAILABLE");
            await app.signCheck(
              draft.client,
              target,
              outcome.verdict,
              outcome.reason,
            );
            return {
              candidate: await draft.candidate(),
              generation,
              result: null,
              release: draft.release,
              handoff: draft.handoff,
              facts: [
                writeExecution(scope, next),
                ...(outcome.verdict === "fail"
                  ? stopSiblings(scope, next)
                  : []),
              ],
            };
          } catch (error) {
            await draft.release().catch(() => report("DEPENDENCY_FAILURE"));
            throw error;
          }
        },
      });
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
            const managed =
              call.grant.actor === "Worker" &&
              workers.has(call.grant.dispatch.executionId);
            if (managed) {
              const stage = access(call.grant);
              if (
                !stage?.active ||
                !stage.draft ||
                source.kind !== "cid" ||
                call.request.method !== "task.stage.submission.propose" ||
                (await stage.draft.candidate()) !== source.cid
              )
                throw new BusinessError("FORBIDDEN");
              found.push({ source, snapshot: source.cid, cid: source.cid });
              continue;
            }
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
          const run = access(call.grant);
          if (
            run?.draft &&
            run.active &&
            call.request.method === "task.stage.submission.propose" &&
            fixed.source.kind === "cid" &&
            fixed.source.cid === fixed.cid &&
            fixed.snapshot === fixed.cid
          )
            continue;
          if (
            (call.grant.actor === "Worker" &&
              workers.has(call.grant.dispatch.executionId)) ||
            !config.authorizeSource?.(call, fixed.source, fixed)
          )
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
        const run = access(grant);
        if (
          grant.actor === "Worker" &&
          workers.has(grant.dispatch.executionId)
        ) {
          if (
            !app ||
            !run?.active ||
            !base.root ||
            !(await workerTargetCurrent(base.root, run))
          )
            throw new BusinessError("STALE");
        }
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
        const verified: FactWrite[] = [];
        if (app && request.method === "task.resolveAndon") {
          for (const entry of executionFacts(scope)) {
            if (
              entry.generation !== base.generation ||
              entry.taskId !== request.params.taskId
            )
              continue;
            if (entry.status !== "finished") throw new BusinessError("BUSY");
            if (entry.andonRev === undefined) continue;
            if (
              !entry.isolated ||
              !entry.reusable ||
              workerHost?.hasExecutionLease(entry.id)
            )
              throw new BusinessError("BUSY");
            if (!entry.sideEffectsVerified) {
              const signal = AbortSignal.any([
                call.signal,
                AbortSignal.timeout(5_000),
              ]);
              if (
                entry.andonRev !== request.params.expectedAndonRev ||
                !config.verifyWorkerEffects ||
                !(await abortable(
                  config.verifyWorkerEffects(
                    Object.freeze({ ...entry }),
                    signal,
                  ),
                  signal,
                ).catch(() => {
                  if (!call.signal.aborted) report("DEPENDENCY_FAILURE");
                  return false;
                }))
              )
                throw new BusinessError("BUSY");
              verified.push(
                writeExecution(scope, { ...entry, sideEffectsVerified: true }),
              );
            }
          }
        }
        const draft = await host.draft(base.root);
        try {
          const inputsByPosition = frozen(
            record(inputs) ? inputs["sources"] : inputs,
          );
          for (const cid of new Set(inputsByPosition.map((item) => item.cid))) {
            if (
              run?.draft &&
              request.method === "task.stage.submission.propose"
            ) {
              const source = await run.draft.client.downloadCar({
                target: { root: cid, path: "/" },
              });
              try {
                if (
                  source.rootCid !== cid ||
                  source.nodeCid !== cid ||
                  (await draft.client.uploadCar(source.stream)).cid !== cid
                )
                  throw new BusinessError("UNAVAILABLE");
              } finally {
                source.stream.destroy();
              }
            } else await host.importSource(cid, draft.client);
          }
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
              handoff: draft.handoff,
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
            ...(verified.length
              ? { facts: [...(plan.facts ?? []), ...verified] }
              : {}),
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
            handoff: draft.handoff,
          };
        } catch (error) {
          await draft.release().catch(() => report("DEPENDENCY_FAILURE"));
          throw error;
        }
      },
    };
    let maintenance: Promise<void> | undefined;
    async function reconcileDetached(scope: string, boot: boolean) {
      if (!app || journal.blocked(scope)) return;
      const { generation } = journal.checkpoint(scope);
      if (!generation) return;
      for (const snapshot of activeExecutions(scope, generation)) {
        const { id } = snapshot;
        if (
          workers.has(id) ||
          checks.has(id) ||
          (!boot &&
            (snapshot.status !== "cancelling" || snapshot.isolated !== false))
        )
          continue;
        const saved = journal.fact(
          "sessions",
          scope,
          snapshot.kind === "worker" ? workerBasisKey(id) : checkerBasisKey(id),
        )?.value;
        if (!snapshot.launch && saved === undefined) continue;
        if (boot && snapshot.launch) {
          startupIsolation.add(id);
          pendingIsolation.add(scope);
        }
        if (!boot && !(await treeEmpty(snapshot))) continue;
        const timestamp = Date.now();
        await journal.execute({
          key: canonical(["execution-reconcile", uuidV7(timestamp)]),
          fingerprint: id,
          scope,
          generation,
          timestamp,
          retainUntil: timestamp + ttlMs,
          authorize() {},
          afterCommit: (plan) =>
            publishExecutionChanges(scope, plan.facts ?? []),
          async build(base) {
            const prior = activeExecutions(scope, generation).find(
              (entry) => entry.id === id,
            );
            if (!base.root || !prior)
              return { candidate: base.root, generation, result: null };
            const isolated = await treeEmpty(prior);
            const receipt = workerReceipt(scope, prior);
            const reader = host.reader(base.root);
            const current =
              !receipt &&
              !prior.expectedCancellation &&
              prior.andonRev === undefined &&
              (prior.kind === "worker"
                ? record(saved) &&
                  (await app.workerTargets(reader)).some(
                    (target) =>
                      saved["basis"] === executionBasis(target) ||
                      saved["basis"] === checkerFingerprint(target),
                  )
                : typeof saved === "string" &&
                  (await app.checkerTargets(reader)).some(
                    (target) =>
                      saved === executionBasis(target) ||
                      saved === checkerFingerprint(target),
                  ));
            // External executions have no Runner basis; leave their receipt to the owner.
            const cancelled =
              prior.expectedCancellation ||
              (prior.andonRev !== undefined && prior.result.kind !== "error") ||
              (saved !== undefined &&
                !current &&
                prior.andonRev === undefined &&
                !receipt);
            const finished =
              isolated &&
              (!!receipt ||
                !!cancelled ||
                !!current ||
                prior.andonRev !== undefined);
            const code = !isolated
              ? "PROCESS_CLEANUP_UNCONFIRMED"
              : prior.result.kind === "error" && prior.andonRev !== undefined
                ? prior.result.code
                : "EXECUTION_RECEIPT_MISSING";
            const result: StoredExecution["result"] =
              !isolated || (!receipt && !cancelled)
                ? { kind: "error", code }
                : { kind: receipt ? "completed" : "cancelled" };
            const next: StoredExecution = {
              ...prior,
              revoked: true,
              isolated,
              reusable: isolated,
              sideEffectsVerified:
                isolated &&
                (prior.sideEffectsVerified === true ||
                  !prior.launch ||
                  prior.kind === "check"),
              status: finished ? "finished" : "cancelling",
              finishedAt: finished ? timestamp : null,
              result,
              diagnostics:
                result.kind === "error"
                  ? [
                      {
                        code,
                        message:
                          "Recovery could not confirm safe completion of the execution",
                      },
                    ]
                  : [],
            };
            if (
              prior.andonRev === undefined &&
              !prior.expectedCancellation &&
              (current || (!isolated && receipt))
            )
              return executionAndon(scope, base.root, next, code);
            return {
              candidate: base.root,
              generation,
              result: null,
              facts:
                canonical(prior) === canonical(next)
                  ? []
                  : [writeExecution(scope, next)],
            };
          },
        });
        if (
          !executionFacts(scope).some(
            (entry) => entry.id === id && entry.isolated === false,
          )
        )
          startupIsolation.delete(id);
      }
      if (
        !activeExecutions(scope, generation).some(
          (entry) => entry.isolated === false,
        )
      )
        pendingIsolation.delete(scope);
    }
    // Publication recovery has resolved prepared writes before any execution is reconciled.
    for (const scope of journal.scopes()) await reconcileDetached(scope, true);
    const timer = setInterval(() => {
      if (maintenance) return;
      maintenance = journal
        .maintain(Date.now(), ttlMs)
        .catch(() => report("DEPENDENCY_FAILURE"))
        .finally(() => {
          maintenance = undefined;
        });
    }, 60_000).unref();
    let isolationMaintenance: Promise<void> | undefined;
    const isolationTimer = setInterval(() => {
      if (stoppingRunner || isolationMaintenance) return;
      isolationMaintenance = (async () => {
        for (const scope of [...pendingIsolation])
          await reconcileDetached(scope, false).catch(() =>
            report("DEPENDENCY_FAILURE"),
          );
      })().finally(() => {
        isolationMaintenance = undefined;
      });
    }, 1000).unref();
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
      for (const run of workers.values()) run.cancel.abort();
      await runner?.stop();
      await Promise.all([...checks.values()].map(({ done }) => done));
      await Promise.all([...workers.values()].map(({ done }) => done));
    };
    host.revoked.addEventListener(
      "abort",
      () => {
        clearInterval(timer);
        clearInterval(isolationTimer);
        void stopRunner().catch(() => report("DEPENDENCY_FAILURE"));
      },
      { once: true },
    );
    return {
      driver,
      application: app?.application,
      workerTools,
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
            } else {
              const run = workers.get(id);
              if (run) {
                run.cancel.signal.throwIfAborted();
                if (!(await workerTargetCurrent(base.root, run)))
                  throw new BusinessError("STALE");
              } else await app.verifyDispatch(host.reader(base.root), prior);
            }
            const roleCid = workers.get(id)?.roleCid;
            return {
              candidate: base.root,
              generation,
              result: null,
              facts: [
                {
                  table: "executions",
                  key: id,
                  value: {
                    ...prior,
                    launch,
                    ...(roleCid === undefined ? {} : { roleCid }),
                  },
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
          roleCid,
          andonRev,
          revoked,
          expectedCancellation,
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
          roleCid !== undefined ||
          expectedCancellation !== undefined ||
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
              ...(prior?.roleCid === undefined
                ? {}
                : { roleCid: prior.roleCid }),
              ...(prior?.expectedCancellation === undefined
                ? {}
                : { expectedCancellation: prior.expectedCancellation }),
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
                handoff: draft.handoff,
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
        clearInterval(isolationTimer);
        await maintenance;
        await isolationMaintenance;
        try {
          await journal.close();
        } finally {
          await host.stop();
        }
      },
    };
  } catch (error) {
    report("DEPENDENCY_FAILURE");
    try {
      await publication?.close();
    } finally {
      await host.stop().catch(() => report("DEPENDENCY_FAILURE"));
    }
    throw error;
  }
}
