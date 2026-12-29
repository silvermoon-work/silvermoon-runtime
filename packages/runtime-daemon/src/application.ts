import { randomUUID } from "node:crypto";
import { actions } from "@silvermoon-ai/runtime-protocol";
import type { Params, Request, Result } from "@silvermoon-ai/runtime-protocol";
import {
  bind,
  compare,
  Content,
  Pagination,
  safeId,
  safePath,
  type FrozenSource,
} from "./application-content.js";
import {
  children,
  executeCore,
  openCore,
  type CoreModule,
} from "./application-core.js";
import { Extensions, ref, type TagCache } from "./application-extension.js";
import {
  canonical,
  type Application,
  type Call,
  type Grant,
  type FileSource,
} from "./gateway.js";
import type { RootClient } from "./private-publisher.js";
import type { FactWrite } from "./publication-store.js";
import { BusinessError, record } from "./rpc.js";
import type { IsolationIdentity } from "./process-host.js";
import type { CheckerTrees } from "./checker-input.js";

type Facts = {
  policy: Result<"policy.get">;
  executions: readonly StoredExecution[];
  version: Result<"runtime.status">["version"];
};
export type ExecutionFact = Result<"execution.get"> & {
  generation: string;
  dispatchId?: string;
  role?: string;
  roleCid?: string;
  andonRev?: number;
  revoked?: boolean;
  expectedCancellation?: boolean;
  isolated?: boolean;
  reusable?: boolean;
  sideEffectsVerified?: boolean;
};
export type ExecutionLaunch = {
  monitorId: string;
  leaseId: string;
  identity?: IsolationIdentity;
};
export type StoredExecution = ExecutionFact & { launch?: ExecutionLaunch };
type View = { root: RootClient; cid: string; facts: Facts };
type Setup = {
  core: CoreModule;
  open(call: Call, squadId: string, fixed?: string): Promise<View>;
  scopes(): readonly string[];
  loaded(squadId: string): boolean;
  created(grant: Grant): ReadonlySet<string>;
  factVersion(scope: string, table: FactWrite["table"], key: string): number;
};
type Entry = Record<string, unknown>;
export type ProposalTarget = {
  generation: string;
  taskId: string;
  stageId: string;
  taskRev: number;
  role: string;
};
export type WorkerTarget = ProposalTarget & {
  basis: string;
  cwd: string;
  assignment:
    | { kind: "proposal"; baseSubmissionId: number | null }
    | { kind: "review"; submissionId: number; gateId: string };
  context: {
    title: unknown;
    description: unknown;
    contract: { path: string; digest: string };
    directives: unknown;
    upstream: {
      taskId: string;
      stageId: string;
      submissionId: number;
      digest: string;
    }[];
    submission: { id: number; digest: string; summary: unknown } | null;
    feedback: {
      gateId: string;
      decision: unknown;
      reason: unknown;
      comment: unknown;
    }[];
  };
};
export type CheckerTarget = Omit<ProposalTarget, "role"> &
  CheckerTrees & {
    gateId: string;
    submissionId: number;
    basis: string;
    parameters: Record<string, string | boolean | number>;
  };
type Target = Params<"tag.set">["target"];
const row = (value: unknown): Entry => {
  if (!record(value)) throw new BusinessError("UNAVAILABLE");
  return value;
};
const rows = (value: unknown): Entry[] => {
  if (!Array.isArray(value)) throw new BusinessError("UNAVAILABLE");
  return value.map(row);
};
const string = (value: unknown) => {
  if (typeof value !== "string") throw new BusinessError("UNAVAILABLE");
  return value;
};
const number = (value: unknown) => {
  if (typeof value !== "number" || !Number.isSafeInteger(value))
    throw new BusinessError("UNAVAILABLE");
  return value;
};

function visible(
  grant: Grant,
  target: Target,
  created: ReadonlySet<string>,
  squadId: string,
) {
  if (grant.actor === "Assistant") return true;
  if (grant.actor === "Observer")
    return (
      target.kind === "task" &&
      (!grant.taskIds || grant.taskIds[squadId]?.includes(target.id) === true)
    );
  if (target.kind === "task")
    return target.id === grant.dispatch.taskId || created.has(target.id);
  if (target.kind === "role") return target.id === grant.dispatch.role;
  return false;
}

const priority = ["urgent", "high", "normal", "low"];
const current = (task: Entry) =>
  task["status"] === "active"
    ? rows(task["stages"]).find((stage) => stage["consensusRev"] === null)
    : undefined;
const brief = ({ id, taskId, stageId, kind, status }: ExecutionFact) => ({
  id,
  taskId,
  stageId,
  kind,
  status,
});
const blockerText = {
  review: "待评审",
  dependency: "等待任务依赖",
  andon: "任务已停线",
  model: "角色或模型不可用",
  resource: "资源不足",
} as const;
type Blocker = keyof typeof blockerText;

function gateStatus(gate: Entry, stage: Entry, tasks: Map<string, Entry>) {
  if (gate["kind"] === "ledger") {
    const dependency = tasks.get(string(gate["taskId"]));
    const states = gate["acceptedStatuses"];
    return dependency &&
      Array.isArray(states) &&
      states.includes(dependency["status"])
      ? "satisfied"
      : "waiting";
  }
  const active = rows(stage["submissions"]).find(
    (entry) => entry["id"] === stage["activeSubmissionId"],
  );
  const accepted =
    active ??
    rows(stage["submissions"]).find(
      (entry) => entry["status"] === "consensual",
    );
  if (!accepted) return "waiting";
  const vote = row(accepted["attestations"])[string(gate["id"])];
  if (!record(vote)) return "ready";
  return vote["decision"] === "reject" || vote["decision"] === "fail"
    ? "failed"
    : "satisfied";
}

function readScope(
  task: Entry,
  scope: Params<"task.list">["scope"],
  tags: readonly { tagId: string; value: unknown }[],
) {
  return scope.every((item) => {
    switch (item.field) {
      case "taskId":
        return task["id"] === item.value;
      case "workspace":
        return task["workspace"] === item.value;
      case "tag": {
        const filter = item.value;
        return tags.some(
          ({ tagId, value }) =>
            filter.tagId === tagId &&
            (filter.kind === "present" || filter.value === value),
        );
      }
    }
  });
}

function domain(request: Request) {
  return request.method === "batch"
    ? actions[request.params.operations[0]!.method].batch?.domain
    : actions[request.method].batch?.domain;
}

const workerResources = (method: string) =>
  !/^(?:checker|template|wiki)\./.test(method);

export function createApplication(setup: Setup) {
  const cursors = new Pagination();
  const tagCache: TagCache = new Map();
  const readyTasks = async (core: ReturnType<typeof openCore>) => {
    const tasks = rows(await core.query("task.list"));
    const byId = new Map(tasks.map((task) => [string(task["id"]), task]));
    return tasks
      .sort(
        (a, b) =>
          priority.indexOf(string(a["priority"])) -
            priority.indexOf(string(b["priority"])) ||
          compare(string(a["id"]), string(b["id"])),
      )
      .flatMap((task) => {
        const stage = current(task);
        if (
          !stage ||
          task["andon"] ||
          rows(stage["gates"]).some(
            (gate) =>
              gate["kind"] === "ledger" &&
              gateStatus(gate, stage, byId) !== "satisfied",
          )
        )
          return [];
        return [{ task, stage }];
      });
  };
  const checkerTargets = async (root: RootClient): Promise<CheckerTarget[]> => {
    const core = openCore(setup.core, root);
    const generation = string(row(await core.query("squad.get"))["generation"]);
    return (await readyTasks(core)).flatMap(({ task, stage }) => {
      if (stage["activeSubmissionId"] === null) return [];
      const submissionId = number(stage["activeSubmissionId"]);
      const active = row(
        rows(stage["submissions"]).find(({ id }) => id === submissionId),
      );
      const attestations = row(active["attestations"]);
      return rows(stage["gates"]).flatMap((gate) => {
        if (gate["kind"] !== "check") return [];
        const gateId = string(gate["id"]);
        if (Object.hasOwn(attestations, gateId)) return [];
        const parameters = Object.fromEntries(
          Object.entries(row(gate["params"])).map(([key, value]) => {
            if (
              typeof value !== "string" &&
              typeof value !== "boolean" &&
              (typeof value !== "number" || !Number.isFinite(value))
            )
              throw new BusinessError("UNAVAILABLE");
            return [key, value];
          }),
        );
        return [
          {
            generation,
            taskId: string(task["id"]),
            taskRev: number(task["rev"]),
            stageId: string(stage["id"]),
            submissionId,
            gateId,
            basis: canonical([
              stage["contractDigest"],
              task["description"],
              task["workspace"],
              task["directives"],
            ]),
            checker: {
              path: string(gate["bundlePath"]),
              cid: string(gate["bundleDigest"]),
            },
            artifact: {
              path: string(active["artifactPath"]),
              cid: string(active["artifactDigest"]),
            },
            parameters,
          },
        ];
      });
    });
  };
  const workerTargets = async (root: RootClient): Promise<WorkerTarget[]> => {
    const core = openCore(setup.core, root);
    const generation = string(row(await core.query("squad.get"))["generation"]);
    return (await readyTasks(core)).flatMap(
      ({ task, stage }): WorkerTarget[] => {
        const taskId = string(task["id"]);
        const stageId = string(stage["id"]);
        const taskRev = number(task["rev"]);
        const cwd = string(task["workspace"]);
        const submissions = rows(stage["submissions"]);
        const activeId = stage["activeSubmissionId"];
        const base =
          activeId === null
            ? submissions.reduce<Entry | undefined>(
                (latest, entry) =>
                  !latest || number(entry["id"]) > number(latest["id"])
                    ? entry
                    : latest,
                undefined,
              )
            : row(submissions.find((entry) => entry["id"] === activeId));
        const contract = {
          digest: string(stage["contractDigest"]),
          path: string(stage["contractPath"]),
        };
        const context = {
          title: task["title"],
          description: task["description"],
          contract,
          directives: task["directives"],
          upstream: rows(task["stages"]).flatMap((entry) =>
            rows(entry["submissions"])
              .filter((submission) => submission["status"] === "consensual")
              .map((submission) => ({
                taskId,
                stageId: string(entry["id"]),
                submissionId: number(submission["id"]),
                digest: string(submission["artifactDigest"]),
              })),
          ),
          submission: base
            ? {
                id: number(base["id"]),
                digest: string(base["artifactDigest"]),
                summary: base["summary"],
              }
            : null,
          feedback:
            activeId === null && base
              ? Object.entries(row(base["attestations"])).map(
                  ([gateId, value]) => {
                    const verdict = row(value);
                    return {
                      gateId,
                      decision: verdict["decision"],
                      reason: verdict["reason"],
                      comment: verdict["comment"],
                    };
                  },
                )
              : [],
        };
        const basis = canonical([context, cwd, stage["proposer"]]);
        const common = {
          generation,
          taskId,
          stageId,
          taskRev,
          cwd,
          basis,
          context,
        };
        if (activeId === null)
          return [
            {
              ...common,
              role: string(stage["proposer"]),
              assignment: {
                kind: "proposal",
                baseSubmissionId: base ? number(base["id"]) : null,
              },
            },
          ];
        return rows(stage["gates"]).flatMap((gate) => {
          if (gate["kind"] !== "review" || gate["reviewer"] === "user")
            return [];
          const gateId = string(gate["id"]);
          if (Object.hasOwn(row(base?.["attestations"]), gateId)) return [];
          return [
            {
              ...common,
              role: string(gate["reviewer"]),
              assignment: {
                kind: "review",
                submissionId: number(activeId),
                gateId,
              },
            },
          ];
        });
      },
    );
  };
  const inspect = async (
    call: Call,
    view: View,
    frozen: readonly FrozenSource[] = [],
    taskId = "",
  ) => {
    const { request, grant } = call;
    const created = setup.created(grant);
    const scope = "squadId" in request.params ? request.params.squadId : "";
    const canSee = (target: Target) => visible(grant, target, created, scope);
    const content = new Content(view.root, view.cid, call.signal);
    const core = openCore(setup.core, view.root);
    const squad = row(await core.query("squad.get"));
    const generation = string(squad["generation"]);
    const source =
      "generation" in request.params
        ? request.params.generation
        : request.method === "batch" && request.params.mode.kind === "write"
          ? request.params.mode.generation
          : generation;
    if (source !== generation)
      throw new BusinessError("STALE", undefined, {
        generation,
        rev: number(squad["rev"]),
        reason: "generation",
      });
    const page = <T>(
      items: readonly T[],
      limit: Params<"tag.get">["page"],
      item: Request,
    ) =>
      cursors.page(items, limit, { ...call, request: item }, [
        view.cid,
        ...(item.method === "task.list" ||
        item.method.startsWith("runtime.") ||
        item.method.startsWith("execution.")
          ? [view.facts.version]
          : []),
      ]);
    let used = 0;
    const nextSource = () => {
      const input = frozen[used++];
      if (!input) throw new BusinessError("UNAVAILABLE");
      return input.cid;
    };
    const ext = new Extensions(
      content,
      call,
      () => ({ generation, bundleCid: content.cid }),
      nextSource,
      page,
      canSee,
      async (id, backlogOnly) => {
        try {
          const task = row(await core.query("task.get", { taskId: id }));
          return !backlogOnly || task["status"] === "backlog";
        } catch (error) {
          if (error instanceof BusinessError && error.code === "NOT_FOUND")
            return false;
          throw error;
        }
      },
      tagCache,
    );
    const facts = view.facts.executions.filter(
      (entry) => entry.generation === generation,
    );
    const pending = (id: string) =>
      facts.filter(
        (entry) => entry.taskId === id && entry.status !== "finished",
      );
    const tags = new Map<string, Awaited<ReturnType<Extensions["tagsOf"]>>>();
    const tasks = new Map<string, Entry>();
    const roles = new Set<string>();
    const populate = async () => {
      for (const task of rows(await core.query("task.list"))) {
        const id = string(task["id"]);
        tasks.set(id, task);
      }
      if (await content.stat("/roles"))
        for (const entry of await content.list("/roles")) roles.add(entry.name);
      const allTags = await ext.tags();
      for (const { definition, bindings } of allTags)
        for (const { target, value } of bindings)
          if (target.kind === "task" && canSee(target)) {
            const list = tags.get(target.id) ?? [];
            list.push({ tagId: definition.id, value });
            tags.set(target.id, list);
          }
    };
    const blockers = (task: Entry) => {
      if (task["status"] !== "active") return [];
      const stage = current(task);
      const kinds = new Set<Blocker>();
      if (task["andon"]) kinds.add("andon");
      else if (stage) {
        for (const gate of rows(stage["gates"])) {
          const status = gateStatus(gate, stage, tasks);
          if (gate["kind"] === "ledger" && status !== "satisfied")
            kinds.add("dependency");
          if (gate["kind"] === "review" && status === "ready")
            kinds.add("review");
        }
        const role = string(stage["proposer"]);
        if (
          stage["activeSubmissionId"] === null &&
          (!roles.has(role) ||
            (!Object.hasOwn(view.facts.policy.roleBindings, role) &&
              view.facts.policy.defaultBinding === null))
        )
          kinds.add("model");
        if (
          !pending(string(task["id"])).length &&
          facts.filter(({ status }) => status !== "finished").length >=
            view.facts.policy.concurrency
        )
          kinds.add("resource");
      }
      return [...kinds].map((kind) => ({ kind, summary: blockerText[kind] }));
    };
    const taskSummary = (task: Entry) => ({
      id: task["id"],
      title: task["title"],
      status: task["status"],
      priority: task["priority"],
      currentStageId: current(task)?.["id"] ?? null,
      tags: tags.get(string(task["id"])) ?? [],
      blockers: blockers(task),
    });
    const taskView = (task: Entry) => ({
      task: taskSummary(task),
      currentStageId: current(task)?.["id"] ?? null,
      blockers: blockers(task),
      activeExecutions: pending(string(task["id"])).map(brief),
    });
    const matchedTasks = (scope: Params<"task.list">["scope"]) =>
      [...tasks.values()].filter((task) => {
        const id = string(task["id"]);
        return (
          canSee({ kind: "task", id }) &&
          readScope(task, scope, tags.get(id) ?? [])
        );
      });
    const status = (matched: readonly Entry[]): Result<"runtime.status"> => {
      const active = matched.flatMap((task) => pending(string(task["id"])));
      const counts = new Map<Blocker, number>();
      let ready = false;
      for (const task of matched) {
        const reasons = blockers(task);
        if (!reasons.length && current(task)) ready = true;
        for (const { kind } of reasons)
          counts.set(kind, (counts.get(kind) ?? 0) + 1);
      }
      return {
        version: view.facts.version,
        activeExecutions: active.length,
        concurrencyLimit: view.facts.policy.concurrency,
        squadStatus: active.some((entry) => entry.result.kind === "error")
          ? "degraded"
          : ready || active.length
            ? "working"
            : counts.size
              ? "blocked"
              : "idle",
        blockers: [...counts].map(([kind, count]) => ({ kind, count })),
      };
    };
    const copyFacts = (
      taskId: string,
      andonRev?: number,
      except?: string,
    ): FactWrite[] =>
      pending(taskId)
        .filter(({ id }) => id !== except)
        .map((entry) => ({
          table: "executions",
          key: entry.id,
          version: setup.factVersion(scope, "executions", entry.id) + 1,
          value: {
            ...entry,
            status: "cancelling",
            revoked: true,
            expectedCancellation: true,
            ...(andonRev === undefined ? {} : { andonRev }),
          },
        }));
    let template = false;
    const execute = async () => {
      if (domain(request) === "extension") {
        try {
          return { result: await ext.execute() };
        } catch (error) {
          if (
            error instanceof BusinessError &&
            error.code === "STALE" &&
            error.index === undefined
          )
            throw new BusinessError("STALE", undefined, {
              generation,
              bundleCid: view.cid,
              reason: "reference",
            });
          throw error;
        }
      }
      if (request.method === "task.activate") {
        const existing = row(
          await core.query("task.get", { taskId: request.params.taskId }),
        );
        const hasStages = rows(existing["stages"]).length > 0;
        if (hasStages !== (request.params.plan.kind === "none"))
          throw new BusinessError("INVALID_ARGUMENT");
      }
      if (
        request.method === "task.setDescription" ||
        request.method === "task.setWorkspace"
      ) {
        const existing = row(
          await core.query("task.get", { taskId: request.params.taskId }),
        );
        const terminal =
          existing["status"] === "completed" || existing["status"] === "closed";
        const unchanged =
          request.method === "task.setDescription"
            ? existing["description"] === request.params.description
            : existing["workspace"] === request.params.workspace;
        if (
          !terminal &&
          unchanged &&
          (grant.actor !== "Worker" || existing["status"] === "backlog")
        )
          return { result: { generation, rev: number(squad["rev"]) } };
      }
      if (
        [
          "task.list",
          "task.get",
          "task.stage.list",
          "execution.list",
          "execution.get",
          "runtime.status",
          "runtime.attention",
        ].includes(request.method) ||
        (request.method === "batch" &&
          children(request).some(({ method }) => method === "task.stage.list"))
      )
        await populate();
      if (grant.actor === "Worker") {
        for (const item of request.method === "batch"
          ? children(request)
          : [request]) {
          if (
            (item.method === "task.setTitle" ||
              item.method === "task.setDescription") &&
            row(await core.query("task.get", { taskId: item.params.taskId }))[
              "status"
            ] !== "backlog"
          )
            throw new BusinessError("FORBIDDEN");
        }
      }
      switch (request.method) {
        case "execution.list": {
          const { filter, scope, page: limit } = request.params;
          const items = facts
            .filter((entry) => {
              const task = tasks.get(entry.taskId);
              return (
                task &&
                canSee({ kind: "task", id: entry.taskId }) &&
                readScope(task, scope, tags.get(entry.taskId) ?? []) &&
                filter.every(({ field, value }) => entry[field] === value)
              );
            })
            .map(brief)
            .sort((a, b) => compare(a.id, b.id));
          return { result: page(items, limit, request) };
        }
        case "execution.get": {
          const found = facts.find(
            ({ id }) => id === request.params.executionId,
          );
          if (!found || !canSee({ kind: "task", id: found.taskId }))
            throw new BusinessError("NOT_FOUND");
          const { startedAt, finishedAt, result, diagnostics } = found;
          return {
            result: {
              ...brief(found),
              startedAt,
              finishedAt,
              result,
              diagnostics:
                grant.actor === "Observer"
                  ? diagnostics.map(({ code }) => ({
                      code,
                      message: "执行诊断",
                    }))
                  : diagnostics,
            },
          };
        }
        case "runtime.status":
        case "runtime.attention": {
          const { scope } = request.params;
          const matched = matchedTasks(scope);
          if (request.method === "runtime.status")
            return { result: status(matched) };
          const items = [];
          for (const task of matched) {
            const taskId = string(task["id"]);
            if (task["andon"]) {
              const andon = row(task["andon"]);
              const andonRev = number(andon["atRev"]);
              items.push({
                kind: "andon",
                summary:
                  grant.actor === "Observer" ? "任务已停线" : andon["reason"],
                taskId,
                andonRev,
                executionIds: facts
                  .filter(
                    (entry) =>
                      entry.taskId === taskId && entry.andonRev === andonRev,
                  )
                  .map(({ id }) => id)
                  .sort(compare),
              });
            } else {
              const stage = current(task);
              if (!stage || stage["activeSubmissionId"] === null) continue;
              for (const gate of rows(stage["gates"]))
                if (
                  gate["kind"] === "review" &&
                  gate["reviewer"] === "user" &&
                  gateStatus(gate, stage, tasks) === "ready"
                )
                  items.push({
                    kind: "user-review",
                    summary: "等待用户评审",
                    taskId,
                    stageId: stage["id"],
                    submissionId: stage["activeSubmissionId"],
                    gateId: gate["id"],
                  });
            }
          }
          return {
            result: {
              version: view.facts.version,
              ...page(items, request.params.page, request),
            },
          };
        }
      }
      const result = await executeCore(
        core,
        call,
        {
          page,
          taskId,
          taskSummary,
          taskView,
          affected: (id) => pending(id).map(({ id }) => id),
          taskList: (entries, { scope, filter }) =>
            entries
              .filter((entry) => {
                const id = string(entry["id"]);
                return (
                  canSee({ kind: "task", id }) &&
                  readScope(entry, scope, tags.get(id) ?? []) &&
                  filter.every(({ field, value }) =>
                    field === "blocked"
                      ? blockers(entry).length > 0 === value
                      : entry[field] === value,
                  )
                );
              })
              .sort(
                (a, b) =>
                  priority.indexOf(string(a["priority"])) -
                    priority.indexOf(string(b["priority"])) ||
                  compare(string(a["id"]), string(b["id"])),
              ),
          stageView: (stage) => ({
            stageId: stage["id"],
            proposer: stage["proposer"],
            contractRev: contractRevision(stage),
            currentSubmissionId: stage["activeSubmissionId"],
            consensusRev: stage["consensusRev"],
            gates: rows(stage["gates"])
              .filter(
                (gate) =>
                  gate["kind"] !== "ledger" ||
                  grant.actor !== "Observer" ||
                  canSee({ kind: "task", id: string(gate["taskId"]) }),
              )
              .map((gate) => {
                const kind = gate["kind"];
                const spec =
                  kind === "ledger"
                    ? {
                        kind: "dependency",
                        taskId: gate["taskId"],
                        statuses: gate["acceptedStatuses"],
                      }
                    : kind === "check"
                      ? {
                          kind,
                          checkerRef: ref(
                            "checker",
                            scope,
                            string(gate["bundlePath"]).split("/").at(-2)!,
                            string(gate["bundleDigest"]),
                          ),
                          params: gate["params"],
                        }
                      : { kind, reviewer: gate["reviewer"] };
                return {
                  gateId: gate["id"],
                  spec,
                  status: gateStatus(gate, stage, tasks),
                };
              }),
          }),
          contract: async (contract, rev) => {
            const attachments = contract.attachments.map((entry) =>
              template && entry.kind === "cid" ? entry.cid : nextSource(),
            );
            const text = await content.upload({
              text: contract.text,
              attachments,
            });
            const dest = `/frozen/contracts/${safeId(text)}`;
            const changes = [bind(`${dest}/contract.json`, text)];
            if (!(await content.stat(dest))) {
              for (const [index, cid] of attachments.entries())
                changes.push(bind(`${dest}/attachments/${index}`, cid));
              await content.write(changes);
            }
            const node = await content.stat(dest);
            if (!node) throw new BusinessError("UNAVAILABLE");
            const path = `/frozen/stage-contracts/${rev}/${safeId(node.cid)}`;
            await content.preserve(path, node.cid);
            return { contractPath: path.slice(1), contractDigest: node.cid };
          },
          gate: async (gate) => {
            const id = randomUUID();
            if (gate.kind === "dependency")
              return {
                id,
                kind: "ledger",
                op: "task-terminal",
                taskId: gate.taskId,
                acceptedStatuses: gate.statuses,
              };
            if (gate.kind === "review")
              return { id, kind: "review", reviewer: gate.reviewer };
            const checker = await ext.frozenChecker(
              gate.checkerRef,
              template,
              gate.params,
            );
            return {
              id,
              kind: "check",
              bundlePath: checker.path.slice(1),
              bundleDigest: checker.cid,
              params: gate.params,
            };
          },
          stages: async (plan) => {
            if (plan.kind === "none") return [];
            let items;
            if (plan.kind === "inline") items = plan.stages;
            else {
              const info = await ext.info("template", plan.ref);
              if (!("stages" in info)) throw new BusinessError("UNAVAILABLE");
              items = info.stages;
              template = true;
            }
            return items.map((item) => ({
              ...item,
              generation,
              squadId: scope,
              taskId,
              position: { kind: "end" },
            }));
          },
          artifact: async (_request, taskId, stageId) => {
            const observed = number(squad["rev"]) + 1;
            if (!Number.isSafeInteger(observed))
              throw new BusinessError("UNAVAILABLE");
            const cid = nextSource();
            const node = await content.stat("/", cid);
            if (node?.kind !== "directory" && node?.kind !== "bundle")
              throw new BusinessError("INVALID_ARGUMENT");
            const path = `/tasks/${safeId(taskId)}/stages/${safeId(stageId)}/sub-${observed}`;
            if (await content.stat(path)) throw new BusinessError("STALE");
            await content.write([bind(path, cid)]);
            const entries = await content.walk(path);
            if (
              entries.some(
                ({ kind }) => kind !== "file" && kind !== "directory",
              )
            )
              throw new BusinessError("INVALID_ARGUMENT");
            return { artifactPath: path.slice(1), artifactDigest: cid };
          },
        },
        number(squad["rev"]),
      );
      if (
        request.method === "task.raiseAndon" &&
        grant.actor === "Worker" &&
        "value" in result
      )
        return {
          result,
          facts: copyFacts(
            grant.dispatch.taskId,
            number(row(result.value)["andonRev"]),
          ),
        };
      if (
        request.method === "task.close" ||
        request.method === "task.deactivate"
      )
        return { result, facts: copyFacts(request.params.taskId) };
      if (
        request.method === "task.stage.submission.review" &&
        request.params.decision.kind === "reject"
      )
        return {
          result,
          facts: copyFacts(
            request.params.taskId,
            undefined,
            grant.actor === "Worker" ? grant.dispatch.executionId : undefined,
          ),
        };
      if (request.method === "task.create" && grant.actor === "Worker") {
        const id =
          request.params.identity.kind === "specified"
            ? request.params.identity.taskId
            : taskId;
        const key = canonical([
          "createdBacklog",
          grant.dispatch.dispatchId,
          id,
        ]);
        return {
          result,
          facts: [{ table: "sessions" as const, key, value: id, version: 1 }],
        };
      }
      return { result };
    };
    return {
      execute,
      content,
      core,
      ext,
      generation,
      page,
      squad,
      async overview() {
        await populate();
        return status(matchedTasks([]));
      },
    };
  };
  const open = async (call: Call) => {
    const { request } = call;
    if (!("squadId" in request.params))
      throw new BusinessError("INVALID_ARGUMENT");
    const fixed =
      "snapshot" in request.params
        ? request.params.snapshot
        : request.method === "batch" && request.params.mode.kind === "read"
          ? request.params.mode.snapshot
          : undefined;
    return inspect(
      call,
      await setup.open(
        call,
        request.params.squadId,
        fixed?.kind === "fixed" ? fixed.bundleCid : undefined,
      ),
    );
  };
  const read = async (call: Call) => {
    if (call.request.method === "squad.list") {
      const items = [];
      for (const id of setup.scopes()) {
        if (!call.grant.squadIds.includes(id)) continue;
        const view = await setup.open(call, id);
        let name: unknown;
        let runtimeStatus: Result<"squad.list">["items"][number]["runtimeStatus"] =
          "unloaded";
        const loaded = setup.loaded(id);
        if (loaded) {
          const scoped = await inspect(
            {
              ...call,
              request: {
                jsonrpc: "2.0",
                id: call.request.id,
                method: "runtime.status",
                params: { squadId: id, scope: [] },
              },
            },
            view,
          );
          name = scoped.squad["name"];
          runtimeStatus = (await scoped.overview()).squadStatus;
        } else
          name = row(await openCore(setup.core, view.root).query("squad.get"))[
            "name"
          ];
        items.push({
          id,
          name,
          runtimeStatus,
          stamp: [view.cid, loaded ? view.facts.version : null],
        });
      }
      return cursors.page(
        items.map(({ stamp: _stamp, ...entry }) => entry),
        call.request.params.page,
        call,
        items.map(({ stamp }) => stamp),
      );
    }
    const app = await open(call);
    if (
      call.request.method === "artifact.list" ||
      call.request.method === "artifact.diff"
    )
      return artifactQuery(call.request, app);
    return (await app.execute()).result;
  };
  const application: Application = {
    authorize(grant, method, params) {
      if (grant.actor === "Assistant") return true;
      if (grant.actor === "Worker" && !workerResources(method)) return false;
      const taskId = params["taskId"];
      const squadId =
        typeof params["squadId"] === "string" ? params["squadId"] : "";
      const created = setup.created(grant);
      if (
        grant.actor === "Worker" &&
        (method === "artifact.list" ||
          method === "artifact.read" ||
          method === "task.stage.submission.get") &&
        grant.dispatch.upstream?.some(
          (item) =>
            item.taskId === taskId &&
            item.stageId === params["stageId"] &&
            item.submissionId === params["submissionId"],
        )
      )
        return true;
      if (
        typeof taskId === "string" &&
        !visible(grant, { kind: "task", id: taskId }, created, squadId)
      )
        return false;
      return method !== "task.resolveAndon";
    },
    discover: (grant, method) =>
      method !== "adapter.get" &&
      method !== "adapter.list" &&
      (grant.actor !== "Worker" || workerResources(method)),
    reviewGate({ request, grant }) {
      if (request.method !== "task.stage.submission.review") return undefined;
      const { taskId, stageId, submissionId, gateId } = request.params;
      return {
        taskId,
        stageId,
        submissionId,
        gateId,
        reviewer: grant.actor === "Worker" ? grant.dispatch.role : "user",
      };
    },
    read,
    readObserver: read,
    openFile: async (call) => openFile(call, await open(call)),
  };
  return {
    application,
    async build(input: {
      call: Call;
      root: RootClient;
      draftCid: string;
      frozen: readonly FrozenSource[];
      facts: Facts;
      taskId: string;
    }) {
      const { call, root, draftCid, frozen, facts, taskId } = input;
      return (
        await inspect(call, { root, cid: draftCid, facts }, frozen, taskId)
      ).execute();
    },
    async verifySquad(root: RootClient) {
      return row(await openCore(setup.core, root).query("squad.get"));
    },
    checkerTargets,
    workerTargets,
    async workerBulletins(root: RootClient) {
      return rows(await openCore(setup.core, root).query("bulletin.list"));
    },
    async taskIsolationBasis(root: RootClient, execution: ExecutionFact) {
      const { generation, taskId } = execution;
      const task = row(
        await openCore(setup.core, root).query("task.get", { taskId }),
      );
      if (task["status"] !== "active") return null;
      const stage = current(task);
      if (!stage) return null;
      return {
        generation,
        taskId,
        stageId: string(stage["id"]),
        taskRev: number(task["rev"]),
        andonRev: task["andon"]
          ? number(row(task["andon"])["atRev"])
          : undefined,
      };
    },
    async workerCurrent(root: RootClient, target: WorkerTarget) {
      return (await workerTargets(root)).some(
        (candidate) =>
          candidate.generation === target.generation &&
          candidate.taskId === target.taskId &&
          candidate.stageId === target.stageId &&
          candidate.role === target.role &&
          candidate.basis === target.basis &&
          canonical(candidate.assignment) === canonical(target.assignment) &&
          (target.assignment.kind === "review" ||
            candidate.taskRev === target.taskRev),
      );
    },
    async checkCurrent(root: RootClient, target: CheckerTarget) {
      const signature = ({ taskRev: _taskRev, ...basis }: CheckerTarget) =>
        canonical(basis);
      return (await checkerTargets(root)).some(
        (candidate) => signature(candidate) === signature(target),
      );
    },
    async signCheck(
      root: RootClient,
      target: CheckerTarget,
      decision: "pass" | "fail",
      reason: string | null,
    ) {
      const { generation, taskId, stageId, submissionId, gateId } = target;
      await openCore(setup.core, root).batch(
        [
          {
            kind: "apply",
            action: {
              type: "task.stage.submission.check",
              taskId,
              stageId,
              submissionId,
              gateId,
              decision,
              ...(decision === "fail" ? { reason } : {}),
            },
          },
        ],
        { actor: { kind: "check" }, expectedGeneration: generation },
      );
    },
    async raiseRunnerAndon(
      root: RootClient,
      target: Pick<
        ProposalTarget,
        "generation" | "taskId" | "stageId" | "taskRev"
      >,
      reason: string,
    ) {
      const { generation, taskId, stageId, taskRev } = target;
      const [answer] = await openCore(setup.core, root).batch(
        [
          {
            kind: "apply",
            action: {
              type: "task.raiseAndon",
              taskId,
              stageId,
              expectedTaskRev: taskRev,
              reason,
            },
          },
          { kind: "query", query: { type: "task.get", taskId } },
        ],
        { actor: { kind: "runner" }, expectedGeneration: generation },
      );
      return number(row(row(answer)["andon"])["atRev"]);
    },
    async verifyDispatch(root: RootClient, execution: ExecutionFact) {
      const task = row(
        await openCore(setup.core, root).query("task.get", {
          taskId: execution.taskId,
        }),
      );
      if (
        task["andon"] ||
        task["status"] !== "active" ||
        current(task)?.["id"] !== execution.stageId
      )
        throw new BusinessError("FORBIDDEN");
    },
  };
}

function contractRevision(stage: Entry) {
  const match = /^frozen\/stage-contracts\/([1-9]\d*)\/([^/]+)$/.exec(
    string(stage["contractPath"]),
  );
  if (!match || match[2] !== stage["contractDigest"])
    throw new BusinessError("UNAVAILABLE");
  return number(Number(match[1]));
}

type OpenView = {
  content: Content;
  core: ReturnType<typeof openCore>;
  ext: Extensions;
  generation: string;
  page: <T>(
    items: readonly T[],
    limit: Params<"tag.get">["page"],
    item: Request,
  ) => { items: T[]; next: string | null };
};
async function artifactTree(
  view: OpenView,
  taskId: string,
  stageId: string,
  submissionId: number,
) {
  const sub = row(
    await view.core.query("task.stage.submission.get", {
      taskId,
      stageId,
      submissionId,
    }),
  );
  const path = `/${safePath(string(sub["artifactPath"]))}`;
  if ((await view.content.stat(path))?.cid !== sub["artifactDigest"])
    throw new BusinessError("UNAVAILABLE");
  return { path, sub };
}

async function artifactQuery(
  request: Extract<Request, { method: "artifact.list" | "artifact.diff" }>,
  view: OpenView,
) {
  const { taskId, stageId, page, path } = request.params;
  const suffix = path ? `/${safePath(path)}` : "";
  const { generation, rev } = row(await view.core.query("squad.get"));
  if (request.method === "artifact.list") {
    const base = await artifactTree(
      view,
      taskId,
      stageId,
      request.params.submissionId,
    );
    const directory = `${base.path}${suffix}`;
    if (!(await view.content.stat(directory)))
      throw new BusinessError("NOT_FOUND");
    const items = await Promise.all(
      (await view.content.list(directory)).map(async ({ name, kind }) => {
        const relative = `${path ? `${path}/` : ""}${safeId(name)}`;
        if (kind === "directory") return { path: relative, kind, size: null };
        if (kind !== "file") throw new BusinessError("UNAVAILABLE");
        const file = await view.content.root.downloadFile({
          target: { root: view.content.cid, path: `${directory}/${name}` },
        });
        file.stream.destroy();
        return { path: relative, kind, size: file.contentLength };
      }),
    );
    return { generation, rev, value: view.page(items, page, request) };
  }
  const { base, toSubmissionId } = request.params;
  const to = await artifactTree(view, taskId, stageId, toSubmissionId);
  const prior =
    base.kind === "specified"
      ? base.fromSubmissionId
      : to.sub["prevSubmissionId"];
  const from =
    prior === null
      ? null
      : await artifactTree(view, taskId, stageId, number(prior));
  const walk = async (tree: typeof from) => {
    if (!tree) return [];
    const directory = `${tree.path}${suffix}`;
    if (!(await view.content.stat(directory))) return [];
    return view.content.walk(directory);
  };
  const [before, after] = await Promise.all([walk(from), walk(to)]);
  const left = new Map(
    before
      .filter(({ kind }) => kind !== "directory")
      .map(({ path, cid }) => [path, cid]),
  );
  const right = new Map(
    after
      .filter(({ kind }) => kind !== "directory")
      .map(({ path, cid }) => [path, cid]),
  );
  const items = [...new Set([...left.keys(), ...right.keys()])]
    .sort(compare)
    .flatMap((key) => {
      if (left.get(key) === right.get(key)) return [];
      return [
        {
          path: `${path ? `${path}/` : ""}${key}`,
          kind: !left.has(key)
            ? "added"
            : !right.has(key)
              ? "removed"
              : "modified",
        },
      ];
    });
  return { generation, rev, value: view.page(items, page, request) };
}

async function openFile(call: Call, view: OpenView): Promise<FileSource> {
  const { request } = call;
  let base: string;
  let path: string;
  let range: Params<"artifact.read">["range"] = { kind: "all" };
  let wikiRef: string | undefined;
  if (request.method === "artifact.read") {
    const { taskId, stageId, submissionId } = request.params;
    base = (await artifactTree(view, taskId, stageId, submissionId)).path;
    ({ path, range } = request.params);
  } else if (request.method === "wiki.get") {
    ({ path, range } = request.params);
    base = "/wiki";
    const node = await view.content.stat(`${base}/${safePath(path)}`);
    if (node?.kind !== "file") throw new BusinessError("NOT_FOUND");
    wikiRef = ref("wiki", request.params.squadId, path, node.cid);
  } else if (
    request.method === "role.get" ||
    request.method === "checker.get" ||
    request.method === "template.get"
  ) {
    const { read, ref: id } = request.params;
    if (read.kind !== "file") throw new BusinessError("INVALID_ARGUMENT");
    path = read.path;
    const kind =
      request.method === "role.get"
        ? "role"
        : request.method === "checker.get"
          ? "checker"
          : "template";
    base = (await view.ext.asset(kind, id)).path;
    const info = await view.ext.info(kind, id);
    if (!info.files.some((file) => file.kind === "file" && file.path === path))
      throw new BusinessError("NOT_FOUND");
  } else throw new BusinessError("INVALID_ARGUMENT");
  const full = `${base}/${safePath(path)}`;
  const node = await view.content.stat(full);
  if (node?.kind !== "file") throw new BusinessError("NOT_FOUND");
  const file = await view.content.root.downloadFile({
    target: { root: view.content.cid, path: full },
    signal: call.signal,
  });
  const { contentLength: size } = file;
  if (
    file.rootCid !== view.content.cid ||
    file.nodeCid !== node.cid ||
    file.status !== 200
  ) {
    file.stream.destroy();
    throw new BusinessError("UNAVAILABLE");
  }
  const offset = range.kind === "all" ? 0 : range.offset;
  if (offset > size || (range.kind === "bytes" && offset === size)) {
    file.stream.destroy();
    throw new BusinessError("INVALID_ARGUMENT");
  }
  const length =
    range.kind === "all" ? size : Math.min(size - offset, range.length);
  let stream = file.stream;
  if (range.kind === "bytes") {
    stream.destroy();
    const ranged = await view.content.root.downloadFile({
      target: { root: view.content.cid, path: full },
      range: { start: offset, end: offset + length - 1 },
      signal: call.signal,
    });
    if (
      ranged.rootCid !== view.content.cid ||
      ranged.nodeCid !== node.cid ||
      ranged.status !== 206 ||
      ranged.contentLength !== length
    ) {
      ranged.stream.destroy();
      throw new BusinessError("UNAVAILABLE");
    }
    stream = ranged.stream;
  }
  async function* chunks() {
    let remaining = length;
    try {
      for await (const chunk of stream as AsyncIterable<Buffer>) {
        call.signal.throwIfAborted();
        if (chunk.byteLength > remaining)
          throw new BusinessError("UNAVAILABLE");
        remaining -= chunk.byteLength;
        for (let offset = 0; offset < chunk.byteLength; offset += 65_536)
          yield chunk.subarray(offset, offset + 65_536);
      }
      if (remaining !== 0) throw new BusinessError("UNAVAILABLE");
    } finally {
      stream.destroy();
    }
  }
  return {
    metadata: {
      path,
      size,
      offset,
      length,
      ...(wikiRef ? { ref: wikiRef } : {}),
    },
    chunks: chunks(),
    close: () => {
      stream.destroy();
    },
  };
}
