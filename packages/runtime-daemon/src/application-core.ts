import { actions, checkRequest } from "@silvermoon-ai/runtime-protocol";
import type {
  ErrorCode,
  Params,
  Request,
} from "@silvermoon-ai/runtime-protocol";
import type { Call } from "./gateway.js";
import type { RootClient } from "./private-publisher.js";
import { BusinessError, record } from "./rpc.js";

type Fields = Record<string, unknown>;
type Query = { type: string } & Fields;
type Operation =
  { kind: "query"; query: Query } | { kind: "apply"; action: Query };
type Identity = {
  actor:
    | { kind: "assistant" | "runner" | "check" }
    | { kind: "worker"; role: string };
  expectedGeneration: string;
};
type CoreBatch = { operations: readonly Operation[] } & (
  Identity | Record<never, never>
);
type Core = {
  query(query: Query): Promise<unknown>;
  batch(batch: CoreBatch): Promise<unknown>;
};

export type CoreModule = {
  abiVersion: string;
  SilvermoonCore: new (options: { root: RootClient }) => Core;
};

const row = (value: unknown) => {
  if (!record(value)) throw new BusinessError("UNAVAILABLE");
  return value;
};
const rows = (value: unknown) => {
  if (!Array.isArray(value)) throw new BusinessError("UNAVAILABLE");
  return value.map(row);
};
const version = (value: unknown) => {
  const { generation, rev } = row(value);
  if (
    typeof generation !== "string" ||
    typeof rev !== "number" ||
    !Number.isSafeInteger(rev)
  )
    throw new BusinessError("UNAVAILABLE");
  return { generation, rev };
};

export function coreError(error: unknown, slots?: readonly number[]): never {
  if (error instanceof BusinessError) throw error;
  if (!(error instanceof Error) || !("code" in error)) throw error;
  const code: ErrorCode = (() => {
    switch (error.code) {
      case "FORBIDDEN":
      case "NOT_FOUND":
      case "STALE":
      case "INVALID_ARGUMENT":
        return error.code;
      case "ALREADY_EXISTS":
        return "STALE";
      case "TERMINAL":
      case "INVALID_STATE":
      case "CYCLE":
        return "INVALID_ARGUMENT";
      default:
        return "UNAVAILABLE";
    }
  })();
  throw new BusinessError(
    code,
    slots && "index" in error && typeof error.index === "number"
      ? slots[error.index]
      : undefined,
  );
}

// Keep the dynamically injected ABI behind one boundary.
export function openCore(module: CoreModule, root: RootClient) {
  if (
    module.abiVersion !== "0.2.0" ||
    typeof module.SilvermoonCore !== "function"
  )
    throw new BusinessError("UNAVAILABLE");
  const core = new module.SilvermoonCore({ root });
  return {
    async query(type: string, fields: Fields = {}) {
      try {
        return await core.query({ type, ...fields });
      } catch (error) {
        coreError(error);
      }
    },
    async batch(
      operations: readonly Operation[],
      identity?: Identity,
      slots?: readonly number[],
    ) {
      try {
        const reply = await core.batch({ operations, ...identity });
        const answers = Array.isArray(reply) ? reply : row(reply)["answers"];
        if (!Array.isArray(answers)) throw new BusinessError("UNAVAILABLE");
        return answers as unknown[];
      } catch (error) {
        coreError(error, slots);
      }
    },
  };
}
export type CorePort = ReturnType<typeof openCore>;

export function children(request: Extract<Request, { method: "batch" }>) {
  const { squadId, mode, operations } = request.params;
  return operations.map(({ method, params }) => {
    const shape = actions[method].params.shape;
    const parsed = checkRequest({
      jsonrpc: "2.0",
      id: request.id,
      method,
      params: {
        ...params,
        squadId,
        ...("generation" in shape && mode.kind === "write"
          ? { generation: mode.generation }
          : {}),
        ...("snapshot" in shape
          ? {
              snapshot:
                mode.kind === "read" ? mode.snapshot : { kind: "latest" },
            }
          : {}),
      },
    });
    if (!parsed.ok) throw new BusinessError("INVALID_ARGUMENT");
    return parsed.value;
  });
}

type Slot = (answers: readonly unknown[]) => unknown;
type Hooks = {
  page<T>(
    items: readonly T[],
    page: { limit: number; cursor: string | null },
    request: Request,
  ): { items: T[]; next: string | null };
  taskSummary(task: Fields): unknown;
  taskView(task: Fields): unknown;
  taskList(tasks: Fields[], params: Params<"task.list">): Fields[];
  stageView(stage: Fields, task: Fields): unknown;
  contract(
    contract: Params<"task.stage.setContract">["contract"],
    rev: number,
  ): Promise<Fields>;
  gate(gate: Params<"task.stage.gate.add">["gate"]): Promise<Fields>;
  stages(
    plan: Params<"task.create">["plan"],
  ): Promise<readonly Params<"task.stage.insert">[]>;
  artifact(
    request: Extract<Request, { method: "task.stage.submission.propose" }>,
    taskId: string,
    stageId: string,
  ): Promise<Fields>;
  taskId: string;
  affected(taskId: string): readonly string[];
};

const submissionStatus = (value: unknown) => {
  switch (value) {
    case "active":
      return "pending";
    case "failed":
      return "rejected";
    case "consensual":
      return "approved";
    case "superseded":
      return "invalidated";
    default:
      throw new BusinessError("UNAVAILABLE");
  }
};
function submission(value: unknown, observer: boolean) {
  const entry = row(value);
  return {
    submissionId: entry["id"],
    previousSubmissionId: entry["prevSubmissionId"],
    summary: observer ? "" : entry["summary"],
    status: submissionStatus(entry["status"]),
    reviews: Object.entries(row(entry["attestations"])).map(([gateId, raw]) => {
      const { decision, comment, reason } = row(raw);
      return {
        gateId,
        outcome:
          decision === "approve"
            ? "approved"
            : decision === "reject"
              ? "rejected"
              : decision,
        summary: observer ? "" : (comment ?? reason ?? ""),
      };
    }),
  };
}

export async function executeCore(
  core: CorePort,
  call: Call,
  hooks: Hooks,
  observedRev: number,
) {
  const { request, grant } = call;
  const batch = request.method === "batch";
  const requests = batch ? children(request) : [request];
  const operations: Operation[] = [];
  const slots: number[] = [];
  let answerIndex = 0;
  let index = 0;
  let writes = 0;
  const contracts: Slot[] = [];
  const apply = (type: string, fields: Fields) => {
    writes++;
    slots.push(index);
    operations.push({ kind: "apply", action: { ...fields, type } });
  };
  const writeContract = async (
    type: "task.stage.insert" | "task.stage.setContract",
    fields: Fields,
    contract: Params<"task.stage.setContract">["contract"],
  ) => {
    const expected = observedRev + writes + 1;
    if (!Number.isSafeInteger(expected)) throw new BusinessError("UNAVAILABLE");
    apply(type, { ...fields, ...(await hooks.contract(contract, expected)) });
    contracts.push(
      query("squad.get", {}, (value) => {
        if (version(value).rev !== expected)
          throw new BusinessError("UNAVAILABLE");
      }),
    );
  };
  const query = (
    type: string,
    fields: Fields,
    project: (value: unknown) => unknown,
  ): Slot => {
    slots.push(index);
    operations.push({ kind: "query", query: { ...fields, type } });
    const j = answerIndex++;
    return (answers) => project(answers[j]);
  };
  const compile = async (item: Request): Promise<Slot> => {
    const p = item.params;
    const task = "taskId" in p ? { taskId: p.taskId } : {};
    const stage = "stageId" in p ? { ...task, stageId: p.stageId } : task;
    const taskQuery = (project: (value: Fields) => unknown) =>
      query("task.get", task, (value) => project(row(value)));
    const stageQuery = (project: (value: Fields) => unknown) =>
      query("task.stage.get", stage, (value) => project(row(value)));
    switch (item.method) {
      case "squad.get":
        return query(item.method, {}, (value) => {
          const { name, description } = row(value);
          return { id: item.params.squadId, name, description };
        });
      case "bulletin.list":
        return query(item.method, {}, (value) =>
          hooks.page(rows(value), item.params.page, item),
        );
      case "squad.setName":
        apply(item.method, { name: item.params.name });
        break;
      case "squad.setDescription":
        apply(item.method, { description: item.params.description });
        break;
      case "bulletin.post":
        apply(item.method, { text: item.params.text });
        return query("bulletin.list", {}, (value) => ({
          bulletinId: rows(value).at(-1)?.["id"],
        }));
      case "bulletin.remove":
        apply(item.method, { bulletinId: item.params.bulletinId });
        break;
      case "task.list":
        return query(item.method, {}, (value) =>
          hooks.page(
            hooks.taskList(rows(value), item.params).map(hooks.taskSummary),
            item.params.page,
            item,
          ),
        );
      case "task.get":
        return taskQuery(hooks.taskView);
      case "task.create": {
        const {
          identity,
          title,
          description,
          priority,
          workspace,
          plan,
          activate,
        } = item.params;
        const taskId =
          identity.kind === "specified" ? identity.taskId : hooks.taskId;
        apply(item.method, { taskId });
        apply("task.setTitle", { taskId, title });
        if (description) apply("task.setDescription", { taskId, description });
        if (priority !== "normal")
          apply("task.setPriority", { taskId, priority });
        if (workspace) apply("task.setWorkspace", { taskId, workspace });
        for (const spec of await hooks.stages(plan)) await insert(taskId, spec);
        if (activate) apply("task.activate", { taskId });
        return query("task.get", { taskId }, (value) => ({
          taskId,
          status: row(value)["status"],
        }));
      }
      case "task.activate":
        for (const spec of await hooks.stages(item.params.plan))
          await insert(item.params.taskId, spec);
        apply(item.method, task);
        return taskQuery(({ status }) => ({ status }));
      case "task.setTitle":
        apply(item.method, { ...task, title: item.params.title });
        break;
      case "task.setDescription":
        apply(item.method, { ...task, description: item.params.description });
        break;
      case "task.setPriority":
        apply(item.method, { ...task, priority: item.params.priority });
        break;
      case "task.setWorkspace":
        apply(item.method, { ...task, workspace: item.params.workspace });
        break;
      case "task.close":
      case "task.deactivate":
        apply(item.method, {
          ...task,
          reason: item.params.reason,
          ...("resolution" in item.params
            ? { resolution: item.params.resolution }
            : {}),
        });
        return taskQuery(({ status }) => ({
          status,
          affectedExecutionIds: hooks.affected(item.params.taskId),
        }));
      case "task.directive.list":
        return query(item.method, task, (value) =>
          hooks.page(rows(value), item.params.page, item),
        );
      case "task.directive.post":
        apply(item.method, { ...task, text: item.params.text });
        return query("task.directive.list", task, (value) => ({
          directiveId: rows(value).at(-1)?.["id"],
        }));
      case "task.stage.list":
        return taskQuery((value) =>
          rows(value["stages"]).map((stage) => hooks.stageView(stage, value)),
        );
      case "task.stage.insert":
        await insert(item.params.taskId, item.params);
        return stageQuery(({ id }) => ({ stageId: id }));
      case "task.stage.setContract":
        await writeContract(item.method, stage, item.params.contract);
        break;
      case "task.stage.setProposer":
        apply(item.method, { ...stage, proposer: item.params.proposer });
        break;
      case "task.stage.remove":
        apply(item.method, stage);
        return taskQuery(({ status }) => ({ status }));
      case "task.stage.reopen":
        apply(item.method, { ...stage, reason: item.params.reason });
        break;
      case "task.stage.gate.add": {
        const gate = await hooks.gate(item.params.gate);
        apply(item.method, { ...stage, gate });
        return query(
          "task.stage.gate.get",
          { ...stage, gateId: gate["id"] },
          (value) => ({ gateId: row(value)["id"] }),
        );
      }
      case "task.stage.gate.remove": {
        apply(item.method, { ...stage, gateId: item.params.gateId });
        const status = taskQuery(({ status }) => status);
        const consensus = stageQuery(({ consensusRev }) => consensusRev);
        return (answers) => ({
          status: status(answers),
          consensusRev: consensus(answers),
        });
      }
      case "task.stage.submission.list":
        return query(item.method, stage, (value) =>
          hooks.page(
            rows(value).map((entry) =>
              submission(entry, grant.actor === "Observer"),
            ),
            item.params.page,
            item,
          ),
        );
      case "task.stage.submission.get":
        return query(
          item.method,
          { ...stage, submissionId: item.params.submissionId },
          (value) => submission(value, grant.actor === "Observer"),
        );
      case "task.stage.submission.propose": {
        if (grant.actor !== "Worker") throw new BusinessError("FORBIDDEN");
        const { taskId, stageId } = grant.dispatch;
        apply(item.method, {
          taskId,
          stageId,
          ...(await hooks.artifact(item, taskId, stageId)),
          summary: item.params.summary,
          expectedTaskRev: item.params.expectedTaskRev,
        });
        return query(
          "task.stage.submission.list",
          { taskId, stageId },
          (value) => {
            const entry = row(rows(value).at(-1));
            return {
              submissionId: entry["id"],
              status: submissionStatus(entry["status"]),
            };
          },
        );
      }
      case "task.stage.submission.review": {
        const { reviewAs, decision, submissionId, gateId } = item.params;
        apply(item.method, {
          ...stage,
          submissionId,
          gateId,
          ...(decision.kind === "approve"
            ? { decision: "approve", comment: decision.comment }
            : { decision: "reject", reason: decision.reason }),
          ...(reviewAs.kind === "user"
            ? { via: "user-proxy", confirmation: reviewAs.confirmation }
            : { via: "role" }),
        });
        return stageQuery((value) => ({
          consensusRev: value["consensusRev"],
          submissionStatus: submissionStatus(
            rows(value["submissions"]).find(
              (sub) => sub["id"] === submissionId,
            )?.["status"],
          ),
        }));
      }
      case "task.raiseAndon": {
        if (grant.actor !== "Worker") throw new BusinessError("FORBIDDEN");
        const { taskId, stageId } = grant.dispatch;
        apply(item.method, {
          taskId,
          stageId,
          reason: item.params.reason,
          expectedTaskRev: item.params.expectedTaskRev,
        });
        return query("task.get", { taskId }, (value) => ({
          andonRev: row(row(value)["andon"])["atRev"],
        }));
      }
      case "task.resolveAndon":
        apply(item.method, {
          ...task,
          reason: item.params.reason,
          expectedAndonRev: item.params.expectedAndonRev,
        });
        return taskQuery(({ status }) => ({ status }));
      default:
        throw new BusinessError("UNAVAILABLE");
    }
    return () => null;
  };
  const insert = async (taskId: string, spec: Params<"task.stage.insert">) => {
    const { stageId, proposer, position, contract, gates } = spec;
    await writeContract(
      "task.stage.insert",
      { taskId, stageId, proposer, position },
      contract,
    );
    for (const gate of gates)
      apply("task.stage.gate.add", {
        taskId,
        stageId,
        gate: await hooks.gate(gate),
      });
  };
  const project: Slot[] = [];
  for (const item of requests) {
    call.signal.throwIfAborted();
    try {
      project.push(await compile(item));
    } catch (error) {
      if (batch && error instanceof BusinessError)
        throw new BusinessError(error.code, index);
      throw error;
    }
    index++;
  }
  const getVersion = query("squad.get", {}, version);
  slots.pop();
  const generation =
    batch && request.params.mode.kind === "write"
      ? request.params.mode.generation
      : "generation" in request.params
        ? request.params.generation
        : undefined;
  const identity: Identity | undefined = generation
    ? {
        expectedGeneration: generation,
        actor:
          grant.actor === "Worker"
            ? { kind: "worker", role: grant.dispatch.role }
            : { kind: "assistant" },
      }
    : undefined;
  const answers = await core.batch(
    operations,
    identity,
    batch ? slots : undefined,
  );
  for (const confirm of contracts) confirm(answers);
  const finalVersion = version(getVersion(answers));
  const results = project.map((read, i) => {
    try {
      const value = read(answers);
      if (
        batch &&
        identity &&
        record(value) &&
        value["next"] !== undefined &&
        value["next"] !== null
      )
        throw new BusinessError("INVALID_ARGUMENT");
      return value;
    } catch (error) {
      if (batch && error instanceof BusinessError)
        throw new BusinessError(error.code, i);
      throw error;
    }
  });
  if (batch) return { ...finalVersion, results };
  const value = results[0];
  return value === null
    ? finalVersion
    : request.method === "squad.get"
      ? { ...finalVersion, ...row(value) }
      : { ...finalVersion, value };
}
