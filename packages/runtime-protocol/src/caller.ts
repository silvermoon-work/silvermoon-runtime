import type { Actor } from "./actions.js";
import { expand } from "./batch.js";
import { fail, pass, record } from "./check.js";
import type { Check } from "./check.js";
import { actions } from "./registry.js";
import type { Method, Request } from "./registry.js";

type ReviewTarget = {
  taskId: string;
  stageId: string;
  submissionId: number;
  gateId: string;
  reviewer: string;
};
type Assignment =
  { kind: "proposal" } | ({ kind: "review" } & Omit<ReviewTarget, "reviewer">);
type Dispatch = {
  squadId: string;
  generation: string;
  expectedTaskRev: number;
  role: string;
  assignment: Assignment;
  active: boolean;
  createdBacklogIds: ReadonlySet<string>;
};
export type CallerContext = {
  actor: Actor;
  dispatch?: Dispatch;
  reviewGate?: ReviewTarget;
  authorize?: (
    method: Method,
    params: Readonly<Record<string, unknown>>,
  ) => boolean | undefined;
};

const missing = (path: string) =>
  fail("context.required", path, "缺少可信上下文");
const denied = (path: string) =>
  fail("caller.scope", path, "调用超出可信授权范围");
const sameTarget = (
  params: Record<string, unknown>,
  target: Omit<ReviewTarget, "reviewer">,
) =>
  params["taskId"] === target.taskId &&
  params["stageId"] === target.stageId &&
  params["submissionId"] === target.submissionId &&
  params["gateId"] === target.gateId;

function checkOne(
  method: Method,
  params: Record<string, unknown>,
  context: CallerContext,
  path: string,
): Check<true> {
  const { actor, dispatch } = context;
  const action = actions[method];
  if (!action.actors.includes(actor))
    return fail("caller.actor", path, "动作不开放给该主体");
  if (action.scope === "home" && actor === "Assistant") return pass(true);

  if (actor === "Worker") {
    if (!dispatch) return missing(`${path}/squadId`);
    if (!dispatch.active || params["squadId"] !== dispatch.squadId)
      return denied(`${path}/squadId`);
    if ("generation" in params && params["generation"] !== dispatch.generation)
      return denied(`${path}/generation`);
    if (
      "expectedTaskRev" in params &&
      params["expectedTaskRev"] !== dispatch.expectedTaskRev
    )
      return denied(`${path}/expectedTaskRev`);
    if (
      action.context === "proposal" &&
      dispatch.assignment.kind !== "proposal"
    )
      return denied(path);
    if (
      action.context === "newBacklog" &&
      (params["priority"] !== "normal" ||
        params["workspace"] !== "" ||
        !record(params["plan"]) ||
        params["plan"]["kind"] !== "none" ||
        params["activate"] !== false)
    )
      return denied(path);
    if (action.context === "createdBacklog") {
      const target = params["target"];
      const task =
        method === "tag.set"
          ? record(target) && target["kind"] === "task"
            ? target["id"]
            : null
          : params["taskId"];
      if (typeof task !== "string" || !dispatch.createdBacklogIds.has(task))
        return denied(`${path}/${method === "tag.set" ? "target" : "taskId"}`);
    }
  }
  if (action.context === "review") {
    const as = params["reviewAs"];
    if (!record(as) || as["kind"] !== (actor === "Worker" ? "worker" : "user"))
      return denied(`${path}/reviewAs`);
    const gate = context.reviewGate;
    if (!gate) return missing(`${path}/gateId`);
    if (!sameTarget(params, gate)) return denied(`${path}/gateId`);
    if (actor === "Worker") {
      if (
        dispatch?.assignment.kind !== "review" ||
        dispatch.role !== gate.reviewer ||
        gate.reviewer === "user" ||
        !sameTarget(params, dispatch.assignment)
      )
        return denied(`${path}/reviewAs`);
    } else if (gate.reviewer !== "user") return denied(`${path}/reviewAs`);
  }
  if (
    actor === "Observer" &&
    Array.isArray(params["scope"]) &&
    params["scope"].some(
      (item) => record(item) && item["field"] === "workspace",
    )
  )
    return denied(`${path}/scope`);
  const allowed = context.authorize?.(method, params);
  if (allowed === undefined) return missing(path);
  return allowed ? pass(true) : denied(path);
}

export function checkCaller(
  request: Request,
  context: CallerContext,
): Check<true> {
  const outer = checkOne(request.method, request.params, context, "/params");
  if (!outer.ok || request.method !== "batch") return outer;
  const { squadId, mode, operations } = request.params;
  if (
    mode.kind === "write" &&
    context.actor === "Worker" &&
    mode.generation !== context.dispatch?.generation
  ) {
    return denied("/params/mode/generation");
  }
  for (const [i, operation] of operations.entries()) {
    const checked = checkOne(
      operation.method,
      expand(squadId, mode, operation),
      context,
      `/params/operations/${i}/params`,
    );
    if (!checked.ok) return checked;
  }
  return pass(true);
}
