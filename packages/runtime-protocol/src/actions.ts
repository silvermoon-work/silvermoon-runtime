import { z } from "zod";
import * as p from "./schema.js";
import * as v from "./views.js";

export const commonErrors = [
  "INVALID_ARGUMENT",
  "FORBIDDEN",
  "UNAVAILABLE",
] as const;
export const extraErrors = [
  "NOT_FOUND",
  "STALE",
  "BUSY",
  "COMMIT_UNKNOWN",
  "CURSOR_STALE",
  "REQUEST_EXPIRED",
] as const;
export type ErrorCode = (typeof commonErrors | typeof extraErrors)[number];
export type Actor = "Assistant" | "Worker" | "Observer";
export type Domain = "core" | "extension";
export type Access = "read" | "write" | "byMode";
export type Channel = "json" | "file" | "sse" | "byRead";

const A = ["Assistant"] as const;
const W = ["Worker"] as const;
const AW = ["Assistant", "Worker"] as const;
const AO = ["Assistant", "Observer"] as const;
const AWO = ["Assistant", "Worker", "Observer"] as const;
const {
  obj,
  nonempty,
  uint,
  text,
  page,
  paged,
  route,
  observed,
  t,
  s,
  u,
  core,
  extension,
} = p;
const coreBatch = { domain: "core", capability: "full" } as const;
const extBatch = { domain: "extension", capability: "full" } as const;
const infoBatch = { domain: "extension", capability: "infoOnly" } as const;
type BatchMeta = typeof coreBatch | typeof extBatch | typeof infoBatch;
type Meta = {
  batch?: BatchMeta;
  slot?: z.ZodType;
  channel?: Channel;
  file?: typeof fileMetadata;
  errors?: readonly ErrorCode[];
  context?: "createdBacklog" | "newBacklog" | "proposal" | "review";
};

function make<
  const M extends string,
  P extends z.ZodObject,
  R extends z.ZodType,
>(
  method: M,
  n: number,
  actors: readonly Actor[],
  access: Access,
  params: P,
  success: R,
  meta: Meta = {},
) {
  const shape = params.shape;
  const scope = "squadId" in shape ? "squad" : "home";
  const errors = Array.from(
    new Set<ErrorCode>([
      ...commonErrors,
      ...(scope === "squad" || "id" in shape ? (["NOT_FOUND"] as const) : []),
      ...("generation" in shape ||
      "snapshot" in shape ||
      "expectedVersion" in shape
        ? (["STALE"] as const)
        : []),
      ...("page" in shape ? (["CURSOR_STALE"] as const) : []),
      ...(access === "write"
        ? (["BUSY", "COMMIT_UNKNOWN", "REQUEST_EXPIRED"] as const)
        : []),
      ...(meta.errors ?? []),
    ]),
  );
  const {
    squadId: _squadId,
    generation: _generation,
    snapshot: _snapshot,
    ...child
  } = shape;
  const batch = meta.batch
    ? Object.freeze({
        ...meta.batch,
        childParams: obj(
          meta.batch.capability === "infoOnly"
            ? { ...child, read: p.info }
            : child,
        ),
        slot: meta.slot ?? z.null(),
      })
    : null;
  const section =
    n <= 8
      ? 3
      : n <= 26
        ? 4
        : n <= 45
          ? 5
          : n <= 53
            ? 6
            : n <= 58
              ? 7
              : n <= 63
                ? 8
                : n <= 67
                  ? 9
                  : n <= 69
                    ? 10
                    : 11;
  return Object.freeze({
    number: String(n).padStart(2, "0"),
    section,
    method,
    actors: Object.freeze(actors),
    access,
    scope,
    params,
    success,
    batch,
    channel: meta.channel ?? "json",
    file: meta.file ?? null,
    errors: Object.freeze(errors),
    context: meta.context ?? null,
  });
}

const coreQ = <
  const M extends string,
  P extends z.ZodObject,
  R extends z.ZodType,
>(
  method: M,
  n: number,
  actors: readonly Actor[],
  params: P,
  value: R,
) =>
  make(method, n, actors, "read", params, core(value), {
    batch: coreBatch,
    slot: value,
  });
const coreW = <const M extends string, P extends z.ZodObject>(
  method: M,
  n: number,
  actors: readonly Actor[],
  params: P,
) => make(method, n, actors, "write", params, p.change, { batch: coreBatch });
const coreWV = <
  const M extends string,
  P extends z.ZodObject,
  R extends z.ZodType,
>(
  method: M,
  n: number,
  actors: readonly Actor[],
  params: P,
  value: R,
) =>
  make(method, n, actors, "write", params, core(value), {
    batch: coreBatch,
    slot: value.nullable(),
  });
const extQ = <
  const M extends string,
  P extends z.ZodObject,
  R extends z.ZodType,
>(
  method: M,
  n: number,
  actors: readonly Actor[],
  params: P,
  value: R,
) =>
  make(method, n, actors, "read", params, extension(value), {
    batch: extBatch,
    slot: value,
  });
const extW = <const M extends string, P extends z.ZodObject>(
  method: M,
  n: number,
  actors: readonly Actor[],
  params: P,
) =>
  make(method, n, actors, "write", params, p.extensionChange, {
    batch: extBatch,
  });
const extWV = <
  const M extends string,
  P extends z.ZodObject,
  R extends z.ZodType,
>(
  method: M,
  n: number,
  params: P,
  value: R,
) =>
  make(method, n, A, "write", params, extension(value), {
    batch: extBatch,
    slot: value,
  });

const snapshot = { ...route, snapshot: p.snapshot };
const assetQuery = obj({ ...snapshot, filter: p.tagOnly, page });
const assetGet = <
  const M extends string,
  R extends z.ZodType,
  V extends z.ZodType,
>(
  method: M,
  n: number,
  ref: R,
  value: V,
) =>
  make(
    method,
    n,
    AW,
    "read",
    obj({ ...snapshot, ref, read: p.resourceRead }),
    extension(value),
    {
      batch: infoBatch,
      slot: value,
      channel: "byRead",
      file: fileMetadata,
    },
  );
const assetPut = <R extends z.ZodType>(ref: R) =>
  obj({
    ...observed,
    id: nonempty,
    source: p.source,
    expectedRef: ref.nullable(),
  });
const assetRemove = <R extends z.ZodType>(expectedRef: R) =>
  obj({ ...observed, id: nonempty, expectedRef });
const taskResult = obj({ status: p.status });
const affected = obj({
  ...taskResult.shape,
  affectedExecutionIds: v.executionIds,
});
const tag = { tagId: p.tagId };
const tagTarget = { ...tag, target: p.target };
export const fileMetadata = obj({
  path: p.relative,
  size: uint,
  offset: uint,
  length: uint,
});
export const wikiFileMetadata = obj({ ...fileMetadata.shape, ref: p.wikiRef });
export const eventSchema = z.discriminatedUnion("event", [
  obj({ event: z.literal("bundle"), data: obj({ cid: p.cid }) }),
  obj({
    event: z.literal("runtime"),
    data: obj({ runtimeId: nonempty, rev: uint }),
  }),
]);
export const tagListDefinitions = extension(v.tagDefinitions);
export const tagListBindings = extension(v.tagBindings);

export const ordinary = {
  "squad.list": make(
    "squad.list",
    1,
    AO,
    "read",
    obj({ page }),
    paged(
      obj({
        id: p.uuid,
        name: nonempty,
        runtimeStatus: z.enum(["unloaded", ...p.squadStatus.options]),
      }),
    ),
  ),
  "squad.create": make(
    "squad.create",
    2,
    A,
    "write",
    obj({ name: nonempty, description: text }),
    core(obj({ id: p.uuid, name: nonempty })),
    { errors: ["STALE"] },
  ),
  "squad.get": make("squad.get", 3, AWO, "read", obj(route), v.squadView, {
    batch: coreBatch,
    slot: v.squadValue,
  }),
  "squad.setName": coreW(
    "squad.setName",
    4,
    A,
    obj({ ...observed, name: nonempty }),
  ),
  "squad.setDescription": coreW(
    "squad.setDescription",
    5,
    A,
    obj({ ...observed, description: text }),
  ),
  "bulletin.list": coreQ(
    "bulletin.list",
    6,
    AWO,
    obj({ ...route, page }),
    paged(v.bulletin),
  ),
  "bulletin.post": coreWV(
    "bulletin.post",
    7,
    A,
    obj({ ...observed, text: nonempty }),
    obj({ bulletinId: nonempty }),
  ),
  "bulletin.remove": coreW(
    "bulletin.remove",
    8,
    A,
    obj({ ...observed, bulletinId: nonempty }),
  ),
  "role.list": extQ("role.list", 10, AW, assetQuery, v.assetPage(p.roleRef)),
  "role.get": assetGet("role.get", 11, p.roleRef, v.roleInfo),
  "role.put": extWV("role.put", 12, assetPut(p.roleRef), p.roleRef),
  "role.remove": extW("role.remove", 13, A, assetRemove(p.roleRef)),
  "template.list": extQ(
    "template.list",
    14,
    AW,
    assetQuery,
    v.assetPage(p.templateRef),
  ),
  "template.get": assetGet("template.get", 15, p.templateRef, v.templateInfo),
  "template.put": extWV(
    "template.put",
    16,
    assetPut(p.templateRef),
    p.templateRef,
  ),
  "template.remove": extW("template.remove", 17, A, assetRemove(p.templateRef)),
  "checker.list": extQ(
    "checker.list",
    18,
    AW,
    assetQuery,
    v.assetPage(p.checkerRef),
  ),
  "checker.get": assetGet("checker.get", 19, p.checkerRef, v.checkerInfo),
  "checker.put": extWV("checker.put", 20, assetPut(p.checkerRef), p.checkerRef),
  "checker.remove": extW("checker.remove", 21, A, assetRemove(p.checkerRef)),
  "wiki.list": extQ(
    "wiki.list",
    22,
    AW,
    obj({
      ...snapshot,
      path: p.directory,
      recursive: p.flag,
      filter: p.tagOnly,
      page,
    }),
    v.wikiPage,
  ),
  "wiki.get": make(
    "wiki.get",
    23,
    AW,
    "read",
    obj({ ...snapshot, path: p.relative, range: p.range }),
    wikiFileMetadata,
    { channel: "file" },
  ),
  "wiki.put": extWV(
    "wiki.put",
    24,
    obj({
      ...observed,
      path: p.relative,
      source: p.source,
      expectedRef: p.wikiRef.nullable(),
    }),
    p.wikiRef,
  ),
  "wiki.remove": extW(
    "wiki.remove",
    25,
    A,
    obj({ ...observed, path: p.relative, expectedRef: p.wikiRef }),
  ),
  "wiki.move": extWV(
    "wiki.move",
    26,
    obj({
      ...observed,
      fromPath: p.relative,
      toPath: p.relative,
      expectedRef: p.wikiRef,
    }).refine(
      ({ fromPath, toPath }) =>
        toPath !== fromPath && !toPath.startsWith(`${fromPath}/`),
      { path: ["toPath"] },
    ),
    p.wikiRef,
  ),
  "tag.list": extQ(
    "tag.list",
    27,
    AWO,
    obj({ ...route, query: p.query, page }),
    z.union([v.tagDefinitions, v.tagBindings]),
  ),
  "tag.create": extWV(
    "tag.create",
    28,
    obj({ ...observed, ...tag, ...p.tagShape }).refine(p.validOptions, {
      path: ["options"],
    }),
    obj(tag),
  ),
  "tag.update": extW(
    "tag.update",
    29,
    A,
    obj({ ...observed, ...tag, changes: p.tagChanges }),
  ),
  "tag.remove": extW("tag.remove", 30, A, obj({ ...observed, ...tag })),
  "tag.set": make(
    "tag.set",
    31,
    AW,
    "write",
    obj({ ...observed, ...tagTarget, value: p.tagValue }),
    p.extensionChange,
    { batch: extBatch, context: "createdBacklog" },
  ),
  "tag.unset": extW("tag.unset", 32, A, obj({ ...observed, ...tagTarget })),
  "tag.get": extQ(
    "tag.get",
    33,
    AWO,
    obj({ ...route, ...tag, filter: p.bindingFilter, page }),
    v.tagView,
  ),
  "task.list": make(
    "task.list",
    34,
    AWO,
    "read",
    obj({ ...route, scope: p.scope, filter: p.taskFilter, page }),
    core(paged(v.taskSummary)),
  ),
  "task.get": make(
    "task.get",
    35,
    AWO,
    "read",
    obj({ ...route, ...t }),
    core(v.taskView),
  ),
  "task.create": make(
    "task.create",
    36,
    AW,
    "write",
    obj({
      ...observed,
      identity: p.identity,
      title: nonempty,
      description: text,
      priority: p.priority,
      workspace: text,
      plan: p.plan,
      activate: p.flag,
    }).refine(({ activate, plan }) => !activate || plan.kind !== "none", {
      path: ["plan"],
    }),
    core(obj({ ...t, ...taskResult.shape })),
    { context: "newBacklog" },
  ),
  "task.setTitle": make(
    "task.setTitle",
    37,
    AW,
    "write",
    obj({ ...observed, ...t, title: nonempty }),
    p.change,
    { batch: coreBatch, context: "createdBacklog" },
  ),
  "task.setDescription": make(
    "task.setDescription",
    38,
    AW,
    "write",
    obj({ ...observed, ...t, description: text }),
    p.change,
    { batch: coreBatch, context: "createdBacklog" },
  ),
  "task.setPriority": coreW(
    "task.setPriority",
    39,
    A,
    obj({ ...observed, ...t, priority: p.priority }),
  ),
  "task.setWorkspace": coreW(
    "task.setWorkspace",
    40,
    A,
    obj({ ...observed, ...t, workspace: text }),
  ),
  "task.activate": make(
    "task.activate",
    41,
    A,
    "write",
    obj({ ...observed, ...t, plan: p.plan }),
    core(obj({ status: z.literal("active") })),
  ),
  "task.deactivate": make(
    "task.deactivate",
    42,
    A,
    "write",
    obj({ ...observed, ...t, ...p.reason }),
    core(affected.extend({ status: z.literal("backlog") })),
  ),
  "task.close": make(
    "task.close",
    43,
    A,
    "write",
    obj({ ...observed, ...t, resolution: p.resolution, ...p.reason }),
    core(affected.extend({ status: z.literal("closed") })),
  ),
  "task.directive.list": coreQ(
    "task.directive.list",
    44,
    AW,
    obj({ ...route, ...t, page }),
    paged(v.bulletin),
  ),
  "task.directive.post": coreWV(
    "task.directive.post",
    45,
    A,
    obj({ ...observed, ...t, text: nonempty }),
    obj({ directiveId: nonempty }),
  ),
  "task.stage.list": coreQ(
    "task.stage.list",
    46,
    AWO,
    obj({ ...route, ...t }),
    z.array(v.stageView),
  ),
  "task.stage.insert": coreWV(
    "task.stage.insert",
    47,
    A,
    obj({ ...observed, ...t, ...p.stage, position: p.position }),
    obj({ stageId: s.stageId }),
  ),
  "task.stage.setContract": coreW(
    "task.stage.setContract",
    48,
    A,
    obj({ ...observed, ...s, contract: p.contract }),
  ),
  "task.stage.setProposer": coreW(
    "task.stage.setProposer",
    49,
    A,
    obj({ ...observed, ...s, proposer: nonempty }),
  ),
  "task.stage.remove": coreWV(
    "task.stage.remove",
    50,
    A,
    obj({ ...observed, ...s }),
    taskResult,
  ),
  "task.stage.reopen": coreW(
    "task.stage.reopen",
    51,
    A,
    obj({ ...observed, ...s, ...p.reason }),
  ),
  "task.stage.gate.add": coreWV(
    "task.stage.gate.add",
    52,
    A,
    obj({ ...observed, ...s, gate: p.gate }),
    obj({ gateId: nonempty }),
  ),
  "task.stage.gate.remove": coreWV(
    "task.stage.gate.remove",
    53,
    A,
    obj({ ...observed, ...s, gateId: nonempty }),
    obj({ ...taskResult.shape, consensusRev: v.consensusRev }),
  ),
  "task.stage.submission.list": coreQ(
    "task.stage.submission.list",
    54,
    AWO,
    obj({ ...route, ...s, page }),
    paged(v.submissionView),
  ),
  "task.stage.submission.get": coreQ(
    "task.stage.submission.get",
    55,
    AWO,
    obj({ ...route, ...u }),
    v.submissionView,
  ),
  "artifact.list": make(
    "artifact.list",
    56,
    AW,
    "read",
    obj({ ...route, ...u, path: p.directory, page }),
    core(paged(v.fileEntry)),
  ),
  "artifact.read": make(
    "artifact.read",
    57,
    AW,
    "read",
    obj({ ...route, ...u, path: p.relative, range: p.range }),
    fileMetadata,
    { channel: "file" },
  ),
  "artifact.diff": make(
    "artifact.diff",
    58,
    AW,
    "read",
    obj({
      ...route,
      ...s,
      base: p.base,
      toSubmissionId: u.submissionId,
      path: p.directory,
      page,
    }),
    core(paged(v.fileChange)),
  ),
  "task.stage.submission.propose": make(
    "task.stage.submission.propose",
    59,
    W,
    "write",
    obj({
      ...observed,
      source: p.source,
      summary: text,
      expectedTaskRev: uint,
    }),
    core(obj({ submissionId: u.submissionId, status: p.submissionStatus })),
    { context: "proposal" },
  ),
  "task.stage.submission.review": make(
    "task.stage.submission.review",
    60,
    AW,
    "write",
    obj({
      ...observed,
      ...u,
      gateId: nonempty,
      decision: p.decision,
      reviewAs: p.reviewAs,
    }),
    core(
      obj({
        submissionStatus: p.submissionStatus,
        consensusRev: v.consensusRev,
      }),
    ),
    { context: "review" },
  ),
  "task.raiseAndon": make(
    "task.raiseAndon",
    61,
    W,
    "write",
    obj({ ...observed, expectedTaskRev: uint, ...p.reason }),
    core(obj({ andonRev: uint })),
  ),
  "task.resolveAndon": make(
    "task.resolveAndon",
    62,
    A,
    "write",
    obj({ ...observed, ...t, expectedAndonRev: uint, ...p.reason }),
    core(taskResult),
  ),
  "note.save": make(
    "note.save",
    63,
    W,
    "write",
    obj({ ...route, text }),
    obj({ version: uint }),
  ),
  "adapter.list": make(
    "adapter.list",
    64,
    A,
    "read",
    obj({ page }),
    paged(obj({ id: nonempty, name: nonempty, status: p.adapterStatus })),
  ),
  "adapter.get": make(
    "adapter.get",
    65,
    A,
    "read",
    obj({ id: nonempty, model: nonempty.nullable() }),
    v.adapterView,
  ),
  "policy.get": make("policy.get", 66, A, "read", obj(route), v.policyView),
  "policy.put": make(
    "policy.put",
    67,
    A,
    "write",
    obj({ ...route, expectedVersion: uint, ...v.policy }),
    v.policyView,
  ),
  "execution.list": make(
    "execution.list",
    68,
    AO,
    "read",
    obj({ ...route, scope: p.scope, filter: p.executionFilter, page }),
    paged(v.executionSummary),
  ),
  "execution.get": make(
    "execution.get",
    69,
    AO,
    "read",
    obj({ ...route, executionId: nonempty }),
    v.executionView,
  ),
  "runtime.status": make(
    "runtime.status",
    70,
    AO,
    "read",
    obj({ ...route, scope: p.scope }),
    v.runtimeStatus,
  ),
  "runtime.attention": make(
    "runtime.attention",
    71,
    AO,
    "read",
    obj({ ...route, scope: p.scope, page }),
    v.runtimeAttention,
  ),
  "runtime.subscribe": make(
    "runtime.subscribe",
    72,
    AO,
    "read",
    obj(route),
    eventSchema,
    { channel: "sse" },
  ),
} as const;

export const defineBatch = <P extends z.ZodObject, R extends z.ZodType>(
  params: P,
  success: R,
) => make("batch", 9, AWO, "byMode", params, success, { errors: extraErrors });
