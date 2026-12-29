import { z } from "zod";
import * as p from "./schema.js";

const { obj, nonempty, relative, text, uint } = p;
export const bulletin = obj({ id: nonempty, text: nonempty, atRev: uint });
export const squadValue = obj({
  id: p.uuid,
  name: nonempty,
  description: text,
});
export const squadView = obj({ ...squadValue.shape, ...p.coreVersion });

export const fileEntry = z.discriminatedUnion("kind", [
  obj({ path: relative, kind: z.literal("file"), size: uint }),
  obj({ path: relative, kind: z.literal("directory"), size: z.null() }),
]);
export const fileChange = obj({
  path: relative,
  kind: z.enum(["added", "removed", "modified"]),
});
const files = z.array(fileEntry);
const labeled = { id: nonempty, title: nonempty };
const scalarType = z.enum(["string", "number", "boolean"]);
export const roleInfo = obj({
  ...labeled,
  description: text,
  promptPath: relative,
  skills: z.array(obj({ id: nonempty, path: relative })),
  files,
});
export const templateInfo = obj({ ...labeled, stages: p.stages, files });
export const checkerInfo = obj({
  ...labeled,
  entry: relative,
  parameters: z.array(
    obj({ id: nonempty, type: scalarType, description: text }),
  ),
  files,
});
export const assetPage = <R extends z.ZodType>(ref: R) =>
  p.paged(obj({ ...labeled, ref }));
export const wikiPage = p.paged(
  obj({
    path: relative,
    kind: z.enum(["directory", "document"]),
    ref: p.wikiRef,
  }),
);
export const tagDefinitions = p.paged(p.tagDefinition);
export const tagBindings = p.paged(
  obj({ definition: p.tagDefinition, value: p.tagValue }),
);
export const tagView = obj({
  definition: p.tagDefinition,
  bindings: p.paged(obj({ target: p.target, value: p.tagValue })),
});

export const blockerCode = z.enum([
  "review",
  "dependency",
  "andon",
  "model",
  "resource",
]);
export const blocker = obj({ kind: blockerCode, summary: nonempty });
export const diagnostic = obj({ code: nonempty, message: nonempty });
export const taskSummary = obj({
  id: nonempty,
  title: nonempty,
  status: p.status,
  currentStageId: nonempty.nullable(),
  priority: p.priority,
  tags: z.array(obj({ tagId: p.tagId, value: p.tagValue })),
  blockers: z.array(blocker),
});
export const executionSummary = obj({
  id: nonempty,
  ...p.s,
  kind: p.executionKind,
  status: p.executionStatus,
});
export const executionIds = z.array(nonempty);
export const taskView = obj({
  task: taskSummary,
  currentStageId: nonempty.nullable(),
  blockers: z.array(blocker),
  activeExecutions: z.array(executionSummary),
});
export const consensusRev = uint.nullable();
export const stageView = obj({
  stageId: p.s.stageId,
  proposer: nonempty,
  contractRev: uint,
  currentSubmissionId: p.u.submissionId.nullable(),
  consensusRev,
  gates: z.array(
    obj({
      gateId: nonempty,
      spec: p.gate,
      status: z.enum(["waiting", "ready", "satisfied", "failed"]),
    }),
  ),
});
export const submissionView = obj({
  submissionId: p.u.submissionId,
  previousSubmissionId: p.u.submissionId.nullable(),
  summary: text,
  status: p.submissionStatus,
  reviews: z.array(
    obj({
      gateId: nonempty,
      outcome: z.enum(["approved", "rejected", "pass", "fail"]),
      summary: text,
    }),
  ),
});

export const binding = obj({
  adapter: nonempty,
  model: nonempty,
  options: p.dict(z.union([text, z.boolean()])),
});
export const policy = {
  concurrency: p.positive,
  defaultBinding: binding.nullable(),
  roleBindings: p.dict(binding),
};
export const policyView = obj({ version: uint, ...policy });
export const adapterView = obj({
  id: nonempty,
  status: p.adapterStatus,
  capabilities: z.array(nonempty),
  models: z.array(obj({ id: nonempty, name: nonempty })).nullable(),
  options: z
    .array(
      z.discriminatedUnion("type", [
        obj({ id: nonempty, type: z.literal("string"), values: z.array(text) }),
        obj({ id: nonempty, type: z.literal("boolean") }),
      ]),
    )
    .nullable(),
  diagnostics: z.array(diagnostic),
});
export const executionView = obj({
  ...executionSummary.shape,
  startedAt: uint.nullable(),
  finishedAt: uint.nullable(),
  result: z.discriminatedUnion("kind", [
    obj({ kind: z.enum(["pending", "completed", "cancelled"]) }),
    obj({ kind: z.literal("check"), outcome: z.enum(["pass", "fail"]) }),
    obj({ kind: z.literal("error"), code: nonempty }),
  ]),
  diagnostics: z.array(diagnostic),
});
const attention = z.discriminatedUnion("kind", [
  obj({
    kind: z.literal("user-review"),
    summary: nonempty,
    ...p.u,
    gateId: nonempty,
  }),
  obj({
    kind: z.literal("andon"),
    summary: nonempty,
    ...p.t,
    andonRev: uint,
    executionIds,
  }),
]);
export const runtimeAttention = obj({
  version: p.snapshotVersion,
  ...p.paged(attention).shape,
});
export const runtimeStatus = obj({
  version: p.snapshotVersion,
  squadStatus: p.squadStatus,
  activeExecutions: uint,
  concurrencyLimit: p.positive,
  blockers: z.array(obj({ kind: blockerCode, count: uint })),
});
