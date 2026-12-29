import { z } from "zod";

export const obj = z.strictObject;
export const text = z.string();
export const nonempty = text.refine((value) => value.trim().length > 0);
export const uint = z.int().nonnegative();
export const positive = z.int().positive();
export const uuid = z.uuidv7();
export const cid = nonempty;
export const generation = uuid;
export const relative = text.refine(
  (value) =>
    !/^[a-z]:|[\\\0]/i.test(value) &&
    value
      .split("/")
      .every((part) => part !== "" && part !== "." && part !== ".."),
);
export const directory = z.union([z.literal(""), relative]);
export const tagId = relative.refine(
  (value) =>
    !/[<>:"/|?*\x00-\x1f]/.test(value) &&
    !/[. ]$/.test(value) &&
    !/^(?:con|prn|aux|nul|com[1-9\u00b9\u00b2\u00b3]|lpt[1-9\u00b9\u00b2\u00b3]) *(?:\.|$)/i.test(
      value,
    ),
);
export const reference = <K extends string>(kind: K) =>
  text
    .refine(
      (value) =>
        value.startsWith(`${kind}:`) &&
        value.slice(kind.length + 1).trim() !== "",
    )
    .brand<K>();
export const roleRef = reference("role");
export const templateRef = reference("template");
export const checkerRef = reference("checker");
export const wikiRef = reference("wiki");
export const t = { taskId: nonempty };
export const s = { ...t, stageId: nonempty };
export const u = { ...s, submissionId: positive };
export const route = { squadId: uuid };
export const observed = { ...route, generation };
export const coreVersion = { generation, rev: uint };
export const extensionVersion = { generation, bundleCid: cid };
export const snapshotVersion = obj({
  bundleCid: cid,
  runtimeId: nonempty,
  executionRev: uint,
});
export const change = obj(coreVersion);
export const extensionChange = obj(extensionVersion);
export const core = <S extends z.ZodType>(value: S) =>
  obj({ ...coreVersion, value });
export const extension = <S extends z.ZodType>(value: S) =>
  obj({ ...extensionVersion, value });
export const cursor = nonempty.nullable();
export const page = obj({ limit: positive, cursor });
export const paged = <S extends z.ZodType>(item: S) =>
  obj({ items: z.array(item), next: cursor });
export const unique = <T>(values: readonly T[]) =>
  new Set(values).size === values.length;
export const options = z.array(text).min(1).refine(unique);
export const priority = z.enum(["urgent", "high", "normal", "low"]);
export const status = z.enum(["backlog", "active", "completed", "closed"]);
export const terminal = z.enum(["completed", "closed"]);
export const submissionStatus = z.enum([
  "pending",
  "approved",
  "rejected",
  "invalidated",
]);
export const executionKind = z.enum(["worker", "check"]);
export const executionStatus = z.enum([
  "starting",
  "running",
  "cancelling",
  "finished",
]);
export const squadStatus = z.enum(["idle", "working", "blocked", "degraded"]);
export const adapterStatus = z.enum(["unprobed", "available", "unavailable"]);
export const flag = z.boolean();
export const reason = { reason: nonempty };
export const snapshot = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("latest") }),
  obj({ kind: z.literal("fixed"), bundleCid: cid }),
]);
export const source = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("cid"), cid }),
  obj({
    kind: z.literal("ipab"),
    path: text.refine(
      (value) =>
        value.startsWith("/") && directory.safeParse(value.slice(1)).success,
    ),
  }),
]);
export const range = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("all") }),
  obj({ kind: z.literal("bytes"), offset: uint, length: positive }).refine(
    ({ offset, length }) => Number.isSafeInteger(offset + length),
    { path: ["length"] },
  ),
]);
export const info = obj({ kind: z.literal("info") });
export const resourceRead = z.discriminatedUnion("kind", [
  info,
  obj({ kind: z.literal("file"), path: relative }),
]);
export const scalar = z.union([text, z.number(), flag]);
export const dict = <S extends z.ZodType>(value: S) =>
  z.record(
    nonempty.refine(
      (key) => !["__proto__", "constructor", "prototype"].includes(key),
    ),
    value,
  );
export const contract = obj({ text, attachments: z.array(source) });
export const gate = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("review"), reviewer: nonempty }),
  obj({ kind: z.literal("check"), checkerRef, params: dict(scalar) }),
  obj({
    kind: z.literal("dependency"),
    ...t,
    statuses: z.array(terminal).min(1).refine(unique),
  }),
]);
export const stage = {
  stageId: s.stageId,
  proposer: nonempty,
  contract,
  gates: z.array(gate),
};
export const stages = z
  .array(obj(stage))
  .min(1)
  .refine((items) => unique(items.map((item) => item.stageId)));
export const plan = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("none") }),
  obj({ kind: z.literal("template"), ref: templateRef }),
  obj({ kind: z.literal("inline"), stages }),
]);
export const identity = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("auto") }),
  obj({ kind: z.literal("specified"), ...t }),
]);
export const resolution = z.discriminatedUnion("kind", [
  obj({ kind: z.enum(["resolved-in", "duplicate-to"]), refTaskId: nonempty }),
  obj({ kind: z.enum(["wont-fix", "obsolete"]) }),
]);
export const position = z.discriminatedUnion("kind", [
  obj({ kind: z.enum(["start", "end"]) }),
  obj({ kind: z.enum(["before", "after"]), stageId: s.stageId }),
]);
export const base = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("previous") }),
  obj({ kind: z.literal("specified"), fromSubmissionId: u.submissionId }),
]);
export const decision = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("approve"), comment: text }),
  obj({ kind: z.literal("reject"), ...reason }),
]);
export const reviewAs = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("worker") }),
  obj({ kind: z.literal("user"), confirmation: nonempty }),
]);

const identifiedTarget = z.enum(["task", "role", "template", "checker"]);
export const targetKind = z.enum([...identifiedTarget.options, "wiki"]);
export const target = z.discriminatedUnion("kind", [
  obj({ kind: identifiedTarget, id: nonempty }),
  obj({ kind: z.literal("wiki"), path: relative }),
]);
export const tagValue = z.union([text, z.number(), z.literal(true)]);
export const tagType = z.enum(["flag", "string", "number", "enum", "date"]);
export const tagShape = {
  type: tagType,
  description: text,
  options: z.array(text),
};
export const validOptions = ({
  type,
  options: values,
}: z.infer<z.ZodObject<typeof tagShape>>) =>
  type === "enum" ? options.safeParse(values).success : values.length === 0;
export const tagDefinition = obj({ id: tagId, ...tagShape }).refine(
  validOptions,
  { path: ["options"] },
);
export const tagFilter = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("present"), tagId }),
  obj({ kind: z.literal("equals"), tagId, value: tagValue }),
]);
export const field = <K extends string, S extends z.ZodType>(
  key: K,
  value: S,
) => obj({ field: z.literal(key), value });
export const tagOnly = z.array(field("tag", tagFilter));
export const scope = z.array(
  z.discriminatedUnion("field", [
    field("taskId", t.taskId),
    field("tag", tagFilter),
    field("workspace", text),
  ]),
);
export const taskFilter = z.array(
  z.discriminatedUnion("field", [
    field("status", status),
    field("priority", priority),
    field("blocked", flag),
  ]),
);
export const executionFilter = z.array(
  z.discriminatedUnion("field", [
    field("kind", executionKind),
    field("status", executionStatus),
  ]),
);
export const bindingFilter = z.array(
  z.discriminatedUnion("field", [
    field("kind", targetKind),
    field("value", tagValue),
  ]),
);
export const tagChanges = z
  .array(
    z.discriminatedUnion("field", [
      field("description", text),
      field("options", options),
    ]),
  )
  .min(1)
  .refine((items) => unique(items.map((item) => item.field)));
export const query = z.discriminatedUnion("kind", [
  obj({ kind: z.literal("definitions") }),
  obj({ kind: z.literal("target"), target }),
]);
