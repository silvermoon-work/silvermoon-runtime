import assert from "node:assert/strict";
import { createClient, ClientError } from "@silvermoon-ai/runtime-client";
import type { Preset, WaitMatch } from "@silvermoon-ai/runtime-client";
import { fixture, limits } from "./runtime.mts";

type Review = Extract<WaitMatch, { condition: "need-user" }>["fact"];
type Confirmation = Pick<
  Review,
  "taskId" | "stageId" | "submissionId" | "gateId"
> &
  (
    | { confirmation: string; kind: "approve" }
    | { confirmation: string; kind: "reject"; reason: string }
  );
const prompt = new TextEncoder().encode("实现");
const input: Preset = {
  manifest: {
    format: 1,
    entries: [
      {
        kind: "role",
        key: "role:dev",
        id: "dev",
        title: "开发",
        description: "",
        promptPath: "prompt.md",
        skills: [],
        files: [{ path: "prompt.md", size: prompt.length }],
      },
      {
        kind: "template",
        key: "template:workflow",
        id: "workflow",
        title: "实现",
        files: [],
        stages: [
          {
            stageId: "implementation",
            proposer: "role:dev",
            contract: { text: "", attachments: [] },
            gates: [{ kind: "review", reviewer: "user" }],
          },
        ],
      },
      {
        kind: "wiki",
        key: "wiki:intro.md",
        path: "intro.md",
        document: "intro.md",
        files: [{ path: "intro.md", size: prompt.length }],
      },
    ],
  },
  files: [
    { kind: "file", key: "role:dev", path: "prompt.md", read: () => [prompt] },
    {
      kind: "file",
      key: "wiki:intro.md",
      path: "intro.md",
      read: () => [prompt],
    },
  ],
};

async function example(confirm: (review: Review) => Confirmation | undefined) {
  const mock = fixture();
  const sdk = createClient({ transport: mock.assistant });
  const imported = await sdk.importPreset({
    target: { kind: "new", name: "示例小队", description: "" },
    preset: input,
    limits,
    prepareSource: mock.prepareSource,
  });
  const squadId = imported.squadId;
  const exported = await sdk.exportPreset({
    squadId,
    selection: [
      { kind: "template", id: "workflow" },
      { kind: "wiki", path: "intro.md" },
    ],
    limits,
    publish: (preset) => {
      assert.equal(preset.manifest.entries.length, 3);
    },
  });
  const { value: page } = await sdk
    .pages(
      "template.list",
      {
        squadId,
        snapshot: { kind: "fixed", bundleCid: exported.bundleCid },
        filter: [],
      },
      { limit: 10 },
    )
    [Symbol.asyncIterator]()
    .next();
  const template = page?.items[0];
  assert.ok(page && template);
  const created = await sdk.call("task.create", {
    squadId,
    generation: page.response.generation,
    identity: { kind: "auto" },
    title: "示例任务",
    description: "",
    priority: "normal",
    workspace: "",
    plan: { kind: "template", ref: template.ref },
    activate: false,
  });
  const taskId = created.value.taskId;
  const active = await sdk.call("task.activate", {
    squadId,
    generation: created.generation,
    taskId,
    plan: { kind: "none" },
  });
  const scope = [{ field: "taskId" as const, value: taskId }];
  const result = await sdk.wait({
    squadId,
    scope,
    conditions: ["need-user", "andon"],
    timeoutMs: 2000,
  });
  assert.equal(result.outcome, "matched");
  const hit = result.matched[0];
  assert.equal(hit?.condition, "need-user");
  const { stageId, submissionId, gateId } = hit.fact;
  const u = { taskId, stageId, submissionId };
  const artifacts = await sdk.collect(
    "artifact.list",
    { squadId, ...u, path: "" },
    { limit: 10 },
  );
  const artifact = artifacts.items.find(({ kind }) => kind === "file");
  assert.ok(artifact);
  const download = await sdk.call("artifact.read", {
    squadId,
    ...u,
    path: artifact.path,
    range: { kind: "all" },
  });
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let content = "";
  for await (const chunk of download.bytes)
    content += decoder.decode(chunk, { stream: true });
  content += decoder.decode();
  const approved = confirm(hit.fact);
  if (
    !approved ||
    approved.taskId !== taskId ||
    approved.stageId !== stageId ||
    approved.submissionId !== submissionId ||
    approved.gateId !== gateId ||
    !approved.confirmation.trim() ||
    (approved.kind === "reject" && !approved.reason.trim())
  ) {
    assert.ok(!mock.trace.includes("task.stage.submission.review"));
    return { artifact: content, outcome: "未确认：不提交评审" };
  }
  const reviewed = await sdk.call("task.stage.submission.review", {
    squadId,
    generation: active.generation,
    ...u,
    gateId,
    reviewAs: { kind: "user", confirmation: approved.confirmation },
    decision:
      approved.kind === "approve"
        ? { kind: "approve", comment: "" }
        : { kind: "reject", reason: approved.reason },
  });
  const followup = await sdk.wait({
    squadId,
    scope,
    conditions: ["andon"],
    timeoutMs: 2000,
  });
  assert.equal(followup.outcome, "matched");
  const andon = followup.matched[0];
  assert.equal(andon?.condition, "andon");
  await sdk.call("task.resolveAndon", {
    squadId,
    generation: reviewed.generation,
    taskId: andon.fact.taskId,
    expectedAndonRev: andon.fact.andonRev,
    reason: "示例中已核对恢复条件",
  });
  assert.equal(mock.listeners(), 0);
  return {
    artifact: content,
    consensusRev: reviewed.value.consensusRev,
    andonRev: andon.fact.andonRev,
  };
}

try {
  console.log(JSON.stringify(await example(() => undefined)));
  console.log(
    JSON.stringify(
      await example((review) => ({
        ...review,
        submissionId: review.submissionId + 1,
        kind: "approve",
        confirmation: "测试确认",
      })),
    ),
  );
  console.log(
    JSON.stringify(
      await example((review) => ({
        ...review,
        kind: "approve",
        confirmation: "仅替身演示：已核对该提交与门禁",
      })),
    ),
  );
} catch (error) {
  if (!(error instanceof ClientError)) throw error;
  console.error(
    JSON.stringify({
      kind: error.kind,
      id: error.id,
      method: error.method,
      commit: error.commit,
    }),
  );
  process.exitCode = 1;
}
