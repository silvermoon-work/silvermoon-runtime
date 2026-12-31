import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { PassThrough, Readable, Writable } from "node:stream";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import { createApplication } from "../../packages/runtime-daemon/dist/application.js";
import { uuidV7 } from "../../packages/runtime-daemon/dist/gateway.js";
import { role, TaskCore, stageAsset } from "./r4-access.mjs";
import { lightCase } from "./r4-runtime.mjs";

const hash = (bytes) => createHash("sha256").update(bytes).digest("hex");
const core = (SilvermoonCore) => ({ abiVersion: "0.2.0", SilvermoonCore });
const stageId = "build";

export async function frozenRework(reviewer) {
  const generation = uuidV7();
  const gate =
    reviewer === "checker"
      ? { id: "quality", kind: "check" }
      : { id: "quality", kind: "review", reviewer };
  const vote = {
    decision: reviewer === "checker" ? "fail" : "reject",
    reason: "Revise the original delivery",
    comment: "Retain the frozen bytes",
  };
  const stage = {
    id: stageId,
    proposer: "dev",
    gates: [gate],
    contractDigest: "frozen-contract",
    contractPath: "contracts/frozen",
    activeSubmissionId: 2,
    consensusRev: null,
    submissions: [
      {
        id: 2,
        artifactDigest: "frozen-later",
        summary: "Second",
        attestations: {},
      },
      {
        id: 1,
        artifactDigest: "frozen-earlier",
        summary: "First",
        attestations: {},
      },
    ],
  };
  const task = {
    id: "work",
    title: "Work",
    description: "Deliver",
    directives: [],
    status: "active",
    priority: "normal",
    rev: 9,
    workspace: "",
    stages: [stage],
  };
  class SnapshotCore {
    async query(query) {
      if (query.type === "squad.get") return { generation };
      assert.deepEqual(query, { type: "task.list" });
      return structuredClone([task]);
    }
  }
  const application = createApplication({ core: core(SnapshotCore) });
  const pending = await application.workerTargets({});
  if (reviewer === "qa") {
    assert.deepEqual(
      pending.map(({ role, assignment }) => [role, assignment]),
      [["qa", { kind: "review", submissionId: 2, gateId: "quality" }]],
    );
  } else {
    assert.deepEqual(pending, []);
  }
  stage.submissions[0].attestations.quality = vote;
  assert.deepEqual(await application.workerTargets({}), []);
  stage.activeSubmissionId = null;
  const [rework, ...others] = await application.workerTargets({});
  assert.deepEqual(others, []);
  assert.equal(rework.role, "dev");
  assert.deepEqual(rework.assignment, {
    kind: "proposal",
    baseSubmissionId: 2,
  });
  assert.deepEqual(rework.context.submission, {
    id: 2,
    digest: "frozen-later",
    summary: "Second",
  });
  assert.deepEqual(rework.context.feedback, [{ gateId: "quality", ...vote }]);
  assert.equal(await application.workerCurrent({}, rework), true);
  stage.submissions[0].artifactDigest = "replaced-delivery";
  assert.equal(await application.workerCurrent({}, rework), false);
}

async function updateState(root, state, changes = []) {
  const { headCid } = await root.content.snapshot();
  const { cid } = await root.uploadFile(Buffer.from(JSON.stringify(state)));
  await root.content.commit({
    expectedHead: headCid,
    changes: [
      ...changes,
      { kind: "bind", path: "/squad.json", cid, expect: { kind: "any" } },
    ],
  });
}

export async function workerDelivery(quarantine) {
  const allowed = new Set();
  const committed = [];
  const prompted = [];
  const exchanges = [];
  const observations = [];
  const confirmations = [];
  const channels = new Set();
  const failure = Promise.withResolvers();
  const failed = failure.promise.catch((error) => ({ error }));
  const marker = { monitorId: randomUUID(), leaseId: randomUUID() };
  let isolated = !quarantine;
  let fixture;
  const modelOptions = [
    {
      id: "model",
      name: "Model",
      category: "model",
      type: "select",
      currentValue: "fixture",
      options: [{ value: "fixture", name: "Fixture" }],
    },
  ];
  const bytes = Buffer.from("controlled delivery\n");
  const sample = Buffer.from("fixture: staged result.md");
  let stagedCid;
  class DeliveryCore extends TaskCore {
    answer(state, query) {
      if (
        query.type === "task.stage.get" ||
        query.type === "task.stage.submission.list"
      ) {
        const stage = state.tasks[query.taskId].stages.find(
          ({ id }) => id === query.stageId,
        );
        assert.ok(stage);
        return query.type === "task.stage.get" ? stage : stage.submissions;
      }
      return super.answer(state, query);
    }

    async batch(args) {
      const {
        operations: [first, ...rest],
        expectedGeneration,
      } = args;
      const action = first.action;
      if (
        ![
          "task.stage.submission.propose",
          "task.stage.submission.review",
        ].includes(action?.type)
      )
        return super.batch(args);
      const state = await this.query({ type: "squad.get" });
      assert.equal(expectedGeneration, state.generation);
      const task = state.tasks[action.taskId];
      const [stage] = task.stages;
      assert.equal(action.stageId, stageId);
      if (action.type === "task.stage.submission.propose") {
        assert.equal(action.expectedTaskRev, task.rev);
        assert.equal(action.summary, "controlled delivery");
        assert.deepEqual(stage.submissions, []);
        const { stream } = await this.root.downloadFile({
          target: { root: null, path: `/${action.artifactPath}/result.md` },
        });
        assert.deepEqual(Buffer.concat(await stream.toArray()), bytes);
        stage.activeSubmissionId = 1;
        stage.submissions.push({
          id: 1,
          status: "active",
          summary: action.summary,
          artifactPath: action.artifactPath,
          artifactDigest: action.artifactDigest,
          attestations: {},
        });
      } else {
        assert.equal(action.submissionId, 1);
        assert.equal(
          action.gateId,
          stage.gates.find(({ reviewer }) => reviewer === "qa").id,
        );
        assert.equal(action.via, "role");
        assert.equal(action.decision, "approve");
        assert.deepEqual(stage.submissions[0].attestations, {});
        stage.submissions[0].attestations[action.gateId] = {
          decision: "approve",
        };
      }
      task.rev++;
      state.rev++;
      await updateState(this.root, state);
      return { answers: rest.map(({ query }) => this.answer(state, query)) };
    }
  }
  await lightCase(
    {
      config: {
        core: core(DeliveryCore),
        runner: true,
        validatePolicy: () => true,
        authorizeSource: (_call, source) =>
          source.kind === "cid" && allowed.has(source.cid),
      },
      admitWorker: () => true,
      wrapHost: (host) => ({
        ...host,
        async draft(base) {
          const draft = await host.draft(base);
          return {
            ...draft,
            client: {
              ...draft.client,
              async downloadCar(input) {
                if (
                  input.target.root !== stagedCid ||
                  input.target.path !== "/"
                )
                  return draft.client.downloadCar(input);
                assert.equal(await draft.candidate(), stagedCid);
                return {
                  rootCid: stagedCid,
                  nodeCid: stagedCid,
                  stream: Readable.from([sample]),
                };
              },
              async uploadCar(input) {
                if (!(input instanceof Readable))
                  return draft.client.uploadCar(input);
                const raw = Buffer.concat(await input.toArray());
                if (!raw.equals(sample)) return draft.client.uploadCar(raw);
                const node = await draft.client.content.inspect({
                  target: { root: stagedCid, path: "/" },
                });
                assert.equal(node.cid, stagedCid);
                return { cid: stagedCid };
              },
            },
          };
        },
      }),
      workerEndpoint: () => "http://127.0.0.1/mcp/worker",
      readExecutionEvidence: async (_location, { launch }) => {
        assert.deepEqual(launch, marker);
        observations.push(isolated);
        return isolated;
      },
      confirmIsolation(id, lease) {
        assert.equal(lease, marker.leaseId);
        confirmations.push(id);
      },
      async startBusiness(squadId, generation, id) {
        const stdout = new PassThrough();
        const stderr = new PassThrough();
        channels.add(stdout);
        let grant;
        if (quarantine && prompted.length === 0)
          await fixture.recordLaunch(
            squadId,
            generation,
            id,
            marker,
            new AbortController().signal,
          );
        const stdin = new Writable({
          write(raw, _encoding, done) {
            const send = async () => {
              const { id: sequence, method, params } = JSON.parse(raw);
              exchanges.push(method);
              const respond = (result) =>
                stdout.write(
                  `${JSON.stringify({ jsonrpc: "2.0", id: sequence, result })}\n`,
                );
              if (method === "initialize") {
                respond({
                  protocolVersion: 1,
                  agentCapabilities: {
                    mcpCapabilities: { http: true },
                    sessionCapabilities: { systemPrompt: {} },
                  },
                });
              } else if (method === "session/new") {
                const header = params.mcpServers[0].headers.find(
                  ({ name }) => name === "Authorization",
                );
                grant = fixture.grants.resolve(header.value);
                assert.equal(grant?.actor, "Worker");
                assert.equal(grant.dispatch.executionId, id);
                const proposal = grant.dispatch.assignment.kind === "proposal";
                fixture.workerTools.discovered(
                  grant,
                  proposal
                    ? ["task.stage.submission.propose", "ipab.stage.put"]
                    : ["task.stage.submission.review"],
                );
                respond({ sessionId: id, configOptions: modelOptions });
              } else {
                assert.equal(method, "session/prompt");
                const prompt = JSON.parse(params.prompt[0].text);
                const { assignment, basis } = prompt;
                prompted.push({
                  taskId: assignment.taskId,
                  kind: assignment.kind,
                  id,
                });
                let reply;
                const scope = { squadId, generation };
                if (assignment.kind === "proposal") {
                  assert.equal(assignment.baseSubmissionId, null);
                  const source = await fixture.workerTools.stage(
                    grant,
                    grant.signal,
                    {
                      path: "result.md",
                      base64: bytes.toString("base64"),
                    },
                  );
                  const args = {
                    ...scope,
                    summary: "controlled delivery",
                    source,
                    expectedTaskRev: basis.taskRev,
                  };
                  const requestId = uuidV7();
                  reply = await fixture.call(
                    grant,
                    "task.stage.submission.propose",
                    args,
                    requestId,
                  );
                  assert.deepEqual(
                    reply.result?.value,
                    { submissionId: 1, status: "pending" },
                    JSON.stringify(reply),
                  );
                  assert.deepEqual(
                    await fixture.call(
                      grant,
                      "task.stage.submission.propose",
                      args,
                      requestId,
                    ),
                    reply,
                  );
                  assert.equal(
                    (
                      await fixture.call(
                        grant,
                        "task.stage.submission.propose",
                        args,
                      )
                    ).error?.data.code,
                    "STALE",
                  );
                } else {
                  assert.equal(assignment.kind, "review");
                  assert.equal(prompt.submission.id, 1);
                  assert.equal(
                    prompt.submission.summary,
                    "controlled delivery",
                  );
                  reply = await fixture.call(
                    grant,
                    "task.stage.submission.review",
                    {
                      ...scope,
                      taskId: assignment.taskId,
                      stageId,
                      submissionId: assignment.submissionId,
                      gateId: assignment.gateId,
                      reviewAs: { kind: "worker" },
                      decision: { kind: "approve", comment: "confirmed" },
                    },
                  );
                  assert.deepEqual(
                    reply.result?.value,
                    { consensusRev: null, submissionStatus: "pending" },
                    JSON.stringify(reply),
                  );
                }
                committed.push({
                  taskId: assignment.taskId,
                  kind: assignment.kind,
                });
                stdout.end();
              }
            };
            Promise.resolve()
              .then(send)
              .then(
                () => done(),
                (error) => {
                  failure.reject(error);
                  stdout.end();
                  done();
                },
              );
          },
        });
        return {
          instance: "ACP delivery channel",
          child: { stdin, stdout, stderr },
          exit: Promise.resolve({ code: 0, signal: null }),
          async stop() {
            stdin.destroy();
            if (!stdout.writableEnded) stdout.end();
            channels.delete(stdout);
            stderr.destroy();
            return "exited";
          },
        };
      },
    },
    async (runtime) => {
      fixture = runtime;
      const {
        create,
        root,
        call,
        clock,
        issue,
        gateway,
        startRunner,
        host,
        reports,
      } = runtime;
      const { squadId, generation } = await create("Worker delivery");
      const sampleDraft = await host.draft(null);
      try {
        const { cid } = await sampleDraft.client.uploadFile(bytes);
        await sampleDraft.client.content.commit({
          expectedHead: await sampleDraft.candidate(),
          changes: [
            {
              path: "/result.md",
              kind: "bind",
              cid,
              expect: { kind: "absent" },
            },
          ],
        });
        stagedCid = await sampleDraft.candidate();
      } finally {
        await sampleDraft.release();
      }
      const grant = issue(
        [squadId],
        [
          "policy.put",
          "role.put",
          "task.create",
          "runtime.subscribe",
          "runtime.attention",
          "execution.list",
          "execution.get",
        ],
      );
      async function send(method, params) {
        const reply = await call(grant, method, { squadId, ...params });
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      }
      await writeFile(
        join(runtime.home, "adapters.json"),
        JSON.stringify({
          version: 1,
          adapters: [
            {
              id: "fixture",
              name: "Fixture",
              command: process.execPath,
              args: [],
              startDir: runtime.home,
            },
          ],
        }),
      );
      await send("policy.put", {
        expectedVersion: 0,
        concurrency: 2,
        defaultBinding: { adapter: "fixture", model: "fixture", options: {} },
        roleBindings: {},
      });
      for (const id of quarantine ? ["dev"] : ["dev", "qa"]) {
        const source = await stageAsset(root, { ...role, id }, [
          ["prompt.md", Buffer.from("body")],
        ]);
        allowed.add(source.cid);
        await send("role.put", { generation, id, expectedRef: null, source });
      }
      const createTask = (taskId, reviewer) =>
        send("task.create", {
          generation,
          title: taskId,
          description: "",
          priority: "normal",
          workspace: "",
          identity: { kind: "specified", taskId },
          plan: {
            kind: "inline",
            stages: [
              {
                stageId,
                proposer: "dev",
                contract: { text: "Build", attachments: [] },
                gates: [
                  ...(reviewer ? [{ kind: "review", reviewer: "qa" }] : []),
                  { kind: "review", reviewer: "user" },
                ],
              },
            ],
          },
          activate: true,
        });
      await createTask("primary", !quarantine);
      const request = checkRequest({
        jsonrpc: "2.0",
        id: uuidV7(clock.now()),
        method: "runtime.subscribe",
        params: { squadId },
      });
      assert.ok(request.ok);
      const feed = await gateway.watch(request.value, grant, grant.signal);
      const page = { limit: 10, cursor: null };
      let next = Promise.withResolvers();
      const unlisten = feed.listen(({ event }) => {
        if (event === "runtime") next.resolve();
      });
      let last = [];
      const timeout = setTimeout(() => {
        failure.reject(
          new Error(
            `Worker terminal state not reached (${quarantine ? "quarantine" : "disconnect"}): ${JSON.stringify({ exchanges, last, observations, reports })}`,
          ),
        );
      }, 4000);
      async function until(predicate) {
        for (;;) {
          const change = next.promise;
          const { items } = await send("execution.list", {
            page,
            scope: [],
            filter: [],
          });
          last = items.map(({ taskId, status }) => ({ taskId, status }));
          if (predicate(items)) return items;
          const outcome = await Promise.race([change, failed]);
          if (outcome) throw outcome.error;
          if (change === next.promise) next = Promise.withResolvers();
        }
      }
      const attention = async () =>
        (await send("runtime.attention", { page, scope: [] })).items.filter(
          ({ kind }) => kind === "andon",
        );
      const stage = async () =>
        new DeliveryCore({
          root: host.reader((await host.pair(squadId)).root),
        }).query({ type: "task.stage.get", taskId: "primary", stageId });
      try {
        startRunner();
        if (!quarantine) {
          const rows = await until(
            (items) =>
              items.filter(({ status }) => status === "finished").length === 2,
          );
          assert.equal(rows.length, 2);
          assert.deepEqual(committed, [
            { taskId: "primary", kind: "proposal" },
            { taskId: "primary", kind: "review" },
          ]);
          assert.deepEqual(
            prompted.map(({ taskId, kind }) => ({ taskId, kind })),
            committed,
          );
          for (const { id } of rows)
            assert.deepEqual(
              (await send("execution.get", { executionId: id })).result,
              { kind: "completed" },
            );
          assert.deepEqual(await attention(), []);
          const saved = await stage();
          assert.equal(saved.consensusRev, null);
          assert.equal(saved.submissions.length, 1);
          assert.deepEqual(saved.submissions[0].attestations, {
            [saved.gates.find(({ reviewer }) => reviewer === "qa").id]: {
              decision: "approve",
            },
          });
        } else {
          const [pending] = await until((rows) =>
            rows.some(({ status }) => status === "cancelling"),
          );
          const lights = await attention();
          assert.deepEqual(
            lights.map(({ executionIds }) => executionIds),
            [[pending.id]],
          );
          const [saved] = (await stage()).submissions;
          await createTask("independent", false);
          const rows = await until((items) =>
            items.some(
              ({ taskId, status }) =>
                taskId === "independent" && status === "finished",
            ),
          );
          assert.equal(
            rows.find(({ id }) => id === pending.id).status,
            "cancelling",
          );
          isolated = true;
          await until((items) =>
            items.some(
              ({ id, status }) => id === pending.id && status === "finished",
            ),
          );
          assert.deepEqual(
            (await send("execution.get", { executionId: pending.id })).result,
            { kind: "completed" },
          );
          assert.deepEqual((await stage()).submissions, [saved]);
          assert.deepEqual(await attention(), lights);
          assert.ok(confirmations.length > 0);
          assert.deepEqual([...new Set(confirmations)], [pending.id]);
          assert.deepEqual(committed, [
            { taskId: "primary", kind: "proposal" },
            { taskId: "independent", kind: "proposal" },
          ]);
        }
        assert.deepEqual(reports, []);
      } finally {
        clearTimeout(timeout);
        unlisten();
        for (const stdout of channels) if (!stdout.writableEnded) stdout.end();
      }
    },
  );
}

export async function checkerResult(mode) {
  const diagnostic = {
    trap: "CHECK_TRAP",
    output: "CHECK_OUTPUT",
    digest: "BINDING_MISMATCH",
  }[mode];
  const verdict = mode === "fail" ? "fail" : "pass";
  const bytes = Buffer.from("frozen submission\n");
  const module = Buffer.from("fixture executable bytes");
  let checkerAsset;
  let artifactAsset;
  const launches = [];
  const signed = [];
  const fixtureErrors = [];
  class DeliveryCore extends TaskCore {
    async batch(args) {
      const { operations, actor, expectedGeneration } = args;
      if (actor?.kind === "check") {
        const state = await this.query({ type: "squad.get" });
        assert.equal(expectedGeneration, state.generation);
        assert.deepEqual(operations, [
          {
            kind: "apply",
            action: {
              type: "task.stage.submission.check",
              taskId: mode,
              stageId,
              submissionId: 1,
              gateId: "quality",
              decision: verdict,
              ...(verdict === "fail" ? { reason: "fixture finding" } : {}),
            },
          },
        ]);
        signed.push(operations[0].action);
        const [stage] = state.tasks[mode].stages;
        const [submission] = stage.submissions;
        assert.deepEqual(submission.attestations, {});
        submission.attestations.quality = { decision: verdict };
        submission.status = verdict === "pass" ? "consensual" : "failed";
        // The Core fixture supplies the resulting state, not the Runtime's decision.
        if (verdict === "pass") stage.consensusRev = state.rev + 1;
        else stage.activeSubmissionId = null;
        await updateState(this.root, state);
        return { answers: [] };
      }
      const result = await super.batch(args);
      if (operations.some(({ action }) => action?.type === "task.activate")) {
        const state = await this.query({ type: "squad.get" });
        const [stage] = state.tasks[mode].stages;
        stage.activeSubmissionId = 1;
        stage.gates = [
          {
            kind: "check",
            id: "quality",
            bundlePath: "checkers/quality/fixed",
            bundleDigest: checkerAsset.cid,
            params: {},
          },
        ];
        stage.submissions = [
          {
            id: 1,
            status: "active",
            artifactPath: "delivery/fixed",
            artifactDigest: artifactAsset.cid,
            summary: "First delivery",
            attestations: {},
          },
        ];
        await updateState(this.root, state, [
          {
            kind: "bind",
            path: "/checkers/quality/fixed",
            cid: checkerAsset.cid,
            expect: { kind: "absent" },
          },
          {
            kind: "bind",
            path: "/delivery/fixed",
            cid: artifactAsset.cid,
            expect: { kind: "absent" },
          },
        ]);
      }
      return result;
    }
  }
  await lightCase(
    {
      config: { core: core(DeliveryCore), runner: true },
      async startBusiness(_scope, _generation, id, keys) {
        assert.deepEqual(keys, []);
        launches.push(id);
        const stdout = new PassThrough();
        const stderr = new PassThrough();
        const exit = Promise.withResolvers();
        const stdin = new Writable({
          write(raw, _encoding, done) {
            try {
              const request = JSON.parse(raw);
              const input = JSON.parse(request.input);
              assert.equal(request.module, module.toString("base64"));
              assert.deepEqual(input.parameters, {});
              assert.deepEqual(input.files, [
                {
                  path: "asset.json",
                  base64: Buffer.from(
                    JSON.stringify({ kind: "fixture" }),
                  ).toString("base64"),
                },
                { path: "readme.md", base64: bytes.toString("base64") },
              ]);
              const expectedDigest = hash(
                JSON.stringify(
                  input.files.map(({ path, base64 }) => [
                    path,
                    hash(Buffer.from(base64, "base64")),
                  ]),
                ),
              );
              assert.deepEqual(input.binding, {
                executionId: id,
                gateId: "quality",
                submissionId: 1,
                artifactDigest: expectedDigest,
              });
              const response = {
                version: 1,
                binding:
                  mode === "digest"
                    ? { ...input.binding, artifactDigest: "wrong-artifact" }
                    : input.binding,
                verdict,
                reason: verdict === "fail" ? "fixture finding" : null,
                evidence: [{ path: "readme.md", line: 1, rule: "fixture" }],
              };
              stdout.end(mode === "output" ? "{}" : JSON.stringify(response));
              exit.resolve({ code: mode === "trap" ? 22 : 0, signal: null });
              done();
            } catch (error) {
              fixtureErrors.push(error);
              stdout.end();
              exit.resolve({ code: 1, signal: null });
              done();
            }
          },
        });
        return {
          instance: "checker-fixture",
          child: { stdin, stdout, stderr },
          exit: exit.promise,
          async stop() {
            stderr.destroy();
            return "exited";
          },
        };
      },
    },
    async ({
      create,
      root,
      call,
      clock,
      issue,
      gateway,
      startRunner,
      host,
      reports,
    }) => {
      checkerAsset = await stageAsset(
        root,
        {
          kind: "checker",
          id: "quality",
          entry: "check.wasm",
          parameters: [],
          files: [{ path: "check.wasm", size: module.length }],
        },
        [["check.wasm", module]],
      );
      artifactAsset = await stageAsset(root, { kind: "fixture" }, [
        ["readme.md", bytes],
      ]);
      const { squadId, generation } = await create("Checker delivery");
      const grant = issue(
        [squadId],
        [
          "task.create",
          "runtime.subscribe",
          "runtime.attention",
          "execution.list",
          "execution.get",
        ],
      );
      const page = { limit: 10, cursor: null };
      async function send(method, params) {
        const reply = await call(grant, method, { squadId, ...params });
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      }
      await send("task.create", {
        generation,
        title: mode,
        description: "",
        priority: "normal",
        workspace: "",
        identity: { kind: "specified", taskId: mode },
        plan: {
          kind: "inline",
          stages: [
            {
              stageId,
              proposer: "dev",
              contract: { text: "Build", attachments: [] },
              gates: [],
            },
          ],
        },
        activate: true,
      });
      const request = checkRequest({
        jsonrpc: "2.0",
        id: uuidV7(clock.now()),
        method: "runtime.subscribe",
        params: { squadId },
      });
      assert.ok(request.ok);
      const feed = await gateway.watch(request.value, grant, grant.signal);
      let next = Promise.withResolvers();
      const expiry = setTimeout(
        () => next.reject(new Error(`Checker did not settle: ${mode}`)),
        3500,
      );
      const unlisten = feed.listen(({ event }) => {
        if (event === "runtime") next.resolve();
      });
      try {
        startRunner();
        const list = () =>
          send("execution.list", {
            page,
            scope: [],
            filter: [{ field: "kind", value: "check" }],
          });
        let rows;
        do {
          const change = next.promise;
          rows = (await list()).items;
          if (rows.some(({ status }) => status === "finished")) break;
          await change;
          if (next.promise === change) next = Promise.withResolvers();
        } while (true);
        assert.deepEqual(
          rows.map(({ id }) => id),
          launches,
        );
        assert.deepEqual(fixtureErrors, []);
        assert.equal(launches.length, 1);
        const result = await send("execution.get", {
          executionId: launches[0],
        });
        assert.deepEqual(
          result.result,
          diagnostic
            ? { kind: "error", code: diagnostic }
            : { kind: "check", outcome: verdict },
        );
        const reader = host.reader((await host.pair(squadId)).root);
        const state = await new DeliveryCore({ root: reader }).query({
          type: "task.get",
          taskId: mode,
        });
        assert.deepEqual(
          state.stages[0].submissions[0].attestations,
          diagnostic ? {} : { quality: { decision: verdict } },
        );
        assert.equal(signed.length, diagnostic ? 0 : 1);
        if (diagnostic) {
          const attention = await send("runtime.attention", {
            page,
            scope: [],
          });
          assert.deepEqual(
            attention.items
              .filter(({ kind }) => kind === "andon")
              .map(({ executionIds }) => executionIds),
            [launches],
          );
        }
        assert.deepEqual(reports, []);
      } finally {
        clearTimeout(expiry);
        unlisten();
      }
    },
  );
}
