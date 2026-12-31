import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { PassThrough, Writable } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import { role, stageAsset, TaskCore } from "./r4-access.mjs";
import { withMemoryStaging } from "./r4-memory.mjs";
import { lightCase, openLightRuntime } from "./r4-runtime.mjs";

const taskId = "work";
const dependentId = "after-review";
const stageId = "build";
const checkReason = "Checker requested revision";
const qaReason = "QA requested revision";
const userReason = "User requested revision";
const page = { limit: 20, cursor: null };
const moduleBytes = Buffer.from("controlled Checker module bytes");
const summary = (id) => `delivery ${id}`;
const artifact = (id) => Buffer.from(`revision ${id}\n`);
const modelOptions = (currentValue) => [
  {
    id: "vendor-model",
    name: "Model",
    category: "model",
    type: "select",
    currentValue,
    options: ["model-a", "model-b"].map((value) => ({ value, name: value })),
  },
];

export async function frozenRework(mode) {
  assert.ok(["checker", "reviews", "approved-dependency"].includes(mode));
  const checking = mode === "checker";
  const dependent = mode === "approved-dependency";
  const deliveryCount = dependent ? 1 : checking ? 2 : 3;
  const allowed = new Set();
  const deliveries = new Map();
  const actions = [];
  const setups = [];
  const prompts = [];
  const checks = [];
  const models = [];
  const failures = [];
  const resumeFirst = Promise.withResolvers();
  let runtime;
  let reopenedReads;
  let firstRoleCid;
  let replacementRoleCid;

  // Only persist Core's side of the submitted actions. The real Application
  // chooses the next target and basis from these states; the port never enqueues it.
  class ReworkCore extends TaskCore {
    answer(state, query) {
      if (query.type === "task.list" && reopenedReads !== undefined)
        reopenedReads++;
      if (query.type === "bulletin.list") return state.bulletins ?? [];
      if (query.type === "task.stage.get")
        return state.tasks[query.taskId].stages[0];
      if (query.type === "task.stage.submission.list")
        return state.tasks[query.taskId].stages[0].submissions;
      return super.answer(state, query);
    }

    async batch(args) {
      const {
        operations: [first, ...rest],
        expectedGeneration,
        actor,
      } = args;
      const action = first.action;
      if (!/^(?:bulletin\.|task\.stage\.submission\.)/.test(action?.type ?? ""))
        return super.batch(args);
      const state = await this.query({ type: "squad.get" });
      assert.equal(expectedGeneration, state.generation);
      const task = state.tasks?.[action.taskId];
      if (action.type === "bulletin.post") {
        assert.equal(actor.kind, "assistant");
        (state.bulletins ??= []).push({
          id: `bulletin-${state.rev + 1}`,
          text: action.text,
        });
      } else if (action.type === "bulletin.remove") {
        assert.equal(actor.kind, "assistant");
        assert.ok(state.bulletins.some(({ id }) => id === action.bulletinId));
        state.bulletins = state.bulletins.filter(
          ({ id }) => id !== action.bulletinId,
        );
      } else {
        assert.ok(
          action.taskId === taskId ||
            (dependent && action.taskId === dependentId),
        );
        assert.equal(action.stageId, stageId);
        const [stage] = task.stages;
        if (action.type === "task.stage.submission.propose") {
          assert.equal(actor.kind, "worker");
          assert.equal(task.rev, action.expectedTaskRev);
          assert.equal(stage.activeSubmissionId, null);
          const previous = stage.submissions.at(-1)?.id ?? null;
          const id = (previous ?? 0) + 1;
          const sample = action.taskId === dependentId ? 0 : id;
          assert.equal(action.artifactDigest, deliveries.get(sample));
          assert.equal(action.summary, summary(sample));
          const { stream } = await this.root.downloadFile({
            target: { root: null, path: `/${action.artifactPath}/result.md` },
          });
          assert.deepEqual(
            Buffer.concat(await stream.toArray()),
            artifact(sample),
          );
          const onlyDependencies = stage.gates.every(
            ({ kind }) => kind === "ledger",
          );
          stage.submissions.push({
            id,
            prevSubmissionId: previous,
            status: onlyDependencies ? "consensual" : "active",
            artifactDigest: action.artifactDigest,
            artifactPath: action.artifactPath,
            summary: action.summary,
            attestations: {},
          });
          stage.activeSubmissionId = id;
          if (onlyDependencies) {
            stage.consensusRev = state.rev + 1;
            task.status = "completed";
          }
          actions.push(["proposal", sample]);
        } else {
          const sub = stage.submissions.find(
            ({ id }) => id === action.submissionId,
          );
          assert.equal(stage.activeSubmissionId, sub.id);
          const gate = stage.gates.find(({ id }) => id === action.gateId);
          assert.ok(
            !Object.hasOwn(sub.attestations, gate.id),
            "gate signed twice",
          );
          if (action.type === "task.stage.submission.check") {
            assert.equal(actor.kind, "check");
            assert.equal(gate.kind, "check");
            actions.push(["check", sub.id, action.decision]);
          } else {
            assert.equal(action.type, "task.stage.submission.review");
            assert.equal(gate.kind, "review");
            assert.equal(
              action.via,
              gate.reviewer === "user" ? "user-proxy" : "role",
            );
            assert.equal(
              actor.kind,
              gate.reviewer === "user" ? "assistant" : "worker",
            );
            if (gate.reviewer === "user")
              assert.equal(action.confirmation, "confirmed by the user");
            actions.push([gate.reviewer, sub.id, action.decision]);
          }
          sub.attestations[gate.id] = {
            decision: action.decision,
            ...(action.reason === undefined ? {} : { reason: action.reason }),
            ...(action.comment === undefined
              ? {}
              : { comment: action.comment }),
          };
          if (["reject", "fail"].includes(action.decision)) {
            sub.status = "failed";
            stage.activeSubmissionId = null;
          } else if (
            stage.gates.every(
              ({ kind, id }) =>
                kind === "ledger" || Object.hasOwn(sub.attestations, id),
            )
          ) {
            sub.status = "consensual";
            stage.consensusRev = state.rev + 1;
            task.status = "completed";
          }
        }
        task.rev++;
      }
      state.rev++;
      const snapshot = await this.root.content.snapshot();
      const { cid } = await this.root.uploadFile(
        Buffer.from(JSON.stringify(state)),
      );
      await this.root.content.commit({
        expectedHead: snapshot.headCid,
        changes: [
          { path: "/squad.json", kind: "bind", cid, expect: { kind: "any" } },
        ],
      });
      return { answers: rest.map(({ query }) => this.answer(state, query)) };
    }
  }

  const options = {
    config: {
      core: { abiVersion: "0.2.0", SilvermoonCore: ReworkCore },
      runner: true,
      validatePolicy: () => true,
      authorizeSource: (_call, source) =>
        source.kind === "cid" && allowed.has(source.cid),
    },
    admitWorker: () => true,
    workerEndpoint: () => "http://127.0.0.1/mcp/worker",
    wrapHost: (host) =>
      withMemoryStaging(host, (cid) => [...deliveries.values()].includes(cid)),
    async startBusiness(squadId, generation, id, keys) {
      const stdout = new PassThrough();
      const stderr = new PassThrough();
      let grant;
      const stdin = new Writable({
        write(raw, _encoding, done) {
          async function receive() {
            const message = JSON.parse(raw);
            if (keys.length === 0) {
              const { binding, files, parameters } = JSON.parse(message.input);
              assert.equal(message.module, moduleBytes.toString("base64"));
              assert.deepEqual(parameters, {});
              assert.equal(binding.executionId, id);
              const sub = binding.submissionId;
              assert.deepEqual(files, [
                { path: "result.md", base64: artifact(sub).toString("base64") },
              ]);
              checks.push({ id, sub });
              stdout.end(
                JSON.stringify({
                  version: 1,
                  binding,
                  verdict: checking && sub === 1 ? "fail" : "pass",
                  reason: checking && sub === 1 ? checkReason : null,
                  evidence: [{ path: "result.md", line: 1, rule: "fixture" }],
                }),
              );
              return;
            }
            const { id: sequence, method, params } = message;
            if (method === "session/cancel") return;
            const respond = (result) =>
              stdout.write(
                `${JSON.stringify({ jsonrpc: "2.0", id: sequence, result })}\n`,
              );
            if (method === "initialize") {
              respond({
                protocolVersion: 1,
                agentCapabilities: {
                  loadSession: checking,
                  mcpCapabilities: { http: true },
                  sessionCapabilities: { systemPrompt: {} },
                },
              });
              return;
            }
            if (method === "session/new" || method === "session/load") {
              grant = runtime.grants.resolve(
                params.mcpServers[0].headers.find(
                  ({ name }) => name === "Authorization",
                ).value,
              );
              assert.equal(grant?.actor, "Worker");
              assert.equal(grant.dispatch.executionId, id);
              const { role, assignment } = grant.dispatch;
              const sessionId = params.sessionId ?? id;
              setups.push({
                method,
                role,
                sessionId,
                prompt: params.systemPrompt.content[0].text,
              });
              runtime.workerTools.discovered(
                grant,
                assignment.kind === "proposal"
                  ? ["task.stage.submission.propose", "ipab.stage.put"]
                  : ["task.stage.submission.review"],
              );
              respond({ sessionId, configOptions: modelOptions("model-a") });
              return;
            }
            if (method === "session/set_config_option") {
              models.push([
                grant.dispatch.role,
                params.configId,
                params.value,
                params.type ?? null,
              ]);
              respond({ configOptions: modelOptions(params.value) });
              return;
            }
            assert.equal(method, "session/prompt");
            const prompt = JSON.parse(params.prompt[0].text);
            prompts.push(prompt);
            const { assignment, basis } = prompt;
            const scope = { squadId, generation };
            const worker = async (method, params) => {
              const reply = await runtime.call(grant, method, {
                ...scope,
                ...params,
              });
              assert.ok(reply.result, JSON.stringify(reply));
              return reply.result.value;
            };
            if (assignment.kind === "proposal") {
              const sub = (assignment.baseSubmissionId ?? 0) + 1;
              const sample = assignment.taskId === dependentId ? 0 : sub;
              if (checking && sub === 1) {
                await resumeFirst.promise;
              }
              const source = await runtime.workerTools.stage(
                grant,
                grant.signal,
                {
                  path: "result.md",
                  base64: artifact(sample).toString("base64"),
                },
              );
              assert.ok(![...deliveries.values()].includes(source.cid));
              deliveries.set(sample, source.cid);
              assert.deepEqual(
                await worker("task.stage.submission.propose", {
                  summary: summary(sample),
                  source,
                  expectedTaskRev: basis.taskRev,
                }),
                {
                  submissionId: sub,
                  status: sample === 0 ? "approved" : "pending",
                },
              );
            } else {
              assert.equal(assignment.kind, "review");
              const sub = assignment.submissionId;
              assert.deepEqual(
                await worker("task.stage.submission.review", {
                  taskId,
                  stageId,
                  submissionId: sub,
                  gateId: assignment.gateId,
                  reviewAs: { kind: "worker" },
                  decision:
                    !dependent && sub === 1
                      ? { kind: "reject", reason: qaReason }
                      : { kind: "approve", comment: "QA confirmed" },
                }),
                {
                  consensusRev: null,
                  submissionStatus:
                    !dependent && sub === 1 ? "rejected" : "pending",
                },
              );
            }
            if (dependent) stdout.end();
            else respond({ stopReason: "end_turn" });
          }
          Promise.resolve()
            .then(receive)
            .then(
              () => done(),
              (error) => {
                failures.push(error);
                stdout.end();
                done();
              },
            );
        },
      });
      return {
        instance: "in-memory business channel",
        child: { stdin, stdout, stderr },
        exit: Promise.resolve({ code: 0, signal: null }),
        async stop() {
          stdin.destroy();
          stdout.end();
          stderr.destroy();
          return "exited";
        },
      };
    },
  };
  await lightCase(options, async (fixture) => {
    runtime = fixture;
    const { home, host, root, reports } = fixture;
    await writeFile(
      join(home, "adapters.json"),
      JSON.stringify({
        version: 1,
        adapters: [
          {
            id: "fixture",
            name: "Fixture",
            command: process.execPath,
            args: [],
            startDir: home,
          },
        ],
      }),
    );
    const { squadId, generation } = await fixture.create("Automatic rework");
    const methods = [
      "role.put",
      "checker.put",
      "policy.put",
      "bulletin.post",
      "bulletin.remove",
      "task.create",
      "task.stage.list",
      "task.stage.submission.list",
      "task.stage.submission.review",
      "runtime.attention",
      "execution.list",
      "execution.get",
    ];
    let grant = fixture.issue([squadId], methods);
    const send = async (method, params) => {
      const reply = await runtime.call(grant, method, { squadId, ...params });
      assert.ok(reply.result, JSON.stringify(reply));
      return reply.result;
    };
    const putRole = async (id, body, expectedRef) => {
      const prompt = Buffer.from(body);
      const source = await stageAsset(
        root,
        {
          ...role,
          id,
          key: `role:${id}`,
          files: [{ path: "prompt.md", size: prompt.length }],
        },
        [["prompt.md", prompt]],
      );
      allowed.add(source.cid);
      return (await send("role.put", { generation, id, source, expectedRef }))
        .value;
    };
    const firstRef = await putRole("dev", "initial developer prompt", null);
    firstRoleCid = firstRef.split(".").at(-1);
    let checkerRef;
    let bulletinId;
    if (!checking) await putRole("qa", "QA prompt", null);
    if (checking || dependent) {
      const source = await stageAsset(
        root,
        {
          key: "checker:quality",
          kind: "checker",
          id: "quality",
          title: "Quality",
          entry: "check.wasm",
          parameters: [],
          files: [{ path: "check.wasm", size: moduleBytes.length }],
        },
        [["check.wasm", moduleBytes]],
      );
      allowed.add(source.cid);
      checkerRef = (
        await send("checker.put", {
          generation,
          id: "quality",
          source,
          expectedRef: null,
        })
      ).value;
      if (checking)
        ({ bulletinId } = (
          await send("bulletin.post", { generation, text: "initial bulletin" })
        ).value);
    }
    await send("policy.put", {
      expectedVersion: 0,
      concurrency: 1,
      defaultBinding: { adapter: "fixture", model: "model-a", options: {} },
      roleBindings: checking
        ? {}
        : { qa: { adapter: "fixture", model: "model-b", options: {} } },
    });
    const createTask = (id, gates) =>
      send("task.create", {
        generation,
        title: id,
        description: "",
        priority: "normal",
        workspace: "",
        identity: { kind: "specified", taskId: id },
        plan: {
          kind: "inline",
          stages: [
            {
              stageId,
              proposer: "dev",
              contract: { text: "Build", attachments: [] },
              gates,
            },
          ],
        },
        activate: true,
      });
    await createTask(taskId, [
      ...(checking || dependent
        ? [{ kind: "check", checkerRef, params: {} }]
        : []),
      ...(!checking ? [{ kind: "review", reviewer: "qa" }] : []),
      { kind: "review", reviewer: "user" },
    ]);
    if (dependent)
      await createTask(dependentId, [
        { kind: "dependency", taskId, statuses: ["completed"] },
      ]);
    const list = async () =>
      (await send("execution.list", { page, scope: [], filter: [] })).items;
    const attention = async () =>
      (await send("runtime.attention", { page, scope: [] })).items.filter(
        ({ kind }) => kind === "andon",
      );
    const stage = async () =>
      (await send("task.stage.list", { taskId })).value[0];
    const submissions = async () =>
      (
        await send("task.stage.submission.list", { taskId, stageId, page })
      ).value.items.sort((a, b) => a.submissionId - b.submissionId);
    const review = (sub, gate, decision) =>
      send("task.stage.submission.review", {
        generation,
        taskId,
        stageId,
        submissionId: sub,
        gateId: gate,
        reviewAs: { kind: "user", confirmation: "confirmed by the user" },
        decision,
      });
    const deadline = AbortSignal.timeout(4500);
    const waitFor = async (predicate) => {
      for (;;) {
        if (failures.length) throw failures[0];
        const outcome = await predicate();
        if (outcome) return outcome;
        await delay(15, undefined, { signal: deadline });
      }
    };
    const finished = (count) =>
      waitFor(async () => {
        const items = await list();
        assert.ok(items.length <= count, JSON.stringify(items));
        assert.deepEqual(await attention(), []);
        if (
          items.length === count &&
          items.every(({ status }) => status === "finished")
        )
          return items;
      });
    const executionResult = async (id) =>
      (await send("execution.get", { executionId: id })).result;
    async function verifyReopen(rows, snapshot) {
      const terminal = await snapshot();
      const businessCounts = [
        actions.length,
        setups.length,
        prompts.length,
        checks.length,
        models.length,
      ];
      await fixture.close();
      runtime = await openLightRuntime({
        ...options,
        home,
        clock: fixture.clock,
        openHost: async () => options.wrapHost(host),
        report: (code) => reports.push(code),
        config: { ...options.config, initialize: false },
      });
      try {
        assert.notEqual(runtime.bootId, fixture.bootId);
        grant = runtime.grants.issue({
          actor: "Assistant",
          principalId: "assistant",
          squadIds: [squadId],
          methods,
          expiresAt: fixture.clock.now() + 60_000,
        }).grant;
        reopenedReads = 0;
        runtime.startRunner();
        await waitFor(() => reopenedReads >= 2);
        assert.deepEqual(await list(), rows);
        assert.deepEqual(await attention(), []);
        assert.deepEqual(await snapshot(), terminal);
        assert.deepEqual(
          [
            actions.length,
            setups.length,
            prompts.length,
            checks.length,
            models.length,
          ],
          businessCounts,
        );
      } finally {
        await runtime.close();
      }
      assert.deepEqual(reports, []);
    }
    const snapshot = async () => ({
      stage: await stage(),
      submissions: await submissions(),
      pair: await host.pair(squadId),
    });
    runtime.startRunner();
    try {
      if (dependent) {
        const primary = await finished(3);
        assert.ok(primary.every((row) => row.taskId === taskId));
        const workers = primary.filter(({ kind }) => kind === "worker");
        assert.equal(workers.length, 2);
        for (const { id } of workers)
          assert.deepEqual(await executionResult(id), { kind: "completed" });
        const [check] = checks;
        assert.equal(checks.length, 1);
        assert.deepEqual(await executionResult(check.id), {
          kind: "check",
          outcome: "pass",
        });
        assert.equal((await submissions()).length, 1);
        const pending = await stage();
        assert.equal(pending.consensusRev, null);
        const user = pending.gates.find(({ spec }) => spec.reviewer === "user");
        assert.equal(user.status, "ready");
        assert.equal(
          pending.gates.filter(({ status }) => status === "satisfied").length,
          2,
        );
        assert.deepEqual(
          setups.map(({ method }) => method),
          ["session/new", "session/new"],
        );
        assert.deepEqual(
          actions.filter(([kind]) => kind !== "check"),
          [
            ["proposal", 1],
            ["qa", 1, "approve"],
          ],
        );
        const approved = (
          await review(pending.currentSubmissionId, user.gateId, {
            kind: "approve",
            comment: "confirmed",
          })
        ).value;
        assert.ok(approved.consensusRev);
        const terminal = await waitFor(async () => {
          const items = await list();
          const released = items.filter(({ taskId }) => taskId === dependentId);
          assert.ok(released.length <= 1);
          assert.deepEqual(
            items.filter(({ taskId: id }) => id === taskId),
            primary,
          );
          if (released[0]?.status === "finished") return items;
        });
        const released = terminal.filter(
          ({ taskId }) => taskId === dependentId,
        );
        assert.deepEqual(await executionResult(released[0].id), {
          kind: "completed",
        });
        assert.deepEqual(models, [["qa", "vendor-model", "model-b", null]]);
        await verifyReopen(terminal, snapshot);
        return;
      }
      if (checking) {
        await waitFor(() => prompts.length === 1);
        const replaced = await putRole(
          "dev",
          "replacement developer prompt",
          firstRef,
        );
        replacementRoleCid = replaced.split(".").at(-1);
        assert.notEqual(firstRoleCid, replacementRoleCid);
        await send("bulletin.remove", { generation, bulletinId });
        await send("bulletin.post", {
          generation,
          text: "replacement bulletin",
        });
        resumeFirst.resolve();
      } else {
        await finished(4);
        const ready = await stage();
        const user = ready.gates.find(({ spec }) => spec.reviewer === "user");
        assert.equal(ready.currentSubmissionId, 2);
        assert.equal(user.status, "ready");
        assert.deepEqual(
          (await review(2, user.gateId, { kind: "reject", reason: userReason }))
            .value,
          {
            consensusRev: null,
            submissionStatus: "rejected",
          },
        );
      }
      const rows = await finished(checking ? 4 : 6);
      assert.deepEqual(failures, []);
      assert.ok(
        rows.every((row) => row.taskId === taskId && row.stageId === stageId),
      );
      const workerRows = rows.filter(({ kind }) => kind === "worker");
      assert.deepEqual(
        workerRows.map(({ id }) => id).sort(),
        prompts.map(({ executionId }) => executionId).sort(),
      );
      for (const { id } of workerRows)
        assert.deepEqual(
          (await send("execution.get", { executionId: id })).result,
          { kind: "completed" },
        );
      assert.deepEqual(
        checks.map(({ sub }) => sub),
        checking ? [1, 2] : [],
      );
      for (const { id, sub } of checks)
        assert.deepEqual(
          (await send("execution.get", { executionId: id })).result,
          { kind: "check", outcome: sub === 1 ? "fail" : "pass" },
        );
      const pending = await stage();
      const user = pending.gates.find(({ spec }) => spec.reviewer === "user");
      const firstGate = pending.gates.find(
        ({ gateId }) => gateId !== user.gateId,
      );
      assert.equal(pending.currentSubmissionId, deliveryCount);
      assert.equal(pending.consensusRev, null);
      assert.equal(user.status, "ready");
      assert.equal(firstGate.status, "satisfied");
      const before = await submissions();
      assert.deepEqual(
        before.map(({ previousSubmissionId, status }) => [
          previousSubmissionId,
          status,
        ]),
        checking
          ? [
              [null, "rejected"],
              [1, "pending"],
            ]
          : [
              [null, "rejected"],
              [1, "rejected"],
              [2, "pending"],
            ],
      );
      assert.deepEqual(
        before.map(({ reviews }) =>
          reviews.map(({ outcome }) => outcome).sort(),
        ),
        checking
          ? [["fail"], ["pass"]]
          : [["rejected"], ["approved", "rejected"], ["approved"]],
      );
      const proposals = prompts.filter(
        ({ assignment }) => assignment.kind === "proposal",
      );
      const base = (id) => ({
        id,
        digest: deliveries.get(id),
        summary: summary(id),
      });
      assert.deepEqual(
        proposals.map(({ assignment, submission, feedback }) => ({
          base: assignment.baseSubmissionId,
          submission,
          feedback,
        })),
        [
          { base: null, submission: null, feedback: [] },
          {
            base: 1,
            submission: base(1),
            feedback: [
              {
                gateId: firstGate.gateId,
                decision: checking ? "fail" : "reject",
                reason: checking ? checkReason : qaReason,
              },
            ],
          },
          ...(!checking
            ? [
                {
                  base: 2,
                  submission: base(2),
                  feedback: [
                    {
                      gateId: firstGate.gateId,
                      decision: "approve",
                      comment: "QA confirmed",
                    },
                    {
                      gateId: user.gateId,
                      decision: "reject",
                      reason: userReason,
                    },
                  ],
                },
              ]
            : []),
        ],
      );
      assert.deepEqual(
        prompts
          .filter(({ assignment }) => assignment.kind === "review")
          .map(({ assignment, submission }) => [
            assignment.submissionId,
            assignment.gateId,
            submission,
          ]),
        checking ? [] : [1, 2, 3].map((id) => [id, firstGate.gateId, base(id)]),
      );
      if (checking) {
        assert.deepEqual(
          setups.map(({ method, role, sessionId }) => [
            method,
            role,
            sessionId,
          ]),
          [
            ["session/new", "dev", proposals[0].executionId],
            ["session/load", "dev", proposals[0].executionId],
          ],
        );
        assert.match(setups[0].prompt, /initial developer prompt/);
        assert.match(setups[1].prompt, /replacement developer prompt/);
        assert.deepEqual(
          proposals.map(({ bulletins }) => bulletins.map(({ text }) => text)),
          [["initial bulletin"], ["replacement bulletin"]],
        );
        using db = new DatabaseSync(join(home, "runtime.sqlite"), {
          readOnly: true,
        });
        const read = db.prepare(
          "SELECT value FROM executions WHERE key=? ORDER BY version DESC LIMIT 1",
        );
        assert.deepEqual(
          proposals.map(
            ({ executionId }) =>
              JSON.parse(read.get(executionId).value).roleCid,
          ),
          [firstRoleCid, replacementRoleCid],
        );
      } else {
        assert.deepEqual(
          setups.map(({ method, role, sessionId }) => [
            method,
            role,
            sessionId,
          ]),
          prompts.map(({ executionId }, index) => [
            "session/new",
            index % 2 ? "qa" : "dev",
            executionId,
          ]),
        );
      }
      assert.deepEqual(
        models,
        checking
          ? []
          : Array.from({ length: 3 }, () => [
              "qa",
              "vendor-model",
              "model-b",
              null,
            ]),
      );
      const approved = (
        await review(deliveryCount, user.gateId, {
          kind: "approve",
          comment: "User confirmed",
        })
      ).value;
      assert.ok(approved.consensusRev > 0);
      assert.equal(approved.submissionStatus, "approved");
      assert.deepEqual(
        actions,
        checking
          ? [
              ["proposal", 1],
              ["check", 1, "fail"],
              ["proposal", 2],
              ["check", 2, "pass"],
              ["user", 2, "approve"],
            ]
          : [
              ["proposal", 1],
              ["qa", 1, "reject"],
              ["proposal", 2],
              ["qa", 2, "approve"],
              ["user", 2, "reject"],
              ["proposal", 3],
              ["qa", 3, "approve"],
              ["user", 3, "approve"],
            ],
      );
      const terminal = await snapshot();
      assert.equal(terminal.stage.consensusRev, approved.consensusRev);
      assert.equal(terminal.submissions.at(-1).status, "approved");
      const reader = host.reader(terminal.pair.root);
      const saved = await new ReworkCore({ root: reader }).query({
        type: "task.stage.submission.list",
        taskId,
        stageId,
      });
      for (const { id, artifactPath, artifactDigest } of saved) {
        assert.equal(artifactDigest, deliveries.get(id));
        const { stream } = await reader.downloadFile({
          target: { root: null, path: `/${artifactPath}/result.md` },
        });
        assert.deepEqual(Buffer.concat(await stream.toArray()), artifact(id));
      }
      await verifyReopen(rows, snapshot);
    } finally {
      resumeFirst.resolve();
    }
  });
}
