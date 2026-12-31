import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { PassThrough, Writable } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import {
  canonical,
  uuidV7,
} from "../../packages/runtime-daemon/dist/gateway.js";
import { openPublication } from "../../packages/runtime-daemon/dist/publication.js";
import { memoryRoot } from "./memory.mjs";
import { role, stageAsset, TaskCore } from "./r4-access.mjs";
import { managedMemoryPublisher, withMemoryStaging } from "./r4-memory.mjs";
import { openLightRuntime } from "./r4-runtime.mjs";

const cancellationReason = "expected cancellation";
const cancellationConfirmation = "confirmed fixture";
const deliveryBytes = Buffer.from("Verify released slot\n");

class CancellationCore extends TaskCore {
  answer(state, query) {
    if (["task.stage.get", "task.stage.submission.list"].includes(query.type)) {
      const stage = super
        .answer(state, { type: "task.get", taskId: query.taskId })
        .stages.find(({ id }) => id === query.stageId);
      return query.type === "task.stage.get" ? stage : stage.submissions;
    }
    return super.answer(state, query);
  }

  async batch(input) {
    const [first, ...rest] = input.operations;
    const proposal = first.action;
    if (proposal?.type === "task.stage.submission.propose") {
      const state = await this.query({ type: "squad.get" });
      assert.equal(input.expectedGeneration, state.generation);
      assert.equal(input.actor.kind, "worker");
      const task = state.tasks[proposal.taskId];
      const [stage] = task.stages;
      assert.equal(proposal.stageId, stage.id);
      assert.equal(task.rev, proposal.expectedTaskRev);
      assert.equal(stage.activeSubmissionId, null);
      const { stream } = await this.root.downloadFile({
        target: { root: null, path: `/${proposal.artifactPath}/result.md` },
      });
      assert.deepEqual(Buffer.concat(await stream.toArray()), deliveryBytes);
      const previous = stage.submissions.at(-1)?.id ?? null;
      const id = (previous ?? 0) + 1;
      const complete = stage.gates.length === 0;
      stage.submissions.push({
        id,
        prevSubmissionId: previous,
        status: complete ? "consensual" : "active",
        artifactPath: proposal.artifactPath,
        artifactDigest: proposal.artifactDigest,
        summary: proposal.summary,
        attestations: {},
      });
      stage.activeSubmissionId = id;
      if (complete) {
        task.status = "completed";
        stage.consensusRev = state.rev + 1;
      }
      task.rev++;
      state.rev++;
      const { headCid } = await this.root.content.snapshot();
      const { cid } = await this.root.uploadFile(
        Buffer.from(JSON.stringify(state)),
      );
      await this.root.content.commit({
        expectedHead: headCid,
        changes: [
          { path: "/squad.json", kind: "bind", cid, expect: { kind: "any" } },
        ],
      });
      return { answers: rest.map(({ query }) => this.answer(state, query)) };
    }
    for (const { action } of input.operations) {
      if (action?.type === "task.deactivate")
        assert.equal(action.reason, cancellationReason);
      if (action?.type === "task.stage.submission.review") {
        assert.equal(action.reason, cancellationReason);
        assert.equal(action.confirmation, cancellationConfirmation);
      }
    }
    return super.batch(input);
  }
}

export async function recoverDetached(mode) {
  const home = await mkdtemp(join(tmpdir(), "sm-r4-detached-"));
  const timestamp = Date.now();
  const clock = { now: () => timestamp };
  const root = memoryRoot(clock);
  const host = managedMemoryPublisher(root);
  let allowedSource;
  const noteOnly = mode === "note-only";
  const prepared = mode === "prepared";
  const late = mode === "late-proof";
  const cancelling = mode === "cancelling";
  const isCancelled = mode === "cancel-deactivate" || mode === "cancel-reject";
  const rejection = mode === "cancel-reject";
  const checking = mode === "checker-claim" || mode === "checker-identity";
  const executionEvidence =
    late ||
    cancelling ||
    isCancelled ||
    mode === "identity" ||
    mode === "checker-identity";
  const checker = { path: "frozen/checker", cid: "frozen-checker" };
  const artifact = { path: "frozen/artifact", cid: "frozen-artifact" };
  const verifiedEffects = [];
  const config = {
    core: {
      abiVersion: "0.2.0",
      SilvermoonCore: isCancelled ? CancellationCore : TaskCore,
    },
    authorizeSource: (_call, source) =>
      source.kind === "cid" && source.cid === allowedSource,
    ...(late && {
      async verifyWorkerEffects(entry) {
        assert.equal(entry.status, "finished");
        assert.deepEqual(entry.result, { kind: "completed" });
        verifiedEffects.push(entry.id);
        return true;
      },
    }),
  };
  const inheritedLaunch = { monitorId: randomUUID(), leaseId: randomUUID() };
  let isolated = !late && !isCancelled;
  const evidenceCalls = [];
  const reports = [];
  const staged = new Set();
  const businessFailures = [];
  const independentStarts = [];
  let runtime;
  const open = async (initialize, runner = false) => {
    runtime = await openLightRuntime({
      home,
      clock,
      report: (code) => reports.push(code),
      config: { initialize, runner, ...config, validatePolicy: () => true },
      admitWorker: () => noteOnly || runner,
      workerEndpoint: () => "http://127.0.0.1/mcp/worker",
      startBusiness: runner ? startBusiness : undefined,
      readExecutionEvidence: executionEvidence
        ? async (location, { id, launch }) => {
            assert.equal(location.id, inheritedLaunch.monitorId);
            assert.deepEqual(launch, inheritedLaunch);
            evidenceCalls.push({ id, isolated });
            return isolated;
          }
        : undefined,
      openHost: async () =>
        runner ? withMemoryStaging(host, (cid) => staged.has(cid)) : host,
    });
  };
  function startBusiness(squadId, generation, id) {
    const stdout = new PassThrough();
    const stderr = new PassThrough();
    let grant;
    const stdin = new Writable({
      write(raw, _encoding, done) {
        async function receive() {
          const { id: sequence, method, params } = JSON.parse(raw);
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
            grant = runtime.grants.resolve(
              params.mcpServers[0].headers.find(
                ({ name }) => name === "Authorization",
              ).value,
            );
            assert.equal(grant?.dispatch.executionId, id);
            assert.equal(grant.dispatch.assignment.kind, "proposal");
            if (grant.dispatch.taskId === "independent")
              independentStarts.push(id);
            runtime.workerTools.discovered(grant, [
              "task.stage.submission.propose",
              "ipab.stage.put",
            ]);
            respond({
              sessionId: id,
              configOptions: [
                {
                  id: "model",
                  name: "Model",
                  category: "model",
                  type: "select",
                  currentValue: "fixture",
                  options: [{ value: "fixture", name: "Fixture" }],
                },
              ],
            });
          } else if (method !== "session/cancel") {
            assert.equal(method, "session/prompt");
            const { basis } = JSON.parse(params.prompt[0].text);
            const source = await runtime.workerTools.stage(
              grant,
              grant.signal,
              {
                path: "result.md",
                base64: deliveryBytes.toString("base64"),
              },
            );
            staged.add(source.cid);
            const reply = await runtime.call(
              grant,
              "task.stage.submission.propose",
              {
                squadId,
                generation,
                summary: "Verify released slot",
                source,
                expectedTaskRev: basis.taskRev,
              },
            );
            assert.ok(reply.result, JSON.stringify(reply));
            respond({ stopReason: "end_turn" });
          }
        }
        Promise.resolve()
          .then(receive)
          .then(
            () => done(),
            (error) => {
              businessFailures.push(error);
              stdout.end();
              done();
            },
          );
      },
    });
    return {
      instance: "in-memory cancellation recovery channel",
      child: { stdin, stdout, stderr },
      exit: Promise.resolve({ code: 0, signal: null }),
      async stop() {
        stdin.destroy();
        stdout.end();
        stderr.destroy();
        return "exited";
      },
    };
  }
  const issue = (squadIds) =>
    runtime.grants.issue({
      actor: "Assistant",
      principalId: "detached-fixture",
      squadIds,
      methods: [
        "squad.create",
        "task.create",
        "runtime.attention",
        "execution.get",
        "execution.list",
        "role.put",
        "policy.put",
        "task.activate",
        "task.deactivate",
        "task.resolveAndon",
        "task.stage.list",
        "task.stage.submission.review",
        "runtime.subscribe",
      ],
      expiresAt: timestamp + 60_000,
    }).grant;
  const close = async () => {
    const active = runtime;
    runtime = undefined;
    await active?.close();
  };
  try {
    await open(true);
    const created = await runtime.call(issue([]), "squad.create", {
      name: "Detached",
      description: "",
    });
    assert.ok(created.result, JSON.stringify(created));
    const {
      generation,
      value: { id: squadId },
    } = created.result;
    const taskId = "work";
    const stageId = "build";
    const title = "Detached work";
    const task = await runtime.call(issue([squadId]), "task.create", {
      squadId,
      generation,
      title,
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
            gates: rejection ? [{ kind: "review", reviewer: "user" }] : [],
          },
        ],
      },
      activate: true,
    });
    assert.ok(task.result, JSON.stringify(task));
    if (isCancelled) {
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
      const policy = await runtime.call(issue([squadId]), "policy.put", {
        squadId,
        expectedVersion: 0,
        concurrency: 1,
        defaultBinding: { adapter: "fixture", model: "fixture", options: {} },
        roleBindings: {},
      });
      assert.ok(policy.result, JSON.stringify(policy));
      const source = await stageAsset(root, role, [
        ["prompt.md", Buffer.from("body")],
      ]);
      allowedSource = source.cid;
      const stored = await runtime.call(issue([squadId]), "role.put", {
        squadId,
        generation,
        id: "dev",
        expectedRef: null,
        source,
      });
      assert.ok(stored.result, JSON.stringify(stored));
    }
    if (late || isCancelled) {
      const independent = await runtime.call(issue([squadId]), "task.create", {
        squadId,
        generation,
        title: "Independent",
        description: "",
        priority: isCancelled ? "urgent" : "normal",
        workspace: "",
        identity: { kind: "specified", taskId: "independent" },
        plan: {
          kind: "inline",
          stages: [
            {
              stageId,
              proposer: "dev",
              contract: { text: "Independent work", attachments: [] },
              gates: [],
            },
          ],
        },
        activate: false,
      });
      assert.ok(independent.result, JSON.stringify(independent));
    }
    const id = uuidV7(timestamp);
    if (noteOnly) {
      const source = await stageAsset(root, role, [
        ["prompt.md", Buffer.from("body")],
      ]);
      allowedSource = source.cid;
      const stored = await runtime.call(issue([squadId]), "role.put", {
        squadId,
        generation,
        id: "dev",
        expectedRef: null,
        source,
      });
      assert.ok(stored.result, JSON.stringify(stored));
      await runtime.recordExecution(squadId, {
        id,
        dispatchId: id,
        generation,
        taskId,
        stageId,
        role: "dev",
        kind: "worker",
        status: "running",
        startedAt: timestamp,
        finishedAt: null,
        result: { kind: "pending" },
        diagnostics: [],
      });
      const worker = runtime.grants.issue({
        actor: "Worker",
        principalId: "note-fixture",
        squadIds: [squadId],
        methods: ["note.save"],
        expiresAt: timestamp + 60_000,
        dispatch: {
          active: true,
          squadId,
          generation,
          taskId,
          stageId,
          role: "dev",
          runtimeId: runtime.bootId,
          executionId: id,
          dispatchId: id,
          assignment: { kind: "proposal" },
          createdBacklogIds: new Set(),
        },
      }).grant;
      const pair = await host.pair(squadId);
      const saved = await runtime.call(worker, "note.save", {
        squadId,
        text: "not a submission",
      });
      assert.deepEqual(saved.result, { version: 1 }, JSON.stringify(saved));
      assert.deepEqual(await host.pair(squadId), pair);
    }
    await close();
    const before = await host.pair(squadId);
    const {
      stages: [stage],
      rev: taskRev,
    } = await new TaskCore({ root: host.reader(before.root) }).query({
      type: "task.get",
      taskId,
    });
    const context = {
      title,
      description: "",
      directives: [],
      upstream: [],
      submission: null,
      feedback: [],
      contract: { digest: stage.contractDigest, path: stage.contractPath },
    };
    const target = {
      generation,
      taskId,
      stageId,
      taskRev,
      cwd: "",
      role: "dev",
      context,
      basis: canonical([context, "", "dev"]),
      assignment: { kind: "proposal", baseSubmissionId: null },
    };
    const basis = createHash("sha256")
      .update(
        canonical(
          checking
            ? {
                generation,
                taskId,
                stageId,
                submissionId: 1,
                gateId: "quality",
                basis: canonical([stage.contractDigest, "", "", []]),
                checker,
                artifact,
                parameters: {},
              }
            : target,
        ),
      )
      .digest("hex");
    const workerId = checking ? uuidV7(timestamp) : undefined;
    const hasReceipt = mode === "published" || late;
    const journal = openPublication({
      home,
      homeId: canonical(["contract", host.identity]),
      host: prepared
        ? {
            ...host,
            async publish(scope, base) {
              assert.equal(scope, squadId);
              assert.deepEqual({ root: base.root, fence: base.fence }, before);
              throw new Error("fixture: no switch after prepare");
            },
          }
        : host,
    });
    try {
      await journal.recover();
      await journal.execute({
        key: `seed-${mode}`,
        fingerprint: mode,
        scope: squadId,
        generation,
        timestamp,
        retainUntil: timestamp + 60_000,
        authorize() {},
        async build({ root }) {
          let draft;
          let andonRev;
          if (cancelling || checking || rejection) {
            draft = await host.draft(root);
            try {
              if (checking || rejection) {
                const state = await new TaskCore({ root: draft.client }).query({
                  type: "squad.get",
                });
                const [stage] = state.tasks[taskId].stages;
                stage.activeSubmissionId = 1;
                if (checking)
                  stage.gates = [
                    {
                      id: "quality",
                      kind: "check",
                      bundlePath: checker.path,
                      bundleDigest: checker.cid,
                      params: {},
                    },
                  ];
                stage.submissions = [
                  {
                    id: 1,
                    status: rejection ? "active" : "pending",
                    artifactPath: artifact.path,
                    artifactDigest: artifact.cid,
                    attestations: {},
                  },
                ];
                const { cid } = await draft.client.uploadFile(
                  Buffer.from(JSON.stringify(state)),
                );
                await draft.client.content.commit({
                  expectedHead: root,
                  changes: [
                    {
                      path: "/squad.json",
                      kind: "bind",
                      cid,
                      expect: { kind: "any" },
                    },
                  ],
                });
              } else {
                const {
                  answers: [task],
                } = await new TaskCore({ root: draft.client }).batch({
                  expectedGeneration: generation,
                  actor: { kind: "runner" },
                  operations: [
                    {
                      kind: "apply",
                      action: {
                        type: "task.raiseAndon",
                        taskId,
                        stageId,
                        expectedTaskRev: taskRev,
                        reason: "EXECUTION_RECEIPT_MISSING",
                      },
                    },
                    { kind: "query", query: { type: "task.get", taskId } },
                  ],
                });
                andonRev = task.andon.atRev;
              }
            } catch (error) {
              await draft.release();
              throw error;
            }
          }
          return {
            candidate: draft ? await draft.candidate() : root,
            release: draft?.release,
            generation,
            result: null,
            facts: [
              ...(noteOnly || isCancelled
                ? []
                : [
                    {
                      table: "executions",
                      key: id,
                      version: 1,
                      value: {
                        id,
                        generation,
                        taskId,
                        stageId,
                        ...(checking ? {} : { role: "dev", dispatchId: id }),
                        kind: checking ? "check" : "worker",
                        status: cancelling
                          ? "cancelling"
                          : hasReceipt
                            ? "running"
                            : "starting",
                        startedAt: timestamp,
                        finishedAt: null,
                        result: cancelling
                          ? { kind: "error", code: "EXECUTION_RECEIPT_MISSING" }
                          : { kind: "pending" },
                        diagnostics: [],
                        ...(cancelling ? { andonRev, revoked: true } : {}),
                        ...(executionEvidence
                          ? { launch: inheritedLaunch }
                          : {}),
                      },
                    },
                  ]),
              ...(!isCancelled
                ? [
                    {
                      table: "sessions",
                      key: canonical([
                        checking ? "checker-basis" : "worker-basis",
                        id,
                      ]),
                      version: 1,
                      value: checking ? basis : { basis },
                    },
                  ]
                : []),
              ...(checking
                ? [
                    {
                      table: "executions",
                      key: workerId,
                      version: 1,
                      value: {
                        id: workerId,
                        generation,
                        taskId,
                        stageId,
                        role: "dev",
                        dispatchId: workerId,
                        kind: "worker",
                        status: "finished",
                        startedAt: timestamp,
                        finishedAt: timestamp,
                        result: { kind: "completed" },
                        diagnostics: [],
                      },
                    },
                  ]
                : []),
              ...(hasReceipt
                ? [
                    {
                      table: "sessions",
                      key: canonical(["terminal-receipt", generation, id, id]),
                      version: 1,
                      value: {
                        method: "task.stage.submission.propose",
                        requestId: uuidV7(timestamp),
                      },
                    },
                  ]
                : []),
            ],
          };
        },
      });
      if (prepared) {
        const draft = await host.draft(before.root);
        const db = new DatabaseSync(join(home, "runtime.sqlite"));
        try {
          const { cid } = await draft.client.uploadFile(
            Buffer.from("unpublished"),
          );
          await draft.client.content.commit({
            expectedHead: before.root,
            changes: [
              {
                path: "/unpublished",
                kind: "bind",
                cid,
                expect: { kind: "absent" },
              },
            ],
          });
          const candidate = await draft.candidate();
          db.exec(`
            CREATE TRIGGER test_keep_prepared BEFORE UPDATE OF state ON requests
            WHEN NEW.state = 'unknown' BEGIN
              SELECT RAISE(ABORT, 'fixture: outcome not persisted');
            END;
          `);
          await assert.rejects(
            journal.execute({
              key: "pending-proposal",
              fingerprint: "pending-proposal",
              scope: squadId,
              generation,
              timestamp,
              retainUntil: timestamp + 60_000,
              authorize() {},
              async build() {
                return {
                  candidate,
                  generation,
                  result: null,
                  facts: [
                    {
                      table: "sessions",
                      key: canonical(["terminal-receipt", generation, id, id]),
                      version: 1,
                      value: {
                        method: "task.stage.submission.propose",
                        requestId: uuidV7(timestamp),
                      },
                    },
                  ],
                };
              },
            }),
            { code: "COMMIT_UNKNOWN" },
          );
          assert.equal(
            db
              .prepare("SELECT state FROM requests WHERE key = ?")
              .get("pending-proposal").state,
            "prepared",
          );
          assert.deepEqual(await host.pair(squadId), before);
          assert.equal((await host.pins(squadId)).length, 1);
        } finally {
          try {
            db.exec("DROP TRIGGER IF EXISTS test_keep_prepared");
          } finally {
            db.close();
            await draft.release();
          }
        }
      }
    } finally {
      await journal.close();
    }
    if (isCancelled) {
      await open(false);
      const grant = issue([squadId]);
      const db = new DatabaseSync(join(home, "runtime.sqlite"), {
        readOnly: true,
      });
      try {
        const running = {
          id,
          generation,
          taskId,
          stageId,
          role: "dev",
          dispatchId: id,
          kind: "worker",
          status: "running",
          startedAt: timestamp,
          finishedAt: null,
          result: { kind: "pending" },
          diagnostics: [],
        };
        await runtime.recordExecution(squadId, {
          ...running,
          status: "starting",
        });
        await runtime.recordLaunch(
          squadId,
          generation,
          id,
          inheritedLaunch,
          grant.signal,
        );
        await runtime.recordExecution(squadId, running);
        const persisted = () =>
          JSON.parse(
            db
              .prepare(
                "SELECT value FROM executions WHERE key = ? ORDER BY version DESC LIMIT 1",
              )
              .get(id).value,
          );
        assert.equal(persisted().status, "running");
        let gate;
        if (rejection) {
          const stages = await runtime.call(grant, "task.stage.list", {
            squadId,
            taskId,
          });
          assert.ok(stages.result, JSON.stringify(stages));
          const [current] = stages.result.value;
          assert.equal(current.currentSubmissionId, 1);
          gate = current.gates.find(({ spec }) => spec.reviewer === "user");
          assert.ok(gate);
        }
        const trigger = rejection
          ? await runtime.call(grant, "task.stage.submission.review", {
              squadId,
              generation,
              taskId,
              stageId,
              submissionId: 1,
              gateId: gate.gateId,
              reviewAs: {
                kind: "user",
                confirmation: cancellationConfirmation,
              },
              decision: { kind: "reject", reason: cancellationReason },
            })
          : await runtime.call(grant, "task.deactivate", {
              squadId,
              generation,
              taskId,
              reason: cancellationReason,
            });
        assert.ok(trigger.result, JSON.stringify(trigger));
        if (rejection)
          assert.equal(trigger.result.value.submissionStatus, "rejected");
        else
          assert.deepEqual(trigger.result.value, {
            status: "backlog",
            affectedExecutionIds: [id],
          });
        const pending = persisted();
        assert.equal(pending.status, "cancelling");
        assert.equal(pending.revoked, true);
        assert.equal(pending.expectedCancellation, true);
        assert.deepEqual(pending.result, { kind: "pending" });
      } finally {
        db.close();
        await close();
      }
      isolated = true;
    }
    const recoveryBase = isCancelled ? await host.pair(squadId) : before;
    let restored;
    for (let boot = 0; boot < 2; boot++) {
      await open(false, isCancelled && boot === 1);
      const grant = issue([squadId]);
      async function send(method, params) {
        const reply = await runtime.call(grant, method, { squadId, ...params });
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      }
      const execution = await send("execution.get", { executionId: id });
      assert.equal(execution.status, late ? "cancelling" : "finished");
      assert.deepEqual(
        execution.result,
        late
          ? { kind: "error", code: "PROCESS_CLEANUP_UNCONFIRMED" }
          : hasReceipt
            ? { kind: "completed" }
            : isCancelled
              ? { kind: "cancelled" }
              : { kind: "error", code: "EXECUTION_RECEIPT_MISSING" },
      );
      const page = { limit: 10, cursor: null };
      const list = await send("execution.list", {
        scope: [],
        filter: [],
        page,
      });
      if (checking) {
        assert.deepEqual(
          list.items
            .map(({ id, kind, status }) => ({ id, kind, status }))
            .sort((a, b) => a.kind.localeCompare(b.kind)),
          [
            { id, kind: "check", status: "finished" },
            { id: workerId, kind: "worker", status: "finished" },
          ],
        );
        const state = await new TaskCore({
          root: host.reader((await host.pair(squadId)).root),
        }).query({ type: "task.get", taskId });
        assert.deepEqual(
          state.stages[0].submissions.map(({ id, attestations }) => [
            id,
            attestations,
          ]),
          [[1, {}]],
        );
      } else {
        assert.deepEqual(
          list.items.map((row) => row.id),
          [id],
        );
      }
      const attention = await send("runtime.attention", { scope: [], page });
      const andons = attention.items.filter(({ kind }) => kind === "andon");
      if ((!isCancelled && !hasReceipt) || late) {
        assert.equal(andons.length, 1);
        assert.deepEqual(andons[0].executionIds, [id]);
      } else {
        assert.deepEqual(andons, []);
        assert.deepEqual(await host.pair(squadId), recoveryBase);
      }
      if (restored) assert.deepEqual({ execution, andons }, restored);
      restored = { execution, andons };
      if (isCancelled && boot === 1) {
        const activated = await send("task.activate", {
          generation,
          taskId: "independent",
          plan: { kind: "none" },
        });
        assert.equal(activated.value.status, "active");
        runtime.startRunner();
        const deadline = Date.now() + 3000;
        for (;;) {
          if (businessFailures.length) throw businessFailures[0];
          const { items } = await send("execution.list", {
            scope: [],
            filter: [],
            page,
          });
          const independent = items.filter(
            ({ taskId }) => taskId === "independent",
          );
          assert.ok(independent.length <= 1);
          if (independent[0]?.status === "finished") {
            assert.deepEqual(
              (await send("execution.get", { executionId: independent[0].id }))
                .result,
              { kind: "completed" },
            );
            assert.deepEqual(independentStarts, [independent[0].id]);
            break;
          }
          assert.ok(
            Date.now() < deadline,
            `Independent task did not finish: ${JSON.stringify(items)}`,
          );
          await delay(15);
        }
        assert.deepEqual(
          (await send("runtime.attention", { scope: [], page })).items.filter(
            ({ kind }) => kind === "andon",
          ),
          [],
        );
      }
      if (late) {
        const activate = {
          squadId,
          generation,
          taskId: "independent",
          plan: { kind: "none" },
        };
        assert.equal(
          (await runtime.call(grant, "task.activate", activate)).error?.data
            .code,
          "BUSY",
        );
        if (boot === 1) {
          const request = checkRequest({
            jsonrpc: "2.0",
            id: uuidV7(timestamp),
            method: "runtime.subscribe",
            params: { squadId },
          });
          assert.ok(request.ok);
          const feed = await runtime.gateway.watch(
            request.value,
            grant,
            grant.signal,
          );
          const settled = Promise.withResolvers();
          const timeout = setTimeout(
            () => settled.reject(new Error("late evidence was not reconciled")),
            4000,
          );
          const unlisten = feed.listen((event) => {
            if (event.event === "runtime") settled.resolve();
          });
          try {
            isolated = true;
            await settled.promise;
            const finished = await send("execution.get", { executionId: id });
            assert.equal(finished.status, "finished");
            assert.deepEqual(finished.result, { kind: "completed" });
            assert.deepEqual(
              (
                await send("runtime.attention", { scope: [], page })
              ).items.filter(({ kind }) => kind === "andon"),
              andons,
            );
            await send("task.resolveAndon", {
              generation,
              taskId,
              expectedAndonRev: andons[0].andonRev,
              reason: "isolated and verified",
            });
            assert.deepEqual(verifiedEffects, [id]);
            const activated = await send("task.activate", activate);
            assert.equal(activated.value.status, "active");
            assert.deepEqual(
              (await send("runtime.attention", { scope: [], page })).items,
              [],
            );
          } finally {
            clearTimeout(timeout);
            unlisten();
          }
        }
      }
      await close();
      if (prepared || noteOnly) {
        const reopened = openPublication({
          home,
          homeId: canonical(["contract", host.identity]),
          host,
        });
        try {
          await reopened.recover();
          assert.equal(
            reopened.fact(
              "sessions",
              squadId,
              canonical(["terminal-receipt", generation, id, id]),
            ),
            undefined,
          );
          if (noteOnly)
            assert.equal(
              reopened.fact(
                "notes",
                squadId,
                canonical([generation, taskId, "dev"]),
              ).value,
              "not a submission",
            );
          if (prepared) {
            assert.deepEqual(await host.pins(squadId), []);
            assert.equal(
              await host.resolve(
                "/unpublished",
                (await host.pair(squadId)).root,
              ),
              null,
            );
          }
        } finally {
          await reopened.close();
        }
      }
    }
    if (executionEvidence) {
      assert.ok(evidenceCalls.length > 0);
      assert.ok(evidenceCalls.every((entry) => entry.id === id));
      if (late) assert.deepEqual(evidenceCalls[0], { id, isolated: false });
      assert.deepEqual(evidenceCalls.at(-1), { id, isolated: true });
    }
    assert.deepEqual(reports, []);
  } finally {
    try {
      await close();
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  }
}
