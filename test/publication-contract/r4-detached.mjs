import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  canonical,
  uuidV7,
} from "../../packages/runtime-daemon/dist/gateway.js";
import { openPublication } from "../../packages/runtime-daemon/dist/publication.js";
import { memoryRoot } from "./memory.mjs";
import { TaskCore } from "./r4-access.mjs";
import { managedMemoryPublisher } from "./r4-memory.mjs";
import { openLightRuntime } from "./r4-runtime.mjs";

export async function recoverDetached(mode) {
  const home = await mkdtemp(join(tmpdir(), "sm-r4-detached-"));
  const timestamp = Date.now();
  const clock = { now: () => timestamp };
  const host = managedMemoryPublisher(memoryRoot(clock));
  const config = { core: { abiVersion: "0.2.0", SilvermoonCore: TaskCore } };
  const reports = [];
  let runtime;
  const open = async (initialize) => {
    runtime = await openLightRuntime({
      home,
      clock,
      report: (code) => reports.push(code),
      config: { initialize, ...config },
      openHost: async () => host,
    });
  };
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
            gates: [],
          },
        ],
      },
      activate: true,
    });
    assert.ok(task.result, JSON.stringify(task));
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
    const basis = createHash("sha256").update(canonical(target)).digest("hex");
    const id = uuidV7(timestamp);
    const isCancelled =
      mode === "cancel-deactivate" || mode === "cancel-reject";
    const hasReceipt = mode === "published";
    const journal = openPublication({
      home,
      homeId: canonical(["contract", host.identity]),
      host,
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
          return {
            candidate: root,
            generation,
            result: null,
            facts: [
              {
                table: "executions",
                key: id,
                version: 1,
                value: {
                  id,
                  generation,
                  taskId,
                  stageId,
                  role: "dev",
                  dispatchId: id,
                  kind: "worker",
                  status: isCancelled
                    ? "cancelling"
                    : hasReceipt
                      ? "running"
                      : "starting",
                  startedAt: timestamp,
                  finishedAt: null,
                  result: { kind: "pending" },
                  diagnostics: [],
                  ...(isCancelled
                    ? { expectedCancellation: true, revoked: true }
                    : {}),
                },
              },
              {
                table: "sessions",
                key: canonical(["worker-basis", id]),
                version: 1,
                value: { basis },
              },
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
    } finally {
      await journal.close();
    }
    let restored;
    for (let boot = 0; boot < 2; boot++) {
      await open(false);
      const grant = issue([squadId]);
      async function send(method, params) {
        const reply = await runtime.call(grant, method, { squadId, ...params });
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      }
      const execution = await send("execution.get", { executionId: id });
      assert.equal(execution.status, "finished");
      assert.deepEqual(
        execution.result,
        hasReceipt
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
      assert.deepEqual(
        list.items.map((row) => row.id),
        [id],
      );
      const attention = await send("runtime.attention", { scope: [], page });
      const andons = attention.items.filter(({ kind }) => kind === "andon");
      if (mode === "claim") {
        assert.equal(andons.length, 1);
        assert.deepEqual(andons[0].executionIds, [id]);
      } else {
        assert.deepEqual(andons, []);
        assert.deepEqual(await host.pair(squadId), before);
      }
      if (restored) assert.deepEqual({ execution, andons }, restored);
      restored = { execution, andons };
      await close();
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
