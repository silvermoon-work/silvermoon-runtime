import assert from "node:assert/strict";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import { Mcp } from "../../packages/runtime-daemon/dist/mcp.js";
import { uuidV7 } from "../../packages/runtime-daemon/dist/gateway.js";
import { SquadRouter } from "../../packages/runtime-daemon/dist/supervisor.js";
import { FixtureCore, lightCase } from "./r4-runtime.mjs";

const page = { limit: 20, cursor: null };
const core = (SilvermoonCore) => ({ abiVersion: "0.2.0", SilvermoonCore });

export class TaskCore extends FixtureCore {
  answer(state, { type, taskId }) {
    if (type === "squad.get") return state;
    if (type === "bulletin.list") return [];
    if (type === "task.list") return Object.values(state.tasks ?? {});
    assert.equal(type, "task.get");
    const task = state.tasks?.[taskId];
    if (!task)
      throw Object.assign(new Error("absent task"), { code: "NOT_FOUND" });
    return task;
  }

  async query(query) {
    return this.answer(await super.query({ type: "squad.get" }), query);
  }

  async batch({ operations, expectedGeneration, actor }) {
    const state = await this.query({ type: "squad.get" });
    if (operations.every(({ kind }) => kind === "query")) {
      assert.equal(expectedGeneration, undefined);
      assert.equal(actor, undefined);
      return {
        answers: operations.map(({ query }) => this.answer(state, query)),
      };
    }
    assert.equal(expectedGeneration, state.generation);
    assert.ok(actor?.kind === "assistant" || actor?.kind === "runner");
    const tasks = (state.tasks ??= {});
    const answers = [];
    for (const item of operations) {
      if (item.kind === "query") {
        answers.push(structuredClone(this.answer(state, item.query)));
        continue;
      }
      assert.equal(item.kind, "apply");
      const { type, taskId, title, stageId, proposer, workspace } = item.action;
      switch (type) {
        case "task.create":
          assert.ok(!tasks[taskId]);
          tasks[taskId] = {
            id: taskId,
            status: "backlog",
            stages: [],
            priority: "normal",
            rev: 0,
            workspace: "",
            description: "",
            directives: [],
          };
          break;
        case "task.setTitle":
          tasks[taskId].title = title;
          break;
        case "task.setDescription":
          tasks[taskId].description = item.action.description;
          break;
        case "task.setWorkspace":
          tasks[taskId].workspace = workspace;
          break;
        case "task.setPriority":
          tasks[taskId].priority = item.action.priority;
          break;
        case "task.stage.insert":
          assert.equal(proposer, "dev");
          tasks[taskId].stages.push({
            id: stageId,
            proposer,
            activeSubmissionId: null,
            consensusRev: null,
            submissions: [],
            gates: [],
            contractPath: item.action.contractPath,
            contractDigest: item.action.contractDigest,
          });
          break;
        case "task.stage.setContract": {
          const stage = tasks[taskId].stages.find(({ id }) => id === stageId);
          assert.ok(stage);
          stage.contractPath = item.action.contractPath;
          stage.contractDigest = item.action.contractDigest;
          break;
        }
        case "task.stage.gate.add":
          tasks[taskId].stages
            .find(({ id }) => id === stageId)
            .gates.push(item.action.gate);
          break;
        case "task.activate":
          tasks[taskId].status = "active";
          break;
        case "task.deactivate":
          tasks[taskId].status = "backlog";
          break;
        case "task.stage.submission.review": {
          const stage = tasks[taskId].stages.find(({ id }) => id === stageId);
          const { submissionId, gateId, decision, via } = item.action;
          assert.ok(stage.gates.some(({ id }) => id === gateId));
          assert.equal(submissionId, stage.activeSubmissionId);
          assert.equal(decision, "reject");
          assert.equal(via, "user-proxy");
          stage.submissions.find(({ id }) => id === submissionId).status =
            "failed";
          stage.activeSubmissionId = null;
          break;
        }
        case "task.close":
          assert.deepEqual(item.action.resolution, { kind: "obsolete" });
          assert.equal(item.action.reason, "No delivery required.");
          tasks[taskId].status = "closed";
          break;
        case "task.raiseAndon":
          assert.equal(actor.kind, "runner");
          assert.equal(item.action.expectedTaskRev, tasks[taskId].rev);
          assert.equal(typeof item.action.reason, "string");
          tasks[taskId].andon = {
            atRev: tasks[taskId].rev + 1,
            reason: item.action.reason,
          };
          break;
        case "task.resolveAndon":
          assert.equal(actor.kind, "assistant");
          assert.equal(item.action.expectedAndonRev, tasks[taskId].andon.atRev);
          delete tasks[taskId].andon;
          break;
        default:
          assert.fail(`unexpected Core action: ${type}`);
      }
      tasks[taskId].rev++;
      state.rev++;
    }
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
    return { answers };
  }
}

export async function diagnosticsScope() {
  const opened = [];
  const router = new SquadRouter(
    async (id, runtimeId, lifetime) => {
      opened.push(id);
      return {
        runtimeId,
        lifetime,
        read: () => assert.fail("unexpected instance read"),
        close: async () => {},
      };
    },
    async () => {},
  );
  try {
    await lightCase(
      {
        config: { core: core(TaskCore), validatePolicy: () => true },
        isLoaded: (id) => router.loaded(id),
      },
      async ({ create, issue, call, gateway, recordExecution, clock }) => {
        const { squadId, generation } = await create("Loaded");
        const { squadId: other } = await create("Unloaded");
        const { squadId: forbidden } = await create("Outside grant");
        const methods = [
          "squad.list",
          "task.create",
          "runtime.status",
          "execution.get",
          "policy.put",
          "policy.get",
          "runtime.subscribe",
        ];
        const token = issue([squadId, other], methods);
        async function send(grant, method, params) {
          const reply = await call(grant, method, params);
          assert.ok(reply.result, JSON.stringify(reply));
          return reply.result;
        }
        const squads = async (grant = token) =>
          Object.fromEntries(
            (await send(grant, "squad.list", { page })).items.map(
              ({ id, runtimeStatus }) => [id, runtimeStatus],
            ),
          );
        assert.deepEqual(await squads(), {
          [squadId]: "unloaded",
          [other]: "unloaded",
        });
        assert.equal((await squads())[forbidden], undefined);
        const request = checkRequest({
          jsonrpc: "2.0",
          id: uuidV7(clock.now()),
          method: "runtime.subscribe",
          params: { squadId },
        });
        assert.ok(request.ok);
        await router.use(squadId, token.signal, async (_, lifetime) => {
          const watch = await gateway.watch(request.value, token, lifetime);
          assert.equal((await watch.current())[0]?.event, "bundle");
        });
        for (const taskId of ["a", "b"]) {
          await send(token, "task.create", {
            squadId,
            generation,
            identity: { kind: "specified", taskId },
            title: taskId,
            description: "",
            priority: "normal",
            workspace: "",
            plan: {
              kind: "inline",
              stages: [
                {
                  stageId: "build",
                  proposer: "dev",
                  contract: { text: "Build", attachments: [] },
                  gates: [],
                },
              ],
            },
            activate: true,
          });
        }
        for (const [label, result] of [
          ["pass", { kind: "check", outcome: "pass" }],
          ["fail", { kind: "check", outcome: "fail" }],
          ["error", { kind: "error", code: "CHECK_EXIT" }],
        ]) {
          const id = `check-${label}`;
          const live = label === "error";
          await recordExecution(squadId, {
            id,
            generation,
            taskId: "b",
            stageId: "build",
            kind: "check",
            status: live ? "cancelling" : "finished",
            startedAt: clock.now(),
            finishedAt: live ? null : clock.now(),
            result,
            diagnostics: [],
          });
          assert.deepEqual(
            (await send(token, "execution.get", { squadId, executionId: id }))
              .result,
            result,
          );
        }
        const status = (grant, taskId) =>
          send(grant, "runtime.status", {
            squadId,
            scope: taskId ? [{ field: "taskId", value: taskId }] : [],
          });
        const observer = (ids, taskId) =>
          issue(ids, methods, {
            actor: "Observer",
            taskIds: { [squadId]: [taskId] },
          });
        const observerA = observer([squadId, other], "a");
        for (const result of [
          await status(token, "a"),
          await status(observerA),
        ]) {
          assert.equal(result.squadStatus, "blocked");
          assert.equal(result.activeExecutions, 0);
        }
        assert.equal((await status(token, "missing")).squadStatus, "idle");
        for (const result of [
          await status(token, "b"),
          await status(observer([squadId], "b")),
        ]) {
          assert.equal(result.squadStatus, "degraded");
          assert.equal(result.activeExecutions, 1);
        }
        assert.deepEqual(await squads(), {
          [squadId]: "degraded",
          [other]: "unloaded",
        });
        assert.deepEqual(await squads(observerA), {
          [squadId]: "blocked",
          [other]: "unloaded",
        });
        const defaultBinding = {
          adapter: "fixture",
          model: "default",
          options: {},
        };
        const roleBindings = {
          dev: {
            ...defaultBinding,
            model: "specific",
            options: { enabled: true },
          },
        };
        assert.deepEqual(
          await send(token, "policy.put", {
            squadId,
            expectedVersion: 0,
            concurrency: 2,
            defaultBinding,
            roleBindings,
          }),
          { version: 1, concurrency: 2, defaultBinding, roleBindings },
        );
        const replaced = await send(token, "policy.put", {
          squadId,
          expectedVersion: 1,
          concurrency: 1,
          defaultBinding,
          roleBindings: {},
        });
        assert.deepEqual(
          await send(token, "policy.get", { squadId }),
          replaced,
        );
        assert.deepEqual(replaced.roleBindings, {});
        assert.deepEqual(opened, [squadId]);
      },
    );
  } finally {
    await router.close();
  }
}

export const role = {
  key: "role:dev",
  kind: "role",
  id: "dev",
  title: "Developer",
  description: "",
  promptPath: "prompt.md",
  skills: [],
  files: [{ path: "prompt.md", size: 4 }],
};

export async function stageAsset(root, entry, files) {
  const path = `/fixture-assets/${uuidV7()}`;
  const changes = [];
  for (const [file, body] of [
    ...files,
    ["asset.json", Buffer.from(JSON.stringify(entry))],
  ]) {
    const { cid } = await root.uploadFile(body);
    changes.push({
      path: `${path}/${file}`,
      kind: "bind",
      expect: { kind: "absent" },
      cid,
    });
  }
  await root.content.commit({ changes, expectedHead: null });
  const { cid } = await root.content.inspect({ target: { root: null, path } });
  return { kind: "cid", cid };
}

export async function frozenAssets() {
  const sources = new Set();
  await lightCase(
    {
      config: {
        core: core(TaskCore),
        authorizeSource: (_call, source) =>
          source.kind === "cid" && sources.has(source.cid),
      },
    },
    async ({ create, root, host, issue, call }) => {
      const { squadId, generation } = await create("assets");
      const checker = {
        key: "checker:verify",
        kind: "checker",
        id: "verify",
        title: "Verifier",
        entry: "check.wasm",
        parameters: [],
        files: [{ path: "check.wasm", size: 4 }],
      };
      const bytes = Buffer.from("body");
      const methods = [
        "role.put",
        "role.get",
        "checker.put",
        "checker.get",
        "checker.remove",
        "task.create",
        "task.stage.list",
        "batch",
        "tag.create",
        "tag.set",
        "tag.get",
      ];
      const grant = issue([squadId], methods);
      async function send(method, params, id) {
        const result = await call(grant, method, { squadId, ...params }, id);
        assert.ok(result.result, JSON.stringify(result));
        return result.result;
      }
      const publish = async (entry, file) => {
        const source = await stageAsset(root, entry, [[file, bytes]]);
        const params = {
          squadId,
          generation,
          id: entry.id,
          expectedRef: null,
          source,
        };
        const before = await host.pair(squadId);
        const denied = await call(grant, `${entry.kind}.put`, params);
        assert.equal(denied.error?.data?.code, "FORBIDDEN");
        assert.deepEqual(await host.pair(squadId), before);
        sources.add(source.cid);
        return (await send(`${entry.kind}.put`, params)).value;
      };
      const roleRef = await publish(role, "prompt.md");
      const checkerRef = await publish(checker, "check.wasm");
      const getRole = (ref) =>
        send("role.get", {
          snapshot: { kind: "latest" },
          ref,
          read: { kind: "info" },
        });
      assert.equal((await getRole(roleRef)).value.title, "Developer");
      const replacement = await stageAsset(
        root,
        { ...role, title: "Updated" },
        [["prompt.md", bytes]],
      );
      sources.add(replacement.cid);
      const updated = await send("role.put", {
        generation,
        id: "dev",
        expectedRef: roleRef,
        source: replacement,
      });
      assert.notEqual(updated.value, roleRef);
      assert.equal((await getRole(updated.value)).value.title, "Updated");
      await send("batch", {
        mode: { kind: "write", generation },
        operations: [
          {
            method: "tag.create",
            params: {
              tagId: "asset",
              type: "flag",
              description: "",
              options: [],
            },
          },
          ...[role, checker].map(({ id, kind }) => ({
            method: "tag.set",
            params: { tagId: "asset", target: { kind, id }, value: true },
          })),
        ],
      });
      const taskId = "frozen-checker";
      const task = {
        generation,
        title: "Use frozen input",
        description: "",
        priority: "normal",
        workspace: "",
        identity: { kind: "specified", taskId },
        plan: {
          kind: "inline",
          stages: [
            {
              stageId: "build",
              proposer: "dev",
              contract: { text: "Frozen contract", attachments: [] },
              gates: [{ kind: "check", checkerRef, params: {} }],
            },
          ],
        },
        activate: true,
      };
      const requestId = uuidV7();
      const started = await send("task.create", task, requestId);
      assert.deepEqual(await send("task.create", task, requestId), started);
      const stages = () => send("task.stage.list", { taskId });
      const before = (await stages()).value[0];
      assert.equal(before.proposer, "dev");
      assert.equal(before.gates[0].spec.checkerRef, checkerRef);
      assert.ok(before.contractRev > 0);
      const frozen = async () => {
        const { root: cid } = await host.pair(squadId);
        const state = await new TaskCore({ root: host.reader(cid) }).query({
          type: "task.get",
          taskId,
        });
        const { bundlePath, bundleDigest } = state.stages[0].gates[0];
        assert.equal(await host.resolve(`/${bundlePath}`, cid), bundleDigest);
        const { stream } = await host.readFile(
          cid,
          `/${bundlePath}/check.wasm`,
        );
        return Buffer.concat(await stream.toArray());
      };
      assert.deepEqual(await frozen(), bytes);
      await send("checker.remove", {
        generation,
        id: checker.id,
        expectedRef: checkerRef,
      });
      const tags = await send("tag.get", { tagId: "asset", filter: [], page });
      assert.deepEqual(tags.value.bindings.items, [
        { target: { kind: "role", id: "dev" }, value: true },
      ]);
      assert.equal(
        (await stages()).value[0].gates[0].spec.checkerRef,
        checkerRef,
      );
      assert.deepEqual(await frozen(), bytes);
    },
  );
}

export async function workerCannotResolveAndon() {
  const taskId = "paused";
  const stageId = "build";
  let andon = null;
  let sourceCid;
  class AndonCore extends FixtureCore {
    async query(query) {
      if (query.type === "squad.get") return super.query(query);
      const task = {
        id: taskId,
        status: "active",
        andon,
        stages: [{ id: stageId, consensusRev: null }],
      };
      if (query.type === "task.list") return [task];
      assert.deepEqual(query, { type: "task.get", taskId });
      return task;
    }
  }
  await lightCase(
    {
      config: {
        core: core(AndonCore),
        authorizeSource: (_call, source) =>
          source.kind === "cid" && source.cid === sourceCid,
      },
      admitWorker: ({ taskId: admitted, role }) =>
        admitted === taskId && role === "dev",
    },
    async ({
      create,
      issue,
      call,
      gateway,
      grants,
      host,
      root,
      bootId,
      clock,
      recordExecution,
    }) => {
      const { squadId, generation } = await create("Andon");
      const methods = ["squad.get", "task.resolveAndon", "runtime.status"];
      const assistant = issue([squadId], methods);
      const source = await stageAsset(root, role, [
        ["prompt.md", Buffer.from("body")],
      ]);
      sourceCid = source.cid;
      const stored = await call(issue([squadId], ["role.put"]), "role.put", {
        squadId,
        generation,
        id: "dev",
        expectedRef: null,
        source,
      });
      assert.ok(stored.result, JSON.stringify(stored));
      const executionId = "worker-fixture";
      const dispatchId = uuidV7(clock.now());
      await recordExecution(squadId, {
        id: executionId,
        dispatchId,
        generation,
        taskId,
        stageId,
        role: "dev",
        kind: "worker",
        status: "running",
        startedAt: clock.now(),
        finishedAt: null,
        result: { kind: "pending" },
        diagnostics: [],
      });
      andon = { atRev: 7 };
      const worker = issue([squadId], methods, {
        actor: "Worker",
        dispatch: {
          active: true,
          squadId,
          generation,
          role: "dev",
          taskId,
          stageId,
          runtimeId: bootId,
          executionId,
          dispatchId,
          assignment: { kind: "proposal" },
          createdBacklogIds: new Set(),
        },
      });
      const mcp = new Mcp(gateway);
      let responseId = 0;
      async function send(grant, method, params, session) {
        const headers = {};
        let raw;
        let status;
        const res = {
          setHeader(name, value) {
            headers[name] = value;
          },
          writeHead(code) {
            status = code;
            return this;
          },
          end(body) {
            raw = body;
          },
        };
        const req = {
          headersDistinct: session
            ? {
                "mcp-session-id": [session],
                "mcp-protocol-version": ["2025-11-25"],
              }
            : {},
        };
        await mcp.post(
          req,
          res,
          {
            jsonrpc: "2.0",
            ...(method.startsWith("notifications/")
              ? {}
              : { id: ++responseId }),
            method,
            params,
          },
          grant,
          grant.signal,
        );
        assert.equal(status, method.startsWith("notifications/") ? 202 : 200);
        return { headers, body: raw && JSON.parse(raw) };
      }
      async function open(grant) {
        const init = await send(grant, "initialize", {
          capabilities: {},
          clientInfo: { name: "contract", version: "1" },
          protocolVersion: "2025-11-25",
        });
        assert.equal(init.body.result.protocolVersion, "2025-11-25");
        const session = init.headers["mcp-session-id"];
        assert.ok(session);
        await send(grant, "notifications/initialized", {}, session);
        return async (method, params) =>
          (await send(grant, method, params, session)).body;
      }
      try {
        assert.equal(grants.valid(worker), true);
        const assistantMcp = await open(assistant);
        const workerMcp = await open(worker);
        const tools = async (channel) =>
          (await channel("tools/list", {})).result.tools.map(
            ({ name }) => name,
          );
        assert.ok((await tools(assistantMcp)).includes("task.resolveAndon"));
        assert.ok(!(await tools(workerMcp)).includes("task.resolveAndon"));
        const allowed = await workerMcp("tools/call", {
          name: "squad.get",
          arguments: { squadId },
        });
        assert.ok(allowed.result, JSON.stringify(allowed));
        assert.equal(allowed.result.structuredContent.name, "Andon");
        const status = () =>
          call(assistant, "runtime.status", { squadId, scope: [] });
        const before = (await status()).result;
        assert.deepEqual(
          before.blockers.map(({ kind }) => kind),
          ["andon"],
        );
        const pair = await host.pair(squadId);
        const args = {
          squadId,
          generation,
          taskId,
          expectedAndonRev: 7,
          reason: "forbidden",
        };
        const direct = await call(worker, "task.resolveAndon", args);
        assert.equal(direct.error?.data?.code, "FORBIDDEN");
        const denied = await workerMcp("tools/call", {
          name: "task.resolveAndon",
          arguments: args,
        });
        assert.deepEqual(denied.error, {
          code: -32602,
          message: "Invalid or unavailable tool",
        });
        assert.equal(grants.valid(worker), true);
        assert.deepEqual((await status()).result, before);
        assert.deepEqual(await host.pair(squadId), pair);
        assert.deepEqual(await host.pins(squadId), []);
      } finally {
        await mcp.close();
      }
    },
  );
}
