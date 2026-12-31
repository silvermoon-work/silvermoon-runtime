import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import { uuidV7 } from "../../packages/runtime-daemon/dist/gateway.js";
import { role, stageAsset, TaskCore } from "./r4-access.mjs";
import { lightCase } from "./r4-runtime.mjs";

const skillPath = "skills/required/SKILL.md";

export async function workerPreflight(mode) {
  const expected = mode === "unbound" ? "BINDING_MISSING" : "ROLE_INVALID";
  const scope = new Set();
  let blockedSkill = 0;
  let launches = 0;
  await lightCase(
    {
      config: {
        core: { abiVersion: "0.2.0", SilvermoonCore: TaskCore },
        runner: true,
        validatePolicy: () => true,
        authorizeSource: (_call, source) =>
          source.kind === "cid" && scope.has(source.cid),
      },
      startBusiness() {
        launches++;
        assert.fail("preflight must not launch business work");
      },
      wrapHost(host) {
        if (mode !== "missing-skill") return host;
        return {
          ...host,
          reader(cid) {
            const reader = host.reader(cid);
            return {
              ...reader,
              async downloadFile(input) {
                const file = await reader.downloadFile(input);
                if (!input.target.path.endsWith(`/dev/${skillPath}`))
                  return file;
                blockedSkill++;
                return { ...file, status: 404 };
              },
            };
          },
        };
      },
    },
    async ({
      home,
      root,
      create,
      issue,
      call,
      gateway,
      startRunner,
      clock,
      reports,
    }) => {
      const { squadId, generation } = await create("Runner");
      const methods = [
        "policy.put",
        "role.put",
        "task.create",
        "runtime.subscribe",
        "execution.list",
        "execution.get",
        "runtime.status",
      ];
      const grant = issue([squadId], methods);
      async function send(method, params) {
        const reply = await call(grant, method, { squadId, ...params });
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      }
      if (mode !== "unbound") {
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
        await send("policy.put", {
          expectedVersion: 0,
          concurrency: 1,
          defaultBinding: { adapter: "fixture", model: "fixture", options: {} },
          roleBindings: {},
        });
      }
      if (mode === "missing-skill") {
        const contents = Buffer.from("body");
        const source = await stageAsset(
          root,
          {
            ...role,
            skills: [{ id: "required", path: skillPath }],
            files: [...role.files, { path: skillPath, size: contents.length }],
          },
          [
            ["prompt.md", contents],
            [skillPath, contents],
          ],
        );
        scope.add(source.cid);
        await send("role.put", {
          generation,
          id: "dev",
          expectedRef: null,
          source,
        });
      }
      const taskId = "preflight";
      await send("task.create", {
        generation,
        title: "Not dispatched",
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
      const events = [];
      const terminal = Promise.withResolvers();
      const timeout = setTimeout(
        () =>
          terminal.reject(
            new Error(`no terminal execution: ${mode}, ${reports.join(",")}`),
          ),
        3000,
      );
      const unlisten = feed.listen((event) => {
        if (event.event !== "runtime") return;
        events.push(event.data.rev);
        if (events.length === 2) terminal.resolve();
      });
      try {
        startRunner();
        await terminal.promise;
        const listed = await send("execution.list", {
          page: { limit: 20, cursor: null },
          scope: [],
          filter: [],
        });
        assert.equal(listed.items.length, 1);
        const [execution] = listed.items;
        assert.equal(execution.taskId, taskId);
        assert.equal(execution.status, "finished");
        const detail = await send("execution.get", {
          executionId: execution.id,
        });
        assert.deepEqual(detail.result, { kind: "error", code: expected });
        assert.equal(detail.diagnostics[0].code, expected);
        assert.equal(launches, 0);
        assert.equal(blockedSkill, mode === "missing-skill" ? 1 : 0);
        assert.equal(
          (await send("runtime.status", { scope: [] })).activeExecutions,
          0,
        );
        assert.deepEqual(reports, []);
      } finally {
        clearTimeout(timeout);
        unlisten();
      }
    },
  );
}
