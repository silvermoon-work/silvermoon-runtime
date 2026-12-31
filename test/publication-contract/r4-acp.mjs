import assert from "node:assert/strict";
import { join } from "node:path";
import { PassThrough, Writable } from "node:stream";
import { startWorker } from "../../dist/worker.js";
import { lightCase } from "./r4-runtime.mjs";

const cases = {
  "append-absent": ["APPEND_REQUIRED", ["initialize"], []],
  http: ["APPEND_REQUIRED", ["initialize"], []],
  auth: ["AUTH_REQUIRED", ["initialize", "auth/status"], []],
  "runtime-fixed": [
    "MODEL_UNVERIFIED",
    ["initialize", "session/new"],
    ["prepare", "close", "revoke"],
  ],
  "bad-workspace": ["CWD", [], []],
  "bad-start-dir": ["CWD", [], []],
  "startup-exit": ["DISCONNECTED", [], []],
  "runtime-text-only": [
    null,
    ["initialize", "session/new", "session/prompt"],
    ["prepare", "confirm", "activate", "close", "revoke"],
  ],
};

export async function workerProtocol(mode) {
  const [diagnostic, expectedMessages, expectedAuthority] = cases[mode];
  await lightCase({}, async ({ home }) => {
    const calls = [];
    const authority = [];
    const progress = [];
    const output = new PassThrough();
    const errors = new PassThrough();
    const closed = Promise.withResolvers();
    const stdin = new Writable({
      write(bytes, _encoding, done) {
        try {
          const { id, method, params } = JSON.parse(bytes.toString());
          if (mode === "startup-exit") {
            assert.equal(method, "initialize");
            queueMicrotask(() => output.end());
            done();
            return;
          }
          assert.ok(!calls.includes(method), method);
          calls.push(method);
          const send = (payload) =>
            queueMicrotask(() =>
              output.write(
                `${JSON.stringify({ jsonrpc: "2.0", ...payload })}\n`,
              ),
            );
          const respond = (result) => send({ id, result });
          switch (method) {
            case "initialize":
              respond({
                protocolVersion: 1,
                agentCapabilities: {
                  mcpCapabilities: { http: mode !== "http" },
                  sessionCapabilities:
                    mode === "append-absent" ? {} : { systemPrompt: {} },
                  ...(mode === "auth" ? { auth: { status: {} } } : {}),
                },
              });
              break;
            case "auth/status":
              respond({ state: "unauthenticated" });
              break;
            case "session/new":
              assert.equal(params.cwd, home);
              assert.deepEqual(params.systemPrompt, {
                mode: "append",
                content: [{ type: "text", text: "role" }],
              });
              respond({
                sessionId: "light-session",
                ...(mode === "runtime-fixed"
                  ? {}
                  : {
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
                    }),
              });
              break;
            case "session/prompt":
              assert.equal(authority.at(-1), "activate");
              assert.deepEqual(params.prompt, [{ type: "text", text: "work" }]);
              send({
                method: "session/update",
                params: {
                  sessionId: "light-session",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "done" },
                  },
                },
              });
              respond({ stopReason: "end_turn" });
              break;
            default:
              assert.fail(`unexpected ACP message: ${method}`);
          }
          done();
        } catch (error) {
          closed.reject(error);
          done(error);
        }
      },
    });
    const supervisor = {
      async start(spec) {
        assert.equal(spec.cwd, home);
        return {
          instance: "in-process ACP channel",
          child: { stdin, stdout: output, stderr: errors },
          // This is the lifecycle of the local stream pair, not native exit evidence.
          async stop() {
            return "exited";
          },
          exit: Promise.resolve({ code: 0, signal: null }),
        };
      },
    };
    const run = startWorker(
      {
        executionId: "light-execution",
        key: {
          squadId: "light-squad",
          generation: "light-generation",
          taskId: "task",
          roleId: "dev",
        },
        adapter: {
          id: "fixture",
          name: "Fixture",
          command: process.execPath,
          args: [],
          startDir: mode === "bad-start-dir" ? join(home, "missing") : home,
        },
        binding: { adapter: "fixture", model: "fixture", options: {} },
        cwd: mode === "bad-workspace" ? join(home, "missing-workspace") : "",
        scope: ["task.stage.submission.propose"],
        rolePrompt: "role",
        prompt: "work",
        timeoutMs: 2000,
        isCurrent: () => true,
        authorizePermission: async () =>
          assert.fail("unexpected permission request"),
        observe: (event) => progress.push(event),
      },
      supervisor,
      {
        async prepare() {
          authority.push("prepare");
          return {
            url: "http://127.0.0.1/mcp/worker",
            headers: [
              { name: "Authorization", value: "fixture-authorization" },
            ],
            refreshed: false,
            async confirm() {
              authority.push("confirm");
              return true;
            },
            activate() {
              authority.push("activate");
            },
            close() {
              authority.push("close");
            },
            async revoke() {
              authority.push("revoke");
            },
          };
        },
        async lookup() {
          authority.push("lookup");
          return "absent";
        },
      },
    );
    try {
      const result = await Promise.race([run.done, closed.promise]);
      assert.deepEqual(calls, expectedMessages);
      assert.deepEqual(authority, [...expectedAuthority, "lookup"]);
      assert.deepEqual(result.diagnostics, diagnostic ? [diagnostic] : []);
      assert.equal(result.receipt, "absent");
      assert.equal(result.stopReason, diagnostic ? null : "end_turn");
      assert.equal(progress.at(-1).state, "finished");
    } finally {
      run.cancel();
      await run.done;
      stdin.destroy();
      output.destroy();
      errors.destroy();
    }
  });
}
