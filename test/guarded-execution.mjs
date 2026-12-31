import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { readdir, readFile, rm, rmdir } from "node:fs/promises";
import { createServer } from "node:http";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import wabtFactory from "wabt";
import {
  Executions,
  ResourcePool,
} from "../packages/runtime-daemon/dist/index.js";
import { startCheck } from "../dist/checker.js";
import { startWorker } from "../dist/worker.js";
import { makeTestHome } from "../packages/runtime-daemon/test/fixtures/home.ts";

const digest = (data) => createHash("sha256").update(data).digest("hex");

async function fixture(t) {
  const home = await makeTestHome("sm-guarded-execution-");
  const cwd = process.platform === "win32" ? join(home, "run") : home;
  const resources = new ResourcePool(1);
  const failures = [];
  const executions = new Executions(
    resources,
    () => {},
    (id) => failures.push(id),
  );
  const isolation = [];
  const squadId = "squad";
  t.after(async () => {
    try {
      await executions.close();
      assert.deepEqual(failures, []);
      assert.equal(resources.hasLease(squadId), false);
      assert.deepEqual(
        (await readdir(cwd)).sort(),
        isolation.map(({ id }) => `${id}.empty`).sort(),
      );
      for (const { id, pid, created } of isolation) {
        const path = join(cwd, `${id}.empty`);
        assert.equal(
          await readFile(path, "utf8"),
          `v1 ${id} ${pid} ${created}\n`,
        );
        await rm(path);
      }
    } finally {
      await rmdir(cwd);
      if (cwd !== home) await rmdir(home);
    }
  });
  return {
    cwd,
    supervisor: {
      start(spec) {
        const id = randomUUID();
        return executions.startBusiness(squadId, id, ["workspace"], spec, {
          evidence: { directory: cwd, id },
          async beforeRelease(identity) {
            assert.equal(resources.hasLease(squadId), true);
            assert.equal(resources.reserve("other", "other", []), undefined);
            isolation.push({ id, ...identity });
          },
        });
      },
    },
  };
}

export function registerGuardedSmoke() {
  test("guarded shutdown distinguishes supervisor cleanup from a natural nonzero exit", async (t) => {
    const { cwd, supervisor } = await fixture(t);
    const start = (script) =>
      supervisor.start({
        command: process.execPath,
        args: ["-e", script],
        cwd,
      });
    const forced = await start(
      "console.log('ready'); setInterval(() => {}, 1000)",
    );
    try {
      const [ready] = await once(forced.child.stdout, "data", {
        signal: AbortSignal.timeout(5_000),
      });
      assert.equal(ready.toString().trim(), "ready");
    } finally {
      assert.equal(await forced.stop(), "isolated");
    }
    const natural = await start("process.exit(17)");
    assert.deepEqual(await natural.exit, { code: 17, signal: null });
    assert.equal(await natural.stop(), "exited");
  });

  test(
    "the guarded Checker consumes isolated pipes and distinguishes a verdict from a WASM trap",
    { timeout: 15_000 },
    async (t) => {
      const { supervisor } = await fixture(t);
      const input = Buffer.from("delivery\n");
      const binding = {
        executionId: "execution",
        submissionId: 1,
        gateId: "gate",
        artifactDigest: digest(input),
      };
      const evidence = [{ path: "index.md", rule: "heading", line: 1 }];
      const reply = Buffer.from(
        JSON.stringify({
          version: 1,
          binding,
          verdict: "fail",
          reason: "needs revision",
          evidence,
        }),
      );
      const escaped = Array.from(
        reply,
        (byte) => `\\${byte.toString(16).padStart(2, "0")}`,
      ).join("");
      const wabt = await wabtFactory();
      for (const trap of [false, true]) {
        const wat = wabt.parseWat(
          "guarded.wat",
          `(module
      (memory (export "memory") 1 2)
      (data (i32.const 16) "${escaped}")
      (func (export "alloc") (param i32) (result i32) i32.const 4096)
      (func (export "check") (param i32 i32) (result i64)
        ${trap ? "unreachable" : `i64.const ${(16n << 32n) | BigInt(reply.length)}`}))`,
        );
        const wasm = Buffer.from(wat.toBinary({}).buffer);
        wat.destroy();
        const file = (path, bytes) => ({
          path,
          bytes,
          kind: "file",
          digest: digest(bytes),
        });
        const checker = [
          file(
            "checker.json",
            Buffer.from('{"version":1,"entry":"check.wasm","parameters":{}}'),
          ),
          file("check.wasm", wasm),
        ];
        const checkerRef = digest(
          JSON.stringify(
            checker.map(({ path, digest }) => [path, digest]).sort(),
          ),
        );
        assert.deepEqual(
          await startCheck(
            {
              binding,
              checkerRef,
              checker,
              input: [file("index.md", input)],
              timeoutMs: 4500,
              parameters: {},
              authorized: (ref) => ref === checkerRef,
              verifyArtifact: (files) =>
                files[0]?.digest === binding.artifactDigest,
              isCurrent: () => true,
            },
            supervisor,
          ).done,
          trap
            ? { kind: "error", diagnostic: "CHECK_TRAP" }
            : {
                kind: "decision",
                verdict: "fail",
                reason: "needs revision",
                evidence,
              },
        );
      }
    },
  );

  test(
    "the guarded ACP Agent missing append cannot prepare authority or receive a prompt",
    { timeout: 15_000 },
    async (t) => {
      const { cwd, supervisor } = await fixture(t);
      const trace = join(cwd, "agent.trace");
      const agent = fileURLToPath(new URL("./agent.mjs", import.meta.url));
      try {
        const result = await startWorker(
          {
            executionId: "execution",
            key: {
              squadId: "squad",
              generation: "generation",
              taskId: "task",
              roleId: "dev",
            },
            adapter: {
              id: "fixture",
              name: "fixture",
              command: process.execPath,
              args: [agent, "append-absent", join(cwd, "state"), trace],
              startDir: cwd,
            },
            binding: { adapter: "fixture", model: "model-b", options: {} },
            cwd,
            scope: [],
            rolePrompt: "Role",
            prompt: "Business prompt",
            timeoutMs: 4500,
            isCurrent: () => true,
            authorizePermission: async () => false,
          },
          supervisor,
          {
            prepare() {
              assert.fail("capability failure must precede authorization");
            },
            async lookup() {
              return "absent";
            },
          },
        ).done;
        assert.ok(
          result.diagnostics.includes("APPEND_REQUIRED"),
          result.diagnostics.join(","),
        );
        assert.equal(result.receipt, "absent");
        assert.deepEqual(
          (await readFile(trace, "utf8"))
            .trim()
            .split("\n")
            .map((line) => JSON.parse(line)[0]),
          ["initialize"],
        );
      } finally {
        await rm(trace, { force: true });
      }
    },
  );
}

if (import.meta.main) registerGuardedSmoke();
const legacyTest = (...args) => {
  if (import.meta.main) test(...args);
};
legacyTest(
  "end_turn with no business call remains an absent receipt under guarded ACP",
  { timeout: 15_000 },
  async (t) => {
    const { cwd, supervisor } = await fixture(t);
    const state = join(cwd, "state");
    const agent = fileURLToPath(new URL("./agent.mjs", import.meta.url));
    const observed = [];
    let gate = "prepared";
    const server = createServer(async (req, res) => {
      const body = [];
      for await (const chunk of req) body.push(chunk);
      const { method, id } = JSON.parse(Buffer.concat(body));
      observed.push([gate, method]);
      if (
        gate !== "prepared" ||
        req.headers.authorization !== "Bearer fixture"
      ) {
        res.writeHead(403).end();
      } else if (method === "notifications/initialized") {
        res.writeHead(202).end();
      } else {
        res.writeHead(200, { "Content-Type": "application/json" }).end(
          JSON.stringify({
            jsonrpc: "2.0",
            id,
            result:
              method === "initialize"
                ? {
                    protocolVersion: "2025-11-25",
                    capabilities: { tools: {} },
                    serverInfo: { name: "fixture", version: "1" },
                  }
                : { tools: [] },
          }),
        );
      }
    });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    try {
      const result = await startWorker(
        {
          executionId: "execution",
          key: {
            squadId: "squad",
            generation: "generation",
            taskId: "task",
            roleId: "dev",
          },
          adapter: {
            id: "fixture",
            name: "fixture",
            command: process.execPath,
            args: [agent, "no-receipt", state],
            startDir: cwd,
          },
          binding: {
            adapter: "fixture",
            model: "model-b",
            options: { reasoning: "high", strict: true },
          },
          cwd,
          scope: [],
          rolePrompt: "Role",
          prompt: "directive",
          timeoutMs: 4500,
          isCurrent: () => true,
          authorizePermission: async () => true,
        },
        supervisor,
        {
          async prepare() {
            return {
              url: `http://127.0.0.1:${server.address().port}/worker`,
              headers: [{ name: "Authorization", value: "Bearer fixture" }],
              refreshed: false,
              async confirm() {
                return observed.length === 3;
              },
              activate() {
                gate = "active";
              },
              close() {
                gate = "closed";
              },
              async revoke() {
                assert.equal(gate, "closed");
              },
            };
          },
          async lookup() {
            return "absent";
          },
        },
      ).done;
      assert.equal(result.stopReason, "end_turn", result.diagnostics.join(","));
      assert.equal(result.receipt, "absent");
      assert.deepEqual(result.diagnostics, []);
      assert.equal(gate, "closed");
      assert.deepEqual(observed, [
        ["prepared", "initialize"],
        ["prepared", "notifications/initialized"],
        ["prepared", "tools/list"],
      ]);
    } finally {
      await new Promise((resolve) => server.close(resolve));
      await rm(state, { force: true });
    }
  },
);
