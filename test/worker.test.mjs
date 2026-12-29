import assert from "node:assert/strict";
import { createServer } from "node:http";
import { mkdir, mkdtemp, rm, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

test("G2–G4: real ACP processes, loopback MCP and revocable dispatches", async (t) => {
  const { startWorker } = await import("../dist/worker.js");
  const { linuxSupervisor } = await import("../dist/process.js");
  const root = await mkdtemp(join(tmpdir(), "sm-worker-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const key = {
    squadId: "01952cb3-4272-7fc2-8000-000000000001",
    generation: "01952cb3-4272-7fc2-8000-000000000002",
    taskId: "task",
    roleId: "role",
  };
  const otherDirectory = join(root, "other");
  await mkdir(otherDirectory);
  const tokens = new Map();
  const receipts = new Map();
  const seen = [];
  let enqueue;
  let release;
  const server = createServer(async (req, res) => {
    const token = tokens.get(req.headers.authorization);
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const { id, method, params } = JSON.parse(Buffer.concat(chunks).toString());
    if (method === "tools/call" && params.arguments?.wait === true) {
      await new Promise((resolve) => {
        release = resolve;
        enqueue();
      });
    }
    if (
      !token ||
      token.state === "closed" ||
      ![
        "initialize",
        "notifications/initialized",
        "tools/list",
        "tools/call",
      ].includes(method) ||
      (method === "tools/call" &&
        (token.state !== "active" || params.name !== "submit"))
    ) {
      res.writeHead(403).end();
      return;
    }
    seen.push([token.id, method]);
    if (method === "notifications/initialized") {
      assert.equal(id, undefined);
      res.writeHead(202).end();
      return;
    }
    if (method === "tools/call")
      receipts.set(token.id, (receipts.get(token.id) ?? 0) + 1);
    const result =
      method === "initialize"
        ? {
            protocolVersion: "2025-11-25",
            capabilities: { tools: {} },
            serverInfo: { name: "fixture", version: "1" },
          }
        : method === "tools/list"
          ? { tools: [{ name: "submit", inputSchema: { type: "object" } }] }
          : { content: [] };
    res
      .writeHead(200, { "Content-Type": "application/json" })
      .end(JSON.stringify({ jsonrpc: "2.0", id, result }));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const url = `http://127.0.0.1:${server.address().port}/worker`;
  const auth = {
    async prepare(id) {
      const value = `Bearer SECRET_SENTINEL-${id}`;
      const token = { id, state: "prepared" };
      tokens.set(value, token);
      return {
        url,
        headers: [{ name: "Authorization", value }],
        refreshed: true,
        async confirm() {
          assert.ok(seen.some((e) => e[0] === id));
          return (
            seen
              .filter((e) => e[0] === id)
              .map((e) => e[1])
              .join(",") === "initialize,notifications/initialized,tools/list"
          );
        },
        activate() {
          assert.equal(token.state, "prepared");
          token.state = "active";
        },
        close() {
          token.state = "closed";
        },
        async revoke() {
          assert.equal(token.state, "closed");
          if (failRevocation.has(id))
            throw new Error("test revocation failure");
        },
      };
    },
    async lookup(id) {
      return receipts.has(id) ? "confirmed" : "absent";
    },
  };
  const tool = (id, name = "submit", args = {}) =>
    fetch(url, {
      method: "POST",
      headers: {
        Authorization: `Bearer SECRET_SENTINEL-${id}`,
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name, arguments: args },
      }),
    });
  const late = async (id) => assert.equal((await tool(id)).status, 403);
  let serial = 0;
  const failRevocation = new Set();
  function run(mode, history, changes = {}, supervisor = linuxSupervisor) {
    const executionId = `execution-${++serial}`;
    const events = [];
    const handle = startWorker(
      {
        executionId,
        key,
        binding: {
          adapter: "local",
          model: "model-b",
          options: { reasoning: "high", strict: true },
        },
        adapter: {
          id: "local",
          name: "Fixture",
          command: process.execPath,
          args: [
            new URL("./agent.mjs", import.meta.url).pathname,
            mode,
            join(root, `${mode}.state`),
          ],
          startDir: root,
        },
        cwd: root,
        scope: ["submit", "other"],
        rolePrompt: history ? "role-v2" : "role-v1",
        prompt: "directive",
        history,
        isCurrent: () => true,
        timeoutMs: 1200,
        authorizePermission: async () => true,
        observe: (event) => events.push(event),
        ...changes,
      },
      supervisor,
      auth,
    );
    return { executionId, handle, events };
  }
  for (const mode of ["load", "resume", "no-receipt"]) {
    const first = run(mode);
    const one = await first.handle.done;
    const second = run(mode, one.history);
    const two = await second.handle.done;
    assert.equal(one.stopReason, "end_turn");
    assert.equal(two.stopReason, "end_turn");
    assert.deepEqual(first.events.find((e) => e.capabilities).capabilities, {
      version: 1,
      append: true,
      http: true,
      load: mode === "load",
      resume: mode !== "no-receipt",
      options: true,
    });
    assert.notEqual(one.instance, two.instance);
    assert.equal(one.receipt, mode === "no-receipt" ? "absent" : "confirmed");
    if (mode === "no-receipt")
      assert.notEqual(one.history.sessionId, two.history.sessionId);
    else {
      assert.equal(one.history.sessionId, two.history.sessionId);
      assert.equal(
        second.events.filter((e) => e.phase === "update" && e.historical)
          .length,
        1,
      );
      assert.equal(receipts.get(second.executionId), 1);
      for (const change of [
        { key: { ...key, generation: "01952cb3-4272-7fc2-8000-000000000003" } },
        ...(mode === "load"
          ? [
              {
                key: {
                  ...key,
                  squadId: "01952cb3-4272-7fc2-8000-000000000004",
                },
              },
              { key: { ...key, taskId: "other-task" } },
              { key: { ...key, roleId: "other-role" } },
              { cwd: otherDirectory },
              { scope: ["submit"] },
            ]
          : []),
      ]) {
        const nextRun = run(mode, two.history, change);
        const next = await nextRun.handle.done;
        assert.equal(next.stopReason, "end_turn");
        assert.notEqual(two.history.sessionId, next.history.sessionId);
        assert.equal(
          nextRun.events.some((event) => event.historical),
          false,
        );
        await late(nextRun.executionId);
      }
    }
    const badCwd = run("load", undefined, { cwd: join(root, "missing") });
    assert.ok((await badCwd.handle.done).diagnostics.includes("CWD"));
    assert.equal(
      badCwd.events.some((event) => event.instance),
      false,
    );
    await late(first.executionId);
    await late(second.executionId);
  }
  for (const [mode, code] of [
    ["version", "VERSION"],
    ["append", "APPEND_REQUIRED"],
    ["http", "HTTP_REQUIRED"],
    ["auth", "AUTH_REQUIRED"],
    ["option", "MODEL_UNVERIFIED"],
    ["pollution", "PROTOCOL"],
    ["exit", "EXIT"],
    ["disconnect", "DISCONNECTED"],
    ["timeout", "TIMEOUT"],
  ]) {
    const runResult = run(mode);
    const result = await runResult.handle.done;
    assert.ok(
      result.diagnostics.includes(code),
      `${mode}: ${JSON.stringify(result.diagnostics)}`,
    );
    assert.equal(runResult.events.at(-1).state, "finished");
    if (mode === "exit")
      assert.equal(
        runResult.events.find((e) => e.exitCode !== undefined).exitCode,
        17,
      );
    if (["version", "append", "http", "auth"].includes(mode))
      assert.equal(
        seen.some((e) => e[0] === runResult.executionId),
        false,
      );
    assert.doesNotMatch(JSON.stringify(runResult.events), /SECRET_SENTINEL/);
    await late(runResult.executionId);
    if (mode === "disconnect") {
      assert.equal(result.receipt, "confirmed");
      const child = Number(
        await readFile(join(root, "disconnect.state.child"), "utf8"),
      );
      const live = await readFile(`/proc/${child}/stat`, "utf8").then(
        (stat) => !/^\S+ \(.*\) [ZX] /.test(stat),
        (error) => {
          if (error.code === "ENOENT") return false;
          throw error;
        },
      );
      assert.equal(live, false);
    }
  }
  let requested;
  const pending = new Promise((resolve) => {
    requested = resolve;
  });
  const cancel = run("cancel", undefined, {
    authorizePermission: () => {
      requested();
      return new Promise(() => {});
    },
  });
  await pending;
  assert.equal((await tool(cancel.executionId, "assistant-only")).status, 403);
  const queued = new Promise((resolve) => {
    enqueue = resolve;
  });
  const inFlight = tool(cancel.executionId, "submit", { wait: true });
  await queued;
  cancel.handle.cancel();
  cancel.handle.cancel();
  release();
  assert.equal((await inFlight).status, 403);
  const result = await cancel.handle.done;
  assert.equal(result.stopReason, "cancelled");
  assert.deepEqual(cancel.events.map((e) => e.state).filter(Boolean), [
    "starting",
    "running",
    "cancelling",
    "finished",
  ]);
  assert.equal(receipts.has(cancel.executionId), false);
  await late(cancel.executionId);

  const revoke = run("no-receipt");
  failRevocation.add(revoke.executionId);
  assert.ok((await revoke.handle.done).diagnostics.includes("REVOKE"));
  await late(revoke.executionId);

  let noProof;
  const isolated = new Promise((resolve) => {
    noProof = resolve;
  });
  let settled = false;
  const withheld = run(
    "no-receipt",
    undefined,
    {
      observe: (e) => {
        if (e.diagnostic === "ISOLATION") noProof();
      },
    },
    {
      async start(spec) {
        const managed = await linuxSupervisor.start(spec);
        return {
          ...managed,
          async stop() {
            assert.equal(await managed.stop(), "exited");
            return null;
          },
        };
      },
    },
  );
  void withheld.handle.done.then(() => {
    settled = true;
  });
  await isolated;
  assert.equal(settled, false);
  await late(withheld.executionId);
  t.diagnostic(
    "ACP v1: append, HTTP, load/resume, select+boolean; revoke, queued commit refusal and exit proof verified",
  );
});
