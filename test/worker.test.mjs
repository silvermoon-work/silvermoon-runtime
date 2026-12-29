import assert from "node:assert/strict";
import { createServer } from "node:http";
import {
  mkdir,
  mkdtemp,
  rm,
  readFile,
  rename,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { createHash } from "node:crypto";
import wabtFactory from "wabt";

test("G2–G4: real ACP processes, loopback MCP and revocable dispatches", async (t) => {
  const { startWorker } = await import("../dist/worker.js");
  const { linuxSupervisor } = await import("../dist/process.js");
  const { startCheck } = await import("../dist/checker.js");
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
    seen.push([token.id, method, token.attempt]);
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
      const previous = [...tokens.values()].filter((token) => token.id === id);
      assert.ok(previous.every((token) => token.state === "closed"));
      const value = `Bearer SECRET_SENTINEL-${id}-${previous.length}`;
      const token = { id, attempt: previous.length, state: "prepared" };
      tokens.set(value, token);
      return {
        url,
        headers: [{ name: "Authorization", value }],
        refreshed: !cannotRefresh.has(id),
        async confirm() {
          assert.ok(seen.some((e) => e[0] === id));
          return (
            !denyConfirmation.has(id) &&
            seen
              .filter((e) => e[0] === id && e[2] === token.attempt)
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
      if (unknownReceipts.has(id)) return "unknown";
      return receipts.has(id) ? "confirmed" : "absent";
    },
  };
  const tool = (id, name = "submit", args = {}, attempt = 0) =>
    fetch(url, {
      method: "POST",
      headers: {
        Authorization: `Bearer SECRET_SENTINEL-${id}-${attempt}`,
      },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name, arguments: args },
      }),
    });
  const late = async (id, attempt) =>
    assert.equal((await tool(id, "submit", {}, attempt)).status, 403);
  let serial = 0;
  const failRevocation = new Set();
  const cannotRefresh = new Set();
  const denyConfirmation = new Set();
  const unknownReceipts = new Set();
  const command = join(root, "agent-node");
  await symlink(process.execPath, command);
  function run(mode, history, changes = {}, supervisor = linuxSupervisor) {
    const executionId = `execution-${++serial}`;
    const events = [];
    const adapter = {
      id: "local",
      name: "Fixture",
      command,
      args: [
        new URL("./agent.mjs", import.meta.url).pathname,
        mode,
        join(root, `${mode}.state`),
      ],
      startDir: root,
    };
    const handle = startWorker(
      {
        executionId,
        key,
        binding: {
          adapter: "local",
          model: "model-b",
          options: { reasoning: "high", strict: true },
        },
        adapter,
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
    return { executionId, handle, events, adapter };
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
  const fixed = {
    model: "model-b",
    options: { reasoning: "high", strict: true },
  };
  assert.equal(
    (await run("fixed", undefined, { cwd: "", fixed }).handle.done).stopReason,
    "end_turn",
  );
  assert.ok(
    (await run("fixed").handle.done).diagnostics.includes("MODEL_UNVERIFIED"),
  );
  const denied = run("load");
  denyConfirmation.add(denied.executionId);
  assert.ok((await denied.handle.done).diagnostics.includes("MCP_DENIED"));
  assert.equal(
    denied.events.some((e) => e.state === "running"),
    false,
  );
  await late(denied.executionId);

  const original = run("load");
  const { history } = await original.handle.done;
  assert.ok(history);
  const fresh = run("load", history);
  cannotRefresh.add(fresh.executionId);
  for (const next of [
    fresh,
    run("load", history, {
      adapter: { ...original.adapter, id: "other" },
      binding: { adapter: "other", model: "model-b", options: {} },
    }),
    run("load", history, {
      binding: { adapter: "local", model: "model-a", options: {} },
    }),
  ]) {
    const result = await next.handle.done;
    assert.equal(result.stopReason, "end_turn");
    assert.notEqual(result.history.sessionId, history.sessionId);
  }
  await rename(otherDirectory, join(root, "old-other"));
  await mkdir(otherDirectory);
  const initialDir = await run("load", undefined, { cwd: otherDirectory })
    .handle.done;
  await rename(otherDirectory, join(root, "replaced-other"));
  await mkdir(otherDirectory);
  const replacedDir = await run("load", initialDir.history, {
    cwd: otherDirectory,
  }).handle.done;
  assert.notEqual(initialDir.history.sessionId, replacedDir.history.sessionId);
  const executableHistory = (await run("load").handle.done).history;
  assert.ok(executableHistory);
  const replacement = join(root, "replacement");
  await writeFile(replacement, `#!/bin/sh\nexec "${process.execPath}" "$@"\n`, {
    mode: 0o700,
  });
  await rename(replacement, command);
  const replacedProgram = await run("load", executableHistory).handle.done;
  assert.notEqual(
    executableHistory.sessionId,
    replacedProgram.history.sessionId,
  );

  for (const [mode, code] of [
    ["missing-history", null],
    ["other-missing", "ACP_ERROR"],
    ["uncertain-history", "ACP_ERROR"],
  ]) {
    const first = await run(mode).handle.done;
    assert.ok(first.history);
    const next = run(mode, first.history);
    const result = await next.handle.done;
    await late(next.executionId);
    if (code) {
      assert.ok(result.diagnostics.includes(code));
      assert.equal(result.stopReason, null);
      assert.equal(receipts.has(next.executionId), false);
    } else {
      assert.equal(result.stopReason, "end_turn");
      assert.notEqual(result.history.sessionId, first.history.sessionId);
      assert.equal(receipts.get(next.executionId), 1);
      assert.ok(
        seen.some(
          ([id, , attempt]) => id === next.executionId && attempt === 1,
        ),
      );
      await late(next.executionId, 1);
    }
    const unknown = run("disconnect");
    unknownReceipts.add(unknown.executionId);
    const unconfirmed = await unknown.handle.done;
    assert.equal(unconfirmed.receipt, "unknown");
    assert.equal(unconfirmed.history, null);
    assert.equal(receipts.get(unknown.executionId), 1);
    await late(unknown.executionId);

    const routed = run("routing");
    assert.equal((await routed.handle.done).stopReason, "end_turn");
    assert.equal(routed.events.filter((e) => e.phase === "update").length, 1);
  }
  for (const [mode, code] of [
    ["version", "VERSION"],
    ["append", "APPEND_REQUIRED"],
    ["http", "HTTP_REQUIRED"],
    ["auth", "AUTH_REQUIRED"],
    ["option", "MODEL_UNVERIFIED"],
    ["ambiguous", "OPTION_MISMATCH"],
    ["stuck-option", "OPTION_MISMATCH"],
    ["drift", "OPTION_MISMATCH"],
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
    if (["ambiguous", "stuck-option"].includes(mode))
      assert.equal(
        runResult.events.some((e) => e.state === "running"),
        false,
      );
    if (mode === "drift") assert.equal(result.stopReason, "cancelled");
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

  const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");
  const wabt = await wabtFactory();
  const wasm = wabt.parseWat(
    "hold.wat",
    `(module
    (memory (export "memory") 1 2)
    (func (export "alloc") (param i32) (result i32) i32.const 16)
    (func (export "check") (param i32 i32) (result i64) (loop $spin br $spin) i64.const 0))`,
  );
  const checker = [
    ["check.wasm", Buffer.from(wasm.toBinary({}).buffer)],
    [
      "checker.json",
      Buffer.from('{"version":1,"entry":"check.wasm","parameters":{}}'),
    ],
  ].map(([path, bytes]) => ({
    path,
    bytes,
    kind: "file",
    digest: digest(bytes),
  }));
  wasm.destroy();
  const checkerRef = digest(
    JSON.stringify(checker.map(({ path, digest }) => [path, digest])),
  );
  const checkRunning = Promise.withResolvers();
  const workerRunning = Promise.withResolvers();
  const otherRunning = Promise.withResolvers();
  const otherGranted = Promise.withResolvers();
  const protectedRun = run("cancel", undefined, {
    authorizePermission() {
      workerRunning.resolve();
      return new Promise(() => {});
    },
  });
  let stopped = false;
  const check = startCheck({
    binding: {
      executionId: "check",
      submissionId: "submission",
      gateId: "gate",
      artifactDigest: "artifact",
    },
    checkerRef,
    checker,
    input: [],
    parameters: {},
    timeoutMs: 2000,
    authorized: (ref) => ref === checkerRef,
    verifyArtifact: () => true,
    isCurrent: () => !stopped,
    observe(event) {
      if (event.state === "running") checkRunning.resolve();
      if (event.diagnostic) checkRunning.reject(new Error(event.diagnostic));
    },
  });
  const other = run("load", undefined, {
    key: { ...key, taskId: "unrelated" },
    authorizePermission() {
      otherRunning.resolve();
      return otherGranted.promise;
    },
  });
  await Promise.all([
    Promise.race([
      checkRunning.promise,
      check.done.then((value) => assert.fail(JSON.stringify(value))),
    ]),
    workerRunning.promise,
    otherRunning.promise,
  ]);
  // The Runner port owns task selection; only the designated handles are stopped.
  const inFlightByTask = new Map([
    [key.taskId, [check, protectedRun.handle]],
    ["unrelated", [other.handle]],
  ]);
  for (let i = 0; i < 2; i++) {
    stopped = true;
    for (const handle of inFlightByTask.get(key.taskId)) handle.cancel();
  }
  otherGranted.resolve(true);
  assert.deepEqual(await check.done, { kind: "cancelled" });
  assert.equal((await protectedRun.handle.done).stopReason, "cancelled");
  assert.equal((await other.handle.done).receipt, "confirmed");
  assert.equal(receipts.has(protectedRun.executionId), false);
  await late(protectedRun.executionId);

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
