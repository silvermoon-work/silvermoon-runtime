import assert from "node:assert/strict";
import { createServer } from "node:http";
import {
  mkdir,
  mkdtemp,
  rm,
  readFile,
  rename,
  symlink,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { createHash } from "node:crypto";
import wabtFactory from "wabt";
import {
  agentPath,
  fixtureProcessLive,
  getCheckerFixtureSupervisor,
  getFixtureSupervisor,
  renameLauncher,
  windows,
  writeLauncher,
} from "./execution-fixtures.mjs";

test("G2–G4: real ACP processes, loopback MCP and revocable dispatches", async (t) => {
  const { resolveBinding, startWorker } = await import("../dist/worker.js");
  const fixtureSupervisor = await getFixtureSupervisor();
  const { startCheck } = await import("../dist/checker.js");
  const { Fault } = await import("../dist/internal.js");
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
      if (denyReplacement.has(id) && previous.length)
        throw new Fault("MCP_DENIED");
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
          token.activated = true;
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
  const denyReplacement = new Set();
  const unknownReceipts = new Set();
  const command = join(root, windows ? "agent node.exe" : "agent-node");
  if (windows) await writeLauncher(command, "original");
  else await symlink(process.execPath, command);
  function run(mode, history, changes = {}, supervisor = fixtureSupervisor) {
    const executionId = `execution-${++serial}`;
    const events = [];
    const traceFile = join(root, `${executionId}.trace`);
    const adapter = {
      id: "local",
      name: "Fixture",
      command,
      args: [agentPath, mode, join(root, `${mode}.state`)],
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
        prompt: history ? "directive-v2" : "directive-v1",
        history,
        isCurrent: () => true,
        timeoutMs: mode === "timeout" ? 1200 : 5000,
        authorizePermission: async () => true,
        observe: (event) => events.push(event),
        ...changes,
      },
      {
        start: (spec) =>
          supervisor.start({ ...spec, args: [...spec.args, traceFile] }),
      },
      auth,
    );
    return {
      executionId,
      handle,
      events,
      adapter,
      trace: async () =>
        (await readFile(traceFile, "utf8"))
          .trimEnd()
          .split("\n")
          .map((line) => JSON.parse(line)),
    };
  }
  const untilWorker = (label, barrier, round) =>
    Promise.race([
      barrier,
      round.handle.done.then(({ diagnostics, stopReason }) =>
        assert.fail(
          `${label}: Worker finished early (${diagnostics.join(",") || stopReason})`,
        ),
      ),
    ]);
  for (const mode of ["append-absent", "append", "http"]) {
    await t.test(`required ACP capabilities: ${mode}`, async () => {
      const round = run(mode);
      const result = await round.handle.done;
      assert.deepEqual(result.diagnostics, ["APPEND_REQUIRED"]);
      assert.equal(result.receipt, "absent");
      assert.deepEqual(
        (await round.trace()).map(([method]) => method),
        ["initialize"],
      );
      assert.equal(
        [...tokens.values()].some((token) => token.id === round.executionId),
        false,
      );
    });
  }
  await t.test(
    "auth loss during setup prevents activation and prompt",
    async () => {
      const round = run("auth-expired");
      const result = await round.handle.done;
      assert.ok(
        result.diagnostics.includes("AUTH_REQUIRED"),
        result.diagnostics.join(","),
      );
      assert.equal(result.stopReason, null);
      assert.equal(result.receipt, "absent");
      assert.equal(
        round.events.some((event) => event.state === "running"),
        false,
      );
      assert.deepEqual(
        (await round.trace()).map(([method]) => method),
        ["initialize", "auth/status", "session/new"],
      );
      assert.equal(
        [...tokens.values()].find((token) => token.id === round.executionId)
          .activated,
        undefined,
      );
      await late(round.executionId);
    },
  );
  for (const [mode, code] of [
    ["auth-interactive", "INTERACTIVE"],
    ["auth-newer-update", "AUTH_REQUIRED"],
  ]) {
    const round = run(mode, undefined, {
      ...(mode === "auth-interactive"
        ? { authenticate: { methodId: "sign-in" } }
        : {}),
    });
    const result = await round.handle.done;
    assert.ok(
      result.diagnostics.includes(code),
      `${mode}: ${result.diagnostics.join(",")}`,
    );
    assert.deepEqual(
      (await round.trace()).map(([method]) => method),
      ["initialize", "auth/status"],
    );
    assert.equal(
      [...tokens.values()].some((token) => token.id === round.executionId),
      false,
    );
  }
  for (const mode of ["auth-ready", "auth-newer-response"]) {
    const round = run(mode);
    assert.equal((await round.handle.done).stopReason, "end_turn");
    assert.deepEqual(
      (await round.trace()).slice(0, 3).map(([method]) => method),
      ["initialize", "auth/status", "session/new"],
    );
  }
  const expired = run("auth-running", undefined, {
    authorizePermission: () => new Promise(() => {}),
  });
  const expiredResult = await expired.handle.done;
  assert.ok(expiredResult.diagnostics.includes("AUTH_REQUIRED"));
  assert.equal(expiredResult.stopReason, "cancelled");
  assert.equal(expiredResult.receipt, "absent");
  await late(expired.executionId);
  const policyDenied = run("policy-denied", undefined, {
    authorizePermission: async () => false,
  });
  assert.equal((await policyDenied.handle.done).receipt, "absent");
  assert.deepEqual(
    (await policyDenied.trace()).filter(
      ([method]) => method === "reverse/reply",
    ),
    [["reverse/reply", 100, { outcome: "selected", optionId: "deny" }]],
  );
  const role = { adapter: "local", model: "model-b", options: {} };
  const fallback = {
    adapter: "default",
    model: "model-a",
    options: { reasoning: "low", strict: true },
  };
  assert.deepEqual(resolveBinding(role, fallback), role);
  assert.deepEqual(resolveBinding(null, fallback), fallback);
  assert.throws(() => resolveBinding(null, null), { code: "BINDING_MISSING" });
  const roleRound = run("load", undefined, {
    binding: resolveBinding(role, fallback),
  });
  assert.equal((await roleRound.handle.done).stopReason, "end_turn");
  assert.deepEqual(
    (await roleRound.trace()).filter(
      ([method]) => method === "session/set_config_option",
    ),
    [["session/set_config_option", "vendor-model", "model-b", null]],
  );
  for (const mode of ["load", "resume", "no-receipt"]) {
    const first = run(mode);
    const one = await first.handle.done;
    const second = run(mode, one.history);
    const two = await second.handle.done;
    assert.equal(one.stopReason, "end_turn");
    assert.equal(two.stopReason, "end_turn");
    for (const [round, setup, roleText, directive, priorSession] of [
      [first, "session/new", "role-v1", "directive-v1", null],
      [
        second,
        mode === "no-receipt" ? "session/new" : `session/${mode}`,
        "role-v2",
        "directive-v2",
        mode === "no-receipt" ? null : one.history.sessionId,
      ],
    ]) {
      const observed = await round.trace();
      assert.deepEqual(
        observed.filter(
          ([method]) =>
            method === "initialize" || method.startsWith("session/"),
        ),
        [
          ["initialize"],
          [setup, priorSession, roleText],
          ["session/set_config_option", "vendor-model", "model-b", null],
          ["session/set_config_option", "reasoning", "high", null],
          ["session/set_config_option", "strict", true, "boolean"],
          ["session/prompt", directive],
        ],
      );
      if (mode !== "no-receipt") {
        assert.deepEqual(
          observed.filter(
            ([method, id]) =>
              method === "mcp/prepared" ||
              (method === "reverse/reply" && id === 97),
          ),
          [
            ["mcp/prepared", 403],
            ["reverse/reply", 97, { outcome: "cancelled" }],
          ],
        );
      }
      assert.equal(
        round.events.filter((e) => e.termination === "exited").length,
        1,
      );
    }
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
  for (const [label, changes] of [
    ["refresh refused", {}],
    [
      "different adapter",
      {
        adapter: { ...original.adapter, id: "other" },
        binding: { adapter: "other", model: "model-b", options: {} },
      },
    ],
    [
      "different model",
      { binding: { adapter: "local", model: "model-a", options: {} } },
    ],
  ]) {
    const next = run("load", history, changes);
    if (label === "refresh refused") cannotRefresh.add(next.executionId);
    const result = await next.handle.done;
    assert.equal(
      result.stopReason,
      "end_turn",
      `${label}: ${result.diagnostics.join(",")}`,
    );
    assert.deepEqual(
      (await next.trace()).filter(([method]) =>
        ["session/new", "session/load", "session/resume"].includes(method),
      ),
      [["session/new", null, "role-v2"]],
    );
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
  const replacement = join(root, windows ? "replacement.exe" : "replacement");
  await writeLauncher(replacement, "replacement");
  await renameLauncher(replacement, command);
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
      const deniedFresh = run(mode, first.history);
      denyReplacement.add(deniedFresh.executionId);
      const deniedResult = await deniedFresh.handle.done;
      assert.ok(
        deniedResult.diagnostics.includes("MCP_DENIED"),
        deniedResult.diagnostics.join(","),
      );
      assert.equal(deniedResult.receipt, "absent");
      assert.deepEqual(
        (await deniedFresh.trace()).filter(([method]) =>
          method.startsWith("session/"),
        ),
        [["session/load", first.history.sessionId, "role-v2"]],
      );
      await late(deniedFresh.executionId);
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
    if (["version", "auth"].includes(mode))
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
      assert.ok(Number.isSafeInteger(child) && child > 0);
      assert.equal(await fixtureProcessLive(child), false);
    }
  }
  let requested;
  const pending = new Promise((resolve) => {
    requested = resolve;
  });
  const permissionPolicy = Promise.withResolvers();
  const cancel = run("cancel", undefined, {
    authorizePermission: () => {
      requested();
      return permissionPolicy.promise;
    },
  });
  await untilWorker("pending permission", pending, cancel);
  assert.equal((await tool(cancel.executionId, "assistant-only")).status, 403);
  const queued = new Promise((resolve) => {
    enqueue = resolve;
  });
  const inFlight = tool(cancel.executionId, "submit", { wait: true });
  await untilWorker("queued commit", queued, cancel);
  cancel.handle.cancel();
  cancel.handle.cancel();
  permissionPolicy.resolve(true);
  release();
  assert.equal((await inFlight).status, 403);
  const result = await cancel.handle.done;
  assert.equal(result.stopReason, "cancelled");
  assert.deepEqual(
    (await cancel.trace()).filter(([method]) =>
      ["reverse/reply", "session/cancel"].includes(method),
    ),
    [["reverse/reply", 100, { outcome: "cancelled" }], ["session/cancel"]],
  );
  assert.equal(
    cancel.events.filter((e) => e.phase === "prompt-terminal").length,
    1,
  );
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
  const check = startCheck(
    {
      binding: {
        executionId: "check",
        submissionId: 12,
        gateId: "gate",
        artifactDigest: "artifact",
      },
      checkerRef,
      checker,
      input: [],
      parameters: {},
      timeoutMs: 5000,
      authorized: (ref) => ref === checkerRef,
      verifyArtifact: () => true,
      isCurrent: () => !stopped,
      observe(event) {
        if (event.state === "running") checkRunning.resolve();
        if (event.diagnostic) checkRunning.reject(new Error(event.diagnostic));
      },
    },
    await getCheckerFixtureSupervisor(),
  );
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
    untilWorker("target worker ready", workerRunning.promise, protectedRun),
    untilWorker("unrelated worker ready", otherRunning.promise, other),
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
        const managed = await fixtureSupervisor.start(spec);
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
  await untilWorker("isolation proof withheld", isolated, withheld);
  assert.equal(settled, false);
  await late(withheld.executionId);
  t.diagnostic(
    "ACP v1: append, HTTP, load/resume, select+boolean; revoke, queued commit refusal and exit proof verified",
  );
});
