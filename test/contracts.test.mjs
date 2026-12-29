import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  mkdtemp,
  readdir,
  readFile,
  writeFile,
  rm,
  rename,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import wabtFactory from "wabt";
import {
  checkRequest,
  checkResponse,
  checkCaller,
  checkFile,
  responseChannel,
} from "@silvermoon-ai/runtime-protocol";

const requestId = "01952cb3-4272-7fc2-8000-000000000001";
function requestCheck(method, params) {
  return checkRequest({
    jsonrpc: "2.0",
    id: requestId,
    method,
    params,
  });
}
function responseCheck(method, params, result) {
  const request = requestCheck(method, params);
  assert.equal(request.ok, true);
  return checkResponse(request.value, { jsonrpc: "2.0", id: requestId, result })
    .ok;
}

test("G8: local discovery results conform to upstream public Adapter schemas", async (t) => {
  const { AdapterDirectory } = await import("../dist/adapters.js");
  const { linuxSupervisor } = await import("../dist/process.js");
  const home = await mkdtemp(join(tmpdir(), "sm-public-adapters-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  const registration = {
    id: "public",
    name: "Local Agent",
    command: process.execPath,
    args: [fixture("./agent.mjs").pathname, "probe"],
    startDir: home,
  };
  await writeFile(
    join(home, "adapters.json"),
    JSON.stringify({
      version: 1,
      adapters: [
        registration,
        {
          ...registration,
          id: "unavailable",
          command: join(home, "uninstalled"),
        },
      ],
    }),
  );
  const directory = new AdapterDirectory(home, linuxSupervisor);
  const page = { limit: 1, cursor: null };
  const list = await directory.list(page);
  const homeCall = requestCheck("adapter.list", { page });
  assert.equal(
    checkCaller(homeCall.value, { actor: "Assistant", authorize: () => true })
      .ok,
    true,
  );
  assert.equal(
    checkCaller(homeCall.value, { actor: "Worker", authorize: () => true }).ok,
    false,
  );
  assert.equal(
    requestCheck("adapter.list", { page, squadId: requestId }).ok,
    false,
  );
  assert.equal(responseCheck("adapter.list", { page }, list), true);
  assert.equal(list.items[0].status, "unprobed");
  assert.equal(typeof list.next, "string");
  assert.equal(
    responseCheck("adapter.list", { page }, { ...list, next: 1 }),
    false,
  );
  const params = { id: "public", model: "model-a" };
  const result = await directory.get(params);
  assert.equal(responseCheck("adapter.get", params, result), true);
  assert.deepEqual(result.models, [
    { id: "model-a", name: "Model A" },
    { id: "model-b", name: "Model B" },
  ]);
  assert.deepEqual(result.options, [
    { id: "reasoning", type: "string", values: ["low", "high"] },
    { id: "strict", type: "boolean" },
  ]);
  assert.equal(
    responseCheck("adapter.get", params, { ...result, status: "unknown" }),
    false,
  );
  const { options, ...missingOptions } = result;
  assert.equal(responseCheck("adapter.get", params, missingOptions), false);
  assert.equal(
    responseCheck("adapter.get", params, {
      ...result,
      options: [...options, { id: "boolean", type: "boolean", values: [true] }],
    }),
    false,
  );
  const unavailable = { id: "unavailable", model: null };
  const failure = await directory.get(unavailable);
  assert.equal(responseCheck("adapter.get", unavailable, failure), true);
  assert.deepEqual([failure.models, failure.options], [null, null]);
  assert.equal(failure.diagnostics[0].code, "SPAWN");
});

test("G8: Checker file and info routes and scoped execution list use upstream validators", () => {
  const ref = "checker:fixture";
  const snapshot = { kind: "latest" };
  const info = { ref, read: { kind: "info" } };
  const readFile = { ref, read: { kind: "file", path: "check.wasm" } };
  const scope = { squadId: requestId };
  const batch = (method, params) =>
    requestCheck("batch", {
      ...scope,
      mode: { kind: "read", snapshot },
      operations: [{ method, params }],
    });
  assert.equal(batch("checker.get", info).ok, true);
  assert.equal(batch("checker.get", readFile).ok, false);
  assert.equal(batch("adapter.get", { id: "local", model: null }).ok, false);
  assert.equal(batch("execution.get", { executionId: "e" }).ok, false);
  const file = requestCheck("checker.get", { ...scope, snapshot, ...readFile });
  assert.equal(file.ok, true);
  assert.equal(responseChannel(file.value), "file");
  const metadata = { path: "check.wasm", size: 12, offset: 0, length: 12 };
  assert.equal(checkFile(file.value, metadata).ok, true);
  assert.equal(
    checkFile(file.value, { ...metadata, path: "other.wasm" }).ok,
    false,
  );
  assert.equal(
    requestCheck("checker.get", {
      ...scope,
      snapshot,
      ...info,
      ref: "role:fixture",
    }).ok,
    false,
  );
  const page = { limit: 1, cursor: null };
  const params = { ...scope, scope: [], filter: [], page };
  for (const status of ["starting", "running", "cancelling", "finished"]) {
    assert.equal(
      responseCheck("execution.list", params, {
        items: [
          { id: "e", taskId: "task", stageId: "verify", kind: "check", status },
        ],
        next: null,
      }),
      true,
    );
  }
  assert.equal(
    requestCheck("execution.list", { scope: [], filter: [], page }).ok,
    false,
  );
});

const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");
const wabt = await wabtFactory();
const compile = (source) => {
  const module = wabt.parseWat("fixture.wat", source);
  try {
    return Buffer.from(module.toBinary({}).buffer);
  } finally {
    module.destroy();
  }
};
function fixture(file) {
  return new URL(file, import.meta.url);
}

test("G1: discovery is stable and probing never creates a session", async (t) => {
  const { AdapterDirectory } = await import("../dist/adapters.js");
  const { identity, linuxSupervisor } = await import("../dist/process.js");
  const home = await mkdtemp(join(tmpdir(), "sm-adapters-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  const args = [fixture("./agent.mjs").pathname, "probe"];
  const launcher = join(home, "agent");
  const launch = async (label) => {
    const next = join(home, "agent-next");
    await writeFile(
      next,
      `#!/bin/sh\n# ${label}\nexec "${process.execPath}" "$@"\n`,
      { mode: 0o700 },
    );
    await rename(next, launcher);
  };
  await launch("original");
  const adapter = {
    id: "alpha",
    name: "same",
    command: launcher,
    args,
    startDir: home,
  };
  const config = (adapters) =>
    writeFile(
      join(home, "adapters.json"),
      JSON.stringify({ version: 1, adapters }),
    );
  let spawned = 0;
  const directory = new AdapterDirectory(home, {
    async start(spec) {
      spawned++;
      return linuxSupervisor.start(spec);
    },
  });
  assert.deepEqual(await directory.list({ limit: 1, cursor: null }), {
    items: [],
    next: null,
  });
  await config([{ ...adapter, id: "beta" }, adapter]);
  const configFile = join(home, "adapters.json");
  const original = await readFile(configFile);
  const page = await directory.list({ limit: 1, cursor: null });
  assert.deepEqual(page.items, [
    { id: "alpha", name: "same", status: "unprobed" },
  ]);
  assert.equal(spawned, 0);
  assert.deepEqual(await directory.list({ limit: 1, cursor: page.next }), {
    items: [{ id: "beta", name: "same", status: "unprobed" }],
    next: null,
  });
  assert.equal((await directory.probe("alpha", null)).options, null);
  const result = await directory.probe("alpha", "model-a");
  assert.equal(result.status, "available");
  assert.deepEqual(result.models, [
    { id: "model-a", name: "Model A" },
    { id: "model-b", name: "Model B" },
  ]);
  assert.deepEqual(result.options, [
    { id: "reasoning", type: "select", values: ["low", "high"] },
    { id: "strict", type: "boolean", values: [false, true] },
  ]);
  assert.equal(
    (await directory.probe("alpha", "unknown")).diagnostic,
    "MODEL_UNKNOWN",
  );
  assert.equal(
    (await directory.probe("alpha", "model-b")).diagnostic,
    "OPTIONS_UNVERIFIED",
  );
  assert.equal(
    (await directory.list({ limit: 2, cursor: null })).items[0].status,
    "available",
  );
  const proof = {
    adapterId: adapter.id,
    program: await identity(adapter.command, false),
    config: digest(original),
    model: "model-b",
    options: [{ id: "strict", type: "boolean", values: [false, true] }],
  };
  const trusted = new AdapterDirectory(home, linuxSupervisor, [proof]);
  assert.deepEqual(
    (await trusted.probe("alpha", "model-b")).options,
    proof.options,
  );
  const contradicting = new AdapterDirectory(home, linuxSupervisor, [
    { ...proof, options: [...proof.options, ...proof.options] },
  ]);
  assert.equal(
    (await contradicting.probe("alpha", "model-b")).diagnostic,
    "OPTION_MISMATCH",
  );
  const duplicate = new AdapterDirectory(home, linuxSupervisor, [proof, proof]);
  assert.equal(
    (await duplicate.probe("alpha", "model-b")).diagnostic,
    "OPTIONS_UNVERIFIED",
  );
  await launch("replacement");
  assert.equal(
    (await directory.list({ limit: 1, cursor: null })).items[0].status,
    "unprobed",
  );
  assert.equal(
    (await trusted.probe("alpha", "model-b")).diagnostic,
    "OPTIONS_UNVERIFIED",
  );
  assert.deepEqual(await readFile(configFile), original);
  await config([{ ...adapter, name: "renamed" }]);
  assert.equal(
    (await trusted.probe("alpha", "model-b")).diagnostic,
    "OPTIONS_UNVERIFIED",
  );
  await assert.rejects(directory.list({ limit: 1, cursor: page.next }), {
    code: "CURSOR_STALE",
  });
  await config([adapter, adapter]);
  await assert.rejects(directory.probe("alpha", null), {
    code: "CONFIG_INVALID",
  });
  await config([{ ...adapter, command: join(home, "uninstalled") }]);
  assert.equal((await directory.probe("alpha", null)).diagnostic, "SPAWN");
  assert.equal(
    (await directory.list({ limit: 1, cursor: null })).items[0].status,
    "unavailable",
  );
  await assert.rejects(directory.probe("beta", null), { code: "NOT_FOUND" });
  await assert.rejects(
    new AdapterDirectory(configFile, linuxSupervisor).list({
      limit: 1,
      cursor: null,
    }),
    { code: "CONFIG_READ" },
  );
  await writeFile(
    configFile,
    JSON.stringify({ version: 2, adapters: [adapter] }),
  );
  await assert.rejects(directory.list({ limit: 1, cursor: null }), {
    code: "CONFIG_INVALID",
  });
  await config([{ ...adapter, args: [args[0], "probe-no-options"] }]);
  const undiscoverable = await directory.probe("alpha", "model-a");
  assert.equal(undiscoverable.status, "available");
  assert.equal(undiscoverable.capabilities.options, false);
  assert.deepEqual(
    [undiscoverable.models, undiscoverable.options, undiscoverable.diagnostic],
    [null, null, "MODELS_UNVERIFIED"],
  );
});

test("G5/G6: isolated Checker returns decisions only for bound, valid output", async (t) => {
  const { startCheck, projectCheckResult } = await import("../dist/checker.js");
  const { linuxSupervisor } = await import("../dist/process.js");
  const home = await mkdtemp(join(tmpdir(), "sm-check-input-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  const bytes = Buffer.from("heading\n");
  const file = join(home, "index.md");
  await writeFile(file, bytes);
  const binding = {
    executionId: "e",
    submissionId: "s",
    gateId: "g",
    artifactDigest: digest(bytes),
  };
  const outcome = {
    version: 1,
    binding,
    verdict: "fail",
    reason: "needs review",
    evidence: [{ path: "index.md", rule: "heading", line: 1 }],
  };
  const code = (json, body = "", imports = "") => {
    const raw = Buffer.from(json);
    const encoded = Array.from(
      raw,
      (b) => `\\${b.toString(16).padStart(2, "0")}`,
    ).join("");
    return compile(`(module ${imports} (memory (export "memory") 1 2)
      (data (i32.const 16) "${encoded}")
      (func (export "alloc") (param i32) (result i32) i32.const 4096)
      (func (export "check") (param i32 i32) (result i64)
        ${body} i64.const ${(16n << 32n) | BigInt(raw.length)}))`);
  };
  const manifest = Buffer.from(
    '{"version":1,"entry":"check.wasm","parameters":{"strict":{"type":"boolean","required":true},"style":{"type":"string","required":true,"enum":["short","long"]}}}',
  );
  const start = (module, changes = {}, supervisor) => {
    const checker = [
      {
        path: "checker.json",
        kind: "file",
        bytes: manifest,
        digest: digest(manifest),
      },
      {
        path: "check.wasm",
        kind: "file",
        bytes: module,
        digest: digest(module),
      },
    ];
    const checkerRef = digest(
      Buffer.from(
        JSON.stringify(
          checker.map(({ path, digest }) => [path, digest]).sort(),
        ),
      ),
    );
    return startCheck(
      {
        binding,
        checkerRef,
        checker,
        authorized: (ref) => ref === checkerRef,
        input: [
          { path: "index.md", kind: "file", bytes, digest: digest(bytes) },
        ],
        timeoutMs: 2000,
        verifyArtifact: (files) =>
          digest(files[0].bytes) === binding.artifactDigest,
        parameters: { strict: true, style: "short" },
        isCurrent: () => true,
        ...changes,
      },
      supervisor,
    );
  };
  const run = (...args) => start(...args).done;
  const fail = code(
    JSON.stringify(outcome),
    "local.get 0 i32.const 0 i32.store8",
  );
  const executionParams = {
    squadId: requestId,
    executionId: binding.executionId,
  };
  function executionResult(result) {
    const execution = {
      id: binding.executionId,
      taskId: "task",
      stageId: "verify",
      kind: "check",
      status: "finished",
      startedAt: 1,
      finishedAt: 2,
      result: projectCheckResult(result),
      diagnostics: [],
    };
    assert.equal(
      responseCheck("execution.get", executionParams, execution),
      true,
    );
    const request = requestCheck("execution.get", executionParams);
    assert.equal(checkCaller(request.value, { actor: "Observer" }).ok, false);
    assert.equal(
      checkCaller(request.value, {
        actor: "Observer",
        authorize: (_, params) => params.squadId === requestId,
      }).ok,
      true,
    );
    assert.equal(
      responseCheck("execution.get", executionParams, {
        ...execution,
        result: { ...execution.result, evidence: [] },
      }),
      false,
    );
    return execution.result;
  }
  let isolation;
  const inspectHost = {
    async start(spec) {
      const managed = await linuxSupervisor.start(spec);
      isolation = Promise.all([
        readdir(spec.cwd),
        readFile(`/proc/${managed.child.pid}/environ`),
      ]);
      return managed;
    },
  };
  const failed = await run(fail, {}, inspectHost);
  assert.deepEqual(failed, {
    kind: "decision",
    verdict: "fail",
    reason: outcome.reason,
    evidence: outcome.evidence,
  });
  assert.deepEqual(executionResult(failed), { kind: "check", outcome: "fail" });
  const accepted = [];
  const sign = async (result, target = binding) => {
    const candidate = await result;
    if (
      candidate.kind === "decision" &&
      target.submissionId === binding.submissionId &&
      target.gateId === binding.gateId
    )
      accepted.push([target.submissionId, target.gateId, candidate.verdict]);
  };
  await sign(failed, { ...binding, gateId: "other" });
  await sign(failed);
  const [workdirFiles, hostEnvironment] = await isolation;
  assert.deepEqual(workdirFiles, []);
  assert.equal(hostEnvironment.length, 0);
  assert.equal(
    (
      await run(
        code(JSON.stringify({ ...outcome, verdict: "pass", reason: null })),
      )
    ).verdict,
    "pass",
  );
  assert.deepEqual(await readFile(file), bytes);
  const errors = [
    [fail, { authorized: () => false }, "CHECK_UNAUTHORIZED"],
    [fail, { parameters: {} }, "CHECK_PARAMETERS"],
    [
      fail,
      { parameters: { strict: "true", style: "short" } },
      "CHECK_PARAMETERS",
    ],
    [
      fail,
      { parameters: { strict: true, style: "short", extra: true } },
      "CHECK_PARAMETERS",
    ],
    [
      fail,
      { parameters: { strict: true, style: "other" } },
      "CHECK_PARAMETERS",
    ],
    [
      fail,
      {
        input: [
          { path: "../index.md", kind: "file", bytes, digest: digest(bytes) },
        ],
      },
      "CHECK_PATH",
    ],
    [
      fail,
      {
        input: [
          { path: "index.md", kind: "link", bytes, digest: digest(bytes) },
        ],
      },
      "CHECK_PATH",
    ],
    [fail, { verifyArtifact: () => false }, "DIGEST_MISMATCH"],
    [fail, { isCurrent: () => false }, "BINDING_MISMATCH"],
    [code(JSON.stringify(outcome), "unreachable"), {}, "CHECK_TRAP"],
    [
      code(JSON.stringify(outcome), "(loop $spin br $spin)"),
      { timeoutMs: 400 },
      "TIMEOUT",
    ],
    [
      code(JSON.stringify(outcome), "", '(import "env" "readFile" (func))'),
      {},
      "ISOLATION",
    ],
    [
      code(JSON.stringify(outcome), "", '(import "env" "getenv" (func))'),
      {},
      "ISOLATION",
    ],
    [
      code(JSON.stringify(outcome), "", '(import "env" "connect" (func))'),
      {},
      "ISOLATION",
    ],
    [compile('(module (memory (export "memory") 1))'), {}, "ISOLATION"],
    [code(""), {}, "CHECK_OUTPUT"],
    [code("", "i64.const 65537 return"), {}, "LIMIT"],
    [code(`${JSON.stringify(outcome)} {}`), {}, "CHECK_OUTPUT"],
    [
      code(JSON.stringify(outcome).replace('"line":1', '"line":1,"line":2')),
      {},
      "CHECK_OUTPUT",
    ],
    [
      code(JSON.stringify(outcome).replace('"line":1', '"line":99')),
      {},
      "CHECK_OUTPUT",
    ],
    [
      code(
        JSON.stringify({
          ...outcome,
          binding: { ...binding, gateId: "other" },
        }),
      ),
      {},
      "BINDING_MISMATCH",
    ],
  ];
  for (const [module, changes, diagnostic] of errors) {
    const result = await run(module, changes);
    assert.deepEqual(result, { kind: "error", diagnostic });
    await sign(result);
  }
  let current = true;
  const stale = await run(fail, {
    isCurrent: () => current,
    observe(event) {
      if (event.state === "running") current = false;
    },
  });
  assert.deepEqual(stale, { kind: "error", diagnostic: "BINDING_MISMATCH" });
  await sign(stale);
  const nonzeroHost = {
    start: (spec) =>
      linuxSupervisor.start({
        ...spec,
        args: [
          "-e",
          "process.stdout.write(process.argv[1], () => { process.exitCode = 7; });",
          JSON.stringify(outcome),
        ],
      }),
  };
  const crashed = await run(fail, {}, nonzeroHost);
  assert.deepEqual(crashed, { kind: "error", diagnostic: "CHECK_EXIT" });
  assert.deepEqual(executionResult(crashed), {
    kind: "error",
    code: "CHECK_EXIT",
  });
  let inProgress;
  const running = new Promise((resolve) => {
    inProgress = resolve;
  });
  const stopped = start(
    code(JSON.stringify(outcome), "(loop $spin br $spin)"),
    {
      observe: (event) => {
        if (event.state === "running") inProgress();
      },
    },
  );
  await running;
  stopped.cancel();
  const cancelled = await stopped.done;
  assert.deepEqual(executionResult(cancelled), { kind: "cancelled" });
  await sign(cancelled);
  assert.deepEqual(accepted, [[binding.submissionId, binding.gateId, "fail"]]);
  assert.equal((await run(fail)).verdict, "fail");
});
