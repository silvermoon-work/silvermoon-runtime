import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  mkdtemp,
  open,
  readdir,
  readFile,
  readlink,
  writeFile,
  rm,
  utimes,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import wabtFactory from "wabt";
import {
  agentPath,
  getCheckerFixtureSupervisor,
  getFixtureSupervisor,
  renameLauncher,
  windows,
  writeLauncher,
} from "./execution-fixtures.mjs";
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
  const supervisor = await getFixtureSupervisor();
  const home = await mkdtemp(join(tmpdir(), "sm-public-adapters-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  const registration = {
    id: "public",
    name: "Local Agent",
    command: process.execPath,
    args: [agentPath, "probe"],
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
  const directory = new AdapterDirectory(home, supervisor);
  const original = await readFile(join(home, "adapters.json"));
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
  await t.test("the public page limit is not capped at 100", async () => {
    const params = { page: { limit: 101, cursor: null } };
    assert.equal(requestCheck("adapter.list", params).ok, true);
    const adapters = Array.from({ length: 102 }, (_, i) => ({
      ...registration,
      id: `agent-${String(i).padStart(3, "0")}`,
    }));
    await writeFile(
      join(home, "adapters.json"),
      JSON.stringify({ version: 1, adapters }),
    );
    try {
      const first = await directory.list(params.page);
      assert.equal(responseCheck("adapter.list", params, first), true);
      assert.ok(
        first.items.length > 0 && first.items.length <= params.page.limit,
      );
      const tail = {
        page: { limit: Number.MAX_SAFE_INTEGER, cursor: first.next },
      };
      assert.equal(requestCheck("adapter.list", tail).ok, true);
      const last = await directory.list(tail.page);
      assert.equal(responseCheck("adapter.list", tail, last), true);
      assert.deepEqual(
        [...first.items, ...last.items].map(({ id }) => id),
        adapters.map(({ id }) => id),
      );
      assert.equal(last.next, null);
    } finally {
      await writeFile(join(home, "adapters.json"), original);
    }
  });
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
test("G1: discovery is stable and probing never creates a session", async (t) => {
  const { AdapterDirectory } = await import("../dist/adapters.js");
  const { identity } = await import("../dist/process.js");
  const supervisor = await getFixtureSupervisor();
  const home = await mkdtemp(join(tmpdir(), "sm-adapters-"));
  t.after(() => rm(home, { recursive: true, force: true }));
  if (windows) {
    const image = join(home, "identity.exe");
    const timestamp = new Date("2025-01-01T00:00:00Z");
    await writeFile(image, "image A");
    const original = await identity(image, false);
    await utimes(image, timestamp, timestamp);
    assert.equal(await identity(image, false), original);
    await writeFile(image, "image B");
    await utimes(image, timestamp, timestamp);
    assert.notEqual(await identity(image, false), original);
  }
  const traceFile = join(home, "probe.trace");
  const args = [agentPath, "probe", "", traceFile];
  const suffix = windows ? ".exe" : "";
  const launcher = join(home, `agent${suffix}`);
  const launch = async (label) => {
    const next = join(home, `agent-next${suffix}`);
    await writeLauncher(next, label);
    await renameLauncher(next, launcher);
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
      return supervisor.start(spec);
    },
  });
  assert.deepEqual(await directory.list({ limit: 1, cursor: null }), {
    items: [],
    next: null,
  });
  assert.deepEqual(
    await new AdapterDirectory(join(home, "absent-home"), supervisor).list({
      limit: 1,
      cursor: null,
    }),
    { items: [], next: null },
  );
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
  assert.equal(result.status, "available", result.diagnostic);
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
  const trusted = new AdapterDirectory(home, supervisor, [proof]);
  assert.deepEqual(
    (await trusted.probe("alpha", "model-b")).options,
    proof.options,
  );
  const contradicting = new AdapterDirectory(home, supervisor, [
    { ...proof, options: [...proof.options, ...proof.options] },
  ]);
  assert.equal(
    (await contradicting.probe("alpha", "model-b")).diagnostic,
    "OPTION_MISMATCH",
  );
  const duplicate = new AdapterDirectory(home, supervisor, [proof, proof]);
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
  await config([adapter, { ...adapter, id: "beta" }]);
  assert.deepEqual(
    (await directory.list({ limit: 2, cursor: null })).items.map(
      ({ id }) => id,
    ),
    ["alpha", "beta"],
  );
  const moved = join(home, `agent-moved${suffix}`);
  await renameLauncher(launcher, moved);
  await config([
    { ...adapter, command: moved },
    { ...adapter, id: "beta" },
  ]);
  assert.deepEqual(
    (await directory.list({ limit: 2, cursor: null })).items.map(
      ({ id, status }) => [id, status],
    ),
    [
      ["alpha", "unprobed"],
      ["beta", "unprobed"],
    ],
  );
  assert.equal((await directory.probe("alpha", null)).status, "available");
  await config([{ ...adapter, command: moved, name: "renamed" }]);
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
    new AdapterDirectory(configFile, supervisor).list({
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
  const trace = async () =>
    (await readFile(traceFile, "utf8"))
      .trimEnd()
      .split("\n")
      .map((line) => JSON.parse(line)[0]);
  assert.ok((await trace()).length > 0);
  assert.deepEqual(
    (await trace()).filter(
      (method, i) => method !== ["initialize", "session/options"][i % 2],
    ),
    [],
  );
  const before = (await trace()).length;
  await config([
    {
      ...adapter,
      command: moved,
      args: [args[0], "probe-no-options", "", traceFile],
    },
  ]);
  const undiscoverable = await directory.probe("alpha", "model-a");
  assert.equal(undiscoverable.status, "available");
  assert.equal(undiscoverable.capabilities.options, false);
  assert.deepEqual(
    [undiscoverable.models, undiscoverable.options, undiscoverable.diagnostic],
    [null, null, "MODELS_UNVERIFIED"],
  );
  assert.deepEqual((await trace()).slice(before), ["initialize"]);
  for (const [mode, methods] of [
    ["probe-auth", ["initialize", "session/options"]],
    ["auth-probe-expired", ["initialize", "auth/status", "session/options"]],
  ]) {
    const offset = (await trace()).length;
    await config([
      { ...adapter, command: moved, args: [args[0], mode, "", traceFile] },
    ]);
    const unauthenticated = await directory.probe("alpha", null);
    assert.equal(unauthenticated.diagnostic, "AUTH_REQUIRED");
    assert.equal(unauthenticated.status, "unavailable");
    assert.equal(
      (await directory.list({ limit: 1, cursor: null })).items[0].status,
      "unavailable",
    );
    assert.deepEqual((await trace()).slice(offset), methods);
  }
});

test("G5/G6: isolated Checker returns decisions only for bound, valid output", async (t) => {
  const { startCheck, projectCheckResult } = await import("../dist/checker.js");
  const fixtureSupervisor = await getCheckerFixtureSupervisor();
  const home = await mkdtemp(join(tmpdir(), "sm-check-input-"));
  const file = join(home, "index.md");
  await writeFile(file, "heading\n");
  const bytes = await readFile(file);
  const configPath = join(home, "runtime-config.json");
  const sentinel = "SECRET_SENTINEL";
  await writeFile(configPath, JSON.stringify({ token: sentinel }));
  const hostConfig = await open(configPath);
  t.after(async () => {
    await hostConfig.close();
    await rm(home, { recursive: true, force: true });
  });
  if (windows) {
    for (const extra of ["config", "socket"]) {
      const supervisor = await getCheckerFixtureSupervisor({
        extra,
        config: configPath,
      });
      const entry = join(home, `${extra}-started`);
      const managed = await supervisor.start({
        command: process.execPath,
        args: [
          "-e",
          `require("node:fs").writeFileSync(${JSON.stringify(entry)}, "")`,
        ],
        cwd: home,
        env: {},
      });
      assert.deepEqual(await managed.exit, { code: 25, signal: null }, extra);
      assert.equal(await managed.stop(), "exited");
      await assert.rejects(readFile(entry), { code: "ENOENT" });
    }
  }
  const originalHome = process.env.HOME;
  const originalSentinel = process.env.SM_TEST_SENTINEL;
  process.env.HOME = home;
  process.env.SM_TEST_SENTINEL = sentinel;
  t.after(() => {
    if (originalHome === undefined) delete process.env.HOME;
    else process.env.HOME = originalHome;
    if (originalSentinel === undefined) delete process.env.SM_TEST_SENTINEL;
    else process.env.SM_TEST_SENTINEL = originalSentinel;
  });
  const submissionRoute = {
    squadId: requestId,
    taskId: "task",
    stageId: "verify",
    submissionId: 12,
  };
  const submission = {
    submissionId: submissionRoute.submissionId,
    previousSubmissionId: null,
    summary: "original frozen submission",
    status: "pending",
    reviews: [],
  };
  const submissionView = () => ({
    generation: requestId,
    rev: 1 + submission.reviews.length,
    value: submission,
  });
  assert.equal(
    responseCheck(
      "task.stage.submission.get",
      submissionRoute,
      submissionView(),
    ),
    true,
  );
  const binding = {
    executionId: "e",
    submissionId: submissionView().value.submissionId,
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
  const encodeWat = (raw) =>
    Array.from(raw, (b) => `\\${b.toString(16).padStart(2, "0")}`).join("");
  const code = (json, body = "", imports = "") => {
    const raw = Buffer.from(json);
    return compile(`(module ${imports} (memory (export "memory") 1 2)
      (data (i32.const 16) "${encodeWat(raw)}")
      (func (export "alloc") (param i32) (result i32) i32.const 4096)
      (func (export "check") (param i32 i32) (result i64)
        ${body} i64.const ${(16n << 32n) | BigInt(raw.length)}))`);
  };
  const manifest = Buffer.from(
    '{"version":1,"entry":"check.wasm","parameters":{"strict":{"type":"boolean","required":true},"style":{"type":"string","required":true,"enum":["short","long"]}}}',
  );
  const parameters = { strict: true, style: "short" };
  const alternateParameters = { strict: false, style: "long" };
  const alternateBytes = Buffer.from("approved heading\n");
  const alternateBinding = {
    ...binding,
    artifactDigest: digest(alternateBytes),
  };
  const pass = { ...outcome, verdict: "pass", reason: null };
  const vectors = [
    { source: bytes, bindings: binding, params: parameters, output: outcome },
    {
      source: bytes,
      bindings: binding,
      params: alternateParameters,
      output: pass,
    },
    {
      source: alternateBytes,
      bindings: alternateBinding,
      params: parameters,
      output: { ...pass, binding: alternateBinding },
    },
  ].map(({ source, bindings, params, output }) => ({
    input: Buffer.from(
      JSON.stringify({
        version: 1,
        binding: bindings,
        parameters: params,
        timeoutMs: 2000,
        files: [{ path: "index.md", base64: source.toString("base64") }],
      }),
    ),
    output: Buffer.from(JSON.stringify(output)),
  }));
  // Match every input byte in WASM before selecting a verdict; unrecognized input traps.
  const checkingModule = compile(`(module
    (memory (export "memory") 1 2)
    ${vectors
      .map(
        ({ input, output }, n) => `
      (data (i32.const ${8192 + n * 1024}) "${encodeWat(input)}")
      (data (i32.const ${16 + n * 1024}) "${encodeWat(output)}")
    `,
      )
      .join("")}
    (func (export "alloc") (param i32) (result i32) i32.const 4096)
    (func $matches (param $ptr i32) (param $len i32) (param $expected i32) (param $size i32) (result i32)
      (local $i i32)
      (if (i32.ne (local.get $len) (local.get $size)) (then (return (i32.const 0))))
      (block $done (loop $next
        (br_if $done (i32.eq (local.get $i) (local.get $len)))
        (if (i32.ne
          (i32.load8_u (i32.add (local.get $ptr) (local.get $i)))
          (i32.load8_u (i32.add (local.get $expected) (local.get $i))))
          (then (return (i32.const 0))))
        (local.set $i (i32.add (local.get $i) (i32.const 1)))
        (br $next)))
      i32.const 1)
    (func (export "check") (param i32 i32) (result i64)
      ${vectors
        .map(
          ({ input, output }, n) => `
        (if (call $matches (local.get 0) (local.get 1) (i32.const ${8192 + n * 1024}) (i32.const ${input.length}))
          (then
            (i32.store8 (local.get 0) (i32.const 0))
            (return (i64.const ${(BigInt(16 + n * 1024) << 32n) | BigInt(output.length)}))))
      `,
        )
        .join("")}
      unreachable))`);
  const start = (module, changes = {}, supervisor = fixtureSupervisor) => {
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
        parameters,
        isCurrent: () => true,
        ...changes,
      },
      supervisor,
    );
  };
  const run = (...args) => start(...args).done;
  const fail = checkingModule;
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
  let inspectionError;
  const rawOutput = [];
  const inspectHost = {
    async start(spec) {
      assert.deepEqual(spec.env, {});
      assert.notEqual(spec.cwd, home);
      const supervisor = fixtureSupervisor ?? (await getFixtureSupervisor());
      const proofFile = join(home, "checker-isolation.json");
      const windowsInspection = `
        import { writeFileSync } from "node:fs";
        writeFileSync(${JSON.stringify(proofFile)}, JSON.stringify({
          envKeys: Object.keys(process.env),
          cwd: process.cwd(),
        }));
      `;
      const managed = await supervisor.start(
        windows
          ? {
              ...spec,
              args: [
                "--import",
                `data:text/javascript,${encodeURIComponent(windowsInspection)}`,
                ...spec.args,
              ],
            }
          : spec,
      );
      assert.equal(managed.child.channel, undefined);
      assert.equal(managed.child.stdio.length, 3);
      managed.child.stdout.on("data", (chunk) => rawOutput.push(chunk));
      const descriptors = `/proc/${managed.child.pid}/fd`;
      isolation = windows
        ? readdir(spec.cwd)
        : Promise.all([
            readdir(spec.cwd),
            readFile(`/proc/${managed.child.pid}/environ`),
            readlink(`/proc/${managed.child.pid}/cwd`),
            readdir(descriptors).then(async (names) =>
              Promise.all(
                names.map(async (name) => {
                  try {
                    return [
                      Number(name),
                      await readlink(join(descriptors, name)),
                    ];
                  } catch (error) {
                    if (error.code !== "ENOENT") throw error;
                    return [Number(name), null];
                  }
                }),
              ),
            ),
          ]);
      await isolation;
      return managed;
    },
  };
  const failed = await run(
    fail,
    {},
    {
      async start(spec) {
        try {
          return await inspectHost.start(spec);
        } catch (error) {
          inspectionError = error;
          throw error;
        }
      },
    },
  );
  assert.ifError(inspectionError);
  assert.deepEqual(failed, {
    kind: "decision",
    verdict: "fail",
    reason: outcome.reason,
    evidence: outcome.evidence,
  });
  assert.deepEqual(executionResult(failed), { kind: "check", outcome: "fail" });
  const sign = (candidate, target = binding) => {
    if (
      candidate.kind === "decision" &&
      target.submissionId === submission.submissionId &&
      target.gateId === binding.gateId &&
      !submission.reviews.some(({ gateId }) => gateId === target.gateId)
    ) {
      submission.reviews.push({
        gateId: target.gateId,
        outcome: candidate.verdict,
        summary: "fixture evidence reviewed",
      });
      return true;
    }
    return false;
  };
  assert.equal(sign(failed, { ...binding, gateId: "other" }), false);
  assert.equal(sign(failed, { ...binding, submissionId: 13 }), false);
  assert.equal(sign(failed), true);
  assert.equal(sign(failed), false);
  if (windows) {
    const proof = JSON.parse(
      await readFile(join(home, "checker-isolation.json"), "utf8"),
    );
    assert.deepEqual(await isolation, []);
    assert.deepEqual(proof.envKeys, []);
    assert.notEqual(proof.cwd, home);
  } else {
    const [workdirFiles, hostEnvironment, hostCwd, descriptors] =
      await isolation;
    assert.deepEqual(workdirFiles, []);
    assert.equal(hostEnvironment.length, 0);
    assert.notEqual(hostCwd, home);
    assert.deepEqual(
      descriptors
        .filter(([fd]) => fd <= 2)
        .map(([fd]) => fd)
        .sort(),
      [0, 1, 2],
    );
    assert.equal(
      descriptors.some(([, target]) => target === configPath),
      false,
    );
    assert.equal(
      descriptors.some(
        ([fd, target]) => fd > 2 && target?.startsWith("socket:"),
      ),
      false,
    );
  }
  // The byte-for-byte match in WASM also rules out extra input fields or sentinels.
  assert.equal(Buffer.concat(rawOutput).includes(sentinel), false);
  assert.equal(
    (await run(checkingModule, { parameters: alternateParameters })).verdict,
    "pass",
  );
  assert.equal(
    (
      await run(checkingModule, {
        binding: alternateBinding,
        input: [
          {
            path: "index.md",
            kind: "file",
            bytes: alternateBytes,
            digest: alternateBinding.artifactDigest,
          },
        ],
        verifyArtifact: ([entry]) =>
          digest(entry.bytes) === alternateBinding.artifactDigest,
      })
    ).verdict,
    "pass",
  );
  assert.deepEqual(
    await run(checkingModule, {
      parameters: { ...parameters, style: "long" },
    }),
    { kind: "error", diagnostic: "CHECK_TRAP" },
  );
  assert.deepEqual(await readFile(file), bytes);
  assert.equal(digest(await readFile(file)), binding.artifactDigest);
  assert.equal(digest(bytes), binding.artifactDigest);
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
    [fail, { binding: { ...binding, submissionId: "12" } }, "BINDING_MISMATCH"],
    [fail, { binding: { ...binding, submissionId: 0 } }, "BINDING_MISMATCH"],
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
    [
      code(
        JSON.stringify({
          ...outcome,
          binding: { ...binding, submissionId: 13 },
        }),
      ),
      {},
      "BINDING_MISMATCH",
    ],
  ];
  for (const [module, changes, diagnostic] of errors) {
    const result = await run(module, changes);
    assert.deepEqual(result, { kind: "error", diagnostic });
    assert.equal(sign(result), false);
  }
  let current = true;
  const stale = await run(fail, {
    isCurrent: () => current,
    observe(event) {
      if (event.state === "running") current = false;
    },
  });
  assert.deepEqual(stale, { kind: "error", diagnostic: "BINDING_MISMATCH" });
  assert.equal(sign(stale), false);
  const nonzeroHost = {
    start: async (spec) =>
      (fixtureSupervisor ?? (await getFixtureSupervisor())).start({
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
  assert.equal(sign(cancelled), false);
  assert.equal(
    responseCheck(
      "task.stage.submission.get",
      submissionRoute,
      submissionView(),
    ),
    true,
  );
  assert.deepEqual(submission.reviews, [
    {
      gateId: binding.gateId,
      outcome: "fail",
      summary: "fixture evidence reviewed",
    },
  ]);
  assert.equal((await run(fail)).verdict, "fail");
});
