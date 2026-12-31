import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { fork, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { channel as diagnosticsChannel } from "node:diagnostics_channel";
import { once } from "node:events";
import fs from "node:fs";
import {
  access,
  mkdtemp,
  mkdir,
  readFile,
  realpath,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { createServer, request } from "node:http";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join, sep } from "node:path";
import { createInterface } from "node:readline";
import { DatabaseSync } from "node:sqlite";
import { test as register } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import wabtFactory from "wabt";
import { startCheck } from "../dist/checker.js";
import { startDaemon } from "../packages/runtime-daemon/dist/index.js";
import { createClient } from "../packages/runtime-client/dist/index.js";
import { uuidV7 } from "../packages/runtime-daemon/dist/gateway.js";
import { restoreIndexes } from "../packages/runtime-daemon/dist/derived-index.js";
import { acquireHome } from "../packages/runtime-daemon/dist/home.js";
import { openPrivatePublisher } from "../packages/runtime-daemon/dist/private-publisher.js";
import { openPublication } from "../packages/runtime-daemon/dist/publication.js";
import { readTreeEvidence } from "../packages/runtime-daemon/dist/process-host.js";
import { publicationKernelOptions } from "./publication-kernel.mjs";
import { fixtureHostFactories } from "./publication-managed-fixture.mjs";
import { getCheckerFixtureSupervisor } from "./execution-fixtures.mjs";
import { createCliLauncher } from "../scripts/launch-cli.mjs";

async function load(env, ...path) {
  const root = process.env[env];
  if (!root) throw new Error(`Missing pinned checkout: ${env}`);
  return import(pathToFileURL(join(root, ...path)).href);
}

const { L1Host } = await load(
  "SM_IPAB",
  "packages",
  "host",
  "dist",
  "index.js",
);
const { L1IpcClient, ensureSecureDirectory } = await load(
  "SM_IPAB",
  "packages",
  "host-client",
  "dist",
  "index.js",
);
const { createGatewayRequestHandler } = await load(
  "SM_IPAB",
  "packages",
  "gateway",
  "dist",
  "index.js",
);
const { SilvermoonCore, abiVersion } = await load(
  "SM_CORE",
  "packages",
  "core",
  "dist",
  "index.js",
);
assert.equal(abiVersion, "0.2.0");
const homeId = "fixture";
const report = (code) => process.stderr.write(`${code}\n`);
const options = {
  initTrust: true,
  maintenanceIntervalMs: 0,
  ...(await publicationKernelOptions(process.env.SM_IPAB)),
};
const fixtures = new AsyncLocalStorage();
const commitHooks = new WeakMap();
const factories = {
  createHost: (stateDir) => new L1Host({ stateDir, ...options }),
  createClient(stateDir) {
    const ipc = new L1IpcClient({ stateDir });
    const fixture = fixtures.getStore();
    const route = ipc.localContent.private;
    const content = route.content;
    const { inspect, list, snapshot } = content;
    let active;
    commitHooks.set(ipc, (binding) => {
      active = binding;
    });
    const rootId = () =>
      fixture?.host?.getStore().homes.get("runtime", fixture.homeId)?.rootId;
    const head = async () => {
      const id = rootId();
      return id
        ? fixture.host.getKernelClient().root.inspect({ rootId: id })
        : snapshot();
    };
    content.snapshot = head;
    content.inspect = async (input) =>
      inspect({
        ...input,
        target: {
          ...input.target,
          root: input.target.root ?? (await head()).headCid,
        },
      });
    content.list = async (input) =>
      list({
        ...input,
        target: {
          ...input.target,
          root: input.target.root ?? (await head()).headCid,
        },
      });
    content.commit = async (input) => {
      if (active) return active.commit(input);
      // Test-only uncoordinated writer for CAS conflicts and source fixtures.
      const id = rootId();
      assert.ok(id);
      return fixture.host.getKernelClient().content.commit({
        ...input,
        expectedHead: input.expectedHead ?? (await head()).headCid,
        rootId: id,
      });
    };
    return ipc;
  },
  async connectManagedHome() {
    const fixture = fixtures.getStore();
    if (!fixture.host) {
      fixture.host = this.createHost(fixture.stateDir);
      await fixture.host.start();
    }
    return fixtureHostFactories(fixture.stateDir, (client) => {
      const attach = (binding) => {
        const ipc = this.createClient(fixture.stateDir);
        commitHooks.get(ipc)?.(binding);
        return {
          ...binding,
          commit: (input) => ipc.localContent.private.content.commit(input),
        };
      };
      return {
        initialize: async (...args) => attach(await client.initialize(...args)),
        resume: async (...args) => attach(await client.resume(...args)),
        close: () => client.close(),
      };
    }).connectManagedHome();
  },
  async openLocalContent() {
    const { stateDir } = fixtures.getStore();
    const port = await fixtureHostFactories(stateDir).openLocalContent();
    const ipc = this.createClient(stateDir);
    const endpoint = ipc.endpoint;
    return {
      content: ipc.localContent?.private,
      async verify() {
        const status = await port.verify();
        assert.equal(ipc.endpoint, endpoint);
        assert.equal(endpoint, status.endpoint);
        return status;
      },
    };
  },
};
const all = { limit: 20, cursor: null };
const latest = { kind: "latest" };
const family = process.env.SM_PUBLICATION_HOST_FAMILY;
assert.ok(
  !family || ["host-app", "host-crash", "host-runner"].includes(family),
);
const selected = (suite) => import.meta.main && (!family || family === suite);
const test = (...args) => {
  if (selected("host-app")) register(...args);
};
const runnerTest = (...args) => {
  if (selected("host-runner")) register(...args);
};

function checkerFiles(
  wabt,
  id,
  verdict,
  { fault, rework = false, holdFirst = false } = {},
) {
  const suffixFor = (value) =>
    `,"verdict":"${value}","reason":${value === "fail" ? '"revise delivery"' : "null"},` +
    '"evidence":[{"path":"result.md","rule":"fixture","line":1}]}';
  const suffix = suffixFor(verdict);
  const retry = suffixFor("fail");
  // The rework fixture makes result.md the final sorted file: its first payload
  // is base64-padded, while the revised payload has no padding.
  const wat = wabt.parseWat(
    `${id}.wat`,
    `(module
      (memory (export "memory") 1 1)
      (data (i32.const 16) "${suffix.replaceAll('"', '\\"')}")
      (data (i32.const 192) "${retry.replaceAll('"', '\\"')}")
      (func (export "alloc") (param i32) (result i32) i32.const 512)
      (func (export "check") (param $ptr i32) (param $len i32) (result i64)
        (local $i i32)
        (local $suffix i32)
        (local $size i32)
        ${
          fault === "trap"
            ? "unreachable"
            : fault === "timeout"
              ? "(loop $forever (br $forever)) unreachable"
              : fault === "output"
                ? `i64.const ${(16n << 32n) | 1n}`
                : `
          (loop $binding
            (local.set $i (i32.add (local.get $i) (i32.const 1)))
            (br_if $binding
              (i32.ne (i32.load8_u (i32.add (local.get $ptr)
                (i32.sub (local.get $i) (i32.const 1)))) (i32.const 125))))
          ${
            fault === "digest"
              ? `
          (i32.store8 (i32.add (local.get $ptr) (i32.sub (local.get $i) (i32.const 3)))
            (i32.const 120))`
              : ""
          }
          (local.set $suffix (i32.const 16))
          (local.set $size (i32.const ${suffix.length}))
          ${
            holdFirst
              ? `
          (if (i32.eq (i32.load8_u (i32.sub (i32.add (local.get $ptr) (local.get $len)) (i32.const 5))) (i32.const 61))
            (then (loop $held (br $held))))`
              : rework
                ? `
          (if (i32.eq (i32.load8_u (i32.sub (i32.add (local.get $ptr) (local.get $len)) (i32.const 5))) (i32.const 61))
            (then (local.set $suffix (i32.const 192)) (local.set $size (i32.const ${retry.length}))))`
                : ""
          }
          (memory.copy (i32.add (local.get $ptr) (local.get $i)) (local.get $suffix) (local.get $size))
          (i64.or (i64.const ${512n << 32n}) (i64.extend_i32_u (i32.add (local.get $i) (local.get $size))))`
        }))`,
  );
  const bytes = Buffer.from(wat.toBinary({}).buffer);
  wat.destroy();
  return [
    ["check.wasm", bytes],
    [
      "asset.json",
      JSON.stringify({
        key: `checker:${id}`,
        id,
        title: id,
        kind: "checker",
        entry: "check.wasm",
        parameters: [],
        files: [{ path: "check.wasm", size: bytes.length }],
      }),
    ],
  ];
}

async function sourceTree(host, path, files) {
  const changes = [];
  for (const [name, bytes] of files) {
    const { cid } = await host.uploadFile(Buffer.from(bytes));
    changes.push({
      path: `${path}/${name}`,
      kind: "bind",
      expect: { kind: "absent" },
      cid,
    });
  }
  await host.content.commit({ expectedHead: null, changes });
  const { cid } = await host.content.inspect({ target: { root: null, path } });
  return { kind: "cid", cid };
}

async function roleSource(host, roleId, title = roleId, skill = null) {
  const path = `/fixture-role/${randomUUID()}`;
  const files = [
    ["prompt.md", title],
    ...(skill ? [[skill, "# Required fixture skill\n"]] : []),
    [
      "asset.json",
      JSON.stringify({
        key: `role:${roleId}`,
        id: roleId,
        title,
        kind: "role",
        description: "",
        promptPath: "prompt.md",
        skills: skill ? [{ id: "required", path: skill }] : [],
        files: [
          { path: "prompt.md", size: Buffer.byteLength(title) },
          ...(skill
            ? [
                {
                  path: skill,
                  size: Buffer.byteLength("# Required fixture skill\n"),
                },
              ]
            : []),
        ],
      }),
    ],
  ];
  const changes = [];
  for (const [file, text] of files) {
    const { cid } = await host.uploadFile(Buffer.from(text));
    changes.push({
      path: `${path}/${file}`,
      kind: "bind",
      expect: { kind: "absent" },
      cid,
    });
  }
  await host.content.commit({ expectedHead: null, changes });
  const { cid } = await host.content.inspect({ target: { root: null, path } });
  return { kind: "cid", cid };
}

async function fixedCore(host, squadId) {
  const { cid } = await host.content.inspect({
    target: {
      root: null,
      path: `/homes/${fixtures.getStore().homeId}/squads/${squadId}`,
    },
  });
  return {
    cid,
    core: new SilvermoonCore({
      root: {
        ...host,
        content: {
          ...host.content,
          snapshot: async () => ({ headCid: cid, cursor: "" }),
        },
      },
    }),
  };
}

async function checkRestrictedChecker() {
  const wabt = await wabtFactory();
  const module = wabt.parseWat(
    "fixture.wat",
    `(module
    (import "runtime" "publish" (func))
    (memory (export "memory") 1 1)
    (func (export "alloc") (param i32) (result i32) i32.const 16)
    (func (export "check") (param i32 i32) (result i64) i64.const 0))`,
  );
  const digest = (data) => createHash("sha256").update(data).digest("hex");
  const checker = [
    ["check.wasm", Buffer.from(module.toBinary({}).buffer)],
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
  module.destroy();
  const checkerRef = digest(
    JSON.stringify(checker.map(({ path, digest }) => [path, digest])),
  );
  const handle = startCheck(
    {
      binding: {
        executionId: "test-check",
        submissionId: 1,
        gateId: "gate",
        artifactDigest: "fixture",
      },
      checkerRef,
      checker,
      input: [],
      parameters: {},
      timeoutMs: 10_000,
      authorized: (ref) => ref === checkerRef,
      verifyArtifact: () => true,
      isCurrent: () => true,
    },
    await getCheckerFixtureSupervisor(),
  );
  assert.deepEqual(await handle.done, {
    kind: "error",
    diagnostic: "ISOLATION",
  });
}

async function fixture(fn, shared) {
  const root = await mkdtemp(join(tmpdir(), "sm-host-"));
  const home = join(root, "home");
  let failure;
  try {
    await ensureSecureDirectory(home);
    await ensureSecureDirectory(join(home, "run"));
    const physical = await realpath(home);
    const stateDir = shared?.stateDir ?? join(await realpath(root), "host");
    if (!shared) await ensureSecureDirectory(stateDir);
    const state = {
      stateDir,
      host: shared?.host,
      homeId: shared ? randomUUID() : homeId,
    };
    try {
      await fixtures.run(state, () => fn(physical, stateDir, state.homeId));
    } finally {
      if (!shared) await state.host?.stop();
    }
  } catch (error) {
    failure = error;
    throw error;
  } finally {
    try {
      await rm(root, { force: true, recursive: true, maxRetries: 10 });
    } catch (error) {
      if (failure)
        throw new AggregateError(
          [failure, error],
          "Host fixture and cleanup failed",
        );
      throw error;
    }
  }
}

async function observeCallerFiles(mock, caller, run) {
  const calls = [];
  const restore = [];
  const methods = [
    "access",
    "exists",
    "lstat",
    "mkdir",
    "open",
    "opendir",
    "readFile",
    "readdir",
    "readlink",
    "realpath",
    "stat",
    "statfs",
    "writeFile",
    "createReadStream",
    "createWriteStream",
  ];
  try {
    for (const [api, names] of [
      [fs, methods.flatMap((name) => [name, `${name}Sync`])],
      [fs.promises, methods],
    ]) {
      for (const name of names) {
        const original = api[name];
        if (typeof original !== "function") continue;
        const spy = mock.method(api, name, function (path, ...args) {
          const value = path instanceof URL ? fileURLToPath(path) : path;
          if (String(value).includes(caller)) calls.push(name);
          return original.call(this, path, ...args);
        });
        Object.assign(spy, original);
        restore.push(() => spy.mock.restore());
      }
    }
    syncBuiltinESMExports();
    return await run(calls);
  } finally {
    for (const undo of restore.reverse()) undo();
    syncBuiltinESMExports();
  }
}

export function rpc(socketPath, token, method, params, id = uuidV7()) {
  return new Promise((resolve, reject) => {
    const req = request(
      {
        socketPath,
        agent: false,
        path: "/rpc",
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          accept: "application/json",
          "content-type": "application/json",
        },
      },
      (res) => {
        let text = "";
        res.setEncoding("utf8");
        res.on("data", (chunk) => {
          text += chunk;
        });
        res.on("end", () => {
          if (!text) {
            resolve({ httpStatus: res.statusCode });
            return;
          }
          try {
            resolve(JSON.parse(text));
          } catch (error) {
            reject(error);
          }
        });
        res.on("error", reject);
      },
    );
    req.on("error", reject);
    req.end(JSON.stringify({ jsonrpc: "2.0", id, method, params }));
  });
}

async function mcp(base, actor, token) {
  const url = `${base}/mcp/${actor}`;
  const headers = {
    authorization: `Bearer ${token}`,
    "content-type": "application/json",
    accept: "application/json, text/event-stream",
  };
  const post = (body) =>
    new Promise((resolve, reject) => {
      const req = request(
        url,
        { method: "POST", headers, agent: false },
        async (res) => {
          try {
            let text = "";
            for await (const chunk of res) text += String(chunk);
            resolve({
              status: res.statusCode,
              headers: res.headers,
              json: () => JSON.parse(text),
            });
          } catch (error) {
            reject(error);
          }
        },
      );
      req.on("error", reject);
      req.end(JSON.stringify(body));
    });
  const send = (method, params = {}) =>
    post({ jsonrpc: "2.0", id: 1, method, params });
  const init = await send("initialize", {
    protocolVersion: "2025-11-25",
    capabilities: {},
    clientInfo: { name: "application-fixture", version: "1" },
  });
  assert.equal(init.status, 200);
  const sessionId = init.headers["mcp-session-id"];
  assert.ok(sessionId);
  await init.json();
  headers["mcp-session-id"] = sessionId;
  headers["mcp-protocol-version"] = "2025-11-25";
  const ready = await post({
    jsonrpc: "2.0",
    method: "notifications/initialized",
  });
  assert.equal(ready.status, 202);
  return async (method, params) => (await send(method, params)).json();
}

export function channel(socketPath, token, path, accept, method, params) {
  return new Promise((resolve, reject) => {
    const req = request(
      {
        socketPath,
        path,
        method: "POST",
        agent: false,
        headers: {
          authorization: `Bearer ${token}`,
          accept,
          "content-type": "application/json",
        },
      },
      resolve,
    );
    req.on("error", reject);
    req.setTimeout(20_000, () =>
      req.destroy(new Error("channel fixture timed out")),
    );
    req.end(JSON.stringify({ jsonrpc: "2.0", id: uuidV7(), method, params }));
  });
}

export async function* versionEvents(response) {
  let pending = "";
  for await (const chunk of response) {
    pending += String(chunk);
    for (let end; (end = pending.indexOf("\n\n")) >= 0;) {
      const frame = pending.slice(0, end);
      pending = pending.slice(end + 2);
      if (frame.startsWith(":")) continue;
      const [event, data] = frame.split("\n");
      yield { event: event.slice(7), data: JSON.parse(data.slice(6)) };
    }
  }
}

test("application uses real Core for positional batch reads and atomic failures", async () => {
  await fixture(async (home, stateDir) => {
    const daemon = await startDaemon({
      home,
      publication: {
        homeId,
        initialize: true,
        host: factories,
        core: { abiVersion, SilvermoonCore },
      },
      recover: async () => {},
      stopExecutions: async () => {},
      report,
    });
    try {
      const issue = (squadIds) =>
        daemon.grants.issue({
          actor: "Assistant",
          principalId: "application-fixture",
          squadIds,
          methods: [
            "squad.create",
            "squad.get",
            "squad.setName",
            "squad.setDescription",
            "batch",
            "bulletin.list",
            "bulletin.post",
            "bulletin.remove",
            "runtime.status",
            "runtime.subscribe",
            "policy.put",
          ],
          expiresAt: Date.now() + 120_000,
        }).token;
      const created = await rpc(
        daemon.addresses.ipc,
        issue([]),
        "squad.create",
        {
          name: "before",
          description: "",
        },
      );
      assert.ok(created.result, JSON.stringify(created));
      const {
        generation,
        value: { id: squadId },
      } = created.result;
      const token = issue([squadId]);
      const request = (method, params) =>
        rpc(daemon.addresses.ipc, token, method, { squadId, ...params });
      assert.ok(
        (
          await request("policy.put", {
            expectedVersion: 0,
            concurrency: 2,
            defaultBinding: null,
            roleBindings: {},
          })
        ).result,
      );
      const status = await request("runtime.status", { scope: [] });
      assert.equal(status.result.concurrencyLimit, 2);
      assert.equal(status.result.version.executionRev, 1);
      assert.equal(status.result.version.runtimeId, daemon.addresses.bootId);
      const mode = { kind: "write", generation };
      const rename = { method: "squad.setName", params: { name: "after" } };
      const read = { method: "squad.get", params: {} };
      const mixed = await request("batch", {
        mode,
        operations: [
          read,
          rename,
          {
            method: "squad.setDescription",
            params: { description: "Core description" },
          },
          read,
        ],
      });
      assert.ok(mixed.result, JSON.stringify(mixed));
      assert.equal(mixed.result.results[0].name, "before");
      assert.equal(mixed.result.results[1], null);
      assert.equal(mixed.result.results[2], null);
      assert.equal(mixed.result.results[3].name, "after");
      assert.equal(mixed.result.results[3].description, "Core description");
      const rejected = await request("batch", {
        mode,
        operations: [
          { ...rename, params: { name: "must not publish" } },
          { method: "bulletin.remove", params: { bulletinId: "bul-999" } },
        ],
      });
      assert.equal(rejected.error?.data?.code, "NOT_FOUND");
      assert.equal(rejected.error?.data?.details?.index, 1);
      const after = await request("squad.get", {});
      assert.equal(after.result.name, "after");
      assert.equal(after.result.rev, mixed.result.rev);
      const expired = await rpc(
        daemon.addresses.ipc,
        token,
        "squad.setName",
        { squadId, generation, name: "expired" },
        uuidV7(Date.now() - 172_800_000),
      );
      assert.equal(expired.error.data.code, "REQUEST_EXPIRED");
      const staleId = uuidV7();
      const stalePolicy = () =>
        rpc(
          daemon.addresses.ipc,
          token,
          "policy.put",
          {
            squadId,
            expectedVersion: 0,
            concurrency: 3,
            defaultBinding: null,
            roleBindings: {},
          },
          staleId,
        );
      const stale = await stalePolicy();
      assert.deepEqual(stale.error.data.details, {
        version: 1,
        reason: "policy-version",
      });
      assert.deepEqual(await stalePolicy(), stale);
      for (const text of ["first", "second"])
        assert.ok(
          (await request("bulletin.post", { generation, text })).result,
        );
      const list = (cursor) =>
        request("bulletin.list", { page: { limit: 1, cursor } });
      const first = (await list(null)).result.value;
      assert.equal(first.items[0].text, "first");
      assert.equal(
        (await list(first.next)).result.value.items[0].text,
        "second",
      );
      const anotherPrincipal = daemon.grants.issue({
        actor: "Assistant",
        principalId: "another-reader",
        squadIds: [squadId],
        methods: ["bulletin.list"],
        expiresAt: Date.now() + 60_000,
      }).token;
      assert.equal(
        (
          await rpc(daemon.addresses.ipc, anotherPrincipal, "bulletin.list", {
            squadId,
            page: { limit: 1, cursor: first.next },
          })
        ).error.data.code,
        "CURSOR_STALE",
      );
      const truncated = await request("batch", {
        mode,
        operations: [
          { ...rename, params: { name: "must not survive pagination" } },
          {
            method: "bulletin.list",
            params: { page: { limit: 1, cursor: null } },
          },
        ],
      });
      assert.deepEqual(truncated.error.data.details, {
        index: 1,
        code: "INVALID_ARGUMENT",
      });
      assert.equal((await request("squad.get", {})).result.name, "after");
      assert.ok(
        (
          await request("squad.setName", {
            generation,
            name: "cursor update",
          })
        ).result,
      );
      assert.equal((await list(first.next)).error.data.code, "CURSOR_STALE");
      const snapshot = (await request("runtime.status", { scope: [] })).result
        .version;
      const open = () =>
        channel(
          daemon.addresses.ipc,
          token,
          "/events",
          "text/event-stream",
          "runtime.subscribe",
          { squadId },
        );
      const stream = await open();
      assert.equal(stream.statusCode, 200);
      const events = versionEvents(stream);
      try {
        assert.deepEqual((await events.next()).value, {
          event: "bundle",
          data: { cid: snapshot.bundleCid },
        });
        assert.deepEqual((await events.next()).value, {
          event: "runtime",
          data: { runtimeId: snapshot.runtimeId, rev: 1 },
        });
        assert.ok(
          (
            await request("policy.put", {
              expectedVersion: 1,
              concurrency: 3,
              defaultBinding: null,
              roleBindings: {},
            })
          ).result,
        );
        assert.deepEqual((await events.next()).value, {
          event: "runtime",
          data: { runtimeId: snapshot.runtimeId, rev: 2 },
        });
        assert.ok(
          (
            await request("squad.setName", {
              generation,
              name: "subscriber update",
            })
          ).result,
        );
        const latest = (await request("runtime.status", { scope: [] })).result
          .version;
        assert.notEqual(latest.bundleCid, snapshot.bundleCid);
        assert.deepEqual((await events.next()).value, {
          event: "bundle",
          data: { cid: latest.bundleCid },
        });
      } finally {
        stream.destroy();
        await events.return();
      }
      const reconnect = await open();
      const latest = versionEvents(reconnect);
      try {
        assert.equal((await latest.next()).value.event, "bundle");
        assert.deepEqual((await latest.next()).value, {
          event: "runtime",
          data: { runtimeId: snapshot.runtimeId, rev: 2 },
        });
      } finally {
        reconnect.destroy();
        await latest.return();
      }
      const observer = daemon.grants.issue({
        actor: "Observer",
        principalId: "subscription-observer",
        squadIds: [squadId],
        methods: ["runtime.subscribe", "runtime.status"],
        expiresAt: Date.now() + 60_000,
      });
      const subscribe = () =>
        channel(
          daemon.addresses.ipc,
          observer.token,
          "/events",
          "text/event-stream",
          "runtime.subscribe",
          { squadId },
        );
      const observed = await subscribe();
      const updates = versionEvents(observed);
      try {
        assert.equal(observed.statusCode, 200);
        assert.equal((await updates.next()).value.event, "bundle");
        assert.equal((await updates.next()).value.event, "runtime");
        daemon.grants.revoke(observer.grant.id);
        assert.ok(
          (
            await request("squad.setName", {
              generation,
              name: "after revoke",
            })
          ).result,
        );
        const closed = await updates.next().catch((error) => {
          assert.equal(error.code, "ECONNRESET");
          return { done: true };
        });
        assert.equal(closed.done, true);
        const denied = await subscribe();
        try {
          assert.equal(denied.statusCode, 401);
        } finally {
          denied.destroy();
        }
      } finally {
        observed.destroy();
        await updates.return();
      }
      const external = await open();
      const externalEvents = versionEvents(external);
      try {
        const head = await externalEvents.next();
        assert.equal(head.value.event, "bundle");
        assert.equal((await externalEvents.next()).value.event, "runtime");
        const host = factories.createClient(stateDir).localContent.private;
        const path = `/homes/${homeId}/squads/${squadId}`;
        const second = await rpc(
          daemon.addresses.ipc,
          issue([]),
          "squad.create",
          { name: "Separate squad", description: "" },
        );
        assert.ok(second.result, JSON.stringify(second));
        const other = second.result.value.id;
        const otherPath = `/homes/${homeId}/squads/${other}`;
        const otherRoot = async () =>
          (
            await host.content.inspect({
              target: { root: null, path: otherPath },
            })
          ).cid;
        const original = await otherRoot();
        const renamed = await rpc(
          daemon.addresses.ipc,
          issue([other]),
          "squad.setName",
          {
            squadId: other,
            generation: second.result.generation,
            name: "Other version",
          },
        );
        assert.ok(renamed.result, JSON.stringify(renamed));
        await host.content.commit({
          expectedHead: null,
          changes: [
            {
              path: otherPath,
              kind: "bind",
              expect: { kind: "equal", cid: await otherRoot() },
              cid: original,
            },
          ],
        });
        const fence = await request("policy.put", {
          expectedVersion: 2,
          concurrency: 4,
          defaultBinding: null,
          roleBindings: {},
        });
        assert.ok(fence.result, JSON.stringify(fence));
        assert.deepEqual((await externalEvents.next()).value, {
          event: "runtime",
          data: { runtimeId: daemon.addresses.bootId, rev: 3 },
        });
        await host.content.commit({
          expectedHead: null,
          changes: [
            {
              path,
              kind: "bind",
              expect: { kind: "equal", cid: head.value.data.cid },
              cid: snapshot.bundleCid,
            },
          ],
        });
        assert.deepEqual((await externalEvents.next()).value, {
          event: "bundle",
          data: { cid: snapshot.bundleCid },
        });
      } finally {
        external.destroy();
        await externalEvents.return();
      }
    } finally {
      await daemon.stop();
    }
  });
});

test("application scopes diagnostics and lists loaded squads without loading others", async () => {
  await fixture(async (home) => {
    const daemon = await startDaemon({
      home,
      squadModule: fileURLToPath(
        new URL(
          "../packages/runtime-daemon/test/fixtures/squad.mjs",
          import.meta.url,
        ),
      ),
      publication: {
        homeId,
        initialize: true,
        host: factories,
        core: { abiVersion, SilvermoonCore },
        validatePolicy: () => true,
      },
      recover: async () => {},
      stopExecutions: async () => {},
      report,
    });
    try {
      const issue = (squadIds, actor = "Assistant", taskIds) =>
        daemon.grants.issue({
          actor,
          squadIds,
          taskIds,
          principalId: actor.toLowerCase(),
          methods: [
            "squad.create",
            "squad.list",
            "task.create",
            "runtime.status",
            "execution.get",
            "policy.put",
            "policy.get",
            "runtime.subscribe",
          ],
          expiresAt: Date.now() + 120_000,
        }).token;
      const send = async (token, method, params) => {
        const reply = await rpc(daemon.addresses.ipc, token, method, params);
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      };
      const creator = issue([]);
      const first = await send(creator, "squad.create", {
        name: "Loaded",
        description: "",
      });
      const second = await send(creator, "squad.create", {
        name: "Unloaded",
        description: "",
      });
      const squadId = first.value.id;
      const generation = first.generation;
      const other = second.value.id;
      const token = issue([squadId, other]);
      const squads = async (grant = token) =>
        Object.fromEntries(
          (await send(grant, "squad.list", { page: all })).items.map(
            ({ id, runtimeStatus }) => [id, runtimeStatus],
          ),
        );
      assert.deepEqual(await squads(), {
        [squadId]: "unloaded",
        [other]: "unloaded",
      });
      const loaded = await channel(
        daemon.addresses.ipc,
        token,
        "/events",
        "text/event-stream",
        "runtime.subscribe",
        { squadId },
      );
      assert.equal(loaded.statusCode, 200);
      const initial = versionEvents(loaded);
      assert.equal((await initial.next()).value.event, "bundle");
      loaded.destroy();
      await initial.return();
      const stageId = "build";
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
                stageId,
                proposer: "dev",
                contract: { text: "Build", attachments: [] },
                gates: [],
              },
            ],
          },
          activate: true,
        });
      }
      const bad = { kind: "error", code: "CHECK_EXIT" };
      for (const [label, result] of [
        ["pass", { kind: "check", outcome: "pass" }],
        ["fail", { kind: "check", outcome: "fail" }],
        ["error", bad],
      ]) {
        const id = `check-${label}`;
        const live = label === "error";
        await daemon.recordExecution(squadId, {
          id,
          generation,
          taskId: "b",
          stageId,
          kind: "check",
          status: live ? "cancelling" : "finished",
          startedAt: Date.now(),
          finishedAt: live ? null : Date.now(),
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
      const observerA = issue([squadId, other], "Observer", {
        [squadId]: ["a"],
      });
      const observerB = issue([squadId], "Observer", { [squadId]: ["b"] });
      for (const value of [await status(token, "a"), await status(observerA)]) {
        assert.equal(value.squadStatus, "blocked");
        assert.equal(value.activeExecutions, 0);
      }
      assert.equal((await status(token, "missing")).squadStatus, "idle");
      for (const value of [await status(token, "b"), await status(observerB)]) {
        assert.equal(value.squadStatus, "degraded");
        assert.equal(value.activeExecutions, 1);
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
      const configured = await send(token, "policy.put", {
        squadId,
        expectedVersion: 0,
        concurrency: 2,
        defaultBinding,
        roleBindings,
      });
      assert.deepEqual(configured, {
        version: 1,
        concurrency: 2,
        defaultBinding,
        roleBindings,
      });
      const replaced = await send(token, "policy.put", {
        squadId,
        expectedVersion: 1,
        concurrency: 1,
        defaultBinding,
        roleBindings: {},
      });
      assert.deepEqual(await send(token, "policy.get", { squadId }), replaced);
      assert.deepEqual(replaced.roleBindings, {});
    } finally {
      await daemon.stop();
    }
  });
});

test("application moves Wiki subtrees and typed tags in one published root", async ({
  mock,
}) => {
  await fixture(async (home, stateDir) => {
    let allowedCid;
    let authorizations = 0;
    let drafts = 0;
    let migrationFault = false;
    let interrupted = false;
    let revokeAtPin = false;
    let allowed = true;
    const imported = [];
    const daemon = await startDaemon({
      home,
      publication: {
        homeId,
        initialize: true,
        host: {
          ...factories,
          createClient(dir) {
            const ipc = factories.createClient(dir);
            const route = ipc.localContent.private;
            const download = route.downloadCar;
            route.downloadCar = async (input) => {
              imported.push(input.target.root);
              return download(input);
            };
            const publish = route.content.commit;
            route.content.commit = async (input) => {
              const answer = await publish(input);
              if (
                revokeAtPin &&
                input.changes.some(
                  ({ path, kind }) =>
                    kind === "bind" && path.includes("/pins/"),
                )
              )
                allowed = false;
              return answer;
            };
            const create = route.createTemporaryRoot;
            route.createTemporaryRoot = async (input) => {
              drafts++;
              const capability = await create(input);
              const commit = capability.client.content.commit;
              const upload = capability.client.uploadFile;
              let migratedTags = 0;
              capability.client.uploadFile = async (body) => {
                if (migrationFault === "tag" && ++migratedTags === 2) {
                  interrupted = true;
                  throw new Error("failed while staging migrated Wiki tags");
                }
                return upload(body);
              };
              capability.client.content.commit = async (request) => {
                if (
                  migrationFault === "ack" &&
                  request.changes.some(({ path }) => path === "/wiki/c/d")
                ) {
                  assert.ok(
                    request.changes.some(({ path }) => path === "/wiki/a/b"),
                  );
                  assert.ok(
                    request.changes.some(
                      ({ path }) => path === "/tags/count.json",
                    ),
                  );
                  await commit(request);
                  interrupted = true;
                  throw new Error(
                    "temporary Wiki/Tag commit acknowledgement lost",
                  );
                }
                return commit(request);
              };
              return capability;
            };
            return ipc;
          },
        },
        core: { abiVersion, SilvermoonCore },
        authorizeSource: (_call, source, fixed) => {
          if (!fixed) authorizations++;
          return (
            allowed &&
            (source.kind === "cid"
              ? source.cid === allowedCid
              : ["/fixture-readable", "/fixture-missing"].includes(
                  source.path,
                ) &&
                (!fixed || fixed.cid === allowedCid))
          );
        },
      },
      recover: async () => {},
      stopExecutions: async () => {},
      report,
    });
    try {
      const host = factories.createClient(stateDir).localContent.private;
      const { cid } = await host.uploadFile(Buffer.from("document"));
      allowedCid = cid;
      const sourcePath = "/fixture-readable";
      await host.content.commit({
        expectedHead: null,
        changes: [
          { path: sourcePath, kind: "bind", expect: { kind: "absent" }, cid },
        ],
      });
      const issue = (squadIds) =>
        daemon.grants.issue({
          actor: "Assistant",
          principalId: "wiki-fixture",
          squadIds,
          methods: [
            "squad.create",
            "squad.get",
            "batch",
            "wiki.put",
            "wiki.list",
            "wiki.move",
            "wiki.remove",
            "tag.create",
            "tag.set",
            "tag.unset",
            "tag.get",
            "tag.update",
            "task.create",
            "task.setWorkspace",
          ],
          expiresAt: Date.now() + 180_000,
        }).token;
      const created = await rpc(
        daemon.addresses.ipc,
        issue([]),
        "squad.create",
        { name: "wiki", description: "" },
      );
      assert.ok(created.result, JSON.stringify(created));
      const {
        generation,
        value: { id: squadId },
      } = created.result;
      const token = issue([squadId]);
      const request = async (method, params) => {
        const reply = await rpc(daemon.addresses.ipc, token, method, {
          squadId,
          ...params,
        });
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      };
      const writeId = uuidV7();
      const put = () =>
        rpc(
          daemon.addresses.ipc,
          token,
          "wiki.put",
          {
            squadId,
            generation,
            path: "a/b/doc",
            source: { kind: "ipab", path: sourcePath },
            expectedRef: null,
          },
          writeId,
        );
      const published = await put();
      assert.ok(published.result, JSON.stringify(published));
      const { cid: newer } = await host.uploadFile(
        Buffer.from("replacement source"),
      );
      const beforeDenied = imported.length;
      const deniedSource = await rpc(daemon.addresses.ipc, token, "wiki.put", {
        squadId,
        generation,
        path: "denied",
        expectedRef: null,
        source: { kind: "cid", cid: newer },
      });
      assert.equal(deniedSource.error.data.code, "FORBIDDEN");
      assert.equal(imported.length, beforeDenied);
      await host.content.commit({
        expectedHead: null,
        changes: [
          {
            path: sourcePath,
            kind: "bind",
            expect: { kind: "equal", cid },
            cid: newer,
          },
        ],
      });
      const sampled = authorizations;
      assert.deepEqual(await put(), published);
      assert.equal(authorizations, sampled);
      await request("wiki.put", {
        generation,
        path: "a/bc/doc",
        source: { kind: "cid", cid },
        expectedRef: null,
      });
      const page = { limit: 20, cursor: null };
      const listed = await request("wiki.list", {
        snapshot: { kind: "latest" },
        path: "",
        recursive: true,
        filter: [],
        page,
      });
      const source = listed.value.items.find(({ path }) => path === "a/b");
      assert.ok(source);
      const putOp = (path, source) => ({
        method: "wiki.put",
        params: { path, source, expectedRef: null },
      });
      const batch = (operations) =>
        rpc(daemon.addresses.ipc, token, "batch", {
          squadId,
          mode: { kind: "write", generation },
          operations,
        });
      const write = putOp("not-published", { kind: "cid", cid });
      const missing = await batch([
        write,
        putOp("missing", { kind: "ipab", path: "/fixture-missing" }),
      ]);
      assert.deepEqual(missing.error.data.details, {
        index: 1,
        code: "NOT_FOUND",
      });
      revokeAtPin = true;
      try {
        const revoked = await batch([
          {
            method: "wiki.list",
            params: { path: "", recursive: true, filter: [], page },
          },
          write,
        ]);
        assert.deepEqual(revoked.error.data.details, {
          index: 1,
          code: "FORBIDDEN",
        });
      } finally {
        revokeAtPin = false;
        allowed = true;
      }
      assert.deepEqual(
        await request("wiki.list", {
          snapshot: latest,
          path: "",
          recursive: true,
          filter: [],
          page,
        }),
        listed,
      );
      const target = { kind: "wiki", path: "a/b/doc" };
      const tags = [
        ["count", "number", [], 0],
        ["present", "flag", [], true],
        ["text", "string", [], ""],
        ["choice", "enum", ["accepted", "alternative"], "accepted"],
        ["date", "date", [], "2024-02-29"],
      ];
      await request("batch", {
        mode: { kind: "write", generation },
        operations: tags.flatMap(([tagId, type, options, value]) => [
          {
            method: "tag.create",
            params: {
              tagId,
              type,
              description: "",
              options,
            },
          },
          { method: "tag.set", params: { tagId, target, value } },
        ]),
      });
      const tagReads = tags.map(([tagId]) => ({ tagId, filter: [], page }));
      const readTags = () =>
        Promise.all(tagReads.map((tag) => request("tag.get", tag)));
      const before = await readTags();
      const moveParams = {
        squadId,
        generation,
        fromPath: "a/b",
        toPath: "c/d",
        expectedRef: source.ref,
      };
      for (const [changes, code] of [
        [{ toPath: "a/b" }, "INVALID_ARGUMENT"],
        [{ toPath: "a/b/down" }, "INVALID_ARGUMENT"],
        [{ toPath: "a/bc" }, "STALE"],
        [{ toPath: "a/bc/doc/down" }, "INVALID_ARGUMENT"],
        [{ fromPath: "" }, "INVALID_ARGUMENT"],
        [
          {
            expectedRef: listed.value.items.find(({ path }) => path === "a/bc")
              .ref,
          },
          "STALE",
        ],
      ]) {
        const reply = await rpc(daemon.addresses.ipc, token, "wiki.move", {
          ...moveParams,
          ...changes,
        });
        assert.ok(
          reply.error?.data?.code === code ||
            (code === "INVALID_ARGUMENT" && reply.error?.code === -32602),
          JSON.stringify(reply),
        );
      }
      assert.deepEqual(await readTags(), before);
      const move = {
        mode: { kind: "write", generation },
        operations: [
          {
            method: "wiki.move",
            params: {
              fromPath: "a/b",
              toPath: "c/d",
              expectedRef: source.ref,
            },
          },
          ...tagReads.map((params) => ({ method: "tag.get", params })),
        ],
      };
      for (const fault of ["tag", "ack"]) {
        migrationFault = fault;
        interrupted = false;
        const failed = await rpc(daemon.addresses.ipc, token, "batch", {
          squadId,
          ...move,
        });
        migrationFault = false;
        assert.equal(interrupted, true);
        assert.equal(failed.error.data.code, "UNAVAILABLE");
        assert.deepEqual(await readTags(), before);
        assert.deepEqual(
          (
            await request("wiki.list", {
              snapshot: { kind: "latest" },
              path: "",
              recursive: true,
              filter: [],
              page,
            })
          ).value,
          listed.value,
        );
      }
      const changed = await request("batch", move);
      for (const [index, tag] of tags.entries())
        assert.deepEqual(changed.results[index + 1].bindings.items, [
          { target: { kind: "wiki", path: "c/d/doc" }, value: tag[3] },
        ]);
      const after = await request("wiki.list", {
        snapshot: { kind: "latest" },
        path: "",
        recursive: true,
        filter: [],
        page,
      });
      assert.equal(after.bundleCid, changed.bundleCid);
      assert.ok(after.value.items.some(({ path }) => path === "a/bc/doc"));
      assert.ok(after.value.items.some(({ path }) => path === "c/d/doc"));
      assert.ok(!after.value.items.some(({ path }) => path === "a/b/doc"));
      const moved = after.value.items.find(({ path }) => path === "c/d");
      assert.equal(
        (
          await host.content.inspect({
            target: { root: changed.bundleCid, path: "/wiki/c/d/doc" },
          })
        ).cid,
        cid,
      );
      await request("wiki.remove", {
        generation,
        path: "c/d",
        expectedRef: moved.ref,
      });
      for (const tag of await readTags())
        assert.deepEqual(tag.value.bindings.items, []);
      await request("wiki.put", {
        generation,
        path: "c/d/doc",
        source: { kind: "cid", cid },
        expectedRef: null,
      });
      for (const tag of await readTags())
        assert.deepEqual(tag.value.bindings.items, []);
      const old = await request("wiki.list", {
        snapshot: { kind: "fixed", bundleCid: changed.bundleCid },
        path: "c/d",
        recursive: true,
        filter: [],
        page,
      });
      assert.deepEqual(
        old.value.items.map(({ path }) => path),
        ["c/d/doc"],
      );
      const beforeRead = drafts;
      const fixed = await request("batch", {
        mode: {
          kind: "read",
          snapshot: { kind: "fixed", bundleCid: changed.bundleCid },
        },
        operations: [{ method: "tag.get", params: tagReads[0] }],
      });
      assert.deepEqual(fixed.results, [changed.results[1]]);
      assert.equal(drafts, beforeRead);
      const unauthorized = await rpc(daemon.addresses.ipc, token, "wiki.put", {
        squadId,
        generation,
        path: "outside",
        expectedRef: null,
        source: { kind: "ipab", path: "/fixture/C:/caller/private.txt" },
      });
      assert.equal(unauthorized.error.data.code, "INVALID_ARGUMENT");
      const caller = `caller-${randomUUID()}`;
      const callerDir = join(home, caller);
      await fs.promises.mkdir(callerDir);
      const sentinel = join(callerDir, "sentinel.txt");
      const payload = randomUUID();
      await writeFile(sentinel, payload);
      const workspace = [callerDir, "missing", "..", "new-workspace"].join(sep);
      const outside = join(callerDir, "new-workspace");
      assert.equal((await request("squad.get", {})).rev, created.result.rev);
      const beforeLocal = { authorizations, drafts };
      await observeCallerFiles(mock, caller, async (calls) => {
        assert.equal(await readFile(sentinel, "utf8"), payload);
        assert.equal(fs.statSync(sentinel).isFile(), true);
        assert.deepEqual(calls.splice(0), ["readFile", "statSync"]);
        for (const [path, code] of [
          [sentinel, sep === "\\" ? -32602 : "FORBIDDEN"],
          [
            `${callerDir.replaceAll("\\", "/")}/../${caller}/sentinel.txt`,
            -32602,
          ],
        ]) {
          const reply = await rpc(daemon.addresses.ipc, token, "wiki.put", {
            squadId,
            generation,
            path: "outside",
            expectedRef: null,
            source: { kind: "ipab", path },
          });
          assert.equal(reply.error?.data?.code ?? reply.error?.code, code);
          assert.ok(!JSON.stringify(reply).includes(payload));
        }
        assert.deepEqual(
          { authorizations, drafts },
          {
            ...beforeLocal,
            authorizations: beforeLocal.authorizations + (sep === "\\" ? 0 : 1),
          },
        );
        const taskId = "workspace-fixture";
        await request("task.create", {
          generation,
          identity: { kind: "specified", taskId },
          title: "Caller workspace",
          description: "",
          priority: "normal",
          workspace,
          plan: { kind: "none" },
          activate: false,
        });
        const readWorkspace = async () => {
          const { core } = await fixedCore(host, squadId);
          return (await core.query({ type: "task.get", taskId })).workspace;
        };
        assert.equal(await readWorkspace(), workspace);
        await request("task.setWorkspace", {
          generation,
          taskId,
          workspace: outside,
        });
        assert.equal(await readWorkspace(), outside);
        assert.deepEqual(calls, []);
      });
      await assert.rejects(access(outside), { code: "ENOENT" });
      const beforeMixedRev = (await request("squad.get", {})).rev;
      const beforeMixed = { authorizations, drafts };
      const mixed = await rpc(daemon.addresses.ipc, token, "batch", {
        squadId,
        mode: { kind: "write", generation },
        operations: [
          {
            method: "wiki.put",
            params: {
              path: "outside",
              expectedRef: null,
              source: { kind: "cid", cid },
            },
          },
          { method: "squad.get", params: {} },
        ],
      });
      assert.ok(mixed.error);
      assert.deepEqual({ authorizations, drafts }, beforeMixed);
      assert.equal(
        (
          await request("wiki.list", {
            snapshot: { kind: "latest" },
            path: "",
            recursive: true,
            filter: [],
            page,
          })
        ).value.items.some(({ path }) => path === "outside"),
        false,
      );
      assert.equal((await request("squad.get", {})).rev, beforeMixedRev);
      const tagged = { kind: "wiki", path: "a/bc/doc" };
      const roundTrip = await request("batch", {
        mode: { kind: "write", generation },
        operations: tags.flatMap(([tagId, , , value]) => [
          { method: "tag.set", params: { tagId, value, target: tagged } },
          { method: "tag.get", params: { tagId, filter: [], page } },
        ]),
      });
      for (const [index, tag] of tags.entries())
        assert.deepEqual(roundTrip.results[index * 2 + 1].bindings.items, [
          { target: tagged, value: tag[3] },
        ]);
      const invalid = await rpc(daemon.addresses.ipc, token, "tag.set", {
        squadId,
        generation,
        tagId: "date",
        value: "2023-02-29",
        target: tagged,
      });
      assert.equal(invalid.error.data.code, "INVALID_ARGUMENT");
      const shrink = await rpc(daemon.addresses.ipc, token, "tag.update", {
        squadId,
        generation,
        tagId: "choice",
        changes: [{ field: "options", value: ["alternative"] }],
      });
      assert.equal(shrink.error.data.code, "INVALID_ARGUMENT");
      const choice = await request("tag.get", {
        tagId: "choice",
        filter: [],
        page,
      });
      assert.equal(choice.bundleCid, roundTrip.bundleCid);
      assert.deepEqual(choice.value.bindings.items, [
        { target: tagged, value: "accepted" },
      ]);
      const unset = { generation, tagId: "choice", target: tagged };
      const cleared = await request("tag.unset", unset);
      assert.equal(
        (await request("tag.unset", unset)).bundleCid,
        cleared.bundleCid,
      );
    } finally {
      await daemon.stop();
    }
  });
});

test("application imports SDK assets and keeps in-use Checker content after removal", async () => {
  await fixture(async (home, stateDir) => {
    const sources = new Set();
    const daemon = await startDaemon({
      home,
      publication: {
        homeId,
        initialize: true,
        host: factories,
        core: { abiVersion, SilvermoonCore },
        authorizeSource: (_call, source) =>
          source.kind === "cid" && sources.has(source.cid),
      },
      recover: async () => {},
      stopExecutions: async () => {},
      report,
    });
    try {
      const { token } = daemon.grants.issue({
        actor: "Assistant",
        principalId: "asset-fixture",
        squadIds: [],
        methods: ["squad.create"],
        expiresAt: Date.now() + 120_000,
      });
      const created = await rpc(daemon.addresses.ipc, token, "squad.create", {
        name: "assets",
        description: "",
      });
      assert.ok(created.result, JSON.stringify(created));
      const {
        generation,
        value: { id: squadId },
      } = created.result;
      const scoped = daemon.grants.issue({
        actor: "Assistant",
        principalId: "asset-fixture",
        squadIds: [squadId],
        methods: [
          "batch",
          "role.put",
          "role.get",
          "role.remove",
          "checker.put",
          "checker.get",
          "checker.remove",
          "template.put",
          "template.get",
          "template.remove",
          "task.create",
          "task.get",
          "task.activate",
          "task.close",
          "task.setTitle",
          "task.setDescription",
          "task.setPriority",
          "task.setWorkspace",
          "task.directive.post",
          "task.directive.list",
          "task.stage.list",
          "task.stage.insert",
          "task.stage.setContract",
          "task.stage.setProposer",
          "task.stage.reopen",
          "task.stage.remove",
          "task.stage.gate.add",
          "task.stage.gate.remove",
          "tag.create",
          "tag.set",
          "tag.get",
        ],
        expiresAt: Date.now() + 120_000,
      }).token;
      const client = createClient({
        transport: {
          binding: {
            home: homeId,
            principal: "asset-fixture",
            dispatch: null,
          },
          rpc: ({ method, params, id }) =>
            rpc(daemon.addresses.ipc, scoped, method, params, id),
          file: () => {
            throw new Error("unexpected file request");
          },
          subscribe: () => {
            throw new Error("unexpected subscription");
          },
        },
      });
      const host = factories.createClient(stateDir).localContent.private;
      const bytes = Buffer.from("body");
      const entries = [
        {
          key: "role:dev",
          id: "dev",
          title: "Developer",
          kind: "role",
          description: "",
          promptPath: "prompt.md",
          skills: [],
          files: [{ path: "prompt.md", size: bytes.length }],
        },
        {
          key: "checker:verify",
          id: "verify",
          title: "Verifier",
          kind: "checker",
          entry: "check.wasm",
          parameters: [],
          files: [{ path: "check.wasm", size: bytes.length }],
        },
        {
          key: "template:flow",
          id: "flow",
          title: "Workflow",
          kind: "template",
          files: [],
          stages: [
            {
              stageId: "build",
              proposer: "role:dev",
              contract: { text: "Frozen contract", attachments: [] },
              gates: [{ kind: "check", checker: "checker:verify", params: {} }],
            },
          ],
        },
      ];
      const prepareSource = async ({ entry, files }) => {
        const path = `/fixture-assets/${randomUUID()}`;
        const changes = [];
        for (const [file, body] of [
          ...files,
          ["asset.json", Buffer.from(JSON.stringify(entry))],
        ]) {
          const { cid } = await host.uploadFile(body);
          changes.push({
            path: `${path}/${file}`,
            kind: "bind",
            expect: { kind: "absent" },
            cid,
          });
        }
        await host.content.commit({ expectedHead: null, changes });
        const { cid } = await host.content.inspect({
          target: { root: null, path },
        });
        sources.add(cid);
        return { kind: "cid", cid };
      };
      const imported = await client.importPreset({
        target: { kind: "existing", squadId, generation },
        preset: {
          manifest: { format: 1, entries },
          files: entries.flatMap(({ key, files }) =>
            files.map(({ path }) => ({
              key,
              path,
              kind: "file",
              read: () => [bytes],
            })),
          ),
        },
        limits: {
          maxFiles: 10,
          maxFileBytes: 1024,
          maxBytes: 4096,
          maxOperations: 10,
          maxRequestBytes: 16384,
          maxDepth: 8,
        },
        prepareSource,
      });
      const [oldRole, checkerRef, templateRef] = imported.result.results;
      const expected = { squadId, generation };
      await client.call("batch", {
        squadId,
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
          ...entries.map(({ kind, id }) => ({
            method: "tag.set",
            params: { tagId: "asset", target: { kind, id }, value: true },
          })),
        ],
      });
      const bindings = async () =>
        (
          await client.call("tag.get", {
            squadId,
            tagId: "asset",
            filter: [],
            page: { limit: 10, cursor: null },
          })
        ).value.bindings.items.map(({ target }) => target.kind);
      const roleBefore = await client.call("role.get", {
        squadId,
        snapshot: { kind: "latest" },
        ref: oldRole,
        read: { kind: "info" },
      });
      assert.equal(roleBefore.value.title, "Developer");
      const replacement = await prepareSource({
        entry: { ...entries[0], title: "Updated" },
        files: new Map([["prompt.md", bytes]]),
      });
      const roleAfter = await client.call("role.put", {
        ...expected,
        id: "dev",
        expectedRef: oldRole,
        source: replacement,
      });
      assert.notEqual(roleAfter.value, oldRole);
      const currentRole = await daemon.resolveRole(
        squadId,
        "dev",
        new AbortController().signal,
      );
      assert.equal(currentRole.ref, roleAfter.value);
      await client.call("checker.remove", {
        ...expected,
        id: "verify",
        expectedRef: checkerRef,
      });
      assert.deepEqual(await bindings(), ["role", "template"]);
      const taskParams = {
        ...expected,
        identity: { kind: "auto" },
        title: "Template instance",
        description: "",
        priority: "normal",
        workspace: "",
        plan: { kind: "template", ref: templateRef },
        activate: true,
      };
      const intent = uuidV7();
      const createTask = () =>
        rpc(daemon.addresses.ipc, scoped, "task.create", taskParams, intent);
      const started = await createTask();
      assert.ok(started.result, JSON.stringify(started));
      assert.deepEqual(await createTask(), started);
      const task = started.result;
      const stages = await client.call("task.stage.list", {
        squadId,
        taskId: task.value.taskId,
      });
      assert.equal(stages.value[0].proposer, "dev");
      assert.equal(stages.value[0].gates[0].spec.checkerRef, checkerRef);
      assert.ok(stages.value[0].contractRev > 0);
      const taskId = task.value.taskId;
      const stageId = "build";
      const checker = await prepareSource({
        entry: entries[1],
        files: new Map([["check.wasm", bytes]]),
      });
      const rebuilt = await client.call("checker.put", {
        ...expected,
        id: "verify",
        expectedRef: null,
        source: checker,
      });
      assert.deepEqual(await bindings(), ["role", "template"]);
      const attachment = {
        kind: "cid",
        cid: (await host.uploadFile(Buffer.from("attachment"))).cid,
      };
      sources.add(attachment.cid);
      const contract = {
        text: "Replaced contract",
        attachments: [attachment],
      };
      const gate = { kind: "check", checkerRef: rebuilt.value, params: {} };
      const rejectedTask = async (id, plan, activate) => {
        await assert.rejects(
          client.call("task.create", {
            ...taskParams,
            identity: { kind: "specified", taskId: id },
            plan,
            activate,
          }),
        );
        await assert.rejects(client.call("task.get", { squadId, taskId: id }), {
          message: "NOT_FOUND",
        });
      };
      await rejectedTask("no-plan", { kind: "none" }, true);
      await rejectedTask(
        "cyclic",
        {
          kind: "inline",
          stages: [
            {
              stageId,
              proposer: "dev",
              contract,
              gates: [
                {
                  kind: "dependency",
                  taskId: "cyclic",
                  statuses: ["completed"],
                },
              ],
            },
          ],
        },
        false,
      );
      const terminal = { ...expected, taskId: "lifecycle" };
      await client.call("task.create", {
        ...taskParams,
        identity: { kind: "specified", taskId: terminal.taskId },
        plan: { kind: "none" },
        activate: false,
      });
      const lifecycleStage = { ...terminal, stageId };
      await client.call("task.stage.insert", {
        ...lifecycleStage,
        position: { kind: "start" },
        proposer: "dev",
        contract,
        gates: [gate],
      });
      const stageState = async () =>
        (
          await client.call("task.stage.list", {
            squadId,
            taskId: terminal.taskId,
          })
        ).value[0];
      const originalStage = await stageState();
      assert.equal(originalStage.gates[0].spec.checkerRef, rebuilt.value);
      const frozenContract = async () => {
        const { cid, core } = await fixedCore(host, squadId);
        const task = await core.query({
          type: "task.get",
          taskId: terminal.taskId,
        });
        const { contractPath, contractDigest } = task.stages[0];
        const manifest = await host.downloadFile({
          target: { root: cid, path: `/${contractPath}/contract.json` },
        });
        const body = [];
        for await (const chunk of manifest.stream) body.push(chunk);
        const file = await host.content.inspect({
          target: { root: cid, path: `/${contractPath}/attachments/0` },
        });
        return {
          contractDigest,
          ...JSON.parse(Buffer.concat(body)),
          file: file.cid,
        };
      };
      const frozenBefore = await frozenContract();
      assert.equal(frozenBefore.text, contract.text);
      assert.deepEqual(frozenBefore.attachments, [attachment.cid]);
      assert.equal(frozenBefore.file, attachment.cid);
      await client.call("task.stage.setContract", {
        ...lifecycleStage,
        contract: { ...contract, text: "New bytes" },
      });
      assert.ok((await stageState()).contractRev > originalStage.contractRev);
      const frozenAfter = await frozenContract();
      assert.equal(frozenAfter.text, "New bytes");
      assert.equal(frozenAfter.file, attachment.cid);
      assert.notEqual(frozenAfter.contractDigest, frozenBefore.contractDigest);
      await client.call("task.stage.setProposer", {
        ...lifecycleStage,
        proposer: "other-role",
      });
      assert.equal((await stageState()).proposer, "other-role");
      const added = await client.call("task.stage.gate.add", {
        ...lifecycleStage,
        gate,
      });
      await client.call("task.stage.gate.remove", {
        ...lifecycleStage,
        gateId: added.value.gateId,
      });
      const directive = await client.call("task.directive.post", {
        ...terminal,
        text: "Use the frozen contract",
      });
      const directives = await client.call("task.directive.list", {
        squadId,
        taskId: terminal.taskId,
        page: all,
      });
      assert.equal(directives.value.items[0].id, directive.value.directiveId);
      await client.call("task.activate", {
        ...terminal,
        plan: { kind: "none" },
      });
      await assert.rejects(client.call("task.stage.remove", lifecycleStage), {
        message: "INVALID_ARGUMENT",
      });
      await client.call("task.stage.reopen", {
        ...lifecycleStage,
        reason: "repeat",
      });
      await client.call("task.close", {
        ...terminal,
        resolution: { kind: "obsolete" },
        reason: "fixture done",
      });
      for (const [method, changes] of [
        ["task.setTitle", { title: "late" }],
        ["task.setDescription", { description: "late" }],
        ["task.setPriority", { priority: "high" }],
        ["task.setWorkspace", { workspace: "C:\\not-accessed" }],
      ])
        await assert.rejects(client.call(method, { ...terminal, ...changes }), {
          message: "INVALID_ARGUMENT",
        });
      await client.call("role.remove", {
        ...expected,
        id: "dev",
        expectedRef: roleAfter.value,
      });
      assert.deepEqual(await bindings(), ["template"]);
      await client.call("template.remove", {
        ...expected,
        id: "flow",
        expectedRef: templateRef,
      });
      assert.deepEqual(await bindings(), []);
      await client.call("tag.set", {
        ...expected,
        tagId: "asset",
        target: { kind: "task", id: terminal.taskId },
        value: true,
      });
      assert.deepEqual(await bindings(), ["task"]);
      await assert.rejects(
        daemon.resolveRole(squadId, "dev", new AbortController().signal),
        { code: "NOT_FOUND" },
      );
      assert.deepEqual(
        (
          await client.call("task.stage.list", {
            squadId,
            taskId,
          })
        ).value,
        stages.value,
      );
      await client.call("task.create", {
        ...taskParams,
        identity: { kind: "specified", taskId: "hidden" },
        workspace: "C:\\not-accessed",
        plan: { kind: "none" },
        activate: false,
      });
      const observer = daemon.grants.issue({
        actor: "Observer",
        principalId: "scoped-observer",
        squadIds: [squadId],
        taskIds: { [squadId]: [task.value.taskId] },
        methods: ["task.list", "task.get"],
        expiresAt: Date.now() + 60_000,
      }).token;
      const listed = await rpc(daemon.addresses.ipc, observer, "task.list", {
        squadId,
        scope: [],
        filter: [],
        page: { cursor: null, limit: 1 },
      });
      assert.deepEqual(
        listed.result.value.items.map(({ id }) => id),
        [task.value.taskId],
      );
      assert.equal(listed.result.value.next, null);
      const denied = await rpc(daemon.addresses.ipc, observer, "task.get", {
        squadId,
        taskId: "hidden",
      });
      assert.equal(denied.error.data.code, "FORBIDDEN");
    } finally {
      await daemon.stop();
    }
  });
});

runnerTest(
  "Runner revokes a native Checker and Worker on the same task before explicit restart",
  {
    timeout: 120_000,
  },
  async () => {
    await fixture(async (home, stateDir) => {
      const sources = new Set();
      const releaseReview = Promise.withResolvers();
      let firstReview = true;
      const control = createServer((_req, res) => {
        if (!firstReview) {
          res.end("approve");
          return;
        }
        firstReview = false;
        void releaseReview.promise.then(() => res.end("andon"));
      });
      control.listen(0, "127.0.0.1");
      await once(control, "listening");
      let daemon;
      let effectsVerified = false;
      const deadline = AbortSignal.timeout(90_000);
      async function until(label, read, timeout = deadline) {
        for (;;) {
          assert.ok(!timeout.aborted, `Timed out waiting for ${label}`);
          const value = await read();
          if (value) return value;
          await delay(25);
        }
      }
      try {
        await writeFile(
          join(home, "adapters.json"),
          JSON.stringify({
            version: 1,
            adapters: [
              {
                id: "fixture",
                name: "Fixture",
                command: process.execPath,
                args: [
                  fileURLToPath(new URL("./agent.mjs", import.meta.url)),
                  "runtime-parallel-andon",
                  join(home, "parallel-agent-state"),
                  join(home, "parallel-agent-trace"),
                  `http://127.0.0.1:${control.address().port}`,
                ],
                startDir: home,
              },
            ],
          }),
        );
        daemon = await startDaemon({
          home,
          publication: {
            homeId,
            initialize: true,
            host: factories,
            core: { abiVersion, SilvermoonCore },
            runner: true,
            validatePolicy: () => true,
            verifyWorkerEffects: async () => effectsVerified,
            authorizeSource: (_call, source) =>
              source.kind === "cid" && sources.has(source.cid),
          },
          admitWorker: () => true,
          recover: async () => {},
          stopExecutions: async () => {},
          report,
        });
        const issue = (squadIds, methods) =>
          daemon.grants.issue({
            actor: "Assistant",
            principalId: "parallel-fixture",
            squadIds,
            methods,
            expiresAt: Date.now() + 120_000,
          }).token;
        const call = (token, method, params) =>
          rpc(daemon.addresses.ipc, token, method, params);
        const created = await call(
          issue([], ["squad.create"]),
          "squad.create",
          {
            name: "Parallel",
            description: "",
          },
        );
        assert.ok(created.result, JSON.stringify(created));
        const {
          generation,
          value: { id: squadId },
        } = created.result;
        const token = issue(
          [squadId],
          [
            "role.put",
            "checker.put",
            "policy.put",
            "task.create",
            "execution.list",
            "task.stage.submission.list",
            "runtime.attention",
            "task.resolveAndon",
          ],
        );
        const invoke = async (method, params) => {
          for (;;) {
            const reply = await call(token, method, { squadId, ...params });
            // Read-only observations can race the private root CAS and journal commit.
            if (
              [
                "runtime.attention",
                "task.stage.submission.list",
                "execution.list",
              ].includes(method) &&
              reply.error?.data?.code === "UNAVAILABLE" &&
              !deadline.aborted
            ) {
              await delay(25, undefined, { signal: deadline });
              continue;
            }
            assert.ok(reply.result, JSON.stringify(reply));
            return reply.result;
          }
        };
        const host = factories.createClient(stateDir).localContent.private;
        for (const id of ["dev", "qa"]) {
          const source = await roleSource(host, id);
          sources.add(source.cid);
          await invoke("role.put", {
            generation,
            id,
            source,
            expectedRef: null,
          });
        }
        const source = await sourceTree(
          host,
          "/parallel-checker",
          checkerFiles(await wabtFactory(), "parallel", "pass", {
            holdFirst: true,
          }),
        );
        sources.add(source.cid);
        const { value: checkerRef } = await invoke("checker.put", {
          generation,
          id: "parallel",
          source,
          expectedRef: null,
        });
        const policy = await invoke("policy.put", {
          expectedVersion: 0,
          concurrency: 3,
          defaultBinding: { adapter: "fixture", model: "model-a", options: {} },
          roleBindings: {},
        });
        const createTask = (taskId, workspace, gates) =>
          invoke("task.create", {
            generation,
            identity: { kind: "specified", taskId },
            title: taskId,
            description: "",
            priority: "normal",
            workspace,
            activate: true,
            plan: {
              kind: "inline",
              stages: [
                {
                  stageId: "work",
                  proposer: "dev",
                  contract: { text: "Parallel fixtures", attachments: [] },
                  gates,
                },
              ],
            },
          });
        const independent = join(home, "independent");
        await mkdir(independent);
        await createTask("parallel", "", [
          { kind: "check", checkerRef, params: {} },
          { kind: "review", reviewer: "qa" },
        ]);
        const database = new DatabaseSync(join(home, "runtime.sqlite"), {
          readOnly: true,
        });
        try {
          const executions = () =>
            database
              .prepare(
                "SELECT value FROM executions WHERE scope=? AND (key, version) IN (SELECT key, max(version) FROM executions WHERE scope=? GROUP BY key)",
              )
              .all(squadId, squadId)
              .map(({ value }) => JSON.parse(value));
          const evidence = ({ launch }) =>
            readTreeEvidence(
              {
                directory: join(home, "run", "launches"),
                id: launch.monitorId,
              },
              launch.identity,
            );
          const pending = await until(
            "both native launches",
            async () => {
              const rows = executions().filter(
                ({ taskId, status, launch }) =>
                  taskId === "parallel" &&
                  status !== "finished" &&
                  launch?.identity,
              );
              return rows.length === 2 && rows;
            },
            AbortSignal.timeout(35_000),
          );
          await until(
            "role review barrier",
            () => !firstReview,
            AbortSignal.timeout(8_000),
          );
          assert.deepEqual(pending.map(({ kind }) => kind).sort(), [
            "check",
            "worker",
          ]);
          assert.deepEqual(await Promise.all(pending.map(evidence)), [
            "unknown",
            "unknown",
          ]);
          const history = executions().find(
            ({ taskId, status }) =>
              taskId === "parallel" && status === "finished",
          );
          assert.deepEqual(history.result, { kind: "completed" });
          await invoke("policy.put", {
            expectedVersion: policy.version,
            concurrency: 1,
            defaultBinding: {
              adapter: "fixture",
              model: "model-a",
              options: {},
            },
            roleBindings: {},
          });
          releaseReview.resolve();
          const attention = () =>
            invoke("runtime.attention", { scope: [], page: all });
          const light = await until("task Andon", async () =>
            (await attention()).items.find(
              ({ kind, taskId }) => kind === "andon" && taskId === "parallel",
            ),
          );
          assert.deepEqual(
            [...light.executionIds].sort(),
            pending.map(({ id }) => id).sort(),
          );
          await createTask("independent", independent, []);
          await until("independent task completion", async () =>
            executions().find(
              ({ taskId, status, result }) =>
                taskId === "independent" &&
                status === "finished" &&
                result.kind === "completed",
            ),
          );
          await until("revoked executions to finish", async () =>
            pending.every(({ id }) => {
              const row = executions().find((entry) => entry.id === id);
              return row?.status === "finished" && row.revoked;
            }),
          );
          assert.deepEqual(await Promise.all(pending.map(evidence)), [
            "empty",
            "empty",
          ]);
          assert.deepEqual(
            executions().find(({ id }) =>
              pending.some(
                (entry) => entry.kind === "worker" && entry.id === id,
              ),
            ).result,
            { kind: "completed" },
          );
          const cancellationTrace = (
            await readFile(join(home, "parallel-agent-trace"), "utf8")
          )
            .trim()
            .split("\n")
            .map((line) => JSON.parse(line));
          assert.ok(
            cancellationTrace.some(([method]) => method === "session/cancel"),
          );
          assert.ok(
            cancellationTrace.some(
              ([method]) => method === "revoked-grant-denied",
            ),
          );
          assert.deepEqual(
            cancellationTrace.find(
              ([method, id]) => method === "reverse/reply" && id === 102,
            ),
            ["reverse/reply", 102, { outcome: "cancelled" }],
          );
          assert.deepEqual(
            executions().find(({ id }) => id === history.id),
            history,
          );
          const submissions = async () =>
            (
              await invoke("task.stage.submission.list", {
                taskId: "parallel",
                stageId: "work",
                page: all,
              })
            ).value.items;
          const [original] = await submissions();
          assert.deepEqual(original.reviews, []);
          const resume = (expectedAndonRev) =>
            call(token, "task.resolveAndon", {
              squadId,
              generation,
              taskId: "parallel",
              expectedAndonRev,
              reason: "verified",
            });
          assert.equal(
            (await resume(light.andonRev)).error?.data?.code,
            "BUSY",
          );
          effectsVerified = true;
          assert.ok((await resume(light.andonRev - 1)).error);
          assert.deepEqual(
            (await attention()).items.filter(({ kind }) => kind === "andon"),
            [light],
          );
          const resumed = await resume(light.andonRev);
          assert.ok(resumed.result, JSON.stringify(resumed));
          const revised = await until("new submission consensus", async () =>
            (await submissions()).find(({ status }) => status === "approved"),
          );
          assert.equal(revised.previousSubmissionId, original.submissionId);
          assert.deepEqual(
            revised.reviews.map(({ outcome }) => outcome).sort(),
            ["approved", "pass"],
          );
          const allSubmissions = await submissions();
          assert.equal(allSubmissions.length, 2);
          assert.equal(
            allSubmissions.find(
              ({ submissionId }) => submissionId === original.submissionId,
            ).status,
            "invalidated",
          );
          const finished = await until("all execution trees to finish", () => {
            const rows = executions();
            return rows.every(({ status }) => status === "finished") && rows;
          });
          assert.deepEqual(
            await Promise.all(
              finished.filter(({ launch }) => launch?.identity).map(evidence),
            ),
            finished
              .filter(({ launch }) => launch?.identity)
              .map(() => "empty"),
          );
        } finally {
          database.close();
        }
      } finally {
        releaseReview.resolve();
        try {
          await daemon?.stop();
        } finally {
          control.closeAllConnections();
          await new Promise((resolve) => control.close(resolve));
        }
      }
    });
  },
);

for (const boundary of [
  "claim",
  "identity",
  "prepared",
  "published",
  "cancelling",
  "cancel-deactivate",
  "cancel-reject",
  "late-proof",
  "runtime-late-proof",
  "checker-claim",
  "checker-identity",
])
  if (selected("host-crash")) registerRunnerCrash(boundary);

function registerRunnerCrash(boundary, shared) {
  register(
    boundary === "runtime-late-proof"
      ? "Runner quarantines a committed execution locally until tree evidence arrives"
      : `Runner recovers an abnormal daemon exit at ${boundary}`,
    { timeout: 120_000 },
    async ({ mock }) => {
      await fixture(async (home, stateDir, homeId) => {
        const checking = boundary.startsWith("checker-");
        const cancelling = boundary.startsWith("cancel-");
        const rejection = boundary === "cancel-reject";
        const runtimeLate = boundary === "runtime-late-proof";
        const lateProof = boundary === "late-proof" || runtimeLate;
        const start = (initialize, runner) =>
          startDaemon({
            home,
            publication: {
              homeId,
              initialize,
              runner,
              host: factories,
              core: { abiVersion, SilvermoonCore },
              validatePolicy: () => true,
              authorizeSource: (_call, source) =>
                source.kind === "cid" &&
                [role, reviewer, checkerSource].some(
                  (item) => item?.cid === source.cid,
                ),
              verifyWorkerEffects: async () => true,
            },
            admitWorker: () => true,
            recover: async () => {},
            stopExecutions: async () => {},
            report,
          });
        let role, reviewer, checkerSource;
        let daemon = await start(true, false);
        let worker;
        let restoreEvidenceRead;
        try {
          await writeFile(
            join(home, "adapters.json"),
            JSON.stringify({
              version: 1,
              adapters: [
                {
                  id: "fixture",
                  name: "Fixture",
                  command: process.execPath,
                  args: [
                    fileURLToPath(new URL("./agent.mjs", import.meta.url)),
                    boundary === "cancelling"
                      ? "runtime-raise"
                      : cancelling
                        ? `runtime-${boundary}`
                        : "runtime-disconnect",
                    join(home, "crash-agent-state"),
                    join(home, "crash-agent-trace"),
                  ],
                  startDir: home,
                },
              ],
            }),
          );
          const issue = (squadIds, methods) =>
            daemon.grants.issue({
              actor: "Assistant",
              principalId: "crash-fixture",
              squadIds,
              methods,
              expiresAt: Date.now() + 120_000,
            }).token;
          const created = await rpc(
            daemon.addresses.ipc,
            issue([], ["squad.create"]),
            "squad.create",
            {
              name: "Crash",
              description: "",
            },
          );
          assert.ok(created.result, JSON.stringify(created));
          const {
            generation,
            value: { id: squadId },
          } = created.result;
          const methods = [
            "role.put",
            "checker.put",
            "policy.put",
            "task.create",
            "task.get",
            "task.stage.submission.list",
            "runtime.attention",
            "execution.list",
            "execution.get",
            "task.activate",
            "task.resolveAndon",
          ];
          let token = issue([squadId], methods);
          const invoke = async (method, params) => {
            const signal = AbortSignal.timeout(10_000);
            for (;;) {
              const reply = await rpc(daemon.addresses.ipc, token, method, {
                squadId,
                ...params,
              });
              if (
                (method.endsWith(".list") ||
                  method.endsWith(".get") ||
                  method === "runtime.attention") &&
                reply.error?.data?.code === "UNAVAILABLE"
              ) {
                await delay(25, undefined, { signal });
                continue;
              }
              assert.ok(reply.result, JSON.stringify(reply));
              return reply.result;
            }
          };
          role = await roleSource(
            factories.createClient(stateDir).localContent.private,
            "dev",
          );
          await invoke("role.put", {
            generation,
            id: "dev",
            source: role,
            expectedRef: null,
          });
          let gates = [];
          if (lateProof || rejection)
            gates.push({ kind: "review", reviewer: "user" });
          if (rejection) {
            reviewer = await roleSource(
              factories.createClient(stateDir).localContent.private,
              "qa",
            );
            await invoke("role.put", {
              generation,
              id: "qa",
              source: reviewer,
              expectedRef: null,
            });
            gates.push({ kind: "review", reviewer: "qa" });
          }
          if (checking) {
            checkerSource = await sourceTree(
              factories.createClient(stateDir).localContent.private,
              "/crash-checker",
              checkerFiles(await wabtFactory(), "crash-checker", "pass"),
            );
            const { value: checkerRef } = await invoke("checker.put", {
              generation,
              id: "crash-checker",
              source: checkerSource,
              expectedRef: null,
            });
            gates = [{ kind: "check", checkerRef, params: {} }];
          }
          await invoke("policy.put", {
            expectedVersion: 0,
            concurrency: runtimeLate ? 2 : 1,
            defaultBinding: {
              adapter: "fixture",
              model: "model-a",
              options: {},
            },
            roleBindings: {},
          });
          const taskId = "interrupted";
          await invoke("task.create", {
            generation,
            identity: { kind: "specified", taskId },
            title: taskId,
            description: "",
            priority: "normal",
            workspace: "",
            activate: true,
            plan: {
              kind: "inline",
              stages: [
                {
                  stageId: "work",
                  proposer: "dev",
                  contract: { text: "Verify crash recovery", attachments: [] },
                  gates,
                },
              ],
            },
          });
          const independentWorkspace = join(home, "independent-workspace");
          if (runtimeLate) await mkdir(independentWorkspace);
          if (cancelling || lateProof)
            await invoke("task.create", {
              generation,
              identity: { kind: "specified", taskId: "independent" },
              title: "Independent",
              description: "",
              priority: "urgent",
              workspace: runtimeLate ? independentWorkspace : "",
              activate: false,
              plan: {
                kind: "inline",
                stages: [
                  {
                    stageId: "work",
                    proposer: "dev",
                    contract: { text: "Verify released slot", attachments: [] },
                    gates: [],
                  },
                ],
              },
            });
          await daemon.stop();
          daemon = undefined;

          const until = async (label, observe, match) => {
            const end = Date.now() + 35_000;
            for (;;) {
              const value = await observe();
              if (match(value)) return value;
              assert.ok(Date.now() < end, `${label}: ${JSON.stringify(value)}`);
              await delay(50);
            }
          };
          if (runtimeLate) {
            let withheldPath;
            const original = fs.promises.lstat;
            const spy = mock.method(
              fs.promises,
              "lstat",
              async function (path, ...args) {
                if (
                  String(path).startsWith(
                    join(home, "run", "launches") + sep,
                  ) &&
                  String(path).endsWith(".empty")
                ) {
                  withheldPath ??= path;
                  if (path === withheldPath)
                    throw Object.assign(
                      new Error("Fixture withheld evidence"),
                      { code: "ENOENT" },
                    );
                }
                return original.call(this, path, ...args);
              },
            );
            restoreEvidenceRead = () => {
              spy.mock.restore();
              syncBuiltinESMExports();
              restoreEvidenceRead = undefined;
            };
            syncBuiltinESMExports();
            daemon = await start(false, true);
            token = issue([squadId], methods);
            const attention = async () =>
              (
                await invoke("runtime.attention", { scope: [], page: all })
              ).items.filter(({ kind }) => kind === "andon");
            const list = async () =>
              (
                await invoke("execution.list", {
                  scope: [],
                  filter: [],
                  page: all,
                })
              ).items;
            const findLight = (items) =>
              items.find(
                (item) => item.kind === "andon" && item.taskId === taskId,
              );
            const light = findLight(
              await until("running task's Andon", attention, findLight),
            );
            assert.deepEqual(
              light.executionIds,
              (await list()).map(({ id }) => id),
            );
            const [executionId] = light.executionIds;
            const resolution = {
              generation,
              taskId,
              expectedAndonRev: light.andonRev,
              reason: "isolated and verified",
            };
            assert.equal(
              (
                await rpc(daemon.addresses.ipc, token, "task.resolveAndon", {
                  squadId,
                  ...resolution,
                })
              ).error?.data?.code,
              "BUSY",
            );
            await invoke("task.activate", {
              generation,
              taskId: "independent",
              plan: { kind: "none" },
            });
            await until("independent task during quarantine", list, (items) =>
              items.some(
                ({ taskId, status }) =>
                  taskId === "independent" && status === "finished",
              ),
            );
            assert.equal(
              (await invoke("execution.get", { executionId })).status,
              "cancelling",
            );
            restoreEvidenceRead();
            const db = new DatabaseSync(join(home, "runtime.sqlite"), {
              readOnly: true,
            });
            try {
              const { launch } = JSON.parse(
                db
                  .prepare(
                    "SELECT value FROM executions WHERE key=? ORDER BY version DESC LIMIT 1",
                  )
                  .get(executionId).value,
              );
              assert.equal(
                await readTreeEvidence(
                  {
                    directory: join(home, "run", "launches"),
                    id: launch.monitorId,
                  },
                  launch.identity,
                ),
                "empty",
                "fixture only withholds genuine native evidence",
              );
            } finally {
              db.close();
            }
            const prior = await until(
              "running execution's late proof",
              () => invoke("execution.get", { executionId }),
              ({ status }) => status === "finished",
            );
            assert.deepEqual(prior.result, { kind: "completed" });
            assert.deepEqual(await attention(), [light]);
            assert.equal(
              (
                await invoke("task.stage.submission.list", {
                  taskId,
                  stageId: "work",
                  page: all,
                })
              ).value.items.length,
              1,
            );
            await invoke("task.resolveAndon", resolution);
            assert.deepEqual(await attention(), []);
            return;
          }

          worker = fork(
            fileURLToPath(new URL("./runner-crash-child.mjs", import.meta.url)),
            [home, squadId, boundary, stateDir, homeId],
            { execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"] },
          );
          const exited = once(worker, "exit");
          const lines = createInterface({ input: worker.stdout });
          const trigger = cancelling
            ? (async () => {
                const signal = AbortSignal.timeout(35_000);
                const [{ socketPath, token }] = await once(worker, "message", {
                  signal,
                });
                for (;;) {
                  const trace = await readFile(
                    join(home, "crash-agent-trace"),
                    "utf8",
                  ).catch((error) => {
                    if (error.code !== "ENOENT") throw error;
                    return "";
                  });
                  if (trace.includes('["awaiting-cancel"]')) break;
                  await delay(25, undefined, { signal });
                }
                if (!rejection)
                  return rpc(socketPath, token, "task.deactivate", {
                    squadId,
                    generation,
                    taskId,
                    reason: "expected cancellation",
                  });
                else {
                  const {
                    result: {
                      value: [stage],
                    },
                  } = await rpc(socketPath, token, "task.stage.list", {
                    squadId,
                    taskId,
                  });
                  const user = stage.gates.find(
                    ({ spec }) => spec.reviewer === "user",
                  );
                  return rpc(
                    socketPath,
                    token,
                    "task.stage.submission.review",
                    {
                      squadId,
                      generation,
                      taskId,
                      stageId: "work",
                      submissionId: stage.currentSubmissionId,
                      gateId: user.gateId,
                      reviewAs: {
                        kind: "user",
                        confirmation: "confirmed fixture",
                      },
                      decision: {
                        kind: "reject",
                        reason: "expected cancellation",
                      },
                    },
                  );
                }
              })()
            : undefined;
          try {
            const reached = await Promise.race([
              once(lines, "line", { signal: AbortSignal.timeout(45_000) }),
              exited.then(([code, signal]) =>
                assert.fail(
                  `Daemon exited before ${boundary}: ${code}/${signal}`,
                ),
              ),
              ...(trigger
                ? [
                    trigger.then((reply) =>
                      assert.fail(
                        `Expected crash before cancellation response: ${JSON.stringify(reply)}`,
                      ),
                    ),
                  ]
                : []),
            ]);
            assert.deepEqual(reached, [boundary]);
            if (lateProof) {
              const db = new DatabaseSync(join(home, "runtime.sqlite"), {
                readOnly: true,
              });
              try {
                const { launch } = JSON.parse(
                  db
                    .prepare(
                      "SELECT value FROM executions WHERE scope=? ORDER BY version DESC LIMIT 1",
                    )
                    .get(squadId).value,
                );
                assert.equal(
                  await readTreeEvidence(
                    {
                      directory: join(home, "run", "launches"),
                      id: launch.monitorId,
                    },
                    launch.identity,
                  ),
                  "unknown",
                );
              } finally {
                db.close();
              }
            }
          } finally {
            lines.close();
            worker.kill("SIGKILL");
            await exited;
            await trigger?.catch(() => {});
            worker = undefined;
          }

          const db = new DatabaseSync(join(home, "runtime.sqlite"), {
            readOnly: true,
          });
          let prior;
          try {
            const entries = db
              .prepare(
                "SELECT value FROM executions WHERE scope=? AND json_extract(value, '$.kind')=? ORDER BY IIF(json_extract(value, '$.status')='cancelling', 1, 0) DESC, version DESC",
              )
              .all(squadId, checking ? "check" : "worker");
            prior = JSON.parse(entries[0].value);
            assert.ok(
              rejection ||
                entries.every(({ value }) => JSON.parse(value).id === prior.id),
            );
          } finally {
            db.close();
          }
          let proof;
          let proofPath;
          if (boundary.endsWith("claim")) assert.equal(prior.launch, undefined);
          else {
            const { identity, monitorId } = prior.launch;
            const deadline = AbortSignal.timeout(15_000);
            const location = {
              directory: join(home, "run", "launches"),
              id: monitorId,
            };
            while ((await readTreeEvidence(location, identity)) !== "empty")
              await delay(25, undefined, { signal: deadline });
            if (lateProof) {
              proofPath = join(location.directory, `${monitorId}.empty`);
              proof = await readFile(proofPath);
              await writeFile(proofPath, `v1 ${monitorId} 1 1\n`);
            }
          }
          if (boundary === "identity")
            await assert.rejects(access(join(home, "crash-agent-trace")), {
              code: "ENOENT",
            });

          daemon = await start(false, true);
          token = issue([squadId], methods);
          const rows = (
            await invoke("execution.list", { scope: [], filter: [], page: all })
          ).items;
          if (cancelling || lateProof) {
            const readExecution = () =>
              invoke("execution.get", { executionId: prior.id });
            const attention = async () =>
              (
                await invoke("runtime.attention", { scope: [], page: all })
              ).items.filter(({ kind }) => kind === "andon");
            const activate = {
              generation,
              taskId: "independent",
              plan: { kind: "none" },
            };
            if (lateProof) {
              assert.equal((await readExecution()).status, "cancelling");
              const [light] = await attention();
              assert.deepEqual(light?.executionIds, [prior.id]);
              assert.equal(
                (
                  await rpc(daemon.addresses.ipc, token, "task.activate", {
                    squadId,
                    ...activate,
                  })
                ).error?.data?.code,
                "BUSY",
              );
              await daemon.stop();
              daemon = await start(false, true);
              token = issue([squadId], methods);
              assert.equal((await readExecution()).status, "cancelling");
              assert.deepEqual(await attention(), [light]);
              await writeFile(proofPath, proof);
              await until(
                "inherited execution's late proof",
                readExecution,
                ({ status }) => status === "finished",
              );
              assert.deepEqual((await readExecution()).result, {
                kind: "completed",
              });
              assert.deepEqual(await attention(), [light]);
              const submissions = await invoke("task.stage.submission.list", {
                taskId,
                stageId: "work",
                page: all,
              });
              assert.equal(submissions.value.items.length, 1);
              await invoke("task.resolveAndon", {
                generation,
                taskId,
                expectedAndonRev: light.andonRev,
                reason: "isolated and verified",
              });
            } else {
              assert.equal((await readExecution()).status, "finished");
              assert.deepEqual((await readExecution()).result, {
                kind: "cancelled",
              });
            }
            await invoke("task.activate", activate);
            await until(
              "independent task reusing the slot",
              () =>
                invoke("execution.list", {
                  scope: [],
                  filter: [],
                  page: all,
                }),
              ({ items }) => {
                const independent = items.filter(
                  ({ taskId }) => taskId === "independent",
                );
                assert.ok(independent.length <= 1);
                return independent[0]?.status === "finished";
              },
            );
            assert.deepEqual(await attention(), []);
            return;
          }
          assert.equal(rows.length, checking ? 2 : 1);
          assert.equal(
            rows.find(({ id }) => id === prior.id)?.status,
            "finished",
          );
          const submissions = (
            await invoke("task.stage.submission.list", {
              taskId,
              stageId: "work",
              page: all,
            })
          ).value.items;
          const attention = (
            await invoke("runtime.attention", { scope: [], page: all })
          ).items;
          if (boundary === "published") {
            assert.equal(submissions.length, 1);
            assert.equal(submissions[0].status, "approved");
            assert.deepEqual(
              (await invoke("execution.get", { executionId: prior.id })).result,
              { kind: "completed" },
            );
            assert.deepEqual(attention, []);
          } else {
            if (checking) {
              assert.equal(submissions.length, 1);
              assert.deepEqual(submissions[0].reviews, []);
              assert.equal(
                rows.find(({ kind }) => kind === "worker")?.status,
                "finished",
              );
            } else assert.deepEqual(submissions, []);
            assert.equal(attention.length, 1);
            assert.equal(attention[0].kind, "andon");
            assert.deepEqual(attention[0].executionIds, [prior.id]);
            if (boundary === "cancelling")
              assert.equal(attention[0].andonRev, prior.andonRev);
          }
        } finally {
          restoreEvidenceRead?.();
          if (worker) worker.kill("SIGKILL");
          await daemon?.stop();
        }
      }, shared?.());
    },
  );
}

for (const [mode, diagnostic, expectedCalls] of [
  [null, "BINDING_MISSING"],
  ["missing-role", "ROLE_INVALID", []],
  ["missing-skill", "ROLE_INVALID", []],
  ["append-absent", "APPEND_REQUIRED", ["initialize"]],
  ["http", "APPEND_REQUIRED", ["initialize"]],
  ["auth", "AUTH_REQUIRED", ["initialize", "auth/status"]],
  ["runtime-fixed", "MODEL_UNVERIFIED", ["initialize", "session/new"]],
  ["bad-workspace", "CWD", []],
  ["bad-start-dir", "CWD", []],
  ["startup-exit", "DISCONNECTED", []],
  [
    "runtime-text-only",
    "EXECUTION_RECEIPT_MISSING",
    ["initialize", "session/new", "session/prompt"],
  ],
  [
    "runtime-note-only",
    "EXECUTION_RECEIPT_MISSING",
    ["initialize", "session/new", "session/prompt", "note-saved"],
  ],
  ["runtime-disconnect", null],
  ["runtime-rework", null],
  ["runtime-review-rework", null],
])
  runnerTest(
    diagnostic
      ? `Runner records ${diagnostic} for ${mode ?? "unbound configuration"}`
      : mode === "runtime-rework"
        ? "Runner automatically reworks a Checker rejection from the frozen delivery"
        : mode === "runtime-review-rework"
          ? "Runner automatically reworks role and user rejections from frozen deliveries"
          : "Runner automatically stages, submits and reviews without replay after ACP disconnect",
    async () => {
      await fixture(async (home, stateDir) => {
        const sources = new Set();
        const trace = join(home, "agent-trace.jsonl");
        const bound = mode !== null;
        const rework = mode === "runtime-rework";
        const control = join(stateDir, "..", "rework-control");
        const skill = "skills/required/SKILL.md";
        if (rework) await writeFile(control, "wait");
        let failSkillRead = false;
        let failedSkillReads = 0;
        const host = {
          ...factories,
          createClient(stateDir) {
            const client = factories.createClient(stateDir);
            const route = client.localContent.private;
            const download = route.downloadFile.bind(route);
            route.downloadFile = async (input) => {
              const file = await download(input);
              if (
                !failSkillRead ||
                !input.target.path.endsWith(`/dev/${skill}`)
              )
                return file;
              failedSkillReads++;
              return { ...file, status: 404 };
            };
            return client;
          },
        };
        const reviewRework = mode === "runtime-review-rework";
        const expectedRuns = reviewRework ? 6 : rework ? 4 : 3;
        if (bound)
          await writeFile(
            join(home, "adapters.json"),
            JSON.stringify({
              version: 1,
              adapters: [
                {
                  id: "fixture",
                  name: "Fixture",
                  command: process.execPath,
                  args:
                    mode === "startup-exit"
                      ? ["-e", "process.exit(17)"]
                      : [
                          fileURLToPath(
                            new URL("./agent.mjs", import.meta.url),
                          ),
                          mode,
                          join(home, "agent-state.json"),
                          trace,
                          ...(rework ? [control] : []),
                        ],
                  startDir:
                    mode === "bad-start-dir" ? join(home, "missing") : home,
                },
              ],
            }),
          );
        const start = (initialize) =>
          startDaemon({
            home,
            publication: {
              homeId,
              initialize,
              host,
              core: { abiVersion, SilvermoonCore },
              runner: true,
              validatePolicy: () => true,
              verifyWorkerEffects: async (execution, signal) =>
                !signal.aborted &&
                effectsVerified &&
                execution.taskId === "unbound",
              authorizeSource: (_call, source) =>
                source.kind === "cid" && sources.has(source.cid),
            },
            admitWorker: () => true,
            recover: async () => {},
            stopExecutions: async () => {},
            report,
          });
        let effectsVerified = false;
        let daemon = await start(true);
        try {
          const issue = (squadIds) =>
            daemon.grants.issue({
              actor: "Assistant",
              principalId: "runner-fixture",
              squadIds,
              methods: [
                "squad.create",
                "policy.put",
                "role.put",
                "bulletin.post",
                "bulletin.remove",
                "checker.put",
                "task.create",
                "task.deactivate",
                "task.activate",
                "task.resolveAndon",
                "runtime.attention",
                "runtime.subscribe",
                "execution.get",
                "execution.list",
                "task.stage.submission.list",
                "task.stage.submission.review",
                "task.stage.list",
              ],
              expiresAt: Date.now() + 180_000,
            }).token;
          const created = await rpc(
            daemon.addresses.ipc,
            issue([]),
            "squad.create",
            { name: "Runner", description: "" },
          );
          assert.ok(created.result, JSON.stringify(created));
          const {
            generation,
            value: { id: squadId },
          } = created.result;
          let token = issue([squadId]);
          const taskId = "unbound";
          const invoke = async (method, params) => {
            const reply = await rpc(daemon.addresses.ipc, token, method, {
              squadId,
              ...params,
            });
            assert.ok(reply.result, JSON.stringify(reply));
            return reply.result;
          };
          let checkerRef;
          let roleRef;
          let replacement;
          let initialBulletin;
          if (bound) {
            for (const id of diagnostic ? ["dev"] : ["dev", "qa"]) {
              if (mode === "missing-role") continue;
              const role = await roleSource(
                factories.createClient(stateDir).localContent.private,
                id,
                id,
                mode === "missing-skill" ? skill : null,
              );
              sources.add(role.cid);
              const { value } = await invoke("role.put", {
                generation,
                id,
                source: role,
                expectedRef: null,
              });
              if (id === "dev") roleRef = value;
            }
            if (rework) {
              replacement = await roleSource(
                factories.createClient(stateDir).localContent.private,
                "dev",
                "new developer prompt",
              );
              sources.add(replacement.cid);
              initialBulletin = (
                await invoke("bulletin.post", {
                  generation,
                  text: "initial bulletin",
                })
              ).value.bulletinId;
            }
            if (!diagnostic && !reviewRework) {
              const source = await sourceTree(
                factories.createClient(stateDir).localContent.private,
                "/checkers/runner-accept",
                checkerFiles(await wabtFactory(), "runner-accept", "pass", {
                  rework,
                }),
              );
              sources.add(source.cid);
              ({ value: checkerRef } = await invoke("checker.put", {
                generation,
                id: "runner-accept",
                source,
                expectedRef: null,
              }));
            }
            await invoke("policy.put", {
              expectedVersion: 0,
              concurrency: 1,
              defaultBinding: {
                adapter: "fixture",
                model: "model-a",
                options: {},
              },
              roleBindings: diagnostic
                ? {}
                : {
                    qa: { adapter: "fixture", model: "model-b", options: {} },
                  },
            });
            failSkillRead = mode === "missing-skill";
          }
          await invoke("task.create", {
            generation,
            identity: { kind: "specified", taskId },
            title: "Work",
            description: "",
            priority: "normal",
            workspace: mode === "bad-workspace" ? join(home, "missing") : "",
            plan: {
              kind: "inline",
              stages: [
                {
                  stageId: "work",
                  proposer: "dev",
                  contract: { text: "A contract", attachments: [] },
                  gates: diagnostic
                    ? []
                    : [
                        ...(reviewRework
                          ? []
                          : [{ kind: "check", checkerRef, params: {} }]),
                        ...(rework ? [] : [{ kind: "review", reviewer: "qa" }]),
                        { kind: "review", reviewer: "user" },
                      ],
                },
              ],
            },
            activate: false,
          });
          const dependent =
            !diagnostic && !rework && !reviewRework ? "after-review" : null;
          if (dependent)
            await invoke("task.create", {
              generation,
              identity: { kind: "specified", taskId: dependent },
              title: "Requires confirmed review",
              description: "",
              priority: "normal",
              workspace: "",
              plan: {
                kind: "inline",
                stages: [
                  {
                    stageId: "work",
                    proposer: "dev",
                    contract: {
                      text: "Wait for prerequisite",
                      attachments: [],
                    },
                    gates: [
                      { kind: "dependency", taskId, statuses: ["completed"] },
                    ],
                  },
                ],
              },
              activate: true,
            });
          const attention = () =>
            invoke("runtime.attention", { scope: [], page: all });
          assert.deepEqual((await attention()).items, []);
          const stream = await channel(
            daemon.addresses.ipc,
            token,
            "/events",
            "text/event-stream",
            "runtime.subscribe",
            { squadId },
          );
          assert.equal(stream.statusCode, 200);
          const events = versionEvents(stream);
          const deadline = AbortSignal.timeout(
            diagnostic ? (bound ? 45_000 : 20_000) : 120_000,
          );
          const expired = () =>
            stream.destroy(new Error("Runner Andon timed out"));
          deadline.addEventListener("abort", expired, { once: true });
          let light;
          const executions = () =>
            invoke("execution.list", { scope: [], filter: [], page: all });
          let terminal;
          let userRejected = false;
          try {
            assert.equal((await events.next()).value.event, "bundle");
            assert.equal((await events.next()).value.event, "runtime");
            await invoke("task.activate", {
              generation,
              taskId,
              plan: { kind: "none" },
            });
            let replacementRef;
            if (rework) {
              for (;;) {
                const calls = await readFile(trace, "utf8").catch((error) => {
                  if (error.code !== "ENOENT") throw error;
                  return "";
                });
                if (calls.includes('["session/prompt",')) break;
                await delay(25, undefined, { signal: deadline });
              }
              replacementRef = (
                await invoke("role.put", {
                  generation,
                  id: "dev",
                  source: replacement,
                  expectedRef: roleRef,
                })
              ).value;
              await invoke("bulletin.remove", {
                generation,
                bulletinId: initialBulletin,
              });
              await invoke("bulletin.post", {
                generation,
                text: "replacement bulletin",
              });
              await writeFile(control, "go");
            }
            for await (const event of events) {
              if (event.event !== "runtime") continue;
              light = (await attention()).items.find(
                ({ kind }) => kind === "andon",
              );
              if (light) break;
              if (!diagnostic) {
                const { items } = await executions();
                if (
                  reviewRework &&
                  !userRejected &&
                  items.length === 4 &&
                  items.every(({ status }) => status === "finished")
                ) {
                  const {
                    value: [stage],
                  } = await invoke("task.stage.list", { taskId });
                  const gate = stage.gates.find(
                    ({ spec }) => spec.reviewer === "user",
                  );
                  assert.equal(gate.status, "ready");
                  await invoke("task.stage.submission.review", {
                    generation,
                    taskId,
                    stageId: "work",
                    submissionId: stage.currentSubmissionId,
                    gateId: gate.gateId,
                    reviewAs: {
                      kind: "user",
                      confirmation: "confirmed revision request",
                    },
                    decision: {
                      kind: "reject",
                      reason: "user requested revision",
                    },
                  });
                  userRejected = true;
                }
                if (
                  items.length >= expectedRuns &&
                  items.every(({ status }) => status === "finished")
                ) {
                  terminal = items;
                  break;
                }
              }
            }
            if (!diagnostic) {
              assert.equal(
                light,
                undefined,
                `${JSON.stringify(light)}\n${await readFile(trace, "utf8")}`,
              );
              assert.equal(terminal?.length, expectedRuns);
              assert.ok(terminal.every((run) => run.taskId === taskId));
              const workerRuns = terminal.filter(
                ({ kind }) => kind === "worker",
              );
              assert.equal(workerRuns.length, reviewRework ? 6 : 2);
              for (const { id } of workerRuns)
                assert.deepEqual(
                  (await invoke("execution.get", { executionId: id })).result,
                  { kind: "completed" },
                );
              const submissions = await invoke("task.stage.submission.list", {
                taskId,
                stageId: "work",
                page: all,
              });
              assert.equal(
                submissions.value.items.length,
                reviewRework ? 3 : rework ? 2 : 1,
              );
              const {
                value: [stage],
              } = await invoke("task.stage.list", { taskId });
              assert.equal(stage.consensusRev, null);
              const user = stage.gates.find(
                ({ spec }) => spec.reviewer === "user",
              );
              assert.equal(user.status, "ready");
              assert.equal(
                stage.gates.filter(({ status }) => status === "satisfied")
                  .length,
                reviewRework || rework ? 1 : 2,
              );
              if (reviewRework) {
                assert.equal(userRejected, true);
                const ordered = [...submissions.value.items].sort(
                  (a, b) => a.submissionId - b.submissionId,
                );
                assert.deepEqual(
                  ordered.map(({ status }) => status),
                  ["rejected", "rejected", "pending"],
                );
                assert.deepEqual(
                  ordered.map(
                    ({ previousSubmissionId }) => previousSubmissionId,
                  ),
                  [null, ordered[0].submissionId, ordered[1].submissionId],
                );
              }
              if (rework) {
                const rejected = submissions.value.items.find(
                  ({ status }) => status === "rejected",
                );
                const revised = submissions.value.items.find(
                  ({ submissionId }) =>
                    submissionId === stage.currentSubmissionId,
                );
                assert.deepEqual(
                  rejected.reviews.map(({ outcome }) => outcome),
                  ["fail"],
                );
                assert.equal(
                  revised.previousSubmissionId,
                  rejected.submissionId,
                );
              }
              const calls = (await readFile(trace, "utf8"))
                .trim()
                .split("\n")
                .map((line) => JSON.parse(line));
              if (rework) {
                const prompts = calls
                  .filter(([method]) => method === "session/prompt")
                  .map(([, payload]) => JSON.parse(payload));
                assert.deepEqual(
                  prompts.map(({ bulletins }) =>
                    bulletins.map(({ text }) => text),
                  ),
                  [["initial bulletin"], ["replacement bulletin"]],
                );
                const setup = calls.filter(([method]) =>
                  ["session/new", "session/load"].includes(method),
                );
                assert.match(setup[0][2], /dev/);
                assert.match(setup[1][2], /new developer prompt/);
                const db = new DatabaseSync(join(home, "runtime.sqlite"), {
                  readOnly: true,
                });
                try {
                  const roleCid = (id) =>
                    JSON.parse(
                      db
                        .prepare(
                          "SELECT value FROM executions WHERE key=? ORDER BY version DESC LIMIT 1",
                        )
                        .get(id).value,
                    ).roleCid;
                  assert.deepEqual(
                    prompts
                      .slice(0, 2)
                      .map(({ executionId }) => roleCid(executionId)),
                    [
                      roleRef.split(".").at(-1),
                      replacementRef.split(".").at(-1),
                    ],
                  );
                } finally {
                  db.close();
                }
              }
              assert.deepEqual(
                calls
                  .filter(([method]) =>
                    ["session/new", "session/load"].includes(method),
                  )
                  .map(([method]) => method),
                reviewRework
                  ? Array(6).fill("session/new")
                  : rework
                    ? ["session/new", "session/load"]
                    : ["session/new", "session/new"],
              );
              assert.deepEqual(
                calls.filter(([method]) => method === "committed"),
                reviewRework
                  ? Array.from({ length: 6 }, (_, index) => [
                      "committed",
                      index % 2 === 0 ? "proposal" : "review",
                    ])
                  : [
                      ["committed", "proposal"],
                      ...(rework ? [["committed", "proposal"]] : []),
                      ...(rework ? [] : [["committed", "review"]]),
                    ],
              );
              const assistant = await mcp(
                daemon.addresses.mcp,
                "assistant",
                token,
              );
              const reviewed = await assistant("tools/call", {
                name: "task.stage.submission.review",
                arguments: {
                  squadId,
                  generation,
                  taskId,
                  stageId: "work",
                  submissionId: stage.currentSubmissionId,
                  gateId: user.gateId,
                  reviewAs: {
                    kind: "user",
                    confirmation: "confirmed fixture",
                  },
                  decision: { kind: "approve", comment: "confirmed" },
                },
              });
              assert.ok(
                reviewed.result?.structuredContent?.value.consensusRev,
                JSON.stringify(reviewed),
              );
              if (dependent) {
                const wait = AbortSignal.timeout(35_000);
                for (;;) {
                  const { items } = await executions();
                  const after = items.filter((run) => run.taskId === dependent);
                  assert.ok(after.length <= 1);
                  if (after[0]?.status === "finished") {
                    assert.deepEqual(
                      (
                        await invoke("execution.get", {
                          executionId: after[0].id,
                        })
                      ).result,
                      { kind: "completed" },
                    );
                    terminal = items;
                    break;
                  }
                  await delay(50, undefined, { signal: wait });
                }
              }
              assert.deepEqual(
                calls.filter(
                  ([method]) => method === "session/set_config_option",
                ),
                Array.from(
                  { length: reviewRework ? 3 : rework ? 0 : 1 },
                  () => [
                    "session/set_config_option",
                    "vendor-model",
                    "model-b",
                    null,
                  ],
                ),
              );
              await daemon.stop();
              daemon = await start(false);
              token = issue([squadId]);
              assert.deepEqual((await executions()).items, terminal);
              assert.deepEqual((await attention()).items, []);
              return;
            }
          } finally {
            deadline.removeEventListener("abort", expired);
            stream.destroy();
            await events.return();
          }
          assert.equal(light?.kind, "andon");
          assert.equal(light.taskId, taskId);
          assert.equal(light.executionIds.length, 1);
          const [executionId] = light.executionIds;
          const failed = await invoke("execution.get", { executionId });
          assert.equal(failed.status, "finished");
          assert.deepEqual(failed.result, {
            kind: "error",
            code: diagnostic,
          });
          if (mode === "missing-skill") assert.equal(failedSkillReads, 1);
          if (bound) {
            if (expectedCalls.length) {
              const calls = (await readFile(trace, "utf8"))
                .trim()
                .split("\n")
                .map((line) => JSON.parse(line)[0]);
              assert.deepEqual(calls, expectedCalls);
            } else {
              await assert.rejects(access(trace), { code: "ENOENT" });
            }
            const submissions = await invoke("task.stage.submission.list", {
              taskId,
              stageId: "work",
              page: all,
            });
            assert.deepEqual(submissions.value.items, []);
          }
          await invoke("task.deactivate", {
            generation,
            taskId,
            reason: "fixture",
          });
          await invoke("task.activate", {
            generation,
            taskId,
            plan: { kind: "none" },
          });
          const [remaining] = (await attention()).items;
          assert.equal(remaining.andonRev, light.andonRev);
          assert.deepEqual(remaining.executionIds, [executionId]);
          await daemon.stop();
          daemon = await start(false);
          token = issue([squadId]);
          const [restored] = (await attention()).items;
          assert.deepEqual(restored, remaining);
          assert.deepEqual(
            await invoke("execution.get", { executionId }),
            failed,
          );
          if (mode === "runtime-text-only") {
            const params = {
              squadId,
              generation,
              taskId,
              expectedAndonRev: restored.andonRev,
              reason: "a reason is not evidence",
            };
            const blocked = await rpc(
              daemon.addresses.ipc,
              token,
              "task.resolveAndon",
              params,
            );
            assert.equal(blocked.error.data.code, "BUSY");
            effectsVerified = true;
            assert.deepEqual((await attention()).items, [restored]);
            const config = JSON.parse(
              await readFile(join(home, "adapters.json"), "utf8"),
            );
            config.adapters[0].args[1] = "runtime-disconnect";
            await writeFile(
              join(home, "adapters.json"),
              JSON.stringify(config),
            );
            const resumed = await rpc(
              daemon.addresses.ipc,
              token,
              "task.resolveAndon",
              params,
            );
            assert.ok(resumed.result, JSON.stringify(resumed));
            assert.deepEqual((await attention()).items, []);
          }
        } finally {
          await daemon.stop();
        }
      });
    },
  );

runnerTest(
  "Runner signs frozen Checker decisions once but stops on Checker faults",
  { timeout: 180_000 },
  async () => {
    await fixture(async (home, stateDir) => {
      const sources = new Set();
      const start = (initialize) =>
        startDaemon({
          home,
          publication: {
            homeId,
            initialize,
            host: factories,
            core: { abiVersion, SilvermoonCore },
            runner: !initialize,
            validatePolicy: () => true,
            authorizeSource: (_call, source) =>
              source.kind === "cid" && sources.has(source.cid),
          },
          admitWorker: () => true,
          recover: async () => {},
          stopExecutions: async () => {},
          report,
        });
      let daemon = await start(true);
      try {
        const {
          value: { id: squadId },
          generation,
        } = (
          await rpc(
            daemon.addresses.ipc,
            daemon.grants.issue({
              actor: "Assistant",
              principalId: "checker-fixture",
              squadIds: [],
              methods: ["squad.create"],
              expiresAt: Date.now() + 60_000,
            }).token,
            "squad.create",
            { name: "Checks", description: "" },
          )
        ).result;
        const issue = () =>
          daemon.grants.issue({
            actor: "Assistant",
            principalId: "checker-fixture",
            squadIds: [squadId],
            methods: [
              "role.put",
              "checker.put",
              "policy.put",
              "task.create",
              "task.stage.list",
              "task.stage.submission.get",
              "runtime.attention",
              "runtime.subscribe",
              "execution.get",
              "execution.list",
            ],
            expiresAt: Date.now() + 60_000,
          }).token;
        let token = issue();
        const invoke = async (method, params, observationDeadline) => {
          for (;;) {
            const reply = await rpc(daemon.addresses.ipc, token, method, {
              squadId,
              ...params,
            });
            // An observation can race the private root CAS and its journal commit.
            if (
              observationDeadline &&
              (method === "task.stage.list" ||
                method === "task.stage.submission.get") &&
              reply.error?.data?.code === "UNAVAILABLE" &&
              !observationDeadline.aborted
            ) {
              await delay(25);
              continue;
            }
            assert.ok(reply.result, JSON.stringify(reply));
            return reply.result;
          }
        };
        const host = factories.createClient(stateDir).localContent.private;
        const source = async (path, files) => {
          const fixed = await sourceTree(host, path, files);
          sources.add(fixed.cid);
          return fixed;
        };
        const role = await roleSource(host, "dev");
        sources.add(role.cid);
        await invoke("role.put", {
          generation,
          id: "dev",
          source: role,
          expectedRef: null,
        });
        const artifact = await source("/checker-delivery", [
          ["result.md", "delivery\n"],
        ]);
        await invoke("policy.put", {
          expectedVersion: 0,
          concurrency: 2,
          defaultBinding: { adapter: "fixture", model: "fixture", options: {} },
          roleBindings: {},
        });
        const wabt = await wabtFactory();
        const submissionIds = new Map();
        const faults = new Map([
          ["trap", "CHECK_TRAP"],
          ["timeout", "TIMEOUT"],
          ["output", "CHECK_OUTPUT"],
          ["digest", "BINDING_MISMATCH"],
        ]);
        for (const taskId of ["pass", "fail", ...faults.keys()]) {
          const checker = await source(
            `/checker-fixtures/${taskId}`,
            checkerFiles(wabt, taskId, taskId === "fail" ? "fail" : "pass", {
              fault: faults.has(taskId) ? taskId : undefined,
            }),
          );
          const { value: checkerRef } = await invoke("checker.put", {
            generation,
            id: taskId,
            source: checker,
            expectedRef: null,
          });
          const stageId = "work";
          await invoke("task.create", {
            generation,
            identity: { kind: "specified", taskId },
            title: taskId,
            description: "",
            priority: "normal",
            workspace: "",
            activate: true,
            plan: {
              kind: "inline",
              stages: [
                {
                  stageId,
                  proposer: "dev",
                  contract: { text: "Check frozen delivery", attachments: [] },
                  gates: [{ kind: "check", checkerRef, params: {} }],
                },
              ],
            },
          });
          const { core } = await fixedCore(host, squadId);
          const { rev: expectedTaskRev } = await core.query({
            type: "task.get",
            taskId,
          });
          const id = uuidV7();
          const dispatchId = uuidV7();
          const execution = {
            id,
            dispatchId,
            generation,
            taskId,
            stageId,
            role: "dev",
            kind: "worker",
            status: "running",
            startedAt: Date.now(),
            finishedAt: null,
            result: { kind: "pending" },
            diagnostics: [],
          };
          await daemon.recordExecution(squadId, execution);
          const worker = daemon.grants.issue({
            actor: "Worker",
            principalId: "checker-fixture-dev",
            squadIds: [squadId],
            methods: ["task.stage.submission.propose"],
            expiresAt: Date.now() + 60_000,
            dispatch: {
              squadId,
              generation,
              taskId,
              stageId,
              role: "dev",
              executionId: id,
              dispatchId,
              runtimeId: daemon.addresses.bootId,
              expectedTaskRev,
              active: true,
              assignment: { kind: "proposal" },
              createdBacklogIds: new Set(),
            },
          }).token;
          const proposed = await rpc(
            daemon.addresses.ipc,
            worker,
            "task.stage.submission.propose",
            {
              squadId,
              generation,
              expectedTaskRev,
              source: artifact,
              summary: taskId,
            },
          );
          assert.ok(proposed.result, JSON.stringify(proposed));
          submissionIds.set(taskId, proposed.result.value.submissionId);
          await daemon.recordExecution(squadId, {
            ...execution,
            status: "finished",
            finishedAt: Date.now(),
            result: { kind: "completed" },
          });
        }
        await daemon.stop();
        daemon = await start(false);
        token = issue();
        const stream = await channel(
          daemon.addresses.ipc,
          token,
          "/events",
          "text/event-stream",
          "runtime.subscribe",
          { squadId },
        );
        const submission = async (taskId, observationDeadline) =>
          (
            await invoke(
              "task.stage.submission.get",
              {
                taskId,
                stageId: "work",
                submissionId: submissionIds.get(taskId),
              },
              observationDeadline,
            )
          ).value;
        const events = versionEvents(stream);
        let last = {};
        const deadline = AbortSignal.timeout(45_000);
        const expired = () =>
          stream.destroy(
            new Error(`Checker Runner timed out: ${JSON.stringify(last)}`),
          );
        deadline.addEventListener("abort", expired, { once: true });
        let outcomes;
        try {
          for await (const event of events) {
            if (event.event !== "runtime" && event.event !== "bundle") continue;
            const { items } = await invoke("runtime.attention", {
              scope: [],
              page: all,
            });
            const lights = items.filter(
              ({ kind, taskId }) => kind === "andon" && faults.has(taskId),
            );
            const {
              value: [passed],
            } = await invoke("task.stage.list", { taskId: "pass" }, deadline);
            const rejected = await submission("fail", deadline);
            last = { items, passed, rejected };
            if (
              lights.length !== faults.size ||
              passed.consensusRev === null ||
              rejected.status !== "rejected"
            )
              continue;
            assert.equal(passed.gates[0].status, "satisfied");
            assert.deepEqual(
              rejected.reviews.map(({ outcome }) => outcome),
              ["fail"],
            );
            const retryFault = items.find(
              ({ kind, taskId }) => kind === "andon" && taskId === "fail",
            );
            if (retryFault) {
              const retry = await invoke("execution.get", {
                executionId: retryFault.executionIds[0],
              });
              assert.equal(retry.kind, "worker");
              assert.deepEqual(retry.result, {
                kind: "error",
                code: "ADAPTER_MISSING",
              });
            }
            for (const light of lights) {
              const { taskId, executionIds } = light;
              const {
                value: [stage],
              } = await invoke("task.stage.list", { taskId }, deadline);
              assert.equal(stage.gates[0].status, "ready");
              assert.deepEqual(
                (await submission(taskId, deadline)).reviews,
                [],
              );
              assert.equal(executionIds.length, 1);
              const failed = await invoke("execution.get", {
                executionId: executionIds[0],
              });
              assert.equal(failed.status, "finished");
              assert.deepEqual(failed.result, {
                kind: "error",
                code: faults.get(taskId),
              });
            }
            outcomes = {
              passed: await submission("pass", deadline),
              rejected,
              lights,
            };
            break;
          }
          assert.ok(
            outcomes,
            "Checker Runner event stream ended before all outcomes",
          );
        } catch (error) {
          const listed = await invoke("execution.list", {
            scope: [],
            filter: [{ field: "kind", value: "check" }],
            page: all,
          });
          throw new Error(
            `${error.message}; executions: ${JSON.stringify(listed.items)}`,
            { cause: error },
          );
        } finally {
          deadline.removeEventListener("abort", expired);
          stream.destroy();
          await events.return();
        }
        await daemon.stop();
        daemon = await start(false);
        token = issue();
        assert.deepEqual(await submission("pass"), outcomes.passed);
        assert.deepEqual(await submission("fail"), outcomes.rejected);
        const { items } = await invoke("runtime.attention", {
          scope: [],
          page: all,
        });
        assert.deepEqual(
          items.filter(({ taskId }) => faults.has(taskId)),
          outcomes.lights,
        );
        const checks = await invoke("execution.list", {
          scope: [],
          filter: [{ field: "kind", value: "check" }],
          page: all,
        });
        assert.deepEqual(
          checks.items.map(({ taskId }) => taskId).sort(),
          ["pass", "fail", ...faults.keys()].sort(),
        );
      } finally {
        await daemon.stop();
      }
    });
  },
);

const guardedIdentity = async (shared) => {
  await fixture(async (home, _stateDir, homeId) => {
    const start = (initialize) =>
      startDaemon({
        home,
        publication: {
          homeId,
          initialize,
          host: factories,
          core: { abiVersion, SilvermoonCore },
        },
        recover: async () => {},
        stopExecutions: async () => {},
        report,
      });
    let daemon = await start(true);
    try {
      const issue = (squadIds) =>
        daemon.grants.issue({
          actor: "Assistant",
          principalId: "guarded-launch-fixture",
          squadIds,
          methods: [
            "squad.create",
            "task.create",
            "task.setTitle",
            "execution.get",
          ],
          expiresAt: Date.now() + 60_000,
        }).token;
      const created = await rpc(
        daemon.addresses.ipc,
        issue([]),
        "squad.create",
        { name: "Guard", description: "" },
      );
      const {
        generation,
        value: { id: squadId },
      } = created.result;
      let token = issue([squadId]);
      const taskId = "guarded";
      const stageId = "work";
      const task = await rpc(daemon.addresses.ipc, token, "task.create", {
        squadId,
        generation,
        identity: { kind: "specified", taskId },
        title: "Work",
        description: "",
        priority: "normal",
        workspace: "",
        plan: {
          kind: "inline",
          stages: [
            {
              stageId,
              proposer: "dev",
              contract: { text: "A contract", attachments: [] },
              gates: [],
            },
          ],
        },
        activate: true,
      });
      assert.ok(task.result, JSON.stringify(task));
      const id = uuidV7();
      const execution = {
        id,
        taskId,
        stageId,
        generation,
        kind: "check",
        status: "starting",
        startedAt: null,
        finishedAt: null,
        result: { kind: "pending" },
        diagnostics: [],
      };
      await daemon.recordExecution(squadId, execution);
      const dbPath = join(home, "runtime.sqlite");
      const source = `
        const { DatabaseSync } = require("node:sqlite");
        const db = new DatabaseSync(process.argv[1], { readOnly: true });
        const { value } = db.prepare("SELECT value FROM executions WHERE key = ? ORDER BY version DESC LIMIT 1").get(process.argv[2]);
        const { launch } = JSON.parse(value);
        if (launch.identity.pid !== process.pid || !launch.leaseId) process.exit(2);
        process.stdout.write(launch.monitorId);
        process.stdin.resume();
      `;
      const child = await daemon.startBusinessExecution(
        squadId,
        generation,
        id,
        [],
        {
          command: process.execPath,
          args: ["--eval", source, dbPath, id],
          cwd: home,
        },
      );
      const [launchId] = await once(child.child.stdout, "data", {
        signal: AbortSignal.timeout(10_000),
      });
      assert.equal(launchId.toString(), child.instance);
      await daemon.recordExecution(squadId, {
        ...execution,
        status: "running",
      });
      const terminal = {
        ...execution,
        status: "finished",
        finishedAt: Date.now(),
        result: { kind: "completed" },
      };
      await assert.rejects(daemon.recordExecution(squadId, terminal), {
        code: "BUSY",
      });
      child.child.stdin.end();
      assert.deepEqual(await child.exit, { code: 0, signal: null });
      await daemon.stop();
      const evidencePath = join(
        home,
        "run",
        "launches",
        `${child.instance}.empty`,
      );
      const proof = await readFile(evidencePath);
      await writeFile(evidencePath, `v1 ${child.instance} 1 1\n`);
      daemon = await start(false);
      token = issue([squadId]);
      const held = await rpc(daemon.addresses.ipc, token, "execution.get", {
        squadId,
        executionId: id,
      });
      assert.ok(held.result, JSON.stringify(held));
      assert.equal(held.result.status, "cancelling");
      assert.deepEqual(held.result.result, {
        kind: "error",
        code: "PROCESS_CLEANUP_UNCONFIRMED",
      });
      const blockedWrite = await rpc(
        daemon.addresses.ipc,
        token,
        "task.setTitle",
        { squadId, generation, taskId, title: "Not now" },
      );
      assert.equal(blockedWrite.error?.data?.code, "BUSY");
      await assert.rejects(daemon.recordExecution(squadId, terminal), {
        code: "BUSY",
      });
      if (shared) return;
      await daemon.stop();
      await writeFile(evidencePath, proof);
      daemon = await start(false);
      token = issue([squadId]);
      const recovered = await rpc(
        daemon.addresses.ipc,
        token,
        "execution.get",
        { squadId, executionId: id },
      );
      assert.ok(recovered.result, JSON.stringify(recovered));
      assert.equal(recovered.result.status, "cancelling");
      assert.deepEqual(recovered.result.result, {
        kind: "error",
        code: "EXECUTION_RECEIPT_MISSING",
      });
      assert.equal(Object.hasOwn(recovered.result, "launch"), false);
      await daemon.recordExecution(squadId, terminal);
      await assert.rejects(
        daemon.startBusinessExecution(squadId, generation, id, [], {
          command: process.execPath,
          args: [],
          cwd: home,
        }),
        { code: "STALE" },
      );
      const view = await rpc(daemon.addresses.ipc, token, "execution.get", {
        squadId,
        executionId: id,
      });
      assert.ok(view.result, JSON.stringify(view));
      assert.equal(Object.hasOwn(view.result, "launch"), false);
    } finally {
      await daemon.stop();
    }
  }, shared?.());
};

const guardedIdentityName =
  "guarded execution persists its native identity before releasing business code";
test(guardedIdentityName, { timeout: 60_000 }, () => guardedIdentity());

async function cliWithGrant(home, token, principal, args, stdin = "") {
  const child = spawn(
    process.execPath,
    [
      fileURLToPath(
        new URL("../packages/silvermoon-cli/dist/bin.js", import.meta.url),
      ),
      ...args,
      "--json",
    ],
    {
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
      env: {
        ...process.env,
        SILVERMOON_HOME: home,
        SILVERMOON_TOKEN: token,
        SILVERMOON_PRINCIPAL: principal,
        SILVERMOON_SOURCE_FD: "",
      },
    },
  );
  const stdout = [];
  child.stdout.on("data", (chunk) => stdout.push(chunk));
  child.stderr.resume();
  child.stdin.end(stdin);
  const [exit] = await once(child, "close");
  return { exit, ...JSON.parse(Buffer.concat(stdout).toString("utf8")) };
}

async function workerIsolation(shared) {
  await fixture(async (home, stateDir, homeId) => {
    let deliveryCid;
    const roleCids = new Set();
    let officialPath;
    let publicationBarrier;
    let coreResolutions = 0;
    class ObservedCore extends SilvermoonCore {
      batch(input) {
        coreResolutions += input.operations.filter(
          (op) => op.kind === "apply" && op.action.type === "task.resolveAndon",
        ).length;
        return super.batch(input);
      }
    }
    const start = (initialize) =>
      startDaemon({
        home,
        publication: {
          homeId,
          initialize,
          host: {
            ...factories,
            createClient(dir) {
              const ipc = factories.createClient(dir);
              const route = ipc.localContent.private;
              const commit = route.content.commit;
              route.content.commit = async (input) => {
                const barrier = publicationBarrier;
                if (
                  barrier &&
                  input.changes.some(({ path }) => path === officialPath)
                ) {
                  publicationBarrier = undefined;
                  barrier.entered.resolve(true);
                  await barrier.release.promise;
                }
                return commit(input);
              };
              return ipc;
            },
          },
          core: { abiVersion, SilvermoonCore: ObservedCore },
          authorizeSource: (_call, source) =>
            source.kind === "cid" &&
            (source.cid === deliveryCid || roleCids.has(source.cid)),
        },
        admitWorker: () => true,
        recover: async () => {},
        stopExecutions: async () => {},
        report,
      });
    let daemon = await start(true);
    try {
      const issue = (squadIds) =>
        daemon.grants.issue({
          actor: "Assistant",
          principalId: "andon-fixture",
          squadIds,
          methods: [
            "squad.create",
            "batch",
            "task.create",
            "task.activate",
            "task.deactivate",
            "task.close",
            "task.stage.insert",
            "task.stage.list",
            "task.stage.gate.add",
            "task.resolveAndon",
            "runtime.attention",
            "runtime.status",
            "runtime.subscribe",
            "execution.get",
            "task.stage.submission.review",
            "task.stage.submission.get",
            "artifact.read",
            "artifact.diff",
            "artifact.list",
            "task.setTitle",
            "tag.create",
            "tag.get",
            "role.put",
            "role.remove",
          ],
          expiresAt: Date.now() + 180_000,
        }).token;
      const created = await rpc(
        daemon.addresses.ipc,
        issue([]),
        "squad.create",
        { name: "andon", description: "" },
      );
      assert.ok(created.result, JSON.stringify(created));
      const {
        generation,
        value: { id: squadId },
      } = created.result;
      officialPath = `/homes/${homeId}/squads/${squadId}`;
      const token = issue([squadId]);
      const invoke = (token, method, params) =>
        rpc(daemon.addresses.ipc, token, method, { squadId, ...params });
      const assistantMcp = await mcp(daemon.addresses.mcp, "assistant", token);
      const assistantTools = (await assistantMcp("tools/list")).result.tools;
      assert.ok(
        assistantTools.some(
          ({ name }) => name === "task.stage.submission.review",
        ),
      );
      assert.ok(
        assistantTools.some(({ name }) => name === "task.resolveAndon"),
      );
      const taskId = "test-task";
      const stageId = "reviewable";
      const dev = "dev";
      const task = await invoke(token, "task.create", {
        generation,
        identity: { kind: "specified", taskId },
        title: "Work",
        description: "",
        priority: "normal",
        workspace: "",
        plan: {
          kind: "inline",
          stages: [
            {
              stageId,
              proposer: dev,
              contract: { text: "A contract", attachments: [] },
              gates: [
                { kind: "review", reviewer: "user" },
                { kind: "review", reviewer: "user" },
                { kind: "review", reviewer: "dev" },
              ],
            },
          ],
        },
        activate: true,
      });
      assert.ok(task.result, JSON.stringify(task));
      const stages = await invoke(token, "task.stage.list", { taskId });
      assert.equal(stages.result.value[0].stageId, stageId);
      const { gates } = stages.result.value[0];
      const userGate = gates.find(({ spec }) => spec.reviewer === "user");
      const workerGate = gates.find(({ spec }) => spec.reviewer === dev);
      assert.ok(userGate);
      assert.ok(workerGate);
      const host = factories.createClient(stateDir).localContent.private;
      const { cid: document } = await host.uploadFile(
        Buffer.from("proposal bytes"),
      );
      await host.content.commit({
        expectedHead: null,
        changes: [
          {
            path: "/fixture-delivery/result.md",
            kind: "bind",
            expect: { kind: "absent" },
            cid: document,
          },
          {
            path: "/fixture-delivery/retired.md",
            kind: "bind",
            expect: { kind: "absent" },
            cid: document,
          },
        ],
      });
      ({ cid: deliveryCid } = await host.content.inspect({
        target: { root: null, path: "/fixture-delivery" },
      }));
      const observed = async (id = taskId) => {
        const { core } = await fixedCore(host, squadId);
        return {
          task: await core.query({ type: "task.get", taskId: id }),
          squad: await core.query({ type: "squad.get" }),
        };
      };
      const before = await observed();
      assert.notEqual(before.task.rev, before.squad.rev);
      let executionId = uuidV7();
      const dispatchId = uuidV7();
      let execution = {
        id: executionId,
        dispatchId,
        generation,
        taskId,
        stageId,
        role: dev,
        kind: "worker",
        status: "running",
        startedAt: Date.now(),
        finishedAt: null,
        result: { kind: "pending" },
        diagnostics: [],
      };
      await assert.rejects(daemon.recordExecution(squadId, execution), {
        code: "NOT_FOUND",
      });
      const registerRole = async (title, expectedRef) => {
        const source = await roleSource(host, dev, title);
        roleCids.add(source.cid);
        const reply = await invoke(token, "role.put", {
          generation,
          id: dev,
          source,
          expectedRef,
        });
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result.value;
      };
      const firstRole = await registerRole("Developer v1", null);
      assert.equal(
        (await daemon.recordExecution(squadId, execution))?.ref,
        firstRole,
      );
      const nextRole = await registerRole("Developer v2", firstRole);
      const issueWorker = (
        expectedTaskRev,
        binding = execution,
        assignment = { kind: "proposal" },
        runtimeId = daemon.addresses.bootId,
      ) =>
        daemon.grants.issue({
          actor: "Worker",
          principalId: "dev",
          squadIds: [squadId],
          methods: [
            "task.raiseAndon",
            "task.resolveAndon",
            "task.stage.submission.propose",
            "task.stage.submission.review",
            "task.create",
            "task.setTitle",
            "task.setDescription",
            "tag.set",
            "batch",
            "note.save",
          ],
          expiresAt: Date.now() + 60_000,
          dispatch: {
            squadId,
            generation,
            taskId: binding.taskId,
            stageId,
            role: dev,
            executionId: binding.id,
            dispatchId: binding.dispatchId,
            runtimeId,
            expectedTaskRev,
            active: true,
            assignment,
            createdBacklogIds: new Set(),
          },
        }).token;
      assert.throws(
        () =>
          issueWorker(
            before.task.rev,
            execution,
            { kind: "proposal" },
            uuidV7(),
          ),
        { message: "WORKER_ISOLATION_UNAVAILABLE" },
      );
      const competing = async (first, secondToken, second) => {
        const barrier = {
          entered: Promise.withResolvers(),
          release: Promise.withResolvers(),
        };
        const secondGrant = daemon.grants.resolve(`Bearer ${secondToken}`);
        assert.ok(secondGrant);
        const authenticated = Promise.withResolvers();
        const valid = daemon.grants.valid.bind(daemon.grants);
        let checks = 0;
        publicationBarrier = barrier;
        const write = first();
        try {
          assert.equal(
            await Promise.race([
              barrier.entered.promise,
              write.then((reply) => {
                throw new Error(JSON.stringify(reply));
              }),
            ]),
            true,
          );
          daemon.grants.valid = (grant) => {
            const allowed = valid(grant);
            // The second check happens after the transport has read the RPC body.
            if (grant === secondGrant && ++checks === 2)
              authenticated.resolve(allowed);
            return allowed;
          };
          const other = second(secondToken);
          assert.equal(
            await Promise.race([
              authenticated.promise,
              other.then((reply) => {
                throw new Error(JSON.stringify(reply));
              }),
            ]),
            true,
          );
          barrier.release.resolve();
          return await Promise.all([write, other]);
        } finally {
          daemon.grants.valid = valid;
          barrier.release.resolve();
          publicationBarrier = undefined;
        }
      };
      const propose = (worker, expectedTaskRev, id) =>
        rpc(
          daemon.addresses.ipc,
          worker,
          "task.stage.submission.propose",
          {
            squadId,
            generation,
            expectedTaskRev,
            summary: "reviewable",
            source: { kind: "cid", cid: deliveryCid },
          },
          id,
        );
      const raise = (worker, expectedTaskRev) =>
        invoke(worker, "task.raiseAndon", {
          generation,
          expectedTaskRev,
          reason: "needs isolation",
        });
      const firstWorker = issueWorker(before.task.rev);
      if (shared) {
        await denyWorkerResolution(firstWorker);
        const raised = await raise(firstWorker, before.task.rev);
        assert.ok(raised.result, JSON.stringify(raised));
        const checked = await invoke(token, "task.resolveAndon", {
          generation,
          taskId,
          expectedAndonRev: raised.result.value.andonRev,
          reason: "verified",
        });
        assert.equal(
          checked.error?.data?.code,
          "BUSY",
          JSON.stringify(checked),
        );
        assert.equal(coreResolutions, 0);
        return;
      }
      const proposalRequestId = uuidV7();
      const [proposed, staleRaise] = await competing(
        () => propose(firstWorker, before.task.rev, proposalRequestId),
        issueWorker(before.task.rev),
        (worker) => raise(worker, before.task.rev),
      );
      assert.ok(proposed.result, JSON.stringify(proposed));
      assert.equal(staleRaise.error.data.code, "STALE");
      assert.deepEqual(
        await propose(firstWorker, before.task.rev, proposalRequestId),
        proposed,
      );
      const latestRev = (await observed()).task.rev;
      const reused = await raise(issueWorker(latestRev), latestRev);
      assert.equal(reused.error?.data?.code, "STALE", JSON.stringify(reused));
      await daemon.recordExecution(squadId, {
        ...execution,
        status: "finished",
        finishedAt: Date.now(),
        result: { kind: "completed" },
      });
      assert.equal(
        (await propose(firstWorker, before.task.rev, proposalRequestId))
          .httpStatus,
        401,
      );
      executionId = uuidV7();
      execution = { ...execution, id: executionId, dispatchId: uuidV7() };
      await daemon.recordExecution(squadId, execution);
      const { submissionId } = proposed.result.value;
      assert.equal(submissionId, before.squad.rev + 1);
      const diff = (
        toSubmissionId,
        base = { kind: "previous" },
        selectedStage = stageId,
      ) =>
        invoke(token, "artifact.diff", {
          taskId,
          stageId: selectedStage,
          path: "",
          page: all,
          base,
          toSubmissionId,
        });
      assert.deepEqual((await diff(submissionId)).result.value.items, [
        { path: "result.md", kind: "added" },
        { path: "retired.md", kind: "added" },
      ]);
      assert.deepEqual(
        (
          await invoke(token, "artifact.list", {
            taskId,
            stageId,
            submissionId,
            path: "",
            page: all,
          })
        ).result.value.items.map(({ path }) => path),
        ["result.md", "retired.md"],
      );
      const delivery = await channel(
        daemon.addresses.ipc,
        token,
        "/file",
        "application/octet-stream",
        "artifact.read",
        {
          squadId,
          taskId,
          stageId,
          submissionId,
          path: "result.md",
          range: { kind: "bytes", offset: 2, length: 4 },
        },
      );
      assert.equal(
        delivery.headers["content-type"],
        "application/octet-stream",
      );
      const chunks = [];
      for await (const chunk of delivery) chunks.push(chunk);
      const frame = Buffer.concat(chunks);
      const headerEnd = 4 + frame.readUInt32BE();
      assert.deepEqual(JSON.parse(frame.subarray(4, headerEnd)), {
        path: "result.md",
        size: 14,
        offset: 2,
        length: 4,
      });
      assert.equal(frame.subarray(headerEnd).toString(), "opos");
      const local = (argv, input) =>
        cliWithGrant(
          home,
          token,
          "andon-fixture",
          [...argv, "--squad", squadId],
          input,
        );
      const target = [
        "--task",
        taskId,
        "--stage",
        stageId,
        "--submission",
        String(submissionId),
      ];
      const file = await local([
        "artifact",
        "read",
        ...target,
        "--path",
        "result.md",
        "--offset",
        "2",
        "--length",
        "4",
      ]);
      assert.equal(file.exit, 0, JSON.stringify(file));
      assert.equal(Buffer.from(file.data.content, "base64").toString(), "opos");
      const needUser = await local([
        "wait",
        "--condition",
        "need-user",
        "--scope",
        "all",
        "--timeout-ms",
        "0",
      ]);
      assert.equal(needUser.exit, 0, JSON.stringify(needUser));
      assert.equal(needUser.data.matched[0].fact.submissionId, submissionId);
      const confirmed = await local(
        [
          "review",
          ...target,
          "--generation",
          generation,
          "--gate",
          userGate.gateId,
          "--decision",
          "approve",
          "--confirmation",
          "-",
        ],
        "confirmed by user fixture",
      );
      assert.equal(confirmed.exit, 0, JSON.stringify(confirmed));
      assert.equal(confirmed.data.value.submissionStatus, "pending");
      const afterReview = await observed();
      const worker = issueWorker(afterReview.task.rev);
      const draftTask = {
        generation,
        identity: { kind: "auto" },
        title: "Worker follow-up",
        description: "",
        priority: "normal",
        workspace: "",
        plan: { kind: "none" },
        activate: false,
      };
      const followUp = await invoke(worker, "task.create", draftTask);
      assert.equal(followUp.result.value.status, "backlog");
      const own = followUp.result.value.taskId;
      const ownTarget = { kind: "task", id: own };
      const ownDescription = await invoke(worker, "task.setDescription", {
        generation,
        taskId: own,
        description: "Own backlog description",
      });
      assert.ok(ownDescription.result, JSON.stringify(ownDescription));
      assert.ok(
        (
          await invoke(worker, "task.setTitle", {
            generation,
            taskId: own,
            title: "Own backlog",
          })
        ).result,
      );
      assert.equal(
        (
          await invoke(worker, "task.setTitle", {
            generation,
            taskId,
            title: "Not mine",
          })
        ).error.data.code,
        "FORBIDDEN",
      );
      assert.equal(
        (
          await invoke(worker, "task.create", {
            ...draftTask,
            workspace: "not allowed",
          })
        ).error.data.code,
        "FORBIDDEN",
      );
      assert.ok(
        (
          await invoke(token, "tag.create", {
            generation,
            tagId: "followup",
            type: "string",
            description: "",
            options: [],
          })
        ).result,
      );
      assert.ok(
        (
          await invoke(worker, "tag.set", {
            generation,
            tagId: "followup",
            target: ownTarget,
            value: "backlog",
          })
        ).result,
      );
      assert.equal(
        (
          await invoke(worker, "batch", {
            mode: { kind: "write", generation },
            operations: [
              {
                method: "task.setTitle",
                params: { taskId: own, title: "rollback" },
              },
              {
                method: "task.setTitle",
                params: { taskId, title: "not allowed" },
              },
            ],
          })
        ).error.data.code,
        "FORBIDDEN",
      );
      const activateOwn = await invoke(token, "task.activate", {
        generation,
        taskId: own,
        plan: {
          kind: "inline",
          stages: [
            {
              stageId,
              proposer: dev,
              contract: { text: "Follow-up contract", attachments: [] },
              gates: [],
            },
          ],
        },
      });
      assert.equal(
        activateOwn.result?.value.status,
        "active",
        JSON.stringify(activateOwn),
      );
      const ownBefore = (await observed(own)).task;
      assert.equal(ownBefore.title, "Own backlog");
      assert.equal(ownBefore.description, "Own backlog description");
      const readTag = async (tagId) => {
        const reply = await invoke(token, "tag.get", {
          tagId,
          filter: [],
          page: all,
        });
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      };
      const tagsBefore = await readTag("followup");
      assert.deepEqual(tagsBefore.value.bindings.items, [
        { target: ownTarget, value: "backlog" },
      ]);
      for (const [method, params] of [
        ["task.setTitle", { taskId: own, title: "Not backlog" }],
        ["task.setDescription", { taskId: own, description: "Not backlog" }],
        ["tag.set", { tagId: "followup", target: ownTarget, value: "active" }],
      ]) {
        const reply = await invoke(worker, method, { generation, ...params });
        assert.equal(
          reply.error?.data?.code,
          "FORBIDDEN",
          JSON.stringify(reply),
        );
      }
      assert.deepEqual((await observed(own)).task, ownBefore);
      assert.deepEqual(await readTag("followup"), tagsBefore);
      const noteId = uuidV7();
      const note = (token, id) =>
        rpc(
          daemon.addresses.ipc,
          token,
          "note.save",
          {
            squadId,
            text: "saved during the dispatch",
          },
          id,
        );
      const runtimeStatus = async () => {
        const reply = await invoke(token, "runtime.status", { scope: [] });
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      };
      const beforeNote = await runtimeStatus();
      assert.deepEqual((await note(worker, noteId)).result, { version: 1 });
      assert.deepEqual(await runtimeStatus(), beforeNote);
      await denyWorkerResolution(worker);
      async function denyWorkerResolution(worker) {
        const denied = await invoke(worker, "task.resolveAndon", {
          generation,
          taskId,
          expectedAndonRev: 0,
          reason: "forbidden",
        });
        assert.equal(denied.error.data.code, "FORBIDDEN");
        const workerMcp = await mcp(daemon.addresses.mcp, "worker", worker);
        assert.ok(
          !(await workerMcp("tools/list")).result.tools.some(
            ({ name }) => name === "task.resolveAndon",
          ),
        );
        assert.equal(
          (
            await workerMcp("tools/call", {
              name: "task.resolveAndon",
              arguments: {
                squadId,
                generation,
                taskId,
                expectedAndonRev: 0,
                reason: "forbidden",
              },
            })
          ).error.code,
          -32602,
        );
      }
      const [raised, lateProposal] = await competing(
        () => raise(worker, afterReview.task.rev),
        issueWorker(afterReview.task.rev),
        (worker) => propose(worker, afterReview.task.rev),
      );
      assert.ok(raised.result, JSON.stringify(raised));
      assert.equal(
        lateProposal.error?.data?.code,
        "FORBIDDEN",
        JSON.stringify(lateProposal),
      );
      assert.equal((await note(worker, uuidV7())).httpStatus, 401);
      assert.equal((await note(worker, noteId)).httpStatus, 401);
      assert.throws(() => issueWorker(afterReview.task.rev), {
        message: "WORKER_ISOLATION_UNAVAILABLE",
      });
      const expectedAndonRev = raised.result.value.andonRev;
      const resolve = (rev) =>
        invoke(token, "task.resolveAndon", {
          generation,
          taskId,
          expectedAndonRev: rev,
          reason: "verified",
        });
      const assertBusyBeforeCore = async () => {
        const before = coreResolutions;
        assert.equal((await resolve(expectedAndonRev)).error.data.code, "BUSY");
        assert.equal(coreResolutions, before);
      };
      await assertBusyBeforeCore();
      const database = new DatabaseSync(join(home, "runtime.sqlite"));
      try {
        const key = [squadId, executionId];
        const latestFact = database
          .prepare(
            "SELECT version,value FROM executions WHERE scope=? AND key=? ORDER BY version DESC LIMIT 1",
          )
          .get(...key);
        assert.ok(latestFact);
        const overwrite = database.prepare(
          "UPDATE executions SET value=? WHERE scope=? AND key=? AND version=?",
        );
        overwrite.run("{}", ...key, latestFact.version);
        try {
          assert.equal(
            (await resolve(expectedAndonRev)).error.data.code,
            "UNAVAILABLE",
          );
          assert.equal(
            (await invoke(token, "runtime.status", { scope: [] })).error.data
              .code,
            "UNAVAILABLE",
          );
        } finally {
          overwrite.run(latestFact.value, ...key, latestFact.version);
        }
      } finally {
        database.close();
      }
      const titleDuringAndon = await invoke(token, "task.setTitle", {
        generation,
        taskId,
        title: "Still stopped",
      });
      assert.ok(titleDuringAndon.result, JSON.stringify(titleDuringAndon));
      const insertedDuringAndon = await invoke(token, "task.stage.insert", {
        generation,
        taskId,
        stageId: "follow-up",
        position: { kind: "end" },
        proposer: dev,
        contract: { text: "Follow-up", attachments: [] },
        gates: [],
      });
      assert.ok(
        insertedDuringAndon.result,
        JSON.stringify(insertedDuringAndon),
      );
      const assertStopped = async (id, status, rev, stoppedWorker) => {
        const { task } = await observed(id);
        assert.equal(task.status, status);
        assert.equal(task.andon?.atRev, rev);
        assert.equal((await note(stoppedWorker, uuidV7())).httpStatus, 401);
      };
      await assertStopped(taskId, "active", expectedAndonRev, worker);
      const attention = await invoke(token, "runtime.attention", {
        scope: [],
        page: { limit: 10, cursor: null },
      });
      assert.deepEqual(attention.result.items[0].executionIds, [executionId]);
      assert.equal(attention.result.items[0].andonRev, expectedAndonRev);
      const waiting = await local([
        "wait",
        "--scope",
        "all",
        "--condition",
        "andon",
        "--timeout-ms",
        "0",
      ]);
      assert.equal(waiting.exit, 0, JSON.stringify(waiting));
      assert.equal(waiting.data.matched[0].fact.andonRev, expectedAndonRev);
      const finished = {
        ...execution,
        status: "finished",
        finishedAt: Date.now(),
        result: { kind: "cancelled" },
      };
      for (const facts of [
        finished,
        { ...finished, isolated: true },
        { ...finished, isolated: true, reusable: true },
      ]) {
        await daemon.recordExecution(squadId, facts);
        await assertBusyBeforeCore();
      }
      const verified = {
        ...finished,
        isolated: true,
        reusable: true,
        sideEffectsVerified: true,
      };
      await daemon.recordExecution(squadId, verified);
      assert.equal(
        (
          await invoke(token, "task.stage.submission.get", {
            taskId,
            stageId,
            submissionId,
          })
        ).result.value.status,
        "pending",
      );
      const beforeDuplicate = await runtimeStatus();
      await daemon.recordExecution(squadId, verified);
      assert.deepEqual(await runtimeStatus(), beforeDuplicate);
      const resolution = [
        "resolve-andon",
        "--task",
        taskId,
        "--generation",
        generation,
        "--reason",
        "-",
        "--expected-andon-rev",
      ];
      const stale = await local(
        [...resolution, String(expectedAndonRev - 1)],
        "verified",
      );
      assert.equal(stale.error.code, "STALE");
      assert.equal(stale.requests.length, 1);
      const resumed = await local(
        [...resolution, String(expectedAndonRev)],
        "verified",
      );
      assert.equal(resumed.exit, 0, JSON.stringify(resumed));
      assert.equal(resumed.data.value.status, "active");
      assert.equal(coreResolutions, 2);
      const history = await invoke(token, "task.stage.submission.get", {
        taskId,
        stageId,
        submissionId,
      });
      assert.equal(history.result.value.status, "invalidated");
      assert.equal(history.result.value.reviews[0].outcome, "approved");
      const closeExecution = {
        ...execution,
        taskId: own,
        id: uuidV7(),
        dispatchId: uuidV7(),
      };
      await daemon.recordExecution(squadId, closeExecution);
      const ownRev = (await observed(own)).task.rev;
      const closeWorker = issueWorker(ownRev, closeExecution);
      const closeAndon = await raise(closeWorker, ownRev);
      assert.ok(closeAndon.result, JSON.stringify(closeAndon));
      const closeAndonRev = closeAndon.result.value.andonRev;
      await assertStopped(own, "active", closeAndonRev, closeWorker);
      const gateDuringAndon = await invoke(token, "task.stage.gate.add", {
        generation,
        taskId: own,
        stageId,
        gate: { kind: "review", reviewer: "user" },
      });
      assert.ok(gateDuringAndon.result, JSON.stringify(gateDuringAndon));
      await assertStopped(own, "active", closeAndonRev, closeWorker);
      const batchDuringAndon = await invoke(token, "batch", {
        mode: { kind: "write", generation },
        operations: [
          {
            method: "task.setTitle",
            params: { taskId: own, title: "Batch while stopped" },
          },
        ],
      });
      assert.deepEqual(
        batchDuringAndon.result?.results,
        [null],
        JSON.stringify(batchDuringAndon),
      );
      await assertStopped(own, "active", closeAndonRev, closeWorker);
      assert.equal((await observed(own)).task.title, "Batch while stopped");
      const deactivated = await invoke(token, "task.deactivate", {
        generation,
        taskId: own,
        reason: "Stop without clearing the light",
      });
      assert.equal(
        deactivated.result?.value.status,
        "backlog",
        JSON.stringify(deactivated),
      );
      await assertStopped(own, "backlog", closeAndonRev, closeWorker);
      const reactivated = await invoke(token, "task.activate", {
        generation,
        taskId: own,
        plan: { kind: "none" },
      });
      assert.equal(
        reactivated.result?.value.status,
        "active",
        JSON.stringify(reactivated),
      );
      await assertStopped(own, "active", closeAndonRev, closeWorker);
      const restartClosedWork = () =>
        daemon.recordExecution(squadId, {
          ...closeExecution,
          id: uuidV7(),
          dispatchId: uuidV7(),
        });
      await assert.rejects(restartClosedWork(), { code: "FORBIDDEN" });
      const beforeClose = coreResolutions;
      const closed = await invoke(token, "task.close", {
        generation,
        taskId: own,
        resolution: { kind: "obsolete" },
        reason: "Terminate stopped work without resuming",
      });
      assert.equal(
        closed.result?.value.status,
        "closed",
        JSON.stringify(closed),
      );
      const closedTask = (await observed(own)).task;
      assert.equal(closedTask.status, "closed");
      assert.equal(closedTask.andon, null);
      assert.equal(coreResolutions, beforeClose);
      assert.equal((await note(closeWorker, uuidV7())).httpStatus, 401);
      await assert.rejects(restartClosedWork(), { code: "FORBIDDEN" });
      const replacement = {
        ...execution,
        id: uuidV7(),
        dispatchId: uuidV7(),
        startedAt: Date.now(),
      };
      assert.equal(
        (await daemon.recordExecution(squadId, replacement))?.ref,
        nextRole,
      );
      const nextWorker = issueWorker((await observed()).task.rev, replacement);
      const { cid: amended } = await host.uploadFile(
        Buffer.from("updated proposal"),
      );
      await host.content.commit({
        expectedHead: null,
        changes: [
          {
            path: "/fixture-delivery/result.md",
            kind: "bind",
            expect: { kind: "equal", cid: document },
            cid: amended,
          },
          {
            path: "/fixture-delivery/extra.md",
            kind: "bind",
            expect: { kind: "absent" },
            cid: document,
          },
          {
            path: "/fixture-delivery/retired.md",
            kind: "remove",
            expect: { kind: "equal", cid: document },
          },
        ],
      });
      ({ cid: deliveryCid } = await host.content.inspect({
        target: { root: null, path: "/fixture-delivery" },
      }));
      const revised = await propose(nextWorker, (await observed()).task.rev);
      assert.ok(revised.result, JSON.stringify(revised));
      const secondSubmission = revised.result.value.submissionId;
      assert.deepEqual(
        (
          await diff(secondSubmission, {
            kind: "specified",
            fromSubmissionId: submissionId,
          })
        ).result.value.items,
        [
          { path: "extra.md", kind: "added" },
          { path: "result.md", kind: "modified" },
          { path: "retired.md", kind: "removed" },
        ],
      );
      assert.ok(
        (await diff(secondSubmission, { kind: "previous" }, "other")).error,
      );
      assert.deepEqual((await note(nextWorker, uuidV7())).result, {
        version: 2,
      });
      await daemon.recordExecution(squadId, {
        ...replacement,
        status: "finished",
        finishedAt: Date.now(),
        result: { kind: "completed" },
      });
      const reviewExecution = {
        ...replacement,
        id: uuidV7(),
        dispatchId: uuidV7(),
      };
      await daemon.recordExecution(squadId, {
        ...reviewExecution,
        status: "starting",
        startedAt: null,
      });
      const reviewer = await daemon.startBusinessExecution(
        squadId,
        generation,
        reviewExecution.id,
        [],
        {
          command: process.execPath,
          args: ["--eval", "process.stdin.resume()"],
          cwd: home,
        },
      );
      await daemon.recordExecution(squadId, reviewExecution);
      const { gateId } = workerGate;
      const roleReviewer = issueWorker(
        (await observed()).task.rev,
        reviewExecution,
        {
          kind: "review",
          taskId,
          stageId,
          submissionId: secondSubmission,
          gateId,
        },
      );
      const signed = await invoke(
        roleReviewer,
        "task.stage.submission.review",
        {
          generation,
          taskId,
          stageId,
          submissionId: secondSubmission,
          gateId,
          decision: { kind: "approve", comment: "role review" },
          reviewAs: { kind: "worker" },
        },
      );
      assert.ok(signed.result, JSON.stringify(signed));
      const removed = await invoke(token, "role.remove", {
        generation,
        id: dev,
        expectedRef: nextRole,
      });
      assert.ok(removed.result, JSON.stringify(removed));
      await assert.rejects(
        daemon.recordExecution(squadId, {
          ...replacement,
          id: uuidV7(),
          dispatchId: uuidV7(),
        }),
        { code: "NOT_FOUND" },
      );
      assert.equal((await note(worker, uuidV7())).httpStatus, 401);
      assert.equal((await note(nextWorker, uuidV7())).httpStatus, 401);
      reviewer.child.stdin.end();
      assert.deepEqual(await reviewer.exit, { code: 0, signal: null });
      await daemon.stop();
      daemon = await start(false);
      const recoveredToken = issue([squadId]);
      const recovered = await invoke(recoveredToken, "execution.get", {
        executionId: reviewExecution.id,
      });
      assert.ok(recovered.result, JSON.stringify(recovered));
      assert.equal(recovered.result.status, "finished");
      assert.deepEqual(recovered.result.result, { kind: "completed" });
      const retained = await invoke(
        recoveredToken,
        "task.stage.submission.get",
        { taskId, stageId, submissionId: secondSubmission },
      );
      assert.ok(retained.result, JSON.stringify(retained));
      assert.deepEqual(
        retained.result.value.reviews.filter(
          (review) => review.gateId === gateId,
        ),
        [{ gateId, outcome: "approved", summary: "role review" }],
      );
      const approvalTarget = [
        "review",
        "--task",
        taskId,
        "--stage",
        stageId,
        "--submission",
        String(secondSubmission),
        "--gate",
        userGate.gateId,
        "--generation",
        generation,
      ];
      const reviewViaCli = (argv, input) =>
        cliWithGrant(
          home,
          recoveredToken,
          "andon-fixture",
          [...argv, "--squad", squadId],
          input,
        );
      const readSecond = async () => {
        const reply = await invoke(
          recoveredToken,
          "task.stage.submission.get",
          {
            taskId,
            stageId,
            submissionId: secondSubmission,
          },
        );
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      };
      const blank = await reviewViaCli(
        [...approvalTarget, "--decision", "approve", "--confirmation", "-"],
        " \t\r\n",
      );
      const confirmation = join(home, "confirmed-rejection.txt");
      await writeFile(confirmation, "PRIVATE_CONFIRMATION_FIXTURE");
      const rejectionArgs = [
        ...approvalTarget,
        "--decision",
        "reject",
        "--confirmation",
        confirmation,
        "--reason",
        "-",
      ];
      const blankReason = await reviewViaCli(rejectionArgs, " \t\r\n");
      for (const invalid of [blank, blankReason]) {
        assert.equal(invalid.exit, 2, JSON.stringify(invalid));
        assert.deepEqual(invalid.requests, []);
      }
      assert.deepEqual(await readSecond(), retained.result);
      const rejection = await reviewViaCli(
        rejectionArgs,
        "PRIVATE_REJECTION_FIXTURE",
      );
      assert.equal(rejection.exit, 0, JSON.stringify(rejection));
      assert.deepEqual(
        rejection.requests.map(({ method }) => method),
        ["task.stage.submission.review"],
      );
      assert.equal(rejection.data.value.submissionStatus, "rejected");
      assert.equal(rejection.data.value.consensusRev, null);
      const afterRejection = (await readSecond()).value;
      assert.equal(afterRejection.status, "rejected");
      assert.equal(
        afterRejection.reviews.find(
          (review) => review.gateId === userGate.gateId,
        )?.outcome,
        "rejected",
      );
    } finally {
      await daemon.stop();
    }
  }, shared?.());
}

const workerIsolationName =
  "application denies Worker MCP resolveAndon and waits for verified isolation";
test(workerIsolationName, () => workerIsolation());

export function registerNativeHostSmoke(shared) {
  registerRunnerCrash("claim", shared);
  register(guardedIdentityName, { timeout: 60_000 }, () =>
    guardedIdentity(shared),
  );
  register(workerIsolationName, { timeout: 60_000 }, () =>
    workerIsolation(shared),
  );
}

function attached(host) {
  fixtures.getStore().host = host;
  return factories;
}

test("silvermoon-cli uses real IPC and private source leases for official Preset round trips", async () => {
  assert.ok(process.env.SM_PRESETS, "Missing pinned checkout: SM_PRESETS");
  await fixture(async (home, stateDir) => {
    let launcher;
    let checkerUpdate;
    let authorizedSnapshot;
    let presetFault;
    const daemon = await startDaemon({
      home,
      publication: {
        homeId,
        initialize: true,
        host: {
          ...factories,
          createClient(dir) {
            const ipc = factories.createClient(dir);
            const route = ipc.localContent.private;
            const commit = route.content.commit;
            route.content.commit = async (input) => {
              const fault = presetFault;
              if (!fault || fault.kind === "reject") return commit(input);
              const root = `/homes/${homeId}/squads/`;
              const publishing = input.changes.some(
                ({ path }) =>
                  path.startsWith(root) &&
                  !path.slice(root.length).includes("/") &&
                  (fault.kind === "create-ack" ||
                    path === `${root}${fault.squadId}`),
              );
              if (!publishing) return commit(input);
              fault.publications++;
              await commit(input);
              throw new Error("test: lost preset publication acknowledgement");
            };
            return ipc;
          },
        },
        core: { abiVersion, SilvermoonCore },
        authorizeSource(call, source, fixed) {
          if (
            !fixed &&
            call.request.method === "batch" &&
            presetFault?.principal === call.grant.principalId
          ) {
            presetFault.squadId = call.request.params.squadId;
            presetFault.batchIds.add(call.request.id);
            if (presetFault.kind === "reject") return false;
          }
          return (
            launcher?.authorizeSource(call, source, fixed) === true ||
            (checkerUpdate?.principal === call.grant.principalId &&
              checkerUpdate?.cid === source.cid)
          );
        },
      },
      recover: async () => {},
      stopExecutions: async () => {},
      report,
    });
    const issues = [];
    let staging = 0;
    let released = 0;
    try {
      const privateContent =
        factories.createClient(stateDir).localContent.private;
      launcher = createCliLauncher({
        home,
        privateContent: {
          ...privateContent,
          async createTemporaryRoot(input) {
            staging++;
            assert.ok(input.ttlMs > 0 && input.ttlMs <= 300_000);
            const lease = await privateContent.createTemporaryRoot(input);
            return {
              ...lease,
              async release() {
                await lease.release();
                released++;
              },
            };
          },
        },
        authorizeAttachment: ({ squadId, bundleCid, templateRef }) =>
          authorizedSnapshot?.squadId === squadId &&
          authorizedSnapshot?.bundleCid === bundleCid &&
          authorizedSnapshot?.templateRef === templateRef,
        report: (code) => issues.push(code),
      });
      const methods = [
        "adapter.list",
        "squad.list",
        "squad.create",
        "squad.get",
        "batch",
        "role.put",
        "checker.put",
        "template.put",
        "wiki.put",
        "role.list",
        "role.get",
        "template.list",
        "template.get",
        "template.remove",
        "checker.list",
        "checker.get",
        "wiki.get",
        "wiki.list",
        "runtime.status",
        "runtime.subscribe",
        "runtime.attention",
        "task.create",
        "task.get",
        "task.close",
        "task.list",
        "bulletin.post",
        "bulletin.list",
      ];
      const windows = process.platform === "win32";
      const inputScript = join(
        home,
        windows ? "pipe-input.ps1" : "pipe-input.sh",
      );
      await writeFile(
        inputScript,
        windows
          ? "\uFEFF$OutputEncoding = [System.Text.UTF8Encoding]::new($false)\n" +
              "$arguments = @(ConvertFrom-Json $env:SM_TEST_ARGS)\n" +
              "@'\n中文 `literal` $value  \n'@ | & $env:SM_TEST_NODE $env:SM_TEST_BIN @arguments\nexit $LASTEXITCODE\n"
          : 'printf \'%s\\n\' \'中文 `literal` $value  \' | "$SM_TEST_NODE" "$SM_TEST_BIN" "$@"\n',
      );
      const cli = async (
        argv,
        {
          scope = [],
          bridge = false,
          input = "",
          shell = false,
          principal = randomUUID(),
          machine = true,
          waitCheck,
          expectedRpcCount,
        } = {},
      ) => {
        const token = daemon.grants.issue({
          actor: "Assistant",
          principalId: principal,
          squadIds: scope,
          methods,
          ...(bridge && !scope.length ? { allowPresetBootstrap: true } : {}),
          expiresAt: Date.now() + 120_000,
        }).token;
        const inject = windows && waitCheck === "cancel";
        const stdio = ["pipe", "pipe", "pipe", ...(inject ? ["ipc"] : [])];
        const args = machine ? [...argv, "--json"] : argv;
        const preload = inject
          ? [
              "--import",
              "data:text/javascript,process.once('message',()=>{process.disconnect();process.emit('SIGINT')})",
            ]
          : [];
        const bin = fileURLToPath(
          new URL("../packages/silvermoon-cli/dist/bin.js", import.meta.url),
        );
        const { child, finished } = bridge
          ? launcher.launch({ principal, token, argv: args, stdio })
          : {
              child: spawn(
                shell
                  ? windows
                    ? "powershell.exe"
                    : "/bin/bash"
                  : process.execPath,
                shell
                  ? windows
                    ? ["-NoProfile", "-NonInteractive", "-File", inputScript]
                    : [inputScript, ...args]
                  : [...preload, bin, ...args],
                {
                  stdio,
                  windowsHide: true,
                  env: {
                    ...process.env,
                    SILVERMOON_HOME: home,
                    SILVERMOON_TOKEN: token,
                    SILVERMOON_PRINCIPAL: principal,
                    SILVERMOON_SOURCE_FD: "",
                    SM_TEST_NODE: process.execPath,
                    SM_TEST_BIN: bin,
                    SM_TEST_ARGS: JSON.stringify(args),
                  },
                },
              ),
            };
        const stdout = [];
        const stderr = [];
        child.stdout.on("data", (chunk) => stdout.push(chunk));
        child.stderr.on("data", (chunk) => stderr.push(chunk));
        const eventClosed = Promise.withResolvers();
        let watching = false;
        let interrupted = false;
        let rpcCount = 0;
        const serverRequests = diagnosticsChannel("http.server.request.start");
        const onRequest = ({ request, response }) => {
          if (request.headers.authorization !== `Bearer ${token}`) return;
          if (request.url === "/rpc") rpcCount++;
          if (request.url === "/events") {
            watching = true;
            response.once("close", eventClosed.resolve);
          } else if (
            watching &&
            request.url === "/rpc" &&
            waitCheck === "cancel" &&
            !interrupted
          ) {
            interrupted = true;
            // Windows does not deliver SIGINT via child.kill; exercise the bin's handler in-process.
            if (inject) child.send("interrupt");
            else child.kill("SIGINT");
          }
        };
        const track = waitCheck || expectedRpcCount !== undefined;
        if (track) serverRequests.subscribe(onRequest);
        child.stdin.end(input);
        try {
          const [exit] = await once(
            child,
            "close",
            waitCheck ? { signal: AbortSignal.timeout(15_000) } : {},
          );
          await finished;
          if (expectedRpcCount !== undefined)
            assert.equal(rpcCount, expectedRpcCount);
          if (waitCheck) {
            assert.equal(watching, true);
            assert.equal(interrupted, waitCheck === "cancel");
            await Promise.race([
              eventClosed.promise,
              delay(2_000, undefined, { ref: false }).then(() =>
                assert.fail("CLI left the SSE stream open"),
              ),
            ]);
          }
          const diagnostic = Buffer.concat(stderr).toString("utf8");
          const text = Buffer.concat(stdout).toString("utf8");
          assert.ok(!diagnostic.includes(token));
          assert.ok(!text.includes(token));
          return machine
            ? { exit, diagnostic, ...JSON.parse(text) }
            : { exit, diagnostic, text };
        } finally {
          if (track) serverRequests.unsubscribe(onRequest);
          if (child.exitCode === null && child.signalCode === null)
            child.kill();
        }
      };
      const base = [
        "preset",
        "import",
        "--squad",
        "new",
        "--name",
        "CLI integration",
        "--description",
        "-",
        "--from",
        join(process.env.SM_PRESETS, "presets", "software-dev"),
      ];
      const unsupported = await cli(base, { input: "说明" });
      assert.equal(unsupported.exit, 5);
      assert.equal(unsupported.error.code, "SOURCE_UNAVAILABLE");
      assert.deepEqual(unsupported.requests, []);
      assert.equal(staging, 0);
      const imported = await cli(base, {
        bridge: true,
        input: "说明 `literal` $env\r\n  ",
      });
      assert.equal(imported.exit, 0, JSON.stringify(imported));
      assert.deepEqual(imported.data.summary, {
        role: 6,
        checker: 0,
        template: 7,
        wiki: 0,
      });
      assert.deepEqual(
        imported.requests.map(({ method }) => method),
        ["squad.create", "batch"],
      );
      assert.equal(staging, 13);
      const squadId = imported.squadId;
      const scope = [squadId];
      const team = ["--squad", squadId];
      const squad = await cli(["squad", "get", ...team], { scope });
      assert.equal(squad.exit, 0, JSON.stringify(squad));
      assert.equal(squad.data.description, "说明 `literal` $env\r\n  ");
      const announcement = await cli(
        [
          "bulletin",
          "post",
          ...team,
          "--generation",
          imported.data.result.generation,
          "--body",
          "-",
        ],
        { scope, shell: true },
      );
      assert.equal(announcement.exit, 0, JSON.stringify(announcement));
      const announcements = await cli(["bulletin", "list", ...team], {
        scope,
      });
      assert.equal(
        announcements.data.pages[0].value.items[0].text,
        `中文 \`literal\` $value  ${windows ? "\r\n" : "\n"}`,
      );
      const idle = await cli(
        [
          "wait",
          ...team,
          "--scope",
          "all",
          "--condition",
          "squad-idle",
          "--timeout-ms",
          "0",
        ],
        { scope },
      );
      assert.equal(idle.exit, 0, JSON.stringify(idle));
      assert.equal(idle.data.matched[0].condition, "squad-idle");
      const wait = [
        "wait",
        ...team,
        "--scope",
        "all",
        "--condition",
        "andon",
        "--timeout-ms",
      ];
      const timedOut = await cli([...wait, "500"], {
        scope,
        waitCheck: "timeout",
      });
      assert.equal(timedOut.exit, 0, JSON.stringify(timedOut));
      assert.deepEqual(timedOut.data, { outcome: "timeout", matched: [] });
      assert.deepEqual(timedOut.requests, []);
      const cancelled = await cli([...wait, "60000"], {
        scope,
        waitCheck: "cancel",
      });
      assert.equal(cancelled.exit, 130, JSON.stringify(cancelled));
      assert.equal(cancelled.data, null);
      assert.match(cancelled.diagnostic, /本地操作已取消/);
      assert.deepEqual(cancelled.requests, []);
      const task = await cli(
        [
          "task",
          "create",
          ...team,
          "--generation",
          imported.data.result.generation,
          "--task",
          "terminal",
          "--title",
          "observed lifecycle",
          "--description",
          "-",
          "--workspace",
          "",
          "--priority",
          "normal",
        ],
        { scope, input: "backlog" },
      );
      assert.equal(task.exit, 0, JSON.stringify(task));
      const resolution = join(home, "resolution.json");
      await writeFile(resolution, '{"kind":"obsolete"}');
      const closed = await cli(
        [
          "task",
          "close",
          ...team,
          "--generation",
          imported.data.result.generation,
          "--task",
          "terminal",
          "--resolution",
          resolution,
          "--reason",
          "-",
        ],
        { scope, input: "No delivery required." },
      );
      assert.equal(closed.exit, 0, JSON.stringify(closed));
      const terminal = await cli(
        [
          "wait",
          ...team,
          "--condition",
          "task-terminal",
          "--scope",
          "all",
          "--timeout-ms",
          "0",
        ],
        { scope },
      );
      assert.equal(terminal.exit, 0, JSON.stringify(terminal));
      assert.equal(terminal.data.matched[0].fact.id, "terminal");
      const roles = await cli(["role", "list", ...team, "--limit", "2"], {
        scope,
      });
      assert.equal(roles.exit, 0, JSON.stringify(roles));
      assert.equal(roles.data.pages.length, 3);
      const role = roles.data.pages[0].value.items[0];
      const out = join(home, "exported");
      const exported = await cli(
        ["preset", "export", ...team, "--role", role.id, "--out", out],
        { scope },
      );
      assert.equal(exported.exit, 0, JSON.stringify(exported));
      assert.equal(exported.data.summary.role, 1);
      const manifest = JSON.parse(
        await readFile(join(out, "manifest.json"), "utf8"),
      );
      assert.equal(manifest.entries[0].id, role.id);
      assert.equal(
        (await readFile(join(out, "entries", "0", "prompt.md"))).length,
        manifest.entries[0].files[0].size,
      );
      const duplicate = await cli(
        ["preset", "export", ...team, "--role", role.id, "--out", out],
        { scope },
      );
      assert.equal(duplicate.error.code, "PRESET_OUTPUT_EXISTS");
      const encodedWiki = Buffer.from("中文\r\n`literal` $foo  \n");
      const written = await cli(
        [
          "wiki",
          "put",
          ...team,
          "--generation",
          imported.data.result.generation,
          "--path",
          "测试.md",
          "--create-only",
          "--body",
          "-",
        ],
        { scope, bridge: true, input: encodedWiki },
      );
      assert.equal(written.exit, 0, JSON.stringify(written));
      const fetched = await cli(
        [
          "wiki",
          "get",
          ...team,
          "--path",
          "测试.md",
          "--offset",
          "1",
          "--length",
          "4",
        ],
        { scope },
      );
      assert.equal(fetched.exit, 0, JSON.stringify(fetched));
      assert.deepEqual(
        Buffer.from(fetched.data.content, "base64"),
        encodedWiki.subarray(1, 5),
      );
      const small = join(home, "small");
      const wabt = await wabtFactory();
      const [wasm, checkerJson] = checkerFiles(wabt, "quality", "pass");
      const checker = JSON.parse(checkerJson[1]);
      const attachedBytes = Buffer.from("fixed attachment\n");
      const entries = [
        {
          key: "role:author",
          kind: "role",
          id: "author",
          title: "Author",
          description: "",
          promptPath: "prompt.md",
          skills: [],
          files: [{ path: "prompt.md", size: 2 }],
        },
        checker,
        {
          key: "template:workflow",
          kind: "template",
          id: "workflow",
          title: "Workflow",
          files: [{ path: "attachment.md", size: attachedBytes.length }],
          stages: [
            {
              stageId: "qa",
              proposer: "role:author",
              contract: { text: "", attachments: ["attachment.md"] },
              gates: [
                { kind: "check", checker: "checker:quality", params: {} },
              ],
            },
          ],
        },
        {
          key: "wiki:readme.md",
          kind: "wiki",
          path: "readme.md",
          document: "document",
          files: [{ path: "document", size: 2 }],
        },
      ];
      const assets = [
        ["prompt.md", "go"],
        wasm,
        ["attachment.md", attachedBytes],
        ["document", "ok"],
      ];
      for (const [index, [path, bytes]] of assets.entries()) {
        const directory = join(small, "entries", String(index));
        await mkdir(directory, { recursive: true });
        await writeFile(join(directory, path), bytes);
      }
      await writeFile(
        join(small, "manifest.json"),
        JSON.stringify({ format: 1, entries }),
      );
      const importExisting = [
        "preset",
        "import",
        ...team,
        "--generation",
        written.data.generation,
        "--from",
        small,
      ];
      const beforeInvalid = staging;
      const unwanted = join(small, "entries", "0", "undeclared");
      await writeFile(unwanted, "not part of the asset");
      const invalid = await cli(importExisting, { scope, bridge: true });
      assert.equal(invalid.exit, 2, JSON.stringify(invalid));
      assert.deepEqual(invalid.requests, []);
      assert.equal(staging, beforeInvalid);
      await rm(unwanted);
      await symlink(
        join(small, "entries", "0"),
        unwanted,
        process.platform === "win32" ? "junction" : "dir",
      );
      const linked = await cli(importExisting, { scope, bridge: true });
      assert.equal(linked.exit, 2, JSON.stringify(linked));
      assert.deepEqual(linked.requests, []);
      assert.equal(staging, beforeInvalid);
      await rm(unwanted);
      const smallImported = await cli(importExisting, {
        scope,
        bridge: true,
      });
      assert.equal(smallImported.exit, 0, JSON.stringify(smallImported));
      assert.deepEqual(
        smallImported.requests.map(({ method }) => method),
        ["batch"],
      );
      assert.deepEqual(smallImported.data.summary, {
        role: 1,
        checker: 1,
        template: 1,
        wiki: 1,
      });
      const conflict = await cli(importExisting, { scope, bridge: true });
      assert.equal(conflict.exit, 3, JSON.stringify(conflict));
      assert.equal(conflict.requests.length, 1);
      const templates = await cli(["template", "list", ...team], { scope });
      const templateRef = templates.data.pages[0].value.items.find(
        ({ id }) => id === "workflow",
      ).ref;
      const checkers = await cli(["checker", "list", ...team], { scope });
      const oldRef = checkers.data.pages[0].value.items[0].ref;
      const v2 = await sourceTree(
        privateContent,
        "/test-checker-v2",
        checkerFiles(wabt, "quality", "fail"),
      );
      checkerUpdate = { cid: v2.cid, principal: randomUUID() };
      const sourceFile = join(home, "checker-v2.json");
      await writeFile(sourceFile, JSON.stringify(v2));
      const updated = await cli(
        [
          "checker",
          "put",
          ...team,
          "--id",
          "quality",
          "--generation",
          written.data.generation,
          "--expected-ref",
          oldRef,
          "--source",
          sourceFile,
        ],
        { scope, principal: checkerUpdate.principal },
      );
      assert.equal(updated.exit, 0, JSON.stringify(updated));
      assert.notEqual(updated.data.value, oldRef);
      const latestChecker = await cli(
        ["checker", "get", ...team, "--ref", oldRef],
        { scope },
      );
      assert.equal(latestChecker.error.code, "NOT_FOUND");
      authorizedSnapshot = {
        squadId,
        bundleCid: updated.data.bundleCid,
        templateRef,
      };
      const frozenOut = join(home, "frozen");
      const denied = await cli(
        [
          "preset",
          "export",
          ...team,
          "--template",
          "workflow",
          "--out",
          frozenOut,
        ],
        { scope },
      );
      assert.equal(denied.exit, 5, JSON.stringify(denied));
      await assert.rejects(access(frozenOut), { code: "ENOENT" });
      const frozen = await cli(
        [
          "preset",
          "export",
          ...team,
          "--template",
          "workflow",
          "--wiki",
          "readme.md",
          "--out",
          frozenOut,
        ],
        { scope, bridge: true },
      );
      assert.equal(frozen.exit, 0, JSON.stringify(frozen));
      assert.equal(frozen.data.bundleCid, updated.data.bundleCid);
      const frozenEntries = JSON.parse(
        await readFile(join(frozenOut, "manifest.json"), "utf8"),
      ).entries;
      const index = frozenEntries.findIndex(({ kind }) => kind === "checker");
      assert.deepEqual(
        await readFile(join(frozenOut, "entries", String(index), "check.wasm")),
        wasm[1],
      );
      const templateIndex = frozenEntries.findIndex(
        ({ kind }) => kind === "template",
      );
      assert.deepEqual(
        await readFile(
          join(frozenOut, "entries", String(templateIndex), "attachment.md"),
        ),
        attachedBytes,
      );
      const reimported = await cli(
        [
          "preset",
          "import",
          "--squad",
          "new",
          "--name",
          "roundtrip",
          "--description",
          "-",
          "--from",
          frozenOut,
        ],
        { bridge: true },
      );
      assert.equal(reimported.exit, 0, JSON.stringify(reimported));
      assert.deepEqual(reimported.data.summary, smallImported.data.summary);
      const roundTripScope = [reimported.data.squadId];
      const roundTripTeam = ["--squad", reimported.data.squadId];
      const roundTripTemplate = await cli(
        ["template", "list", ...roundTripTeam],
        { scope: roundTripScope },
      );
      const roundTripRef = roundTripTemplate.data.pages[0].value.items.find(
        ({ id }) => id === "workflow",
      ).ref;
      authorizedSnapshot = {
        squadId: reimported.data.squadId,
        bundleCid: reimported.data.result.bundleCid,
        templateRef: roundTripRef,
      };
      const roundTripOut = join(home, "roundtrip-export");
      const roundTripExport = await cli(
        [
          "preset",
          "export",
          ...roundTripTeam,
          "--template",
          "workflow",
          "--wiki",
          "readme.md",
          "--out",
          roundTripOut,
        ],
        { scope: roundTripScope, bridge: true },
      );
      assert.equal(roundTripExport.exit, 0, JSON.stringify(roundTripExport));
      const roundTripEntries = JSON.parse(
        await readFile(join(roundTripOut, "manifest.json"), "utf8"),
      ).entries;
      for (const [kind, path, bytes] of [
        ["checker", "check.wasm", wasm[1]],
        ["template", "attachment.md", attachedBytes],
      ]) {
        const index = roundTripEntries.findIndex(
          (entry) => entry.kind === kind,
        );
        assert.deepEqual(
          await readFile(join(roundTripOut, "entries", String(index), path)),
          bytes,
        );
      }
      const historical = (args, cid, scope) =>
        [[], ["--path", "check.wasm"]].map((path) =>
          cli(
            [
              "checker",
              "get",
              ...args,
              "--ref",
              oldRef,
              "--bundle-cid",
              cid,
              ...path,
            ],
            { scope },
          ),
        );
      const [oldInfo, oldFile] = await Promise.all(
        historical(team, updated.data.bundleCid, scope),
      );
      assert.equal(oldInfo.exit, 0, JSON.stringify(oldInfo));
      assert.equal(oldInfo.data.value.id, "quality");
      assert.equal(oldFile.exit, 0, JSON.stringify(oldFile));
      assert.deepEqual(Buffer.from(oldFile.data.content, "base64"), wasm[1]);
      const withoutReference = await cli(
        [
          "template",
          "remove",
          ...team,
          "--id",
          "workflow",
          "--expected-ref",
          templateRef,
          "--generation",
          updated.data.generation,
        ],
        { scope },
      );
      assert.equal(withoutReference.exit, 0, JSON.stringify(withoutReference));
      for (const reply of await Promise.all([
        ...historical(team, withoutReference.data.bundleCid, scope),
        ...historical(team, imported.data.result.bundleCid, scope),
        ...historical(
          roundTripTeam,
          reimported.data.result.bundleCid,
          roundTripScope,
        ),
      ])) {
        assert.equal(reply.exit, 3, JSON.stringify(reply));
        assert.equal(reply.error.code, "NOT_FOUND");
        assert.equal(reply.data, null);
        assert.deepEqual(reply.requests, []);
      }
      for (const kind of ["reject", "batch-ack", "create-ack"]) {
        for (const machine of [true, false]) {
          const beforeStaging = staging;
          const beforeRelease = released;
          const fault = {
            kind,
            principal: randomUUID(),
            publications: 0,
            batchIds: new Set(),
          };
          presetFault = fault;
          const result = await cli(
            [
              "preset",
              "import",
              "--squad",
              "new",
              "--name",
              `${kind}-${machine}`,
              "--description",
              "-",
              "--from",
              small,
            ],
            {
              bridge: true,
              principal: fault.principal,
              machine,
              input: "PRIVATE_PRESET_FIXTURE",
              expectedRpcCount: kind === "create-ack" ? 1 : 2,
            },
          );
          presetFault = undefined;
          assert.equal(
            result.exit,
            kind === "reject" ? 5 : 4,
            JSON.stringify(result),
          );
          const expectedCode =
            kind === "reject" ? "FORBIDDEN" : "COMMIT_UNKNOWN";
          assert.match(result.diagnostic, new RegExp(expectedCode));
          assert.match(
            result.diagnostic,
            new RegExp(
              `提交状态：${kind === "reject" ? "rejected" : "unknown"}`,
            ),
          );
          assert.ok(!JSON.stringify(result).includes("PRIVATE_PRESET_FIXTURE"));
          assert.ok(!result.diagnostic.includes(small));
          assert.equal(fault.publications, kind === "reject" ? 0 : 1);
          assert.equal(staging - beforeStaging, 4);
          assert.equal(released - beforeRelease, kind === "reject" ? 4 : 0);
          if (!machine) {
            assert.equal(result.text, "");
            if (kind === "create-ack") {
              assert.match(result.diagnostic, /方法：squad.create/);
              assert.match(result.diagnostic, /请求 ID：[0-9a-f-]{36}/);
              assert.match(result.diagnostic, /小队 ID 未知/);
              assert.equal(fault.batchIds.size, 0);
            } else {
              assert.equal(fault.batchIds.size, 1);
              assert.match(
                result.diagnostic,
                new RegExp(`请求 ID：${[...fault.batchIds][0]}`),
              );
              assert.match(result.diagnostic, /建队请求 ID：[0-9a-f-]{36}/);
              assert.match(result.diagnostic, /方法：batch/);
              assert.match(
                result.diagnostic,
                new RegExp(`小队：${fault.squadId}`),
              );
              assert.match(
                result.diagnostic,
                kind === "reject" ? /已保留新建空队/ : /不要以新请求重放/,
              );
            }
            continue;
          }
          assert.deepEqual(
            result.requests.map(({ method }) => method),
            kind === "create-ack"
              ? ["squad.create"]
              : ["squad.create", "batch"],
          );
          assert.equal(result.error.id, result.requests.at(-1).id);
          assert.equal(
            result.error.code,
            kind === "reject" ? "FORBIDDEN" : "COMMIT_UNKNOWN",
          );
          assert.equal(
            result.error.commit,
            kind === "reject" ? "rejected" : "unknown",
          );
          if (kind === "create-ack") {
            assert.equal(result.squadId, null);
            assert.equal(result.error.preset?.squadId ?? null, null);
            assert.equal(fault.batchIds.size, 0);
            continue;
          }
          assert.deepEqual([...fault.batchIds], [result.error.id]);
          assert.equal(result.error.preset.squadId, fault.squadId);
          assert.equal(result.squadId, fault.squadId);
          assert.equal(
            result.error.preset.retainedEmptySquad,
            kind === "reject" ? true : null,
          );
          if (kind === "reject") {
            const retained = await cli(
              ["role", "list", "--squad", fault.squadId],
              {
                scope: [fault.squadId],
              },
            );
            assert.equal(retained.exit, 0, JSON.stringify(retained));
            assert.deepEqual(retained.data.pages[0].value.items, []);
          }
        }
      }
      assert.deepEqual(issues, []);
    } finally {
      await daemon.stop();
    }
  });
});

test("application reconciles a lost publication ACK after restart and rejects a real Host CAS conflict", async (t) => {
  for (const fault of ["ack", "cas"]) {
    await t.test(fault, () =>
      fixture(async (home, stateDir) => {
        let squadId;
        let currentFault;
        let publications = 0;
        let sourceResolutions = 0;
        const entered = Promise.withResolvers();
        const proceed = Promise.withResolvers();
        const sourcePath = "/fixture-source";
        const official = () => `/homes/${homeId}/squads/${squadId}`;
        const config = {
          home,
          publication: {
            homeId,
            initialize: true,
            core: { abiVersion, SilvermoonCore },
            host: {
              ...factories,
              createClient(dir) {
                const ipc = factories.createClient(dir);
                const route = ipc.localContent.private;
                const commit = route.content.commit;
                route.content.commit = async (input) => {
                  if (!input.changes.some(({ path }) => path === official()))
                    return commit(input);
                  publications++;
                  if (currentFault === "ack") {
                    entered.resolve(true);
                    await proceed.promise;
                  }
                  if (currentFault === "cas") {
                    const fence = input.changes.find(
                      ({ path }) =>
                        path === `/homes/${homeId}/control/${squadId}/fence`,
                    );
                    assert.ok(fence);
                    const { cid } = await host.uploadFile(
                      Buffer.from("competing fence"),
                    );
                    await host.content.commit({
                      expectedHead: null,
                      changes: [{ ...fence, cid }],
                    });
                  }
                  const result = await commit(input);
                  if (currentFault === "ack")
                    throw new Error(
                      "official publication acknowledgement lost",
                    );
                  return result;
                };
                return ipc;
              },
            },
            authorizeSource(_call, source, fixed) {
              if (!fixed) sourceResolutions++;
              return source.kind === "ipab" && source.path === sourcePath;
            },
          },
          recover: async () => {},
          stopExecutions: async () => {},
          report,
        };
        let daemon = await startDaemon(config);
        const host = factories.createClient(stateDir).localContent.private;
        const issue = (squadIds) =>
          daemon.grants.issue({
            actor: "Assistant",
            principalId: "application-recovery",
            squadIds,
            methods: [
              "squad.create",
              "wiki.put",
              "wiki.list",
              "runtime.status",
            ],
            expiresAt: Date.now() + 120_000,
          }).token;
        try {
          const created = await rpc(
            daemon.addresses.ipc,
            issue([]),
            "squad.create",
            {
              name: "publication recovery",
              description: "",
            },
          );
          assert.ok(created.result, JSON.stringify(created));
          squadId = created.result.value.id;
          let token = issue([squadId]);
          const root = async () =>
            (
              await host.content.inspect({
                target: { root: null, path: official() },
              })
            ).cid;
          const before = await root();
          const source = async (bytes, prior) => {
            const { cid } = await host.uploadFile(Buffer.from(bytes));
            await host.content.commit({
              expectedHead: null,
              changes: [
                {
                  path: sourcePath,
                  kind: "bind",
                  cid,
                  expect: prior
                    ? { kind: "equal", cid: prior }
                    : { kind: "absent" },
                },
              ],
            });
            return cid;
          };
          const original = await source("original source content");
          const id = uuidV7();
          const params = {
            squadId,
            generation: created.result.generation,
            path: "result.md",
            expectedRef: null,
            source: { kind: "ipab", path: sourcePath },
          };
          const writeWiki = (requestId = id, payload = params) =>
            rpc(daemon.addresses.ipc, token, "wiki.put", payload, requestId);
          assert.equal(
            (await writeWiki(uuidV7(Date.now() + 120_000))).error.data.code,
            "INVALID_ARGUMENT",
          );
          currentFault = fault;
          const pending = writeWiki();
          if (fault === "ack") {
            try {
              assert.equal(
                await Promise.race([
                  entered.promise,
                  pending.then((reply) => {
                    throw new Error(JSON.stringify(reply));
                  }),
                ]),
                true,
              );
              assert.equal((await writeWiki()).error.data.code, "BUSY");
              assert.equal(
                (await writeWiki(id, { ...params, path: "other.md" })).error
                  .data.code,
                "INVALID_ARGUMENT",
              );
              assert.equal(await root(), before);
            } finally {
              proceed.resolve();
            }
          }
          const failed = await pending;
          currentFault = undefined;
          assert.equal(
            failed.error.data.code,
            fault === "ack" ? "COMMIT_UNKNOWN" : "STALE",
          );
          assert.equal(publications, 1);
          assert.equal(sourceResolutions, 1);
          const after = await root();
          if (fault === "cas") {
            assert.equal(after, before);
            return;
          }
          assert.notEqual(after, before);
          assert.equal(
            (await writeWiki(uuidV7())).error.data.code,
            "COMMIT_UNKNOWN",
          );
          await source("replacement source content", original);
          const oldBoot = daemon.addresses.bootId;
          await daemon.stop();
          daemon = await startDaemon({
            ...config,
            publication: { ...config.publication, initialize: false },
          });
          assert.notEqual(daemon.addresses.bootId, oldBoot);
          token = issue([squadId]);
          const replay = await writeWiki();
          assert.ok(replay.result, JSON.stringify(replay));
          assert.equal(replay.result.bundleCid, after);
          assert.deepEqual(await writeWiki(), replay);
          assert.equal(publications, 1);
          assert.equal(sourceResolutions, 1);
          assert.equal(await root(), after);
          assert.equal(
            (
              await host.content.inspect({
                target: { root: after, path: "/wiki/result.md" },
              })
            ).cid,
            original,
          );
        } finally {
          await daemon.stop();
        }
      }),
    );
  }
});

async function fixedHost(home, stateDir, fn) {
  await ensureSecureDirectory(stateDir);
  const host = new L1Host({ stateDir, ...options });
  try {
    const status = await host.start();
    assert.equal(status.kernel?.abiVersion, "2.0.0");
    const existing = host.getStore().homes.get("runtime", homeId);
    const intent = existing
      ? {
          kind: "resume",
          expected: {
            owner: existing.owner,
            homeId: existing.homeId,
            deviceId: existing.deviceId,
            rootId: existing.rootId,
          },
        }
      : { kind: "initialize", homeId, initId: randomUUID() };
    const publisher = await openPrivatePublisher({
      factories: attached(host),
      intent,
      verifyOwner: async () => {},
      report,
    });
    try {
      await fn(host, publisher);
    } finally {
      await publisher.stop();
    }
  } finally {
    await host.stop();
    fixtures.getStore().host = undefined;
  }
}

const write = {
  key: "original-request",
  scope: "squad",
  fingerprint: "request",
  timestamp: 100,
  retainUntil: 200,
  authorize() {},
};

async function crashingWriter(home, stateDir, encodedIdentity) {
  const owner = await acquireHome(home);
  const publisher = await openPrivatePublisher({
    intent: { kind: "resume", expected: JSON.parse(encodedIdentity) },
    verifyOwner: owner.verify,
    report,
    factories: fixtureHostFactories(stateDir),
  });
  const journal = openPublication({
    home,
    homeId,
    initialize: true,
    report,
    host: {
      ...publisher,
      async verify(probe) {
        await owner.verify();
        await publisher.verify(probe);
      },
      async publish(...args) {
        assert.equal(await publisher.publish(...args), true);
        setInterval(() => {}, 1 << 30);
        process.send("swapped");
        return new Promise(() => {});
      },
    },
  });
  await journal.recover();
  await journal.execute({
    ...write,
    async build() {
      const draft = await publisher.draft(null);
      const value = await draft.client.uploadFile(
        Buffer.from("synthetic business"),
      );
      await draft.client.content.commit({
        expectedHead: await draft.candidate(),
        changes: [
          {
            path: "/business",
            kind: "bind",
            cid: value.cid,
            expect: { kind: "absent" },
          },
        ],
      });
      return {
        candidate: await draft.candidate(),
        generation: uuidV7(),
        result: { stored: true },
        facts: [
          {
            table: "executions",
            key: "synthetic",
            version: 1,
            value: { status: "done" },
          },
        ],
        release: draft.release,
      };
    },
  });
}

if (import.meta.main && process.argv[2] === "--crash-writer") {
  await crashingWriter(process.argv[3], process.argv[4], process.argv[5]);
} else if (import.meta.main) {
  test(
    "H1/H5: private daemon publication, real Core update, no shared changes",
    { timeout: 100_000 },
    () =>
      fixture(async (home, stateDir) => {
        let host;
        const config = {
          home,
          recover: async () => {},
          stopExecutions: async () => {},
          admitWorker: () => true,
          report,
          application: { authorize: () => true },
          publication: {
            homeId,
            initialize: true,
            host: {
              ...factories,
              createHost(dir) {
                host = factories.createHost(dir);
                return host;
              },
              createClient(dir) {
                const ipc = factories.createClient(dir);
                const route = ipc.localContent.private;
                const create = route.createTemporaryRoot;
                route.createTemporaryRoot = async (input) => {
                  temporaryRoots++;
                  if (temporaryRootsUnavailable)
                    throw new Error("synthetic temporary root quota exhausted");
                  if (rollbackBarrier?.cid === input.cid) {
                    rollbackBarrier.entered.resolve();
                    await rollbackBarrier.resume.promise;
                  }
                  return create(input);
                };
                return ipc;
              },
            },
            authorizeRollback: () => true,
            authorizeSource: (_call, source, fixed) =>
              source.kind === "ipab" &&
              source.path === "/fixture" &&
              (fixed === undefined || fixed.cid === fixtureCid),
            async build({ call, root, frozen }) {
              assert.equal(root.localContent, undefined);
              const core = new SilvermoonCore({ root });
              const { name, generation } = call.request.params;
              if (call.request.method === "task.stage.setContract") {
                attachmentBuilds++;
                assert.equal(frozen[0].cid, fixtureCid);
                return { result: { generation, rev: 1 } };
              }
              if (call.request.method === "wiki.put") {
                assert.equal(frozen[0].cid, fixtureCid);
                // Change the input name after the original CID has been frozen/imported.
                await privateClient.content.commit({
                  expectedHead: null,
                  changes: [
                    {
                      path: "/fixture",
                      kind: "remove",
                      expect: { kind: "equal", cid: fixtureCid },
                    },
                  ],
                });
                const { headCid } = await root.content.snapshot();
                const candidate = await root.content.commit({
                  expectedHead: headCid,
                  changes: Array.from({ length: 950 }, (_, index) => ({
                    path: `/wiki/${String(index).padStart(4, "0")}-${"x".repeat(240)}`,
                    kind: "bind",
                    expect: { kind: "absent" },
                    cid: frozen[0].cid,
                  })),
                });
                const edge = await core.query({
                  type: "stat",
                  path: `wiki/0949-${"x".repeat(240)}`,
                });
                assert.equal(edge.cid, fixtureCid);
                return {
                  result: {
                    generation,
                    bundleCid: candidate.headCid,
                    value: "wiki:fixture",
                  },
                };
              }
              await core.apply({
                actor: { kind: "assistant" },
                expectedGeneration: generation,
                action: { type: "squad.setName", name },
              });
              const after = await core.query({ type: "squad.get" });
              return {
                result: { rev: after.rev, generation: after.generation },
              };
            },
          },
        };
        let privateClient;
        let fixtureCid;
        let rollbackBarrier;
        let attachmentBuilds = 0;
        let temporaryRoots = 0;
        let temporaryRootsUnavailable = false;
        const daemon = await startDaemon(config);
        try {
          await assert.rejects(startDaemon(config), /HOME_IN_USE/);
          const client = factories.createClient(stateDir);
          const shared = await client.content.snapshot();
          const controller = new AbortController();
          const events = await client.openEvents({
            topics: ["content.headChanged"],
            sessions: "*",
            lastEventId: shared.cursor,
            signal: controller.signal,
          });
          const received = [];
          const read = (async () => {
            try {
              for await (const event of events.bytes)
                received.push(Buffer.from(event).toString());
            } catch (error) {
              if (!controller.signal.aborted) throw error;
            }
          })();
          try {
            const issue = (squadIds) =>
              daemon.grants.issue({
                actor: "Assistant",
                principalId: "fixture",
                methods: [
                  "squad.create",
                  "squad.setName",
                  "squad.get",
                  "wiki.put",
                  "batch",
                  "task.activate",
                  "task.stage.setContract",
                  "policy.get",
                  "policy.put",
                ],
                expiresAt: Date.now() + 60_000,
                squadIds,
              });
            const params = { name: "before", description: "" };
            const first = issue([]);
            const id = uuidV7();
            const created = await rpc(
              daemon.addresses.ipc,
              first.token,
              "squad.create",
              params,
              id,
            );
            assert.ok(created.result, JSON.stringify(created));
            assert.deepEqual(
              await rpc(
                daemon.addresses.ipc,
                first.token,
                "squad.create",
                params,
                id.toUpperCase(),
              ),
              { ...created, id: id.toUpperCase() },
            );
            const {
              generation,
              value: { id: squadId },
            } = created.result;
            const second = issue([squadId]);
            const workerSpec = {
              actor: "Worker",
              principalId: "test-worker",
              methods: ["squad.setName", "note.save"],
              expiresAt: Date.now() + 60_000,
              squadIds: [squadId],
              dispatch: {
                squadId,
                generation,
                dispatchId: uuidV7(),
                executionId: uuidV7(),
                runtimeId: daemon.addresses.bootId,
                taskId: "fixture-task",
                stageId: "fixture-stage",
                role: "dev",
                active: true,
                expectedTaskRev: 1,
                assignment: { kind: "proposal" },
                createdBacklogIds: new Set(),
              },
            };
            const worker = daemon.grants.issue(workerSpec);
            const deniedHostMethod = await rpc(
              daemon.addresses.ipc,
              worker.token,
              "content.commit",
              {},
            );
            assert.equal(deniedHostMethod.error?.code, -32601);
            await checkRestrictedChecker();
            assert.equal(
              (
                await rpc(daemon.addresses.ipc, worker.token, "squad.setName", {
                  squadId,
                  generation,
                  name: "not authorized",
                })
              ).error?.data?.code,
              "FORBIDDEN",
            );
            const path = `/homes/${homeId}/squads/${squadId}`;
            privateClient = client.localContent.private;
            const initial = await privateClient.content.inspect({
              target: { path, root: null },
            });
            assert.notEqual(initial.cid, initial.rootCid);
            await assert.rejects(
              client.content.inspect({
                target: { root: null, path },
              }),
              { code: "content.notFound" },
            );
            const renamed = await rpc(
              daemon.addresses.ipc,
              second.token,
              "squad.setName",
              { squadId, generation, name: "after" },
            );
            assert.deepEqual(renamed.result, { generation, rev: 1 });
            assert.deepEqual(
              (
                await rpc(daemon.addresses.ipc, second.token, "squad.get", {
                  squadId,
                })
              ).result,
              {
                id: squadId,
                generation,
                rev: 1,
                name: "after",
                description: "",
              },
            );
            const renamedRoot = await privateClient.content.snapshot();
            const policy = {
              concurrency: 2,
              defaultBinding: null,
              roleBindings: {},
            };
            const rootsBeforeLocalCalls = temporaryRoots;
            temporaryRootsUnavailable = true;
            assert.equal(
              (
                await rpc(daemon.addresses.ipc, second.token, "squad.get", {
                  squadId,
                })
              ).result?.name,
              "after",
            );
            const policyResult = await rpc(
              daemon.addresses.ipc,
              second.token,
              "policy.put",
              { squadId, expectedVersion: 0, ...policy },
            );
            assert.deepEqual(policyResult.result, { version: 1, ...policy });
            assert.deepEqual(
              (
                await rpc(daemon.addresses.ipc, second.token, "policy.get", {
                  squadId,
                })
              ).result,
              policyResult.result,
            );
            assert.deepEqual(
              await privateClient.content.snapshot(),
              renamedRoot,
            );
            assert.deepEqual(
              (
                await rpc(daemon.addresses.ipc, worker.token, "note.save", {
                  squadId,
                  text: "local only",
                })
              ).result,
              { version: 1 },
            );
            assert.deepEqual(
              await privateClient.content.snapshot(),
              renamedRoot,
            );
            assert.equal(temporaryRoots - rootsBeforeLocalCalls, 0);
            temporaryRootsUnavailable = false;
            fixtureCid = (
              await privateClient.uploadFile(Buffer.from("fixture input"))
            ).cid;
            await privateClient.content.commit({
              expectedHead: null,
              changes: [
                {
                  path: "/fixture",
                  kind: "bind",
                  cid: fixtureCid,
                  expect: { kind: "absent" },
                },
              ],
            });
            const wikiParams = {
              squadId,
              generation,
              path: "fixture",
              expectedRef: null,
              source: { kind: "ipab", path: "/fixture" },
            };
            const contract = {
              text: "",
              attachments: [{ kind: "ipab", path: "/denied" }],
            };
            const stage = { taskId: "fixture-task", stageId: "impl", contract };
            const batch = {
              squadId,
              mode: { kind: "write", generation },
              operations: [{ method: "task.stage.setContract", params: stage }],
            };
            for (const [method, args] of [
              ["task.stage.setContract", { squadId, generation, ...stage }],
              ["batch", batch],
              [
                "task.activate",
                {
                  squadId,
                  generation,
                  taskId: stage.taskId,
                  plan: {
                    kind: "inline",
                    stages: [
                      { stageId: "impl", proposer: "dev", contract, gates: [] },
                    ],
                  },
                },
              ],
            ]) {
              const denied = await rpc(
                daemon.addresses.ipc,
                second.token,
                method,
                args,
              );
              assert.equal(
                denied.error?.data?.code,
                "FORBIDDEN",
                JSON.stringify(denied),
              );
            }
            assert.equal(attachmentBuilds, 0);
            const attachmentId = uuidV7();
            const attachment = {
              squadId,
              generation,
              ...stage,
              contract: { text: "", attachments: [wikiParams.source] },
            };
            const setContract = () =>
              rpc(
                daemon.addresses.ipc,
                second.token,
                "task.stage.setContract",
                attachment,
                attachmentId,
              );
            const originalAttachment = await setContract();
            assert.deepEqual(originalAttachment.result, { generation, rev: 1 });
            const wikiId = uuidV7();
            const wiki = await rpc(
              daemon.addresses.ipc,
              second.token,
              "wiki.put",
              wikiParams,
              wikiId,
            );
            assert.equal(
              wiki.result?.value,
              "wiki:fixture",
              JSON.stringify(wiki),
            );
            assert.deepEqual(await setContract(), originalAttachment);
            assert.equal(attachmentBuilds, 1);
            assert.deepEqual(
              await rpc(
                daemon.addresses.ipc,
                second.token,
                "wiki.put",
                wikiParams,
                wikiId,
              ),
              wiki,
            );
            daemon.grants.revoke(first.grant.id);
            assert.equal(
              (
                await rpc(
                  daemon.addresses.ipc,
                  first.token,
                  "squad.create",
                  params,
                  id,
                )
              ).httpStatus,
              401,
            );
            const published = await privateClient.content.list({
              target: { path, root: null },
              after: null,
              limit: 20,
            });
            assert.deepEqual(
              published.entries.map((entry) => entry.name),
              ["squad.json", "wiki"],
            );
            const entered = Promise.withResolvers();
            const resume = Promise.withResolvers();
            rollbackBarrier = { cid: initial.cid, entered, resume };
            const rollback = daemon.rollback({
              id: uuidV7(),
              scope: squadId,
              generation,
              target: initial.cid,
            });
            try {
              await Promise.race([entered.promise, rollback]);
              await assert.rejects(
                daemon.executions.start(
                  squadId,
                  "rollback-only",
                  [],
                  process.execPath,
                  ["--version"],
                ),
                { code: "COMMIT_UNKNOWN" },
              );
              assert.throws(
                () => daemon.grants.issue(workerSpec),
                /WORKER_ISOLATION_UNAVAILABLE/,
              );
            } finally {
              resume.resolve();
            }
            const rolledBack = await rollback;
            rollbackBarrier = undefined;
            assert.notEqual(rolledBack.generation, generation);
            const rolledDraft = await privateClient.createTemporaryRoot({
              cid: rolledBack.bundleCid,
            });
            try {
              const core = new SilvermoonCore({ root: rolledDraft.client });
              const result = await core.query({ type: "squad.get" });
              assert.equal(result.generation, rolledBack.generation);
              assert.equal(result.name, "before");
            } finally {
              await rolledDraft.release();
            }
            const nextWrite = await rpc(
              daemon.addresses.ipc,
              second.token,
              "squad.setName",
              {
                squadId,
                generation: rolledBack.generation,
                name: "after rollback",
              },
            );
            assert.deepEqual(nextWrite.result, {
              generation: rolledBack.generation,
              rev: 1,
            });
            assert.throws(
              () => daemon.grants.issue(workerSpec),
              /WORKER_ISOLATION_UNAVAILABLE/,
            );
            assert.deepEqual(
              (
                await rpc(daemon.addresses.ipc, second.token, "policy.get", {
                  squadId,
                })
              ).result,
              policyResult.result,
            );
            assert.equal(
              (
                await rpc(daemon.addresses.ipc, worker.token, "note.save", {
                  squadId,
                  text: "late",
                })
              ).httpStatus,
              401,
            );
            assert.equal(
              (
                await rpc(daemon.addresses.ipc, second.token, "squad.setName", {
                  squadId,
                  generation,
                  name: "expired generation",
                })
              ).error?.data?.code,
              "STALE",
            );
            assert.equal(
              (await client.content.snapshot()).headCid,
              shared.headCid,
            );
            assert.doesNotMatch(received.join(""), /content\.headChanged/);
          } finally {
            controller.abort();
            events.cancel();
            await read;
          }
        } finally {
          await daemon.stop();
          assert.ok(host);
        }
      }),
  );

  test(
    "H2/H3/H5: real P/F atomic conflict, stale request, durable pin and remote denial",
    { timeout: 100_000 },
    () =>
      fixture(async (home, stateDir) => {
        let candidate;
        let protectedOnly;
        await fixedHost(home, stateDir, async (host, publisher) => {
          const client = factories.createClient(stateDir);
          const shared = await client.content.snapshot();
          const snapshot = await publisher.pair("squad");
          const draft = await publisher.draft(null);
          try {
            candidate = await draft.candidate();
            await publisher.protect("squad", "attempt", candidate);
            const fence = await publisher.token(randomUUID());
            const next = await publisher.token(randomUUID());
            assert.equal(
              await publisher.cancel("squad", snapshot, fence),
              true,
            );
            assert.equal(
              await publisher.publish("squad", snapshot, {
                root: candidate,
                fence: next,
              }),
              false,
            );
            assert.deepEqual(await publisher.pair("squad"), {
              root: null,
              fence,
            });
            assert.equal(
              await publisher.publish(
                "squad",
                { root: null, fence },
                { root: candidate, fence: next },
              ),
              true,
            );
            const unused = await publisher.token(randomUUID());
            assert.equal(
              await publisher.publish(
                "squad",
                { root: null, fence: next },
                { root: candidate, fence: unused },
              ),
              false,
            );
            assert.deepEqual(await publisher.pair("squad"), {
              root: candidate,
              fence: next,
            });
            assert.deepEqual(
              await publisher.cancel("squad", { root: null, fence }, unused),
              { root: candidate, fence: next },
            );
            const unpublished = await publisher.draft(candidate);
            try {
              const { cid } = await unpublished.client.uploadFile(
                Buffer.from("only reachable through D"),
              );
              await unpublished.client.content.commit({
                expectedHead: candidate,
                changes: [
                  {
                    path: "/retained",
                    kind: "bind",
                    cid,
                    expect: { kind: "absent" },
                  },
                ],
              });
              protectedOnly = await unpublished.candidate();
              await publisher.protect(
                "squad",
                "protection-only",
                protectedOnly,
              );
              assert.notEqual(protectedOnly, candidate);
            } finally {
              await unpublished.release();
            }
          } finally {
            await draft.release();
          }
          for (const invalid of [
            {
              endpoint: "https://127.0.0.1",
              localContent: client.localContent,
            },
            { endpoint: host.getEndpoint() },
          ]) {
            await assert.rejects(
              openPrivatePublisher({
                intent: { kind: "resume", expected: publisher.identity },
                verifyOwner: async () => {},
                report,
                factories: { ...attached(host), createClient: () => invalid },
              }),
              { code: "UNAVAILABLE" },
            );
          }
          const remote = createServer(
            createGatewayRequestHandler({
              hostApi: host.getHostApi(),
              connections: {
                beginRequest: async () => ({
                  principal: { deviceId: "fixture" },
                  tracked: { controller: new AbortController() },
                  release() {},
                }),
              },
            }),
          );
          remote.listen(0, "127.0.0.1");
          await once(remote, "listening");
          try {
            const res = await fetch(
              `http://127.0.0.1:${remote.address().port}/v1/local/private/content/commit`,
              {
                method: "POST",
                headers: { "content-type": "application/json" },
                body: "{}",
              },
            );
            assert.equal(res.status, 403);
            assert.match(await res.text(), /PRIVATE_LOCAL_ONLY/);
          } finally {
            await new Promise((resolve) => remote.close(resolve));
          }
          assert.equal(
            (await client.content.snapshot()).headCid,
            shared.headCid,
          );
        });
        await fixedHost(home, stateDir, async (_host, publisher) => {
          assert.equal(
            await publisher.protected(
              "squad",
              "protection-only",
              protectedOnly,
            ),
            true,
          );
          assert.equal(await publisher.complete(protectedOnly), true);
          assert.equal((await publisher.pair("squad")).root, candidate);
          await publisher.unprotect("squad", "protection-only", protectedOnly);
          assert.equal(
            await publisher.protected(
              "squad",
              "protection-only",
              protectedOnly,
            ),
            false,
          );
        });
      }),
  );

  test(
    "R1: endpoint mismatch blocks resume and revokes an in-flight writer",
    { timeout: 100_000 },
    () =>
      fixture((home, stateDir) =>
        fixedHost(home, stateDir, async (host, publisher) => {
          const ipc = factories.createClient(stateDir);
          const shared = await ipc.content.snapshot();
          const local = fixtureHostFactories(stateDir);
          let endpoint = ipc.endpoint;
          const injected = {
            ...local,
            async openLocalContent() {
              const port = await local.openLocalContent();
              return {
                ...port,
                async verify() {
                  return { ...(await port.verify()), endpoint };
                },
              };
            },
          };
          const open = () =>
            openPrivatePublisher({
              intent: { kind: "resume", expected: publisher.identity },
              verifyOwner: async () => {},
              report,
              factories: injected,
            });
          const draft = await publisher.draft(null);
          const candidate = await draft.candidate();
          const before = await publisher.pair("squad");
          await publisher.stop();
          try {
            endpoint = "https://127.0.0.1";
            await assert.rejects(open(), { code: "UNAVAILABLE" });
            endpoint = ipc.endpoint;
            const bound = await open();
            let sends = 0;
            const journal = openPublication({
              home,
              homeId,
              initialize: true,
              report,
              host: {
                ...bound,
                async token(value) {
                  const token = await bound.token(value);
                  endpoint = "https://127.0.0.1";
                  return token;
                },
                async publish(...args) {
                  sends++;
                  return bound.publish(...args);
                },
              },
            });
            try {
              await journal.recover();
              await assert.rejects(
                journal.execute({
                  ...write,
                  async build() {
                    return { candidate, generation: uuidV7(), result: null };
                  },
                }),
                { code: "UNAVAILABLE" },
              );
              assert.equal(sends, 0);
              assert.equal(bound.revoked.aborted, true);
            } finally {
              await journal.close();
              await bound.stop();
            }
            endpoint = ipc.endpoint;
            const reopened = await open();
            try {
              assert.deepEqual(await reopened.pair("squad"), before);
              assert.equal((await reopened.pins("squad")).length, 1);
            } finally {
              await reopened.stop();
            }
            assert.equal(
              (await ipc.content.snapshot()).headCid,
              shared.headCid,
            );
          } finally {
            await draft.release();
          }
        }),
      ),
  );

  for (const divergent of [false, true]) {
    test(
      `H4: ${divergent ? "observed divergence stays fenced" : "recover the original delta once"} after actual Host switch`,
      { timeout: 100_000 },
      () =>
        fixture((home, stateDir) =>
          fixedHost(home, stateDir, async (host, initial) => {
            const intent = { kind: "resume", expected: initial.identity };
            await initial.stop();
            const child = fork(fileURLToPath(import.meta.url), [
              "--crash-writer",
              home,
              stateDir,
              JSON.stringify(initial.identity),
            ]);
            const closed = once(child, "exit");
            try {
              assert.equal(
                await Promise.race([
                  once(child, "message").then(([message]) => message),
                  closed.then(([code]) => `exited ${code}`),
                ]),
                "swapped",
              );
            } finally {
              child.kill("SIGKILL");
              await closed;
            }
            const ipc = factories.createClient(stateDir);
            const deadline = AbortSignal.timeout(10_000);
            let publisher;
            for (;;) {
              deadline.throwIfAborted();
              try {
                publisher = await openPrivatePublisher({
                  intent,
                  verifyOwner: async () => {},
                  report,
                  factories: attached(host),
                });
                break;
              } catch (error) {
                if (error.code !== "UNAVAILABLE") throw error;
                await delay(50, undefined, { signal: deadline });
              }
            }
            const published = await publisher.pair(write.scope);
            const path = `/homes/${homeId}/squads/${write.scope}`;
            if (divergent)
              await ipc.localContent.private.content.commit({
                expectedHead: null,
                changes: [
                  {
                    path,
                    kind: "remove",
                    expect: { kind: "equal", cid: published.root },
                  },
                ],
              });
            const owner = await acquireHome(home);
            try {
              for (let boot = 0; boot < 2; boot++) {
                const journal = openPublication({
                  home,
                  homeId,
                  host: publisher,
                  report,
                });
                try {
                  const retry = {
                    ...write,
                    build() {
                      assert.fail("replayed");
                    },
                  };
                  await journal.recover(async (blocked) => {
                    assert.equal(blocked(write.scope), divergent);
                    if (!divergent)
                      assert.deepEqual(journal.checkpoint(write.scope), {
                        ...published,
                        generation: journal.checkpoint(write.scope).generation,
                      });
                    await assert.rejects(journal.execute(retry), {
                      code: "UNAVAILABLE",
                    });
                    await restoreIndexes({
                      home,
                      scopes: journal
                        .scopes()
                        .filter((scope) => !blocked(scope)),
                      pair: publisher.pair,
                      resolve: publisher.resolve,
                      list: publisher.list,
                    });
                  });
                  if (divergent)
                    await assert.rejects(journal.execute(retry), {
                      code: "COMMIT_UNKNOWN",
                    });
                  else
                    assert.deepEqual(await journal.execute(retry), {
                      stored: true,
                    });
                  assert.equal(
                    (await publisher.pins(write.scope)).length,
                    divergent ? 1 : 0,
                  );
                  if (divergent && boot === 0)
                    await ipc.localContent.private.content.commit({
                      expectedHead: null,
                      changes: [
                        {
                          path,
                          kind: "bind",
                          expect: { kind: "absent" },
                          cid: published.root,
                        },
                      ],
                    });
                  const db = new DatabaseSync(join(home, "runtime.sqlite"), {
                    readOnly: true,
                  });
                  try {
                    assert.equal(
                      db.prepare("SELECT count(*) AS n FROM executions").get()
                        .n,
                      divergent ? 0 : 1,
                    );
                    assert.equal(
                      db.prepare("SELECT state FROM requests").get().state,
                      divergent ? "prepared" : "committed",
                    );
                    assert.equal(
                      db.prepare("SELECT cleanup FROM requests").get().cleanup,
                      divergent ? 1 : 0,
                    );
                  } finally {
                    db.close();
                  }
                } finally {
                  await journal.close();
                }
              }
            } finally {
              await owner.release();
              await publisher.stop();
            }
          }),
        ),
    );
  }
}
