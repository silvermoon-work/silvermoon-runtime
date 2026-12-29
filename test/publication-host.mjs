import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { createServer, request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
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
import { getCheckerFixtureSupervisor } from "./execution-fixtures.mjs";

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
const options = { initTrust: true, maintenanceIntervalMs: 0 };
const factories = {
  createStateDirectory: ensureSecureDirectory,
  createHost: (stateDir) => new L1Host({ stateDir, ...options }),
  createClient: (stateDir) => new L1IpcClient({ stateDir }),
};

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

async function fixture(fn) {
  const root = await mkdtemp(join(tmpdir(), "sm-host-"));
  const home = join(root, "home");
  try {
    await ensureSecureDirectory(home);
    await ensureSecureDirectory(join(home, "run"));
    const physical = await realpath(home);
    await fn(physical, join(physical, "publication-host"));
  } finally {
    await rm(root, { force: true, recursive: true });
  }
}

function rpc(socketPath, token, method, params, id = uuidV7()) {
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

function channel(socketPath, token, path, accept, method, params) {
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

async function* versionEvents(response) {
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
  await fixture(async (home) => {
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
            "batch",
            "bulletin.list",
            "bulletin.post",
            "bulletin.remove",
            "runtime.status",
            "runtime.subscribe",
            "policy.put",
          ],
          expiresAt: Date.now() + 60_000,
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
        operations: [read, rename, read],
      });
      assert.ok(mixed.result, JSON.stringify(mixed));
      assert.equal(mixed.result.results[0].name, "before");
      assert.equal(mixed.result.results[1], null);
      assert.equal(mixed.result.results[2].name, "after");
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
      assert.ok(
        (await request("squad.setName", { generation, name: "cursor update" }))
          .result,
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
          (await request("squad.setName", { generation, name: "after revoke" }))
            .result,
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
    } finally {
      await daemon.stop();
    }
  });
});

test("application moves Wiki subtrees and typed tags in one published root", async () => {
  await fixture(async (home, stateDir) => {
    let allowedCid;
    let authorizations = 0;
    let drafts = 0;
    let migrationFault = false;
    let interrupted = false;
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
          return source.kind === "cid"
            ? source.cid === allowedCid
            : source.path === "/fixture-readable" &&
                (!fixed || fixed.cid === allowedCid);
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
            "tag.get",
            "tag.update",
          ],
          expiresAt: Date.now() + 60_000,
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
      const move = {
        mode: { kind: "write", generation },
        operations: [
          {
            method: "wiki.move",
            params: { fromPath: "a/b", toPath: "c/d", expectedRef: source.ref },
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
      assert.equal((await request("squad.get", {})).rev, created.result.rev);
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
          "task.stage.list",
          "tag.create",
          "tag.set",
          "tag.get",
        ],
        expiresAt: Date.now() + 120_000,
      }).token;
      const client = createClient({
        transport: {
          binding: { home: homeId, principal: "asset-fixture", dispatch: null },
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
      await assert.rejects(
        daemon.resolveRole(squadId, "dev", new AbortController().signal),
        { code: "NOT_FOUND" },
      );
      assert.deepEqual(
        (
          await client.call("task.stage.list", {
            squadId,
            taskId: task.value.taskId,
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

test("application denies Worker MCP resolveAndon and waits for verified isolation", async () => {
  await fixture(async (home, stateDir) => {
    let deliveryCid;
    let officialPath;
    let publicationBarrier;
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
        core: { abiVersion, SilvermoonCore },
        authorizeSource: (_call, source) =>
          source.kind === "cid" && source.cid === deliveryCid,
      },
      admitWorker: () => true,
      recover: async () => {},
      stopExecutions: async () => {},
      report,
    });
    try {
      const issue = (squadIds) =>
        daemon.grants.issue({
          actor: "Assistant",
          principalId: "andon-fixture",
          squadIds,
          methods: [
            "squad.create",
            "task.create",
            "task.activate",
            "task.stage.list",
            "task.resolveAndon",
            "runtime.attention",
            "runtime.status",
            "task.stage.submission.review",
            "task.stage.submission.get",
            "artifact.read",
          ],
          expiresAt: Date.now() + 60_000,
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
              ],
            },
          ],
        },
        activate: true,
      });
      assert.ok(task.result, JSON.stringify(task));
      const stages = await invoke(token, "task.stage.list", { taskId });
      assert.equal(stages.result.value[0].stageId, stageId);
      assert.equal(stages.result.value[0].gates[0].spec.reviewer, "user");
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
        ],
      });
      ({ cid: deliveryCid } = await host.content.inspect({
        target: { root: null, path: "/fixture-delivery" },
      }));
      const observed = async () => {
        const official = await host.content.inspect({
          target: { root: null, path: officialPath },
        });
        const core = new SilvermoonCore({
          root: {
            ...host,
            content: {
              ...host.content,
              snapshot: async () => ({ headCid: official.cid, cursor: "" }),
            },
          },
        });
        return {
          task: await core.query({ type: "task.get", taskId }),
          squad: await core.query({ type: "squad.get" }),
        };
      };
      const before = await observed();
      assert.notEqual(before.task.rev, before.squad.rev);
      const executionId = uuidV7();
      const dispatchId = uuidV7();
      const execution = {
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
      await daemon.recordExecution(squadId, execution);
      const issueWorker = (expectedTaskRev, binding = execution) =>
        daemon.grants.issue({
          actor: "Worker",
          principalId: "dev",
          squadIds: [squadId],
          methods: [
            "task.raiseAndon",
            "task.resolveAndon",
            "task.stage.submission.propose",
            "note.save",
          ],
          expiresAt: Date.now() + 60_000,
          dispatch: {
            squadId,
            generation,
            taskId,
            stageId,
            role: dev,
            executionId: binding.id,
            dispatchId: binding.dispatchId,
            runtimeId: daemon.addresses.bootId,
            expectedTaskRev,
            active: true,
            assignment: { kind: "proposal" },
            createdBacklogIds: new Set(),
          },
        }).token;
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
      const propose = (worker, expectedTaskRev) =>
        invoke(worker, "task.stage.submission.propose", {
          generation,
          expectedTaskRev,
          summary: "reviewable",
          source: { kind: "cid", cid: deliveryCid },
        });
      const raise = (worker, expectedTaskRev) =>
        invoke(worker, "task.raiseAndon", {
          generation,
          expectedTaskRev,
          reason: "needs isolation",
        });
      const firstWorker = issueWorker(before.task.rev);
      const [proposed, staleRaise] = await competing(
        () => propose(firstWorker, before.task.rev),
        issueWorker(before.task.rev),
        (worker) => raise(worker, before.task.rev),
      );
      assert.ok(proposed.result, JSON.stringify(proposed));
      assert.equal(staleRaise.error.data.code, "STALE");
      const { submissionId } = proposed.result.value;
      assert.equal(submissionId, before.squad.rev + 1);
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
      const review = await assistantMcp("tools/call", {
        name: "task.stage.submission.review",
        arguments: {
          squadId,
          generation,
          taskId,
          stageId,
          submissionId,
          gateId: stages.result.value[0].gates[0].gateId,
          decision: { kind: "approve", comment: "read the result" },
          reviewAs: { kind: "user", confirmation: "confirmed by user fixture" },
        },
      });
      assert.equal(
        review.result.structuredContent?.value.submissionStatus,
        "pending",
        JSON.stringify(review),
      );
      const afterReview = await observed();
      const worker = issueWorker(afterReview.task.rev);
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
      assert.equal((await resolve(expectedAndonRev)).error.data.code, "BUSY");
      const attention = await invoke(token, "runtime.attention", {
        scope: [],
        page: { limit: 10, cursor: null },
      });
      assert.deepEqual(attention.result.items[0].executionIds, [executionId]);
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
        assert.equal((await resolve(expectedAndonRev)).error.data.code, "BUSY");
      }
      const verified = {
        ...finished,
        isolated: true,
        reusable: true,
        sideEffectsVerified: true,
      };
      await daemon.recordExecution(squadId, verified);
      const beforeDuplicate = await runtimeStatus();
      await daemon.recordExecution(squadId, verified);
      assert.deepEqual(await runtimeStatus(), beforeDuplicate);
      assert.equal(
        (await resolve(expectedAndonRev - 1)).error.data.code,
        "STALE",
      );
      const resumed = await assistantMcp("tools/call", {
        name: "task.resolveAndon",
        arguments: {
          squadId,
          generation,
          taskId,
          expectedAndonRev,
          reason: "verified",
        },
      });
      assert.equal(resumed.result.structuredContent.value.status, "active");
      const history = await invoke(token, "task.stage.submission.get", {
        taskId,
        stageId,
        submissionId,
      });
      assert.equal(history.result.value.status, "invalidated");
      assert.equal(history.result.value.reviews[0].outcome, "approved");
      const replacement = {
        ...execution,
        id: uuidV7(),
        dispatchId: uuidV7(),
        startedAt: Date.now(),
      };
      await daemon.recordExecution(squadId, replacement);
      const nextWorker = issueWorker((await observed()).task.rev, replacement);
      assert.equal((await note(worker, uuidV7())).httpStatus, 401);
      assert.deepEqual((await note(nextWorker, uuidV7())).result, {
        version: 2,
      });
    } finally {
      await daemon.stop();
    }
  });
});

function attached(host) {
  return {
    ...factories,
    createHost: () => ({
      start: async () => {},
      stop: async () => {},
      getEndpoint: () => host.getEndpoint(),
    }),
  };
}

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
    assert.equal(status.kernel?.implementation.version, "0.3.1-rc.1");
    const publisher = await openPrivatePublisher({
      home,
      homeId,
      factories: attached(host),
      initialize: true,
      report,
    });
    await fn(host, publisher);
  } finally {
    await host.stop();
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

async function crashingWriter(home, endpoint) {
  const owner = await acquireHome(home);
  const publisher = await openPrivatePublisher({
    home,
    homeId,
    initialize: false,
    report,
    factories: {
      ...factories,
      createHost: () => ({
        start: async () => {},
        stop: async () => {},
        getEndpoint: () => endpoint,
      }),
    },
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

if (process.argv[2] === "--crash-writer") {
  await crashingWriter(process.argv[3], process.argv[4]);
} else {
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
            assert.notEqual(
              (await client.content.probe({ cids: [initial.cid] })).states[0],
              "complete",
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
            assert.deepEqual(await client.content.snapshot(), shared);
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
                home,
                homeId,
                initialize: false,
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
          assert.deepEqual(await client.content.snapshot(), shared);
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
    "H5: reconnect and prepared writes reject lost private route or changed endpoint",
    { timeout: 100_000 },
    () =>
      fixture((home, stateDir) =>
        fixedHost(home, stateDir, async (host, publisher) => {
          const ipc = factories.createClient(stateDir);
          const shared = await ipc.content.snapshot();
          const local = attached(host);
          let routeLost = false;
          const route = ipc.localContent.private;
          const client = {
            endpoint: ipc.endpoint,
            localContent: {
              private: {
                ...route,
                createTemporaryRoot(input) {
                  if (routeLost)
                    throw new Error("synthetic private route loss");
                  return route.createTemporaryRoot(input);
                },
              },
            },
          };
          const open = () =>
            openPrivatePublisher({
              home,
              homeId,
              initialize: false,
              report,
              factories: { ...local, createClient: () => client },
            });
          const draft = await publisher.draft(null);
          const candidate = await draft.candidate();
          try {
            for (const [mode, scope] of [
              ["route", "one"],
              ["endpoint", "two"],
            ]) {
              const loseBinding = () => {
                if (mode === "route") routeLost = true;
                else client.endpoint = "https://127.0.0.1";
              };
              const restoreBinding = () => {
                routeLost = false;
                client.endpoint = ipc.endpoint;
              };
              loseBinding();
              await assert.rejects(open(), { code: "UNAVAILABLE" });
              restoreBinding();
              const bound = await open();
              const before = await publisher.pair(scope);
              let sends = 0;
              const journal = openPublication({
                home,
                homeId,
                initialize: mode === "route",
                report,
                host: {
                  ...bound,
                  async token(value) {
                    const token = await bound.token(value);
                    loseBinding();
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
                    key: scope,
                    scope,
                    async build() {
                      return { candidate, generation: uuidV7(), result: null };
                    },
                  }),
                  { code: "UNAVAILABLE" },
                );
                assert.equal(sends, 0);
                assert.deepEqual(await publisher.pair(scope), before);
                assert.equal((await publisher.pins(scope)).length, 1);
                restoreBinding();
                await journal.recover();
                assert.equal(journal.blocked(scope), true);
                assert.deepEqual(await publisher.pair(scope), before);
              } finally {
                restoreBinding();
                await journal.close();
                await bound.stop();
              }
            }
            assert.deepEqual(await ipc.content.snapshot(), shared);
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
          fixedHost(home, stateDir, async (host, publisher) => {
            const child = fork(fileURLToPath(import.meta.url), [
              "--crash-writer",
              home,
              host.getEndpoint(),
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
            const published = await publisher.pair(write.scope);
            const ipc = factories.createClient(stateDir);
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
            }
          }),
        ),
    );
  }
}
