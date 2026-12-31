import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import { uuidV7 } from "../../packages/runtime-daemon/dist/gateway.js";
import { sendEvents } from "../../packages/runtime-daemon/dist/streams.js";
import { memoryRoot } from "./memory.mjs";
import { TaskCore } from "./r4-access.mjs";
import { managedMemoryPublisher } from "./r4-memory.mjs";
import { FixtureCore, lightCase, openLightRuntime } from "./r4-runtime.mjs";

class BatchCore extends FixtureCore {
  async query(query) {
    const manifest = await super.query({ type: "squad.get" });
    if (query.type === "task.list") {
      assert.deepEqual(query, { type: "task.list" });
      return [];
    }
    if (query.type === "bulletin.list") {
      assert.deepEqual(query, { type: "bulletin.list" });
      return manifest.bulletins ?? [];
    }
    assert.deepEqual(query, { type: "squad.get" });
    return manifest;
  }

  async batch({ operations, expectedGeneration, actor }) {
    const manifest = await this.query({ type: "squad.get" });
    const bulletins = (manifest.bulletins ??= []);
    if (operations.every(({ kind }) => kind === "query")) {
      assert.equal(expectedGeneration, undefined);
      assert.equal(actor, undefined);
      return {
        answers: await Promise.all(
          operations.map(({ query }) => this.query(query)),
        ),
      };
    }
    assert.equal(expectedGeneration, manifest.generation);
    assert.deepEqual(actor, { kind: "assistant" });
    const answers = [];
    for (const [index, item] of operations.entries()) {
      if (item.kind === "query") {
        if (item.query.type === "bulletin.list") {
          assert.deepEqual(item.query, { type: "bulletin.list" });
          answers.push(structuredClone(bulletins));
        } else {
          assert.deepEqual(item.query, { type: "squad.get" });
          answers.push({ ...manifest });
        }
        continue;
      }
      assert.equal(item.kind, "apply");
      switch (item.action.type) {
        case "squad.setName":
          assert.deepEqual(item.action, {
            type: "squad.setName",
            name: item.action.name,
          });
          manifest.name = item.action.name;
          break;
        case "squad.setDescription":
          assert.deepEqual(item.action, {
            type: "squad.setDescription",
            description: item.action.description,
          });
          manifest.description = item.action.description;
          break;
        case "bulletin.remove":
          assert.deepEqual(item.action, {
            type: "bulletin.remove",
            bulletinId: "bul-999",
          });
          throw Object.assign(new Error("fixture bulletin is absent"), {
            code: "NOT_FOUND",
            index,
          });
        case "bulletin.post":
          assert.equal(typeof item.action.text, "string");
          bulletins.push({
            id: `bul-${bulletins.length + 1}`,
            text: item.action.text,
            atRev: manifest.rev + 1,
          });
          break;
        default:
          assert.fail(`unexpected Core action: ${item.action.type}`);
      }
      manifest.rev++;
    }
    const snapshot = await this.root.content.snapshot();
    const { cid } = await this.root.uploadFile(
      Buffer.from(JSON.stringify(manifest)),
    );
    await this.root.content.commit({
      expectedHead: snapshot.headCid,
      changes: [
        { path: "/squad.json", kind: "bind", cid, expect: { kind: "any" } },
      ],
    });
    return { answers };
  }
}

export async function versionRollback() {
  let allowed = false;
  let drafts = 0;
  await lightCase(
    {
      config: {
        authorizeRollback: () => allowed,
        core: { abiVersion: "0.2.0", SilvermoonCore: BatchCore },
      },
      wrapHost: (host) => ({
        ...host,
        draft(base) {
          drafts++;
          return host.draft(base);
        },
      }),
    },
    async ({ call, clock, create, host, issue, rollback }) => {
      const { squadId, generation } = await create("before");
      const initial = await host.pair(squadId);
      const grant = issue(
        [squadId],
        ["squad.get", "squad.setName", "policy.put", "policy.get"],
      );
      const request = (method, params) =>
        call(grant, method, { squadId, ...params });
      assert.deepEqual(
        (await request("squad.setName", { generation, name: "after" })).result,
        { generation, rev: 1 },
      );
      const renamed = await host.pair(squadId);
      const beforeLocal = drafts;
      assert.deepEqual((await request("squad.get")).result, {
        id: squadId,
        generation,
        rev: 1,
        name: "after",
        description: "",
      });
      const policy = {
        concurrency: 2,
        defaultBinding: null,
        roleBindings: {},
      };
      assert.deepEqual(
        (await request("policy.put", { expectedVersion: 0, ...policy })).result,
        { version: 1, ...policy },
      );
      assert.deepEqual((await request("policy.get")).result, {
        version: 1,
        ...policy,
      });
      assert.deepEqual(await host.pair(squadId), renamed);
      assert.equal(drafts, beforeLocal);

      const intent = {
        id: uuidV7(clock.now()),
        scope: squadId,
        generation,
        target: initial.root,
      };
      let isolated = 0;
      const isolate = async (scope) => {
        assert.equal(scope, squadId);
        isolated++;
      };
      await assert.rejects(rollback(intent, isolate), { code: "FORBIDDEN" });
      assert.equal(isolated, 0);
      assert.deepEqual(await host.pair(squadId), renamed);
      allowed = true;
      const result = await rollback(intent, isolate);
      assert.equal(isolated, 1);
      assert.notEqual(result.generation, generation);
      assert.equal((await host.pair(squadId)).root, result.bundleCid);
      assert.deepEqual((await request("squad.get")).result, {
        id: squadId,
        generation: result.generation,
        rev: 0,
        name: "before",
        description: "",
      });
      const nextWrite = await request("squad.setName", {
        generation: result.generation,
        name: "after rollback",
      });
      assert.deepEqual(nextWrite.result, {
        generation: result.generation,
        rev: 1,
      });
      assert.deepEqual((await request("policy.get")).result, {
        version: 1,
        ...policy,
      });
    },
  );
}

export async function attachmentReplay() {
  let fixtureCid;
  let attachmentBuilds = 0;
  class AttachmentCore extends TaskCore {
    async batch(input) {
      if (
        input.operations.some(
          (item) => item.action?.type === "task.stage.setContract",
        )
      )
        attachmentBuilds++;
      return super.batch(input);
    }
  }
  await lightCase(
    {
      config: {
        core: { abiVersion: "0.2.0", SilvermoonCore: AttachmentCore },
        authorizeSource: (_call, source, fixed) =>
          source.kind === "ipab" &&
          source.path === "/fixture" &&
          (!fixed || fixed.cid === fixtureCid),
      },
    },
    async ({ call, clock, create, host, issue, root }) => {
      const { squadId, generation } = await create("attachment");
      const grant = issue(
        [squadId],
        ["task.create", "task.stage.setContract", "wiki.put"],
      );
      const send = (method, params, id) =>
        call(grant, method, { squadId, generation, ...params }, id);
      const taskId = "fixture-task";
      const stageId = "impl";
      const created = await send("task.create", {
        identity: { kind: "specified", taskId },
        title: "Attachment fixture",
        description: "",
        priority: "normal",
        workspace: "",
        plan: {
          kind: "inline",
          stages: [
            {
              stageId,
              proposer: "dev",
              contract: { text: "", attachments: [] },
              gates: [],
            },
          ],
        },
        activate: false,
      });
      assert.ok(created.result, JSON.stringify(created));
      const source = { kind: "ipab", path: "/fixture" };
      ({ cid: fixtureCid } = await root.uploadFile(
        Buffer.from("fixture input"),
      ));
      await root.content.commit({
        expectedHead: null,
        changes: [
          {
            path: source.path,
            kind: "bind",
            cid: fixtureCid,
            expect: { kind: "absent" },
          },
        ],
      });
      const id = uuidV7(clock.now());
      const setContract = () =>
        send(
          "task.stage.setContract",
          {
            taskId,
            stageId,
            contract: { text: "", attachments: [source] },
          },
          id,
        );
      const original = await setContract();
      assert.deepEqual(
        original.result,
        {
          generation,
          rev: created.result.rev + 1,
        },
        JSON.stringify(original),
      );
      const wiki = await send("wiki.put", {
        path: "fixture",
        expectedRef: null,
        source,
      });
      assert.ok(wiki.result, JSON.stringify(wiki));
      await root.content.commit({
        expectedHead: null,
        changes: [
          {
            path: source.path,
            kind: "remove",
            expect: { kind: "equal", cid: fixtureCid },
          },
        ],
      });
      const beforeReplay = await host.pair(squadId);
      assert.deepEqual(await setContract(), original);
      assert.equal(attachmentBuilds, 1);
      assert.deepEqual(await host.pair(squadId), beforeReplay);
    },
  );
}

export async function positionalBatch() {
  const home = await mkdtemp(join(tmpdir(), "sm-r4-batch-"));
  const timestamp = Date.now();
  const clock = { now: () => timestamp };
  const host = managedMemoryPublisher(memoryRoot(clock));
  const reports = [];
  let runtime;
  try {
    runtime = await openLightRuntime({
      home,
      clock,
      openHost: async () => host,
      report: (code) => reports.push(code),
      config: {
        initialize: true,
        core: { abiVersion: "0.2.0", SilvermoonCore: BatchCore },
      },
    });
    const issue = (squadIds, methods, principalId = "application-fixture") =>
      runtime.grants.issue({
        actor: "Assistant",
        principalId,
        squadIds,
        methods,
        expiresAt: timestamp + 60_000,
      }).grant;
    const created = await runtime.call(
      issue([], ["squad.create"]),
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
    const methods = [
      "squad.get",
      "squad.setName",
      "squad.setDescription",
      "batch",
      "bulletin.remove",
      "bulletin.post",
      "bulletin.list",
      "policy.put",
      "runtime.status",
      "runtime.subscribe",
    ];
    const grant = issue([squadId], methods);
    const request = (method, params, active = grant) =>
      runtime.call(active, method, { squadId, ...params });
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
    assert.deepEqual(mixed.result.results, [
      { id: squadId, name: "before", description: "" },
      null,
      null,
      { id: squadId, name: "after", description: "Core description" },
    ]);
    const after = await host.pair(squadId);
    const denied = await request(
      "batch",
      { mode, operations: [read, rename] },
      issue([squadId], ["batch", "squad.get"]),
    );
    assert.equal(denied.error?.data?.code, "FORBIDDEN");
    assert.equal(denied.error?.data?.details?.index, 1);
    assert.deepEqual(await host.pair(squadId), after);
    const rejected = await request("batch", {
      mode,
      operations: [
        { ...rename, params: { name: "must not publish" } },
        { method: "bulletin.remove", params: { bulletinId: "bul-999" } },
      ],
    });
    assert.equal(rejected.error?.data?.code, "NOT_FOUND");
    assert.equal(rejected.error?.data?.details?.index, 1);
    const latest = await request("squad.get", {});
    assert.equal(latest.result.name, "after");
    assert.equal(latest.result.rev, mixed.result.rev);
    assert.deepEqual(await host.pair(squadId), after);
    assert.deepEqual(await host.pins(squadId), []);
    const expired = await runtime.call(
      grant,
      "squad.setName",
      {
        squadId,
        generation,
        name: "expired",
      },
      uuidV7(timestamp - 172_800_000),
    );
    assert.equal(expired.error?.data?.code, "REQUEST_EXPIRED");
    const policy = {
      expectedVersion: 0,
      concurrency: 3,
      defaultBinding: null,
      roleBindings: {},
    };
    assert.ok(
      (await request("policy.put", { ...policy, concurrency: 2 })).result,
    );
    const staleId = uuidV7(timestamp);
    const stalePolicy = () =>
      runtime.call(grant, "policy.put", { squadId, ...policy }, staleId);
    const stale = await stalePolicy();
    assert.deepEqual(stale.error?.data?.details, {
      version: 1,
      reason: "policy-version",
    });
    assert.deepEqual(await stalePolicy(), stale);
    for (const text of ["first", "second"])
      assert.ok((await request("bulletin.post", { generation, text })).result);
    const list = (cursor, reader = grant) =>
      request("bulletin.list", { page: { limit: 1, cursor } }, reader);
    const first = (await list(null)).result.value;
    assert.equal(first.items[0].text, "first");
    assert.equal((await list(first.next)).result.value.items[0].text, "second");
    assert.equal(
      (
        await list(
          first.next,
          issue([squadId], ["bulletin.list"], "another-reader"),
        )
      ).error?.data?.code,
      "CURSOR_STALE",
    );
    const pair = await host.pair(squadId);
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
    assert.deepEqual(truncated.error?.data?.details, {
      index: 1,
      code: "INVALID_ARGUMENT",
    });
    assert.equal((await request("squad.get", {})).result.name, "after");
    assert.deepEqual(await host.pair(squadId), pair);
    assert.ok(
      (await request("squad.setName", { generation, name: "cursor update" }))
        .result,
    );
    assert.equal((await list(first.next)).error?.data?.code, "CURSOR_STALE");
    const checked = checkRequest({
      jsonrpc: "2.0",
      id: uuidV7(timestamp),
      method: "runtime.subscribe",
      params: { squadId },
    });
    assert.ok(checked.ok, JSON.stringify(checked));
    const open = () =>
      runtime.gateway.watch(checked.value, grant, grant.signal);
    const snapshot = (await request("runtime.status", { scope: [] })).result
      .version;
    const stream = await open();
    const events = [];
    const stop = stream.listen((event) => events.push(event));
    try {
      assert.deepEqual(await stream.current(), [
        { event: "bundle", data: { cid: snapshot.bundleCid } },
        { event: "runtime", data: { runtimeId: snapshot.runtimeId, rev: 1 } },
      ]);
      assert.ok(
        (await request("policy.put", { ...policy, expectedVersion: 1 })).result,
      );
      assert.deepEqual(events, [
        { event: "runtime", data: { runtimeId: snapshot.runtimeId, rev: 2 } },
      ]);
      assert.ok(
        (
          await request("squad.setName", {
            generation,
            name: "subscriber update",
          })
        ).result,
      );
      const current = (await request("runtime.status", { scope: [] })).result
        .version;
      assert.notEqual(current.bundleCid, snapshot.bundleCid);
      await stream.current();
      assert.deepEqual(events.slice(1), [
        { event: "bundle", data: { cid: current.bundleCid } },
      ]);
      assert.deepEqual(await (await open()).current(), [
        { event: "bundle", data: { cid: current.bundleCid } },
        { event: "runtime", data: { runtimeId: snapshot.runtimeId, rev: 2 } },
      ]);
    } finally {
      stop();
    }
    const observer = runtime.grants.issue({
      actor: "Observer",
      principalId: "subscription-observer",
      squadIds: [squadId],
      methods: ["runtime.subscribe", "runtime.status"],
      expiresAt: timestamp + 60_000,
    }).grant;
    const source = await runtime.gateway.watch(
      checked.value,
      observer,
      observer.signal,
    );
    const initial = await source.current();
    const unrelated = [];
    const stopUnrelated = source.listen((event) => unrelated.push(event));
    try {
      const other = await runtime.call(
        issue([], ["squad.create"]),
        "squad.create",
        { name: "unrelated", description: "" },
      );
      assert.ok(other.result, JSON.stringify(other));
      assert.deepEqual(await source.current(), initial);
      assert.deepEqual(unrelated, []);
    } finally {
      stopUnrelated();
    }

    const ready = Promise.withResolvers();
    const frames = [];
    let status;
    let detached = false;
    const sent = sendEvents(
      {
        writeHead(code) {
          status = code;
        },
        flushHeaders() {},
        write(frame) {
          frames.push(frame);
          if (frames.length === 2) ready.resolve();
          return true;
        },
      },
      checked.value,
      {
        current: () => source.current(),
        listen(notify) {
          const off = source.listen(notify);
          return () => {
            detached = true;
            off();
          };
        },
      },
      observer.signal,
    );
    const closed = assert.rejects(
      sent,
      (error) => observer.signal.aborted && error === observer.signal.reason,
    );
    try {
      await Promise.race([ready.promise, sent]);
      assert.equal(status, 200);
      assert.deepEqual(
        frames,
        initial.map(
          ({ event, data }) =>
            `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`,
        ),
      );
      runtime.grants.revoke(observer.id);
      assert.ok(
        (await request("squad.setName", { generation, name: "after revoke" }))
          .result,
      );
      await closed;
      assert.equal(detached, true);
      assert.equal(frames.length, 2);
    } finally {
      if (!observer.signal.aborted) runtime.grants.revoke(observer.id);
      await closed;
    }
    assert.deepEqual(reports, []);
  } finally {
    try {
      await runtime?.close();
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  }
}
