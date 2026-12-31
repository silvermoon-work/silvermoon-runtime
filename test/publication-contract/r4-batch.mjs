import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { memoryRoot } from "./memory.mjs";
import { managedMemoryPublisher } from "./r4-memory.mjs";
import { FixtureCore, openLightRuntime } from "./r4-runtime.mjs";

class BatchCore extends FixtureCore {
  async batch({ operations, expectedGeneration, actor }) {
    const manifest = await this.query({ type: "squad.get" });
    assert.equal(expectedGeneration, manifest.generation);
    assert.deepEqual(actor, { kind: "assistant" });
    const answers = [];
    for (const [index, item] of operations.entries()) {
      if (item.kind === "query") {
        assert.deepEqual(item.query, { type: "squad.get" });
        answers.push({ ...manifest });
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
    const issue = (squadIds, methods) =>
      runtime.grants.issue({
        actor: "Assistant",
        principalId: "application-fixture",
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
    assert.deepEqual(reports, []);
  } finally {
    try {
      await runtime?.close();
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  }
}
