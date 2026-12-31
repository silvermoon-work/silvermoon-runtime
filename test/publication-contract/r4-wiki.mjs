import assert from "node:assert/strict";
import { join, sep } from "node:path";
import { uuidV7 } from "../../packages/runtime-daemon/dist/gateway.js";
import { TaskCore } from "./r4-access.mjs";
import { lightCase } from "./r4-runtime.mjs";

const fields = [
  ["count", "number", [], 0],
  ["present", "flag", [], true],
  ["text", "string", [], ""],
  ["choice", "enum", ["accepted", "alternative"], "accepted"],
  ["date", "date", [], "2024-02-29"],
];
const page = { limit: 20, cursor: null };
const latest = { kind: "latest" };

export async function wikiTags() {
  const methods = [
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
  ];
  let allowedCid;
  let allowed = true;
  let authorizations = 0;
  let imports = 0;
  let drafts = 0;
  let revokeAtPin = false;
  let fault;
  let interrupted = false;
  await lightCase(
    {
      config: {
        core: { abiVersion: "0.2.0", SilvermoonCore: TaskCore },
        authorizeSource(_call, source, fixed) {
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
      wrapHost(host) {
        return {
          ...host,
          async protect(...args) {
            const value = await host.protect(...args);
            if (revokeAtPin) allowed = false;
            return value;
          },
          async importSource(...args) {
            imports++;
            return host.importSource(...args);
          },
          async draft(base) {
            drafts++;
            const draft = await host.draft(base);
            const { client } = draft;
            let uploads = 0;
            return {
              ...draft,
              client: {
                ...client,
                async uploadFile(body) {
                  if (fault === "tag" && ++uploads === 2) {
                    interrupted = true;
                    throw new Error("test: interrupted tag migration");
                  }
                  return client.uploadFile(body);
                },
                content: {
                  ...client.content,
                  async commit(input) {
                    const paths = input.changes.map(({ path }) => path);
                    if (fault !== "ack" || !paths.includes("/wiki/c/d"))
                      return client.content.commit(input);
                    assert.ok(paths.includes("/wiki/a/b"));
                    assert.ok(paths.includes("/tags/count.json"));
                    await client.content.commit(input);
                    interrupted = true;
                    throw new Error("test: lost draft acknowledgement");
                  },
                },
              },
            };
          },
        };
      },
    },
    async ({ root, host, home, clock, create, issue, call }) => {
      const body = await root.uploadFile(Buffer.from("document"));
      allowedCid = body.cid;
      const sourcePath = "/fixture-readable";
      await root.content.commit({
        changes: [
          {
            path: sourcePath,
            kind: "bind",
            expect: { kind: "absent" },
            cid: body.cid,
          },
        ],
        expectedHead: null,
      });
      const { squadId, generation } = await create("wiki");
      const grant = issue([squadId], methods);
      const send = (method, params, id) =>
        call(grant, method, { squadId, ...params }, id);
      async function read(method, params) {
        const reply = await send(method, params);
        assert.ok(reply.result, JSON.stringify(reply));
        return reply.result;
      }
      const list = (snapshot = latest, path = "") =>
        read("wiki.list", {
          snapshot,
          path,
          recursive: true,
          filter: [],
          page,
        });
      const ref = { kind: "cid", cid: body.cid };
      const putId = uuidV7(clock.now());
      const put = () =>
        send(
          "wiki.put",
          {
            generation,
            path: "a/b/doc",
            source: { kind: "ipab", path: sourcePath },
            expectedRef: null,
          },
          putId,
        );
      const published = await put();
      assert.ok(published.result, JSON.stringify(published));
      const replacement = await root.uploadFile(
        Buffer.from("replacement source"),
      );
      const priorImports = imports;
      const denied = await send("wiki.put", {
        generation,
        path: "denied",
        expectedRef: null,
        source: { kind: "cid", cid: replacement.cid },
      });
      assert.equal(denied.error?.data?.code, "FORBIDDEN");
      assert.equal(imports, priorImports);
      await root.content.commit({
        expectedHead: null,
        changes: [
          {
            path: sourcePath,
            kind: "bind",
            expect: { kind: "equal", cid: body.cid },
            cid: replacement.cid,
          },
        ],
      });
      const sampled = authorizations;
      assert.deepEqual(await put(), published);
      assert.equal(authorizations, sampled);
      await read("wiki.put", {
        generation,
        path: "a/bc/doc",
        source: ref,
        expectedRef: null,
      });
      const listed = await list();
      const source = listed.value.items.find(({ path }) => path === "a/b");
      assert.ok(source);
      const putOp = (path, source) => ({
        method: "wiki.put",
        params: { path, source, expectedRef: null },
      });
      const write = (operations) => ({
        mode: { kind: "write", generation },
        operations,
      });
      const priorPair = await host.pair(squadId);
      const missing = await send(
        "batch",
        write([
          putOp("not-published", ref),
          putOp("missing", { kind: "ipab", path: "/fixture-missing" }),
        ]),
      );
      assert.deepEqual(missing.error?.data?.details, {
        index: 1,
        code: "NOT_FOUND",
      });
      revokeAtPin = true;
      try {
        const revoked = await send(
          "batch",
          write([putOp("not-published", ref)]),
        );
        assert.equal(revoked.error?.data?.code, "FORBIDDEN");
      } finally {
        revokeAtPin = false;
        allowed = true;
      }
      assert.deepEqual(await host.pair(squadId), priorPair);
      assert.deepEqual((await list()).value, listed.value);
      const target = { kind: "wiki", path: "a/b/doc" };
      await read(
        "batch",
        write(
          fields.flatMap(([tagId, type, options, value]) => [
            {
              method: "tag.create",
              params: { tagId, type, description: "", options },
            },
            { method: "tag.set", params: { tagId, target, value } },
          ]),
        ),
      );
      const tagReads = fields.map(([tagId]) => ({ tagId, filter: [], page }));
      const readTags = () =>
        Promise.all(tagReads.map((params) => read("tag.get", params)));
      const before = await readTags();
      const move = { fromPath: "a/b", toPath: "c/d", expectedRef: source.ref };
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
        const rejected = await send("wiki.move", {
          generation,
          ...move,
          ...changes,
        });
        assert.ok(
          rejected.error?.data?.code === code ||
            (code === "INVALID_ARGUMENT" && rejected.error?.code === -32602),
          JSON.stringify(rejected),
        );
      }
      assert.deepEqual(await readTags(), before);
      const batch = write([
        { method: "wiki.move", params: move },
        ...tagReads.map((params) => ({ method: "tag.get", params })),
      ]);
      const beforeMove = await list();
      const pair = await host.pair(squadId);
      for (const injection of ["tag", "ack"]) {
        interrupted = false;
        fault = injection;
        const failed = await send("batch", batch);
        fault = undefined;
        assert.equal(interrupted, true, injection);
        assert.equal(failed.error?.data?.code, "UNAVAILABLE");
        assert.deepEqual(await readTags(), before);
        assert.deepEqual((await list()).value, beforeMove.value);
        assert.deepEqual(await host.pair(squadId), pair);
      }
      const changed = await read("batch", batch);
      for (const [index, [, , , value]] of fields.entries())
        assert.deepEqual(changed.results[index + 1].bindings.items, [
          { target: { kind: "wiki", path: "c/d/doc" }, value },
        ]);
      const after = await list();
      assert.equal(after.bundleCid, changed.bundleCid);
      const paths = after.value.items.map(({ path }) => path);
      assert.ok(paths.includes("a/bc/doc"));
      assert.ok(paths.includes("c/d/doc"));
      assert.ok(!paths.includes("a/b/doc"));
      assert.equal(
        await host.resolve("/wiki/c/d/doc", changed.bundleCid),
        body.cid,
      );
      await read("wiki.remove", {
        generation,
        path: "c/d",
        expectedRef: after.value.items.find(({ path }) => path === "c/d").ref,
      });
      for (const tag of await readTags())
        assert.deepEqual(tag.value.bindings.items, []);
      await read("wiki.put", {
        generation,
        path: "c/d/doc",
        source: ref,
        expectedRef: null,
      });
      for (const tag of await readTags())
        assert.deepEqual(tag.value.bindings.items, []);
      const snapshot = { kind: "fixed", bundleCid: changed.bundleCid };
      assert.deepEqual(
        (await list(snapshot, "c/d")).value.items.map(({ path }) => path),
        ["c/d/doc"],
      );
      const beforeRead = drafts;
      const fixed = await read("batch", {
        mode: { kind: "read", snapshot },
        operations: [{ method: "tag.get", params: tagReads[0] }],
      });
      assert.deepEqual(fixed.results, [changed.results[1]]);
      assert.equal(drafts, beforeRead);
      const tagged = { kind: "wiki", path: "a/bc/doc" };
      const roundTrip = await read(
        "batch",
        write(
          fields.flatMap(([tagId, , , value], index) => [
            { method: "tag.set", params: { tagId, value, target: tagged } },
            { method: "tag.get", params: tagReads[index] },
          ]),
        ),
      );
      for (const [index, [, , , value]] of fields.entries())
        assert.deepEqual(roundTrip.results[index * 2 + 1].bindings.items, [
          { target: tagged, value },
        ]);
      for (const [method, params] of [
        ["tag.set", { tagId: "date", value: "2023-02-29", target: tagged }],
        [
          "tag.update",
          {
            tagId: "choice",
            changes: [{ field: "options", value: ["alternative"] }],
          },
        ],
      ]) {
        const reply = await send(method, { generation, ...params });
        assert.equal(reply.error?.data?.code, "INVALID_ARGUMENT");
      }
      const choice = await read("tag.get", tagReads[3]);
      assert.equal(choice.bundleCid, roundTrip.bundleCid);
      assert.deepEqual(choice.value.bindings.items, [
        { target: tagged, value: "accepted" },
      ]);
      const unset = { generation, tagId: "choice", target: tagged };
      const cleared = await read("tag.unset", unset);
      assert.equal(
        (await read("tag.unset", unset)).bundleCid,
        cleared.bundleCid,
      );

      const taskId = "workspace-fixture";
      const caller = join(home, "caller");
      const workspace = [caller, "missing", "..", "new-workspace"].join(sep);
      const outside = join(caller, "new-workspace");
      const readWorkspace = async () => {
        const { root } = await host.pair(squadId);
        const core = new TaskCore({ root: host.reader(root) });
        return (await core.query({ type: "task.get", taskId })).workspace;
      };
      await read("task.create", {
        generation,
        identity: { kind: "specified", taskId },
        title: "Caller workspace",
        description: "",
        priority: "normal",
        workspace,
        plan: { kind: "none" },
        activate: false,
      });
      assert.equal(await readWorkspace(), workspace);
      await read("task.setWorkspace", {
        generation,
        taskId,
        workspace: outside,
      });
      assert.equal(await readWorkspace(), outside);
    },
  );
}
