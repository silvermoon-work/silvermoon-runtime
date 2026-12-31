import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { run } from "../../packages/silvermoon-cli/dist/run.js";
import { readInput } from "../../packages/silvermoon-cli/dist/inputs.js";
import { emptyDirectoryCar } from "../../packages/runtime-daemon/dist/private-publisher.js";
import { memoryRoot } from "./memory.mjs";
import { managedMemoryPublisher } from "./r4-memory.mjs";
import { openLightRuntime } from "./r4-runtime.mjs";

export async function smallPreset(home) {
  const dir = join(home, "small");
  const entries = [
    {
      key: "role:author",
      kind: "role",
      id: "author",
      title: "Author",
      description: "",
      promptPath: "prompt.md",
      skills: [],
    },
    {
      key: "checker:quality",
      kind: "checker",
      id: "quality",
      title: "quality",
      entry: "check.wasm",
      parameters: [],
    },
    {
      key: "template:workflow",
      kind: "template",
      id: "workflow",
      title: "Workflow",
      stages: [
        {
          stageId: "qa",
          proposer: "role:author",
          contract: { text: "", attachments: ["attachment.md"] },
          gates: [{ kind: "check", checker: "checker:quality", params: {} }],
        },
      ],
    },
    {
      key: "wiki:readme.md",
      kind: "wiki",
      path: "readme.md",
      document: "document",
    },
  ];
  const files = [
    ["prompt.md", Buffer.from("go")],
    ["check.wasm", Buffer.from("0061736d01000000", "hex")],
    ["attachment.md", Buffer.from("fixed attachment\n")],
    ["document", Buffer.from("ok")],
  ];
  for (const [index, [path, bytes]] of files.entries()) {
    const entry = join(dir, "entries", String(index));
    await mkdir(entry, { recursive: true });
    await writeFile(join(entry, path), bytes);
    entries[index].files = [{ path, size: bytes.length }];
  }
  await writeFile(
    join(dir, "manifest.json"),
    JSON.stringify({ format: 1, entries }),
  );
  return dir;
}

export async function presetFault(kind, machine) {
  const home = await mkdtemp(join(tmpdir(), "sm-r4-cli-"));
  const timestamp = Date.now();
  const clock = { now: () => timestamp };
  const root = memoryRoot(clock);
  const host = managedMemoryPublisher(root);
  const reports = [];
  const staged = [];
  const calls = [];
  const batchIds = new Set();
  let runtime;
  let released = 0;
  let publications = 0;
  let squadId;
  const cidByLease = new Map();
  try {
    runtime = await openLightRuntime({
      home,
      clock,
      report: (code) => reports.push(code),
      openHost: async () => ({
        ...host,
        async publish(scope, before, after) {
          const committed = await host.publish(scope, before, after);
          const target =
            kind === "create-ack"
              ? before.root === null
              : kind === "batch-ack" &&
                scope === squadId &&
                before.root !== null;
          if (committed && target) {
            publications++;
            throw new Error("test: lost preset publication acknowledgement");
          }
          return committed;
        },
      }),
      config: {
        initialize: true,
        authorizeSource(call, source, fixed) {
          if (!fixed && call.request.method === "batch") {
            squadId = call.request.params.squadId;
            batchIds.add(call.request.id);
            if (kind === "reject") return false;
          }
          return (
            source.kind === "cid" && cidByLease.get(source.cid) === call.grant
          );
        },
      },
    });
    const from = await smallPreset(home);
    const issue = (squadIds, bootstrap = false) =>
      runtime.grants.issue({
        actor: "Assistant",
        principalId: "preset-client",
        squadIds,
        methods: [
          "squad.create",
          "batch",
          "role.put",
          "checker.put",
          "template.put",
          "wiki.put",
          "role.list",
        ],
        ...(bootstrap ? { allowPresetBootstrap: true } : {}),
        expiresAt: clock.now() + 120_000,
      }).grant;
    const grant = issue([], true);
    const source = {
      async upload(kind, files) {
        const { cid: seed } = await root.uploadCar(emptyDirectoryCar());
        const draft = await root.createTemporaryRoot({
          cid: seed,
          ttlMs: 300_000,
        });
        staged.push(draft);
        const changes = [];
        for (const [path, bytes] of files) {
          const { cid } = await draft.client.uploadFile(bytes);
          changes.push({
            path: `/${path}`,
            kind: "bind",
            cid,
            expect: { kind: "absent" },
          });
        }
        const cid =
          kind === "wiki"
            ? changes[0].cid
            : (
                await draft.client.content.commit({
                  changes,
                  expectedHead: seed,
                })
              ).headCid;
        cidByLease.set(cid, grant);
        return { kind: "cid", cid };
      },
      attachment() {
        assert.fail("import must not resolve export attachments");
      },
      async close(retain) {
        if (retain) return;
        for (const lease of staged) {
          await lease.release();
          released++;
        }
        cidByLease.clear();
      },
    };
    async function cli(argv, active, input = "") {
      let text = "";
      let diagnostic = "";
      const exit = await run(
        machine ? [...argv, "--json"] : argv,
        {},
        {
          stdin: Readable.from([Buffer.from(input)]),
          stdout: (part) => {
            text += part;
          },
          stderr: (part) => {
            diagnostic += part;
          },
        },
        active.signal,
        {
          read: readInput,
          openSource: () => source,
          connect: () => ({
            binding: { home, principal: active.principalId, dispatch: null },
            rpc(request, signal) {
              calls.push(request);
              return runtime.gateway.call(request, active, signal);
            },
            file: () => assert.fail("unexpected file request"),
            subscribe: () => assert.fail("unexpected subscription"),
          }),
        },
      );
      return { exit, text, diagnostic, ...(machine ? JSON.parse(text) : {}) };
    }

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
        from,
      ],
      grant,
      "PRIVATE_PRESET_FIXTURE",
    );
    assert.equal(
      result.exit,
      kind === "reject" ? 5 : 4,
      JSON.stringify(result),
    );
    const expectedCode = kind === "reject" ? "FORBIDDEN" : "COMMIT_UNKNOWN";
    assert.match(result.diagnostic, new RegExp(expectedCode));
    assert.match(
      result.diagnostic,
      new RegExp(`提交状态：${kind === "reject" ? "rejected" : "unknown"}`),
    );
    assert.ok(!JSON.stringify(result).includes("PRIVATE_PRESET_FIXTURE"));
    assert.ok(!result.diagnostic.includes(from));
    assert.equal(publications, kind === "reject" ? 0 : 1);
    assert.equal(staged.length, 4);
    assert.equal(released, kind === "reject" ? 4 : 0);
    assert.deepEqual(
      calls.map(({ method }) => method),
      kind === "create-ack" ? ["squad.create"] : ["squad.create", "batch"],
    );
    assert.deepEqual(calls[0].params, {
      name: `${kind}-${machine}`,
      description: "PRIVATE_PRESET_FIXTURE",
    });
    if (kind !== "create-ack") {
      assert.equal(calls[1].params.squadId, squadId);
      assert.deepEqual(
        calls[1].params.operations.map(({ method }) => method),
        ["role.put", "checker.put", "template.put", "wiki.put"],
      );
    }
    if (!machine) {
      assert.equal(result.text, "");
      if (kind === "create-ack") {
        assert.match(result.diagnostic, /方法：squad.create/);
        assert.match(result.diagnostic, /请求 ID：[0-9a-f-]{36}/);
        assert.match(result.diagnostic, /小队 ID 未知/);
        assert.equal(batchIds.size, 0);
      } else {
        assert.equal(batchIds.size, 1);
        assert.match(result.diagnostic, new RegExp(`请求 ID：${calls[1].id}`));
        assert.match(result.diagnostic, /建队请求 ID：[0-9a-f-]{36}/);
        assert.match(result.diagnostic, /方法：batch/);
        assert.match(result.diagnostic, new RegExp(`小队：${squadId}`));
        assert.match(
          result.diagnostic,
          kind === "reject" ? /已保留新建空队/ : /不要以新请求重放/,
        );
      }
    } else {
      assert.deepEqual(
        result.requests.map(({ method }) => method),
        calls.map(({ method }) => method),
      );
      assert.equal(result.data, null);
      assert.equal(result.error.id, result.requests.at(-1).id);
      assert.equal(result.error.code, expectedCode);
      assert.equal(
        result.error.commit,
        kind === "reject" ? "rejected" : "unknown",
      );
      if (kind === "create-ack") {
        assert.equal(result.squadId, null);
        assert.equal(result.error.preset?.squadId ?? null, null);
        assert.equal(batchIds.size, 0);
      } else {
        assert.deepEqual([...batchIds], [result.error.id]);
        assert.equal(result.error.preset.squadId, squadId);
        assert.equal(result.squadId, squadId);
        assert.equal(
          result.error.preset.retainedEmptySquad,
          kind === "reject" ? true : null,
        );
        if (kind === "reject") {
          const retained = await cli(
            ["role", "list", "--squad", squadId],
            issue([squadId]),
          );
          assert.equal(retained.exit, 0, JSON.stringify(retained));
          assert.deepEqual(retained.data.pages[0].value.items, []);
        }
      }
    }
    assert.deepEqual(reports, kind === "reject" ? [] : ["COMMIT_UNKNOWN"]);
  } finally {
    try {
      await runtime?.close();
    } finally {
      await Promise.all(staged.map((lease) => lease.release()));
      await rm(home, { recursive: true, force: true });
    }
  }
}
