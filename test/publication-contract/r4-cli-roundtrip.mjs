import assert from "node:assert/strict";
import {
  access,
  mkdir,
  readFile,
  readdir,
  rm,
  writeFile,
} from "node:fs/promises";
import { join } from "node:path";
import { Readable } from "node:stream";
import {
  HostError,
  readInput,
} from "../../packages/silvermoon-cli/dist/inputs.js";
import { run } from "../../packages/silvermoon-cli/dist/run.js";
import { TaskCore } from "./r4-access.mjs";
import { smallPreset } from "./r4-cli.mjs";
import { lightCase } from "./r4-runtime.mjs";

const smallSummary = { role: 1, checker: 1, template: 1, wiki: 1 };

class RoundtripCore extends TaskCore {
  answer(state, query) {
    if (query.type === "bulletin.list") return state.bulletins ?? [];
    return super.answer(state, query);
  }

  async batch(input) {
    if (input.operations[0]?.action?.type !== "bulletin.post")
      return super.batch(input);
    const [post, read, version] = input.operations;
    assert.equal(input.operations.length, 3);
    assert.deepEqual(read, { kind: "query", query: { type: "bulletin.list" } });
    assert.deepEqual(version, { kind: "query", query: { type: "squad.get" } });
    const state = await this.query({ type: "squad.get" });
    assert.equal(input.expectedGeneration, state.generation);
    assert.deepEqual(input.actor, { kind: "assistant" });
    const bulletins = (state.bulletins ??= []);
    bulletins.push({
      id: `bul-${bulletins.length + 1}`,
      text: post.action.text,
      atRev: ++state.rev,
    });
    const { cid } = await this.root.uploadFile(
      Buffer.from(JSON.stringify(state)),
    );
    await this.root.content.commit({
      expectedHead: (await this.root.content.snapshot()).headCid,
      changes: [
        { path: "/squad.json", kind: "bind", cid, expect: { kind: "any" } },
      ],
    });
    return { answers: [this.answer(state, read.query), state] };
  }
}

export function presetRoundtrip() {
  return roundtrip();
}

const officialRoles = ["arch", "dev", "ops", "pm", "qa", "ux"];

async function officialLayout(home) {
  const dir = join(home, "official-layout");
  await mkdir(join(dir, "migration-reference"), { recursive: true });
  const roles = [];
  for (const id of officialRoles) {
    const path = join(dir, "roles", id);
    const prompt = `Test prompt for ${id}\n`;
    await mkdir(path, { recursive: true });
    await writeFile(join(path, "prompt.md"), prompt);
    roles.push({
      key: `role:${id}`,
      kind: "role",
      id,
      title: id,
      description: "",
      promptPath: "prompt.md",
      skills: [],
      files: [{ path: "prompt.md", size: Buffer.byteLength(prompt) }],
    });
  }
  const templates = Array.from({ length: 7 }, (_, index) => {
    const id = `fixture-${index + 1}`;
    return {
      key: `template:${id}`,
      kind: "template",
      id,
      title: id,
      files: [],
      stages: [
        {
          stageId: "work",
          proposer: "role:dev",
          contract: { text: "Build", attachments: [] },
          gates: [],
        },
      ],
    };
  });
  await writeFile(
    join(dir, "manifest.json"),
    JSON.stringify({ format: 1, entries: [...roles, ...templates] }),
  );
  return dir;
}

export function officialLayoutRoundtrip() {
  return roundtrip(true);
}

async function roundtrip(official) {
  const leases = new Map();
  const checkerSources = new WeakMap();
  await lightCase(
    {
      config: {
        core: { abiVersion: "0.2.0", SilvermoonCore: RoundtripCore },
        authorizeSource: ({ grant, request }, source) =>
          source.kind === "cid" &&
          (leases.get(grant)?.some(({ cid }) => cid === source.cid) ||
            (request.method === "checker.put" &&
              checkerSources.get(grant) === source.cid)),
      },
    },
    async ({ home, host, issue, gateway }) => {
      const methods = [
        "squad.create",
        "squad.get",
        "batch",
        "role.put",
        "checker.put",
        "template.put",
        "wiki.put",
        "wiki.get",
        "wiki.list",
        "role.list",
        "role.get",
        "checker.list",
        "checker.get",
        "template.list",
        "template.get",
        "template.remove",
        "bulletin.post",
        "bulletin.list",
        "runtime.status",
        "runtime.attention",
        "runtime.subscribe",
        "task.create",
        "task.close",
        "task.list",
      ];
      let staging = 0;
      let released = 0;
      let failFile = false;
      let raceOut;
      let authorizedSnapshot;
      async function stage(draft, kind, files) {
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
        if (kind === "wiki") return changes[0].cid;
        return (
          await draft.client.content.commit({
            changes,
            expectedHead: await draft.candidate(),
          })
        ).headCid;
      }
      async function cli(
        argv,
        { ids = [], input = "", bridge = false, cancel, checkerSource } = {},
      ) {
        const grant = issue(ids, methods, {
          actor: "Assistant",
          ...(bridge && !ids.length ? { allowPresetBootstrap: true } : {}),
        });
        if (checkerSource) checkerSources.set(grant, checkerSource);
        const controller = new AbortController();
        const requests = [];
        const fileRequests = [];
        const attachments = [];
        let text = "";
        let diagnostic = "";
        let opened = 0;
        let closed = 0;
        let filesOpened = 0;
        let filesClosed = 0;
        const port = {
          async upload(kind, files) {
            const draft = await host.draft(null);
            const lease = { draft };
            if (!leases.has(grant)) leases.set(grant, []);
            leases.get(grant).push(lease);
            staging++;
            lease.cid = await stage(draft, kind, files);
            return { kind: "cid", cid: lease.cid };
          },
          async attachment({ squadId, bundleCid, templateRef, source, files }) {
            attachments.push({ squadId, bundleCid, templateRef, source });
            if (
              !grant.squadIds.includes(squadId) ||
              authorizedSnapshot?.squadId !== squadId ||
              authorizedSnapshot.bundleCid !== bundleCid ||
              authorizedSnapshot.templateRef !== templateRef
            )
              throw new HostError("SOURCE_REJECTED");
            const [scope, encodedId, cid] = templateRef
              .slice("template:".length)
              .split(".");
            assert.equal(scope, squadId);
            const id = Buffer.from(encodedId, "base64url").toString("utf8");
            const base = `/templates/${id}`;
            assert.equal(await host.resolve(base, bundleCid), cid);
            assert.equal(source.kind, "cid");
            const matching = [];
            for (const { kind, path } of files)
              if (
                kind === "file" &&
                (await host.resolve(`${base}/${path}`, bundleCid)) ===
                  source.cid
              )
                matching.push(path);
            assert.equal(matching.length, 1);
            return matching[0];
          },
          async close(retain) {
            assert.equal(retain, false);
            for (const { draft } of leases.get(grant) ?? []) {
              await draft.release();
              released++;
            }
            leases.delete(grant);
          },
        };
        const exit = await run(
          [...argv, "--json"],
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
          controller.signal,
          {
            read: readInput,
            ...(bridge ? { openSource: () => port } : {}),
            connect: () => ({
              binding: { home, principal: grant.principalId, dispatch: null },
              async rpc(request, signal) {
                requests.push(request);
                if (cancel && opened) controller.abort("SIGINT");
                return gateway.call(request, grant, signal);
              },
              async file(request, signal) {
                fileRequests.push(request);
                let file;
                try {
                  file = await gateway.file(request, grant, signal);
                } catch (error) {
                  return {
                    kind: "rpc",
                    response: gateway.failure(request, error),
                  };
                }
                const { metadata, chunks, close } = file;
                filesOpened++;
                return {
                  kind: "file",
                  meta: metadata,
                  bytes:
                    failFile || raceOut
                      ? (async function* () {
                          for await (const chunk of chunks) {
                            yield chunk;
                            if (failFile)
                              throw new Error(
                                "test: export file stream interrupted",
                              );
                          }
                          if (raceOut) {
                            await mkdir(raceOut);
                            await writeFile(
                              join(raceOut, "sentinel"),
                              "external",
                            );
                          }
                        })()
                      : chunks,
                  async close() {
                    await close();
                    filesClosed++;
                  },
                };
              },
              async subscribe(request, signal) {
                const feed = await gateway.watch(request, grant, signal);
                opened++;
                return {
                  kind: "sse",
                  events: (async function* () {
                    yield* await feed.current();
                    if (!signal.aborted)
                      await new Promise((resolve) =>
                        signal.addEventListener("abort", resolve, {
                          once: true,
                        }),
                      );
                  })(),
                  close() {
                    closed++;
                  },
                };
              },
            }),
          },
        );
        assert.equal(closed, opened);
        assert.equal(filesClosed, filesOpened);
        assert.equal(leases.has(grant), false);
        return {
          exit,
          diagnostic,
          sent: requests,
          files: fileRequests,
          attachments,
          opened,
          ...JSON.parse(text),
        };
      }

      const from = await smallPreset(home);
      const officialFrom = official ? await officialLayout(home) : undefined;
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
        officialFrom ?? from,
      ];
      const input = "说明 `literal` $env\r\n  ";
      const unsupported = await cli(base, { input });
      assert.equal(unsupported.exit, 5);
      assert.equal(unsupported.error.code, "SOURCE_UNAVAILABLE");
      assert.deepEqual(unsupported.requests, []);
      assert.deepEqual(unsupported.sent, []);
      assert.equal(staging, 0);
      const imported = await cli(base, { input, bridge: true });
      assert.equal(imported.exit, 0, JSON.stringify(imported));
      assert.deepEqual(
        imported.data.summary,
        officialFrom
          ? { role: 6, checker: 0, template: 7, wiki: 0 }
          : smallSummary,
      );
      assert.deepEqual(
        imported.requests.map(({ method }) => method),
        ["squad.create", "batch"],
      );
      assert.deepEqual(
        imported.sent.map(({ method }) => method),
        ["squad.create", "batch"],
      );
      assert.equal(staging, officialFrom ? 13 : 4);
      assert.equal(released, staging);
      const squadId = imported.squadId;
      const ids = [squadId];
      const generation = imported.data.result.generation;
      const team = ["--squad", squadId];
      assert.deepEqual(imported.sent[0].params, {
        name: "CLI integration",
        description: input,
      });
      assert.equal(imported.sent[1].params.squadId, squadId);
      assert.deepEqual(imported.sent[1].params.mode, {
        kind: "write",
        generation,
      });
      assert.deepEqual(
        imported.sent[1].params.operations.map(({ method }) => method),
        officialFrom
          ? [...Array(6).fill("role.put"), ...Array(7).fill("template.put")]
          : ["role.put", "checker.put", "template.put", "wiki.put"],
      );
      const squad = await cli(["squad", "get", ...team], { ids });
      assert.equal(squad.exit, 0, JSON.stringify(squad));
      assert.equal(squad.data.description, input);
      const outside = await cli(["squad", "get", ...team]);
      assert.equal(outside.exit, 5, JSON.stringify(outside));
      assert.equal(outside.error.code, "FORBIDDEN");
      const announcement = "中文 `literal` $value  \n";
      const posted = await cli(
        [
          "bulletin",
          "post",
          ...team,
          "--generation",
          generation,
          "--body",
          "-",
        ],
        { ids, input: announcement },
      );
      assert.equal(posted.exit, 0, JSON.stringify(posted));
      assert.equal(posted.sent[0].params.text, announcement);
      const bulletins = await cli(["bulletin", "list", ...team], { ids });
      assert.equal(bulletins.exit, 0, JSON.stringify(bulletins));
      assert.equal(bulletins.data.pages[0].value.items[0].text, announcement);
      const encodedWiki = Buffer.from("中文\r\n`literal` $foo  \n");
      const wiki = await cli(
        [
          "wiki",
          "put",
          ...team,
          "--generation",
          generation,
          "--path",
          "测试.md",
          "--create-only",
          "--body",
          "-",
        ],
        { ids, input: encodedWiki, bridge: true },
      );
      assert.equal(wiki.exit, 0, JSON.stringify(wiki));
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
        { ids },
      );
      assert.equal(fetched.exit, 0, JSON.stringify(fetched));
      assert.deepEqual(
        Buffer.from(fetched.data.content, "base64"),
        encodedWiki.subarray(1, 5),
      );
      const listed = await cli(["role", "list", ...team, "--limit", "2"], {
        ids,
      });
      assert.equal(listed.exit, 0, JSON.stringify(listed));
      assert.deepEqual(
        listed.data.pages.map(({ value }) => value.items.length),
        officialFrom ? [2, 2, 2] : [1],
      );
      assert.deepEqual(
        listed.data.pages
          .flatMap(({ value }) => value.items.map(({ id }) => id))
          .sort(),
        officialFrom ? officialRoles : ["author"],
      );
      const [role] = listed.data.pages[0].value.items;
      const prompt = await readFile(
        officialFrom
          ? join(officialFrom, "roles", role.id, "prompt.md")
          : join(from, "entries", "0", "prompt.md"),
      );
      const out = join(home, "exported");
      const exportRole = (dest) =>
        cli(["preset", "export", ...team, "--role", role.id, "--out", dest], {
          ids,
        });
      const exported = await exportRole(out);
      assert.equal(exported.exit, 0, JSON.stringify(exported));
      assert.equal(exported.data.summary.role, 1);
      const manifest = JSON.parse(
        await readFile(join(out, "manifest.json"), "utf8"),
      );
      assert.equal(manifest.entries[0].id, role.id);
      const file = join(out, "entries", "0", "prompt.md");
      assert.deepEqual(await readFile(file), prompt);
      assert.equal(manifest.entries[0].files[0].size, prompt.length);
      assert.equal((await exportRole(out)).error.code, "PRESET_OUTPUT_EXISTS");
      assert.deepEqual(await readFile(file), prompt);
      const unfinished = join(home, "interrupted");
      failFile = true;
      try {
        const failed = await exportRole(unfinished);
        assert.notEqual(failed.exit, 0);
        await assert.rejects(access(unfinished), { code: "ENOENT" });
        assert.ok(
          !(await readdir(home)).some((name) =>
            name.startsWith(".interrupted-"),
          ),
        );
      } finally {
        failFile = false;
      }
      const contested = join(home, "contested");
      raceOut = contested;
      try {
        assert.equal(
          (await exportRole(contested)).error.code,
          "PRESET_OUTPUT_EXISTS",
        );
        assert.deepEqual(await readdir(contested), ["sentinel"]);
        assert.equal(
          await readFile(join(contested, "sentinel"), "utf8"),
          "external",
        );
        assert.ok(
          !(await readdir(home)).some((name) => name.startsWith(".contested-")),
        );
      } finally {
        raceOut = undefined;
      }
      const importExisting = [
        "preset",
        "import",
        ...team,
        "--generation",
        generation,
        "--from",
        from,
      ];
      const stageCount = staging;
      const unwanted = join(from, "entries", "0", "undeclared");
      await writeFile(unwanted, "not part of the asset");
      try {
        const invalid = await cli(importExisting, { ids, bridge: true });
        assert.equal(invalid.exit, 2, JSON.stringify(invalid));
        assert.deepEqual(invalid.requests, []);
        assert.deepEqual(invalid.sent, []);
        assert.equal(staging, stageCount);
      } finally {
        await rm(unwanted);
      }
      if (officialFrom) {
        const small = await cli(importExisting, { ids, bridge: true });
        assert.equal(small.exit, 0, JSON.stringify(small));
        assert.deepEqual(small.data.summary, smallSummary);
        assert.deepEqual(
          small.requests.map(({ method }) => method),
          ["batch"],
        );
        assert.deepEqual(
          small.sent[0].params.operations.map(({ method }) => method),
          ["role.put", "checker.put", "template.put", "wiki.put"],
        );
        assert.equal(staging - stageCount, 4);
        assert.equal(released, staging);
      }
      const beforeConflict = await host.pair(squadId);
      const beforeConflictStaging = staging;
      const conflict = await cli(importExisting, { ids, bridge: true });
      assert.equal(conflict.exit, 3, JSON.stringify(conflict));
      assert.equal(conflict.requests.length, 1);
      assert.deepEqual(
        conflict.sent.map(({ method }) => method),
        ["batch"],
      );
      assert.equal(staging - beforeConflictStaging, 4);
      assert.deepEqual(await host.pair(squadId), beforeConflict);
      assert.equal(leases.size, 0);
      assert.equal(released, staging);
      const wait = ["wait", ...team, "--scope", "all", "--condition"];
      const idle = await cli([...wait, "squad-idle", "--timeout-ms", "0"], {
        ids,
      });
      assert.equal(idle.exit, 0, JSON.stringify(idle));
      assert.equal(idle.data.matched[0].condition, "squad-idle");
      const timedOut = await cli([...wait, "andon", "--timeout-ms", "50"], {
        ids,
      });
      assert.equal(timedOut.exit, 0, JSON.stringify(timedOut));
      assert.equal(timedOut.opened, 1);
      assert.deepEqual(timedOut.data, { outcome: "timeout", matched: [] });
      assert.deepEqual(timedOut.requests, []);
      const cancelled = await cli([...wait, "andon", "--timeout-ms", "2000"], {
        ids,
        cancel: true,
      });
      assert.equal(cancelled.exit, 130, JSON.stringify(cancelled));
      assert.equal(cancelled.opened, 1);
      assert.equal(cancelled.data, null);
      assert.match(cancelled.diagnostic, /本地操作已取消/);
      assert.deepEqual(cancelled.requests, []);
      const task = await cli(
        [
          "task",
          "create",
          ...team,
          "--generation",
          generation,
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
        { ids, input: "backlog" },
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
          generation,
          "--task",
          "terminal",
          "--resolution",
          resolution,
          "--reason",
          "-",
        ],
        { ids, input: "No delivery required." },
      );
      assert.equal(closed.exit, 0, JSON.stringify(closed));
      const terminal = await cli(
        [...wait, "task-terminal", "--timeout-ms", "0"],
        { ids },
      );
      assert.equal(terminal.exit, 0, JSON.stringify(terminal));
      assert.equal(terminal.data.matched[0].fact.id, "terminal");

      const templateRef = async (target, scope) => {
        const reply = await cli(["template", "list", ...target], {
          ids: scope,
        });
        assert.equal(reply.exit, 0, JSON.stringify(reply));
        const item = reply.data.pages
          .flatMap(({ value }) => value.items)
          .find(({ id }) => id === "workflow");
        assert.ok(item);
        return item.ref;
      };
      const workflow = await templateRef(team, ids);
      const checkers = await cli(["checker", "list", ...team], { ids });
      assert.equal(checkers.exit, 0, JSON.stringify(checkers));
      const [{ id: checkerId, ref: oldRef }] =
        checkers.data.pages[0].value.items;
      assert.equal(checkerId, "quality");
      const oldBytes = await readFile(join(from, "entries", "1", "check.wasm"));
      // These are inert fixtures; the runtime must preserve the bytes without executing them.
      const newBytes = Buffer.concat([
        oldBytes,
        Buffer.from("0004036e6577", "hex"),
      ]);
      const updateDraft = await host.draft(null);
      let updated;
      try {
        const cid = await stage(updateDraft, "checker", [
          ["check.wasm", newBytes],
          [
            "asset.json",
            Buffer.from(
              JSON.stringify({
                key: "checker:quality",
                kind: "checker",
                id: "quality",
                title: "quality",
                entry: "check.wasm",
                parameters: [],
                files: [{ path: "check.wasm", size: newBytes.length }],
              }),
            ),
          ],
        ]);
        const source = { kind: "cid", cid };
        const sourceFile = join(home, "checker-v2.json");
        await writeFile(sourceFile, JSON.stringify(source));
        const put = [
          "checker",
          "put",
          ...team,
          "--id",
          "quality",
          "--generation",
          generation,
          "--expected-ref",
          oldRef,
          "--source",
          sourceFile,
        ];
        const beforeUpdate = await host.pair(squadId);
        const denied = await cli(put, { ids });
        assert.equal(denied.exit, 5, JSON.stringify(denied));
        assert.equal(denied.error.code, "FORBIDDEN");
        assert.deepEqual(await host.pair(squadId), beforeUpdate);
        updated = await cli(put, { ids, checkerSource: cid });
        assert.equal(updated.exit, 0, JSON.stringify(updated));
        assert.deepEqual(
          updated.sent.map(({ method, params }) => [method, params]),
          [
            [
              "checker.put",
              {
                squadId,
                id: "quality",
                generation,
                expectedRef: oldRef,
                source,
              },
            ],
          ],
        );
        assert.notEqual(updated.data.value, oldRef);
      } finally {
        await updateDraft.release();
      }

      const checkerRead = (target, ref) => [
        "checker",
        "get",
        ...target,
        "--ref",
        ref,
      ];
      const latestChecker = await cli(checkerRead(team, oldRef), { ids });
      assert.equal(latestChecker.exit, 3, JSON.stringify(latestChecker));
      assert.equal(latestChecker.error.code, "NOT_FOUND");
      const newFile = await cli(
        [...checkerRead(team, updated.data.value), "--path", "check.wasm"],
        { ids },
      );
      assert.equal(newFile.exit, 0, JSON.stringify(newFile));
      assert.deepEqual(Buffer.from(newFile.data.content, "base64"), newBytes);

      const output = (target, dest, wiki = true) => [
        "preset",
        "export",
        ...target,
        "--template",
        "workflow",
        ...(wiki ? ["--wiki", "readme.md"] : []),
        "--out",
        dest,
      ];
      const frozenOut = join(home, "frozen");
      const assertNoFrozenOutput = async () => {
        await assert.rejects(access(frozenOut), { code: "ENOENT" });
        assert.ok(
          !(await readdir(home)).some((name) => name.startsWith(".frozen-")),
        );
      };
      const noBridge = await cli(output(team, frozenOut, false), { ids });
      assert.equal(noBridge.exit, 5, JSON.stringify(noBridge));
      assert.equal(noBridge.error.code, "SOURCE_UNAVAILABLE");
      assert.deepEqual(noBridge.attachments, []);
      await assertNoFrozenOutput();
      const snapshot = {
        squadId,
        bundleCid: updated.data.bundleCid,
        templateRef: workflow,
      };
      const attachment = {
        ...snapshot,
        source: {
          kind: "cid",
          cid: await host.resolve(
            "/templates/workflow/attachment.md",
            snapshot.bundleCid,
          ),
        },
      };
      assert.ok(attachment.source.cid);
      for (const mismatch of [
        { squadId: generation },
        { bundleCid: imported.data.result.bundleCid },
        { templateRef: oldRef },
      ]) {
        authorizedSnapshot = { ...snapshot, ...mismatch };
        const denied = await cli(output(team, frozenOut), {
          ids,
          bridge: true,
        });
        assert.equal(denied.exit, 5, JSON.stringify(denied));
        assert.equal(denied.error.code, "SOURCE_REJECTED");
        assert.deepEqual(denied.attachments, [attachment]);
        await assertNoFrozenOutput();
      }
      authorizedSnapshot = snapshot;
      const frozen = await cli(output(team, frozenOut), { ids, bridge: true });
      assert.equal(frozen.exit, 0, JSON.stringify(frozen));
      assert.equal(frozen.data.bundleCid, snapshot.bundleCid);
      assert.deepEqual(frozen.data.summary, smallSummary);
      assert.deepEqual(frozen.attachments, [attachment]);
      async function assertFrozenFiles(dest) {
        const { entries } = JSON.parse(
          await readFile(join(dest, "manifest.json"), "utf8"),
        );
        assert.deepEqual(entries.map(({ key }) => key).sort(), [
          "checker:quality",
          "role:author",
          "template:workflow",
          "wiki:readme.md",
        ]);
        const template = entries.find(({ kind }) => kind === "template");
        assert.deepEqual(template.stages[0].contract.attachments, [
          "attachment.md",
        ]);
        assert.deepEqual(template.stages[0].gates, [
          { kind: "check", checker: "checker:quality", params: {} },
        ]);
        for (const [kind, path, bytes] of [
          ["checker", "check.wasm", oldBytes],
          ["template", "attachment.md", Buffer.from("fixed attachment\n")],
          ["role", "prompt.md", Buffer.from("go")],
          ["wiki", "document", Buffer.from("ok")],
        ]) {
          const index = entries.findIndex((entry) => entry.kind === kind);
          assert.deepEqual(
            await readFile(join(dest, "entries", String(index), path)),
            bytes,
          );
        }
      }
      await assertFrozenFiles(frozenOut);

      const beforeReimport = staging;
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
      assert.deepEqual(reimported.data.summary, smallSummary);
      assert.deepEqual(
        reimported.requests.map(({ method }) => method),
        ["squad.create", "batch"],
      );
      assert.equal(staging - beforeReimport, 4);
      assert.equal(staging, released);
      const newSquad = reimported.data.squadId;
      assert.notEqual(newSquad, squadId);
      const newIds = [newSquad];
      const newTeam = ["--squad", newSquad];
      authorizedSnapshot = {
        squadId: newSquad,
        bundleCid: reimported.data.result.bundleCid,
        templateRef: await templateRef(newTeam, newIds),
      };
      const roundOut = join(home, "roundtrip-export");
      const roundExport = await cli(output(newTeam, roundOut), {
        ids: newIds,
        bridge: true,
      });
      assert.equal(roundExport.exit, 0, JSON.stringify(roundExport));
      assert.equal(roundExport.data.bundleCid, authorizedSnapshot.bundleCid);
      await assertFrozenFiles(roundOut);

      const historical = (target, bundleCid, scope) =>
        Promise.all(
          [[], ["--path", "check.wasm"]].map((path) =>
            cli(
              [
                ...checkerRead(target, oldRef),
                "--bundle-cid",
                bundleCid,
                ...path,
              ],
              { ids: scope },
            ),
          ),
        );
      const [oldInfo, oldFile] = await historical(
        team,
        updated.data.bundleCid,
        ids,
      );
      assert.equal(oldInfo.exit, 0, JSON.stringify(oldInfo));
      assert.equal(oldInfo.data.value.id, "quality");
      assert.equal(oldFile.exit, 0, JSON.stringify(oldFile));
      assert.deepEqual(Buffer.from(oldFile.data.content, "base64"), oldBytes);
      const removed = await cli(
        [
          "template",
          "remove",
          ...team,
          "--id",
          "workflow",
          "--expected-ref",
          workflow,
          "--generation",
          updated.data.generation,
        ],
        { ids },
      );
      assert.equal(removed.exit, 0, JSON.stringify(removed));
      for (const reply of [
        ...(await historical(team, removed.data.bundleCid, ids)),
        ...(officialFrom
          ? await historical(team, imported.data.result.bundleCid, ids)
          : []),
        ...(await historical(
          newTeam,
          reimported.data.result.bundleCid,
          newIds,
        )),
      ]) {
        assert.equal(reply.exit, 3, JSON.stringify(reply));
        assert.equal(reply.error.code, "NOT_FOUND");
        assert.equal(reply.data, null);
        assert.deepEqual(reply.requests, []);
      }
      assert.equal(leases.size, 0);
      assert.equal(staging, released);
      for (const scope of [squadId, newSquad])
        assert.deepEqual(await host.pins(scope), []);
    },
  );
}
