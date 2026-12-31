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
import { readInput } from "../../packages/silvermoon-cli/dist/inputs.js";
import { run } from "../../packages/silvermoon-cli/dist/run.js";
import { TaskCore } from "./r4-access.mjs";
import { smallPreset } from "./r4-cli.mjs";
import { lightCase } from "./r4-runtime.mjs";

export async function presetRoundtrip() {
  const leases = new Map();
  await lightCase(
    {
      config: {
        core: { abiVersion: "0.2.0", SilvermoonCore: TaskCore },
        authorizeSource: ({ grant }, source) =>
          source.kind === "cid" && leases.get(source.cid)?.owner === grant,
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
      async function cli(
        argv,
        { ids = [], input = "", bridge = false, cancel } = {},
      ) {
        const grant = issue(ids, methods, {
          actor: "Assistant",
          ...(bridge && !ids.length ? { allowPresetBootstrap: true } : {}),
        });
        const controller = new AbortController();
        const requests = [];
        const fileRequests = [];
        let text = "";
        let diagnostic = "";
        let opened = 0;
        let closed = 0;
        const port = {
          async upload(kind, files) {
            staging++;
            const draft = await host.draft(null);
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
                      expectedHead: await draft.candidate(),
                    })
                  ).headCid;
            leases.set(cid, { draft, owner: grant });
            return { kind: "cid", cid };
          },
          attachment() {
            assert.fail("fixture exports no template attachments");
          },
          async close(retain) {
            assert.equal(retain, false);
            for (const [cid, { draft, owner }] of leases)
              if (owner === grant) {
                await draft.release();
                leases.delete(cid);
                released++;
              }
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
                  close,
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
        return {
          exit,
          diagnostic,
          sent: requests,
          files: fileRequests,
          opened,
          ...JSON.parse(text),
        };
      }

      const from = await smallPreset(home);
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
        from,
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
      assert.deepEqual(imported.data.summary, {
        role: 1,
        checker: 1,
        template: 1,
        wiki: 1,
      });
      assert.deepEqual(
        imported.requests.map(({ method }) => method),
        ["squad.create", "batch"],
      );
      assert.deepEqual(
        imported.sent.map(({ method }) => method),
        ["squad.create", "batch"],
      );
      assert.equal(staging, 4);
      assert.equal(released, 4);
      const squadId = imported.squadId;
      const ids = [squadId];
      const generation = imported.data.result.generation;
      const team = ["--squad", squadId];
      const squad = await cli(["squad", "get", ...team], { ids });
      assert.equal(squad.exit, 0, JSON.stringify(squad));
      assert.equal(squad.data.description, input);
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
      const [role] = listed.data.pages[0].value.items;
      assert.equal(role.id, "author");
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
      assert.deepEqual(await readFile(file), Buffer.from("go"));
      assert.equal(manifest.entries[0].files[0].size, 2);
      assert.equal((await exportRole(out)).error.code, "PRESET_OUTPUT_EXISTS");
      assert.deepEqual(await readFile(file), Buffer.from("go"));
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
      const conflict = await cli(importExisting, { ids, bridge: true });
      assert.equal(conflict.exit, 3, JSON.stringify(conflict));
      assert.equal(conflict.requests.length, 1);
      assert.deepEqual(
        conflict.sent.map(({ method }) => method),
        ["batch"],
      );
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
    },
  );
}
