import { Readable } from "node:stream";
import { describe, expect, it, vi } from "vitest";
import { run } from "../src/run.js";
import { commands } from "../src/commands.js";
import type { Transport } from "@silvermoon-ai/runtime-client";
import { businessCodes } from "@silvermoon-ai/runtime-protocol";

function fixture(
  rpc: Transport["rpc"] = () => {
    throw new Error("Unexpected RPC");
  },
  file: Transport["file"] = () => {
    throw new Error("Unexpected file request");
  },
  subscribe: Transport["subscribe"] = () => {
    throw new Error("Unexpected subscription");
  },
) {
  const connect = vi.fn((): Transport => ({
    binding: { home: "test", principal: "assistant", dispatch: null },
    rpc: vi.fn(rpc),
    file: vi.fn(file),
    subscribe: vi.fn(subscribe),
  }));
  const read = vi.fn<typeof import("../src/inputs.js").readInput>(async () =>
    Buffer.from("中文 `literal` $value\r\n  "),
  );
  const stdout = vi.fn();
  const stderr = vi.fn();
  const io = { stdin: Readable.from([]), stdout, stderr };
  const execute = (...argv: string[]) =>
    run(argv, {}, io, new AbortController().signal, { connect, read });
  const invoke = async (...argv: string[]) => {
    const exit = await execute(...argv, "--json");
    const output: Record<string, unknown> = JSON.parse(
      stdout.mock.lastCall?.[0],
    );
    return { exit, output };
  };
  return { execute, invoke, read, connect, io, stdout, stderr };
}

const squad = "01900000-0000-7000-8000-000000000001";
const generation = "01900000-0000-7000-8000-000000000002";
const team = ["--squad", squad];
const core = { generation, rev: 9 };
const page = { limit: 100, cursor: null };
const taskScope = { field: "taskId", value: "T" };
const workspaceScope = { field: "workspace", value: "repo" };

const notFound: Transport["rpc"] = ({ id }) => ({
  jsonrpc: "2.0",
  id,
  error: {
    code: businessCodes.NOT_FOUND,
    message: "not found",
    data: { code: "NOT_FOUND", message: "not found", details: {} },
  },
});

describe("silvermoon-cli contract", () => {
  it("uses explicit Squad scope everywhere except the four Home commands", async () => {
    const home = new Set([
      "squad list",
      "squad create",
      "adapter list",
      "adapter get",
    ]);
    for (const [command, spec] of commands) {
      expect(spec.squad, command).toBe(!home.has(command));
      const f = fixture();
      const result = await f.invoke(
        ...command.split(" "),
        ...(home.has(command) ? ["--squad", squad] : []),
      );
      expect(result.exit, command).toBe(2);
      expect(f.connect, command).not.toHaveBeenCalled();
    }
  });

  it("rejects two stdin consumers before input or connection", async () => {
    const f = fixture();
    const result = await f.invoke(
      "review",
      "--squad",
      squad,
      "--generation",
      squad,
      "--task",
      "T",
      "--stage",
      "qa",
      "--submission",
      "1",
      "--gate",
      "G",
      "--decision",
      "reject",
      "--confirmation=-",
      "--reason",
      "-",
    );
    expect(result).toMatchObject({
      exit: 2,
      output: { ok: false, data: null },
    });

    expect(f.read).not.toHaveBeenCalled();
    expect(f.connect).not.toHaveBeenCalled();
  });

  it.each([
    ["task list", "task.list", []],
    [
      "wait",
      "runtime.status",
      ["--condition", "squad-idle", "--timeout-ms", "0"],
    ],
  ] as const)(
    "validates each %s scope before calling Runtime",
    async (command, method, extra) => {
      const rpc = vi.fn(notFound);
      const f = fixture(rpc, undefined, () => ({
        kind: "sse",
        events: (async function* () {
          yield { event: "bundle", data: { cid: "fixture" } };
          yield { event: "runtime", data: { runtimeId: "runtime", rev: 1 } };
          await new Promise(() => undefined);
        })(),
        close() {},
      }));
      const files: Record<string, unknown> = {
        quoted: "all",
        task: taskScope,
        workspace: workspaceScope,
        array: [taskScope],
        malformed: { field: "taskId", value: true },
      };
      f.read.mockImplementation(async (path: string) =>
        Buffer.from(JSON.stringify(files[path])),
      );
      const invoke = (...scope: string[]) =>
        f.invoke(
          ...command.split(" "),
          ...team,
          ...extra,
          ...scope.flatMap((value) => ["--scope", value]),
        );
      for (const invalid of [
        ["quoted", "task"],
        ["quoted"],
        ["task", "quoted"],
        ["array"],
        ["malformed"],
        ["-"],
        ["all", "task"],
      ]) {
        f.io.stdin = Readable.from(['"all"']);
        expect((await invoke(...invalid)).exit, invalid.join(" ")).toBe(2);
      }
      expect(f.connect).not.toHaveBeenCalled();
      expect(rpc).not.toHaveBeenCalled();
      f.io.stdin = Readable.from([JSON.stringify(taskScope)]);
      await invoke("workspace", "-");
      await invoke("all");
      expect(rpc.mock.calls.map(([r]) => [r.method, r.params])).toEqual(
        [[workspaceScope, taskScope], []].map((scope) => [
          method,
          method === "task.list"
            ? { squadId: squad, scope, filter: [], page }
            : { squadId: squad, scope },
        ]),
      );
    },
  );

  it("maps valid management and task leaves to the independent protocol parameters", async () => {
    const target = { kind: "task", id: "T" };
    const gate = { kind: "review", reviewer: "user" };
    const contract = { text: "private body", attachments: [] };
    const definition = {
      stageId: "qa",
      proposer: "dev",
      contract,
      gates: [gate],
    };
    const position = { kind: "after", stageId: "dev" };
    const policy = { concurrency: 7, defaultBinding: null, roleBindings: {} };
    const changes = [{ field: "description", value: "updated" }];
    const filter = { field: "kind", value: "task" };
    const files: Record<string, unknown> = {
      target,
      value: true,
      gate,
      contract,
      definition,
      position,
      policy,
      changes,
      filter,
    };
    const tag = { tagId: "ready" };
    const task = { taskId: "T" };
    const stage = { ...task, stageId: "qa" };
    const w = ["--generation", generation];
    const t = ["--task", "T"];
    const s = [...t, "--stage", "qa"];
    const opts = ["--tag-id", "ready"];
    const cases = [
      ["tag list", [], "tag.list", { query: { kind: "definitions" }, page }],
      [
        "tag list",
        ["--target", "target"],
        "tag.list",
        { query: { kind: "target", target }, page },
      ],
      [
        "tag create",
        [
          ...w,
          ...opts,
          "--type",
          "enum",
          "--description",
          "text",
          "--option",
          "b",
          "--option",
          "a",
        ],
        "tag.create",
        {
          generation,
          ...tag,
          type: "enum",
          description: "private body",
          options: ["b", "a"],
        },
      ],
      [
        "tag update",
        [...w, ...opts, "--changes", "changes"],
        "tag.update",
        { generation, ...tag, changes },
      ],
      [
        "tag get",
        [...opts, "--filter", "filter", "--limit", "3"],
        "tag.get",
        { ...tag, filter: [filter], page: { ...page, limit: 3 } },
      ],
      [
        "tag set",
        [...w, ...opts, "--target", "target", "--value", "value"],
        "tag.set",
        { generation, ...tag, target, value: true },
      ],
      [
        "tag unset",
        [...w, ...opts, "--target", "target"],
        "tag.unset",
        { generation, ...tag, target },
      ],
      ["tag remove", [...w, ...opts], "tag.remove", { generation, ...tag }],
      ["policy get", [], "policy.get", {}],
      [
        "policy put",
        ["--expected-version", "2", "--policy", "policy"],
        "policy.put",
        { expectedVersion: 2, ...policy },
      ],
      ["stage list", t, "task.stage.list", task],
      [
        "stage insert",
        [...w, ...t, "--definition", "definition", "--position", "position"],
        "task.stage.insert",
        { generation, ...task, ...definition, position },
      ],
      [
        "stage set-contract",
        [...w, ...s, "--contract", "contract"],
        "task.stage.setContract",
        { generation, ...stage, contract },
      ],
      [
        "stage set-proposer",
        [...w, ...s, "--proposer", "dev"],
        "task.stage.setProposer",
        { generation, ...stage, proposer: "dev" },
      ],
      [
        "stage remove",
        [...w, ...s],
        "task.stage.remove",
        { generation, ...stage },
      ],
      [
        "stage reopen",
        [...w, ...s, "--reason", "text"],
        "task.stage.reopen",
        { generation, ...stage, reason: "private body" },
      ],
      [
        "gate add",
        [...w, ...s, "--definition", "gate"],
        "task.stage.gate.add",
        { generation, ...stage, gate },
      ],
      [
        "gate remove",
        [...w, ...s, "--gate", "G"],
        "task.stage.gate.remove",
        { generation, ...stage, gateId: "G" },
      ],
      ["directive list", t, "task.directive.list", { ...task, page }],
      [
        "directive post",
        [...w, ...t, "--text", "text"],
        "task.directive.post",
        { generation, ...task, text: "private body" },
      ],
      ["submission list", s, "task.stage.submission.list", { ...stage, page }],
      [
        "submission get",
        [...s, "--submission", "3"],
        "task.stage.submission.get",
        { ...stage, submissionId: 3 },
      ],
    ] as const;
    for (const [command, args, method, params] of cases) {
      const rpc = vi.fn(notFound);
      const f = fixture(rpc);
      f.read.mockImplementation(async (path: string) =>
        Buffer.from(
          path === "text" ? "private body" : JSON.stringify(files[path]),
        ),
      );
      expect(
        (await f.invoke(...command.split(" "), ...team, ...args)).exit,
        command,
      ).toBe(3);
      expect(
        rpc.mock.calls.map(([r]) => [r.method, r.params]),
        command,
      ).toEqual([[method, { squadId: squad, ...params }]]);
    }
  });

  it("shows operational facts in default output without dumping protocol bodies", async () => {
    const blocker = { kind: "dependency", summary: "PRIVATE_BODY" };
    const cases = [
      [
        ["task", "get", "--task", "T"],
        {
          ...core,
          value: {
            task: {
              id: "T",
              title: "title",
              status: "active",
              currentStageId: "qa",
              priority: "normal",
              blockers: [blocker],
              tags: [],
            },
            currentStageId: "qa",
            blockers: [blocker],
            activeExecutions: [],
          },
        },
        ["ID：T", "状态：active", "当前阶段：qa", "阻塞：dependency"],
      ],
      [
        ["policy", "get"],
        {
          version: 2,
          concurrency: 7,
          defaultBinding: {
            adapter: "copilot",
            model: "model-a",
            options: { token: "PRIVATE_BODY" },
          },
          roleBindings: {},
        },
        ["版本：2", "并发：7", "适配器：copilot", "模型：model-a"],
      ],
      [
        [
          "artifact",
          "diff",
          "--task",
          "T",
          "--stage",
          "qa",
          "--to-submission",
          "2",
        ],
        {
          ...core,
          value: {
            items: [
              { path: "a", kind: "added" },
              { path: "b", kind: "removed" },
              { path: "c", kind: "modified" },
            ],
            next: null,
          },
        },
        ["新增：a", "删除：b", "修改：c"],
      ],
      [
        [
          "submission",
          "get",
          "--task",
          "T",
          "--stage",
          "qa",
          "--submission",
          "1",
        ],
        {
          ...core,
          value: {
            submissionId: 1,
            previousSubmissionId: null,
            summary: "PRIVATE_BODY",
            status: "rejected",
            reviews: [
              { gateId: "G", outcome: "rejected", summary: "PRIVATE_BODY" },
            ],
          },
        },
        ["提交：1", "状态：rejected", "门禁：G", "结果：rejected"],
      ],
      [
        ["status"],
        {
          version: {
            bundleCid: "fixture",
            runtimeId: "runtime",
            executionRev: 3,
          },
          squadStatus: "working",
          activeExecutions: 1,
          concurrencyLimit: 7,
          blockers: [{ kind: "review", count: 2 }],
        },
        ["在途执行：1", "并发上限：7", "阻塞：review", "数量：2"],
      ],
      [
        ["attention"],
        {
          version: {
            bundleCid: "fixture",
            runtimeId: "runtime",
            executionRev: 3,
          },
          items: [
            {
              kind: "andon",
              summary: "PRIVATE_BODY",
              taskId: "T",
              andonRev: 8,
              executionIds: [],
            },
            {
              kind: "user-review",
              summary: "PRIVATE_BODY",
              taskId: "U",
              stageId: "qa",
              submissionId: 3,
              gateId: "G",
            },
          ],
          next: null,
        },
        [
          "种类：andon",
          "任务：T",
          "安灯修订：8",
          "种类：user-review",
          "任务：U",
          "阶段：qa",
          "提交：3",
          "门禁：G",
        ],
      ],
      [
        ["execution", "get", "--execution", "E"],
        {
          id: "E",
          taskId: "T",
          stageId: "qa",
          kind: "check",
          status: "finished",
          startedAt: 1,
          finishedAt: 2,
          result: { kind: "check", outcome: "fail" },
          diagnostics: [{ code: "CHECK_FAILED", message: "PRIVATE_BODY" }],
        },
        ["ID：E", "阶段：qa", "状态：finished", "结果：fail"],
      ],
    ] as const;
    for (const [args, result, facts] of cases) {
      const f = fixture(({ id }) => ({ jsonrpc: "2.0", id, result }));
      expect(await f.execute(...args, ...team), args.join(" ")).toBe(0);
      const text = f.stdout.mock.lastCall?.[0];
      for (const fact of facts) expect(text).toContain(fact);
      expect(text).not.toContain("PRIVATE_BODY");
    }
  });

  it.each([
    ["pending", null],
    ["rejected", null],
    ["approved", 10],
  ] as const)(
    "shows %s review disposition and whether consensus was reached",
    async (submissionStatus, consensusRev) => {
      const f = fixture(({ id, method }) => ({
        jsonrpc: "2.0",
        id,
        result:
          method === "runtime.attention"
            ? {
                version: {
                  bundleCid: "fixture",
                  runtimeId: "runtime",
                  executionRev: 1,
                },
                items: [
                  {
                    kind: "user-review",
                    summary: "PRIVATE_BODY",
                    taskId: "T",
                    stageId: "qa",
                    submissionId: 1,
                    gateId: "G",
                  },
                ],
                next: null,
              }
            : { ...core, value: { submissionStatus, consensusRev } },
      }));
      expect(
        await f.execute(
          "review",
          ...team,
          "--generation",
          generation,
          "--task",
          "T",
          "--stage",
          "qa",
          "--submission",
          "1",
          "--gate",
          "G",
          "--decision",
          "approve",
          "--confirmation",
          "human",
        ),
      ).toBe(0);
      const text = f.stdout.mock.lastCall?.[0];
      expect(text).toContain(`提交状态：${submissionStatus}`);
      expect(text).toContain(
        consensusRev === null ? "共识：未达成" : `共识修订：${consensusRev}`,
      );
      expect(text).not.toContain("PRIVATE_BODY");
    },
  );
  it("keeps Home requests unscoped and provides the null adapter model", async () => {
    const rpc = vi.fn<Transport["rpc"]>(({ id }) => ({
      jsonrpc: "2.0",
      id,
      error: {
        code: businessCodes.NOT_FOUND,
        message: "private token",
        data: { code: "NOT_FOUND", message: "private token", details: {} },
      },
    }));
    const f = fixture(rpc);
    await f.invoke("adapter", "get", "--id", "example");
    expect(rpc.mock.calls[0]?.[0]).toMatchObject({
      method: "adapter.get",
      params: { id: "example", model: null },
    });
    expect(rpc.mock.calls[0]?.[0].params).not.toHaveProperty("squadId");
    expect((await f.invoke("adapter", "list", "--squad", squad)).exit).toBe(2);
    expect((await f.invoke("task", "list")).exit).toBe(2);
    expect(rpc).toHaveBeenCalledTimes(1);
  });

  it("preserves input text and never replays an ambiguous write", async () => {
    const rpc = vi.fn<Transport["rpc"]>(() => {
      throw new Error("private token");
    });
    const f = fixture(rpc);
    const { exit, output } = await f.invoke(
      "bulletin",
      "post",
      "--squad",
      squad,
      "--generation",
      squad,
      "--body",
      "note.md",
    );
    const request = rpc.mock.calls[0]?.[0];
    expect(request?.params).toEqual({
      squadId: squad,
      generation: squad,
      text: "中文 `literal` $value\r\n  ",
    });
    expect(rpc).toHaveBeenCalledTimes(1);
    expect(exit).toBe(4);
    expect(output).toMatchObject({
      requests: [{ method: "bulletin.post", id: request?.id }],
      error: { commit: "unknown", recovery: "reconcile" },
    });
    expect(JSON.stringify(output)).not.toContain("private token");
  });

  it.each([
    ["STALE", 3, "reobserve"],
    ["BUSY", 3, "same-key-only"],
    ["COMMIT_UNKNOWN", 4, "reconcile"],
    ["REQUEST_EXPIRED", 3, "reconcile"],
    ["FORBIDDEN", 5, "check-access"],
  ] as const)(
    "projects %s safely without retrying",
    async (code, exit, recovery) => {
      const rpc = vi.fn<Transport["rpc"]>(({ id }) => ({
        jsonrpc: "2.0",
        id,
        error: {
          code: businessCodes[code],
          message: "private /path",
          data: { code, message: "private /path", details: {} },
        },
      }));
      const f = fixture(rpc);
      const response = await f.invoke(
        "bulletin",
        "post",
        "--squad",
        squad,
        "--generation",
        squad,
        "--body",
        "note.md",
      );
      expect(response).toMatchObject({
        exit,
        output: {
          data: null,
          error: {
            code,
            recovery,
            id: rpc.mock.calls[0]?.[0].id,
          },
        },
      });
      expect(rpc).toHaveBeenCalledTimes(1);
      expect(JSON.stringify(response)).not.toContain("/path");
      expect(f.stderr.mock.lastCall?.[0]).not.toContain("/path");
    },
  );

  it("discards all pages after CURSOR_STALE", async () => {
    const rpc = vi.fn<Transport["rpc"]>(({ id }) => {
      if (rpc.mock.calls.length === 1)
        return { jsonrpc: "2.0", id, result: { items: [], next: "opaque" } };
      return {
        jsonrpc: "2.0",
        id,
        error: {
          code: businessCodes.CURSOR_STALE,
          message: "stale",
          data: { code: "CURSOR_STALE", message: "stale", details: {} },
        },
      };
    });
    const f = fixture(rpc);
    const response = await f.invoke("squad", "list");
    expect(response).toMatchObject({
      exit: 3,
      output: {
        data: null,
        error: {
          code: "CURSOR_STALE",
          discardPages: true,
          recovery: "discard-pages",
        },
      },
    });
    expect(rpc.mock.calls.map(([r]) => r.params)).toEqual([
      { page: { limit: 100, cursor: null } },
      { page: { limit: 100, cursor: "opaque" } },
    ]);
  });

  it("never outputs truncated bytes and closes the stream", async () => {
    const close = vi.fn();
    const f = fixture(undefined, () => ({
      kind: "file",
      meta: { path: "test.md", size: 3, offset: 0, length: 3 },
      bytes: [Buffer.from("ab")],
      close,
    }));
    const { output, exit } = await f.invoke(
      "artifact",
      "read",
      "--squad",
      squad,
      "--task",
      "T",
      "--stage",
      "qa",
      "--submission",
      "1",
      "--path",
      "test.md",
    );
    expect(exit).not.toBe(0);
    expect(output).toMatchObject({ ok: false, data: null });
    expect(close).toHaveBeenCalledTimes(1);
  });

  it("refuses a mismatched user gate without sending any write", async () => {
    const rpc = vi.fn<Transport["rpc"]>(({ id }) => ({
      jsonrpc: "2.0",
      id,
      result: {
        version: {
          bundleCid: "fixture",
          runtimeId: "runtime",
          executionRev: 1,
        },
        items: [
          {
            kind: "user-review",
            summary: "review",
            taskId: "T",
            stageId: "qa",
            submissionId: 2,
            gateId: "G",
          },
        ],
        next: null,
      },
    }));
    const f = fixture(rpc);
    const { exit, output } = await f.invoke(
      "review",
      "--squad",
      squad,
      "--generation",
      squad,
      "--task",
      "T",
      "--stage",
      "qa",
      "--submission",
      "1",
      "--gate",
      "G",
      "--decision",
      "approve",
      "--confirmation",
      "human.md",
    );
    expect(exit).toBe(2);
    expect(output).toMatchObject({ requests: [], data: null });
    expect(rpc.mock.calls.map(([r]) => r.method)).toEqual([
      "runtime.attention",
    ]);
  });
});
