import assert from "node:assert/strict";
import { businessCodes } from "@silvermoon-ai/runtime-protocol";
import type { Request, Result } from "@silvermoon-ai/runtime-protocol";
import type { PreparedAsset, Transport } from "@silvermoon-ai/runtime-client";

type Frame = Result<"runtime.subscribe">;
type Attention = Result<"runtime.attention">["items"][number];
const text = new TextEncoder();
export const squadId = "01952cb3-4270-7fc2-8daa-45c5db338940";
const generation = "01952cb3-4271-7fc2-8daa-45c5db338941";
export const limits = {
  maxFiles: 50,
  maxFileBytes: 4096,
  maxBytes: 16384,
  maxOperations: 10,
  maxRequestBytes: 16384,
  maxDepth: 12,
};
const ok = (req: Request, result: unknown) => ({
  jsonrpc: "2.0",
  id: req.id,
  result,
});
const forbidden = (req: Request) => ({
  jsonrpc: "2.0",
  id: req.id,
  error: {
    code: businessCodes.FORBIDDEN,
    message: "Observer restricted",
    data: { code: "FORBIDDEN", message: "Observer restricted", details: {} },
  },
});

class Feed {
  #queued = new Map<Frame["event"], Frame>();
  #waiting: ((result: IteratorResult<Frame>) => void) | undefined;
  ended = false;
  emit(frame: Frame) {
    if (this.ended) return;
    if (this.#waiting) {
      const receive = this.#waiting;
      this.#waiting = undefined;
      receive({ value: frame, done: false });
    } else this.#queued.set(frame.event, frame);
  }
  close() {
    this.ended = true;
    this.#queued.clear();
    this.#waiting?.({ value: undefined, done: true });
  }
  [Symbol.asyncIterator](): AsyncIterator<Frame> {
    return {
      next: async () => {
        if (this.ended) return { value: undefined, done: true };
        for (const [key, frame] of this.#queued) {
          this.#queued.delete(key);
          return { value: frame, done: false };
        }
        return new Promise((resolve) => {
          this.#waiting = resolve;
        });
      },
    };
  }
}

export function fixture() {
  const trace: string[] = [];
  const saved = new Map<string, PreparedAsset>();
  const tree = new Map<string, PreparedAsset>();
  const feeds = new Set<Feed>();
  let allowed = true,
    rev = 0,
    executionRev = 0,
    bundleCid = "before";
  let task: Result<"task.list">["value"]["items"][number] | undefined;
  let attention: Attention[] = [];
  const version = () => ({
    bundleCid,
    runtimeId: "test-runtime",
    executionRev,
  });
  const core = <T,>(value: T) => ({ value, generation, rev });
  const ext = <T,>(value: T) => ({ value, generation, bundleCid });
  const body = text.encode("交付说明");
  function prepareSource(asset: PreparedAsset) {
    const cid = `upload-${saved.size}`;
    saved.set(cid, asset);
    return { kind: "cid" as const, cid };
  }
  function subscribe(req: Request) {
    assert.equal(req.method, "runtime.subscribe");
    const feed = new Feed();
    feeds.add(feed);
    feed.emit({ event: "bundle", data: { cid: bundleCid } });
    feed.emit({
      event: "runtime",
      data: { runtimeId: "test-runtime", rev: executionRev },
    });
    return {
      kind: "sse" as const,
      events: feed,
      close: () => {
        feed.close();
        feeds.delete(feed);
      },
    };
  }
  function rpc(req: Request) {
    trace.push(req.method);
    const { method, params } = req;
    if ("squadId" in params) assert.equal(params.squadId, squadId);
    if ("snapshot" in params && params.snapshot.kind === "fixed")
      assert.equal(params.snapshot.bundleCid, bundleCid);
    const listing = (kind: string) =>
      [...tree.values()].flatMap(({ entry }) =>
        entry.kind === kind && entry.kind !== "wiki"
          ? [{ id: entry.id, title: entry.title, ref: `${kind}:${entry.id}` }]
          : [],
      );
    switch (method) {
      case "squad.create":
        return ok(req, core({ id: squadId, name: params.name }));
      case "batch": {
        assert.equal(params.mode.kind, "write");
        const refs: string[] = [];
        for (const op of params.operations) {
          assert.ok(
            op.method === "role.put" ||
              op.method === "template.put" ||
              op.method === "wiki.put" ||
              op.method === "checker.put",
          );
          assert.equal(op.params.expectedRef, null);
          const source = op.params.source;
          assert.ok(
            source &&
              typeof source === "object" &&
              "kind" in source &&
              source.kind === "cid" &&
              "cid" in source &&
              typeof source.cid === "string",
          );
          const asset = saved.get(source.cid);
          assert.ok(asset);
          assert.equal(`${asset.entry.kind}.put`, op.method);
          const key =
            asset.entry.kind === "wiki"
              ? `${asset.entry.kind}:${asset.entry.path}`
              : `${asset.entry.kind}:${asset.entry.id}`;
          if (asset.entry.kind === "template") {
            for (const stage of asset.entry.stages) {
              assert.ok(tree.has(`role:${stage.proposer}`));
              for (const gate of stage.gates)
                if (gate.kind === "check")
                  assert.ok(tree.has(`checker:${gate.checker}`));
            }
          }
          tree.set(key, asset);
          refs.push(key);
        }
        bundleCid = "published";
        return ok(req, { generation, bundleCid, results: refs });
      }
      case "role.list":
        return ok(req, ext({ items: listing("role"), next: null }));
      case "template.list":
        return ok(req, ext({ items: listing("template"), next: null }));
      case "wiki.list":
        return ok(
          req,
          ext({
            items: [...tree.values()].flatMap(({ entry }) =>
              entry.kind === "wiki"
                ? [
                    {
                      path: entry.path,
                      kind: "document",
                      ref: `wiki:${entry.path}`,
                    },
                  ]
                : [],
            ),
            next: null,
          }),
        );
      case "role.get":
      case "template.get": {
        const item = tree.get(params.ref)?.entry;
        assert.ok(item?.kind === "role" || item?.kind === "template");
        const details =
          item.kind === "role"
            ? {
                description: item.description,
                promptPath: item.promptPath,
                skills: item.skills,
              }
            : { stages: item.stages };
        return ok(
          req,
          ext({
            id: item.id,
            title: item.title,
            ...details,
            files: item.files.map((file) => ({ ...file, kind: "file" })),
          }),
        );
      }
      case "task.create": {
        assert.equal(params.generation, generation);
        assert.equal(params.plan.kind, "template");
        assert.ok(tree.has(params.plan.ref));
        task = {
          id: "task-1",
          title: params.title,
          status: "backlog",
          currentStageId: null,
          priority: params.priority,
          tags: [],
          blockers: [],
        };
        rev++;
        return ok(req, core({ taskId: task.id, status: task.status }));
      }
      case "task.activate":
        assert.ok(task && params.taskId === task.id);
        task.status = "active";
        task.currentStageId = "implementation";
        attention = [
          {
            kind: "user-review",
            taskId: task.id,
            stageId: task.currentStageId,
            submissionId: 1,
            gateId: "user-review",
            summary: "候选待审",
          },
        ];
        rev++;
        return ok(req, core({ status: task.status }));
      case "task.stage.submission.review":
        assert.ok(
          params.reviewAs.kind === "user" &&
            params.reviewAs.confirmation.trim(),
        );
        assert.ok(
          attention.some(
            (item) =>
              item.kind === "user-review" &&
              item.taskId === params.taskId &&
              item.stageId === params.stageId &&
              item.submissionId === params.submissionId &&
              item.gateId === params.gateId,
          ),
        );
        attention = [
          {
            kind: "andon",
            taskId: params.taskId,
            andonRev: 4,
            executionIds: [],
            summary: "恢复待确认",
          },
        ];
        return ok(
          req,
          core({ submissionStatus: "approved", consensusRev: ++rev }),
        );
      case "task.resolveAndon":
        assert.ok(
          attention.some(
            (item) =>
              item.kind === "andon" &&
              item.taskId === params.taskId &&
              item.andonRev === params.expectedAndonRev,
          ),
        );
        attention = [];
        return ok(req, core({ status: "active" }));
      case "runtime.attention":
        return ok(req, { version: version(), items: attention, next: null });
      case "runtime.status":
        return ok(req, {
          version: version(),
          squadStatus: task ? "working" : "idle",
          activeExecutions: 0,
          concurrencyLimit: 2,
          blockers: [],
        });
      case "task.list":
        return ok(req, core({ items: task ? [task] : [], next: null }));
      case "artifact.list":
        return ok(
          req,
          core({
            items: [{ kind: "file", path: "result.md", size: body.length }],
            next: null,
          }),
        );
      default:
        throw new Error(`Missing fixture action: ${method}`);
    }
  }
  const assistant: Transport = {
    binding: { home: "example-home", principal: "assistant", dispatch: null },
    rpc,
    subscribe,
    file(req) {
      trace.push(req.method);
      if (req.method === "artifact.read")
        return {
          kind: "file",
          meta: {
            path: req.params.path,
            size: body.length,
            offset: 0,
            length: body.length,
          },
          bytes: [body],
          close: () => undefined,
        };
      const { method, params } = req;
      if (method === "wiki.get") {
        const ref = `wiki:${params.path}`;
        const asset = tree.get(ref);
        const bytes =
          asset?.entry.kind === "wiki" && asset.files.get(asset.entry.document);
        assert.ok(bytes);
        return {
          kind: "file",
          meta: {
            path: params.path,
            ref,
            size: bytes.length,
            offset: 0,
            length: bytes.length,
          },
          bytes: [bytes],
          close: () => undefined,
        };
      }
      if (method !== "role.get" || params.read.kind !== "file")
        throw new Error("Missing fixture file action");
      const { path } = params.read;
      const bytes = tree.get(params.ref)?.files.get(path);
      assert.ok(bytes);
      return {
        kind: "file",
        meta: { path, size: bytes.length, offset: 0, length: bytes.length },
        bytes: [bytes],
        close: () => undefined,
      };
    },
  };
  const observer: Transport = {
    binding: { home: "example-home", principal: "observer", dispatch: null },
    rpc(req) {
      if (
        !allowed ||
        (req.method !== "runtime.status" &&
          req.method !== "runtime.attention" &&
          req.method !== "task.list") ||
        req.params.squadId !== squadId ||
        req.params.scope.some((item) => item.field === "workspace")
      )
        return forbidden(req);
      if (req.method === "task.list" && taskReadUnavailable)
        return {
          jsonrpc: "2.0",
          id: req.id,
          error: {
            code: businessCodes.UNAVAILABLE,
            message: "Task read unavailable",
            data: {
              code: "UNAVAILABLE",
              message: "Task read unavailable",
              details: {},
            },
          },
        };
      return rpc(req);
    },
    file: (req) => ({ kind: "rpc", response: forbidden(req) }),
    subscribe(req) {
      if (
        !allowed ||
        req.method !== "runtime.subscribe" ||
        req.params.squadId !== squadId
      )
        return { kind: "rpc", response: forbidden(req) };
      return subscribe(req);
    },
  };
  let taskReadUnavailable = false;
  return {
    assistant,
    observer,
    prepareSource,
    trace,
    listeners: () => feeds.size,
    runtimeChange() {
      executionRev++;
      for (const feed of feeds)
        feed.emit({
          event: "runtime",
          data: { runtimeId: "test-runtime", rev: executionRev },
        });
    },
    taskReadAvailability(available: boolean) {
      taskReadUnavailable = !available;
      bundleCid = available ? "tasks-recovered" : "tasks-unavailable";
      for (const feed of feeds)
        feed.emit({ event: "bundle", data: { cid: bundleCid } });
    },
    disconnect() {
      for (const feed of feeds) feed.close();
    },
    revoke() {
      allowed = false;
      for (const feed of feeds) feed.close();
    },
  };
}
