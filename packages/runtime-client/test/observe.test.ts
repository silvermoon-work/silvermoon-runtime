import { expect, it, vi } from "vitest";
import {
  generation,
  squadId,
} from "../../runtime-protocol/test/fixtures/actions.js";
import { createClient } from "../src/index.js";
import { failure, reply, transport } from "./support.js";

function events() {
  let push: (v: IteratorResult<unknown>) => void = () => undefined;
  const close = vi.fn(() => push({ done: true, value: undefined }));
  return {
    frame: {
      kind: "sse" as const,
      events: {
        [Symbol.asyncIterator]() {
          return {
            next: () =>
              new Promise<IteratorResult<unknown>>((resolve) => {
                push = resolve;
              }),
          };
        },
      },
      close,
    },
    async emit(value: unknown) {
      push({ done: false, value });
      await flush();
    },
  };
}
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));
const bundle = (cid: string) => ({ event: "bundle", data: { cid } });
const runtime = (rev: number, runtimeId = "r") => ({
  event: "runtime",
  data: { runtimeId, rev },
});

it("waits for the right domains, coalesces in-flight changes, and never publishes stale results", async () => {
  const feed = events();
  const pending = Promise.withResolvers<string>();
  const load = vi
    .fn()
    .mockReturnValueOnce(pending.promise)
    .mockResolvedValue("fresh");
  const bundleOnly = vi.fn(() => "bundle");
  const onValue = vi.fn();
  const onError = vi.fn();
  const client = createClient({
    transport: transport({ subscribe: () => feed.frame }),
  });
  const session = client.observe({
    squadId,
    views: [
      { key: "both", domains: ["bundle", "runtime"], load, onValue, onError },
      {
        key: "bundle",
        domains: ["bundle"],
        load: bundleOnly,
        onValue: vi.fn(),
        onError,
      },
    ],
  });
  await flush();
  await feed.emit(runtime(4));
  expect(load).not.toHaveBeenCalled();
  await feed.emit(bundle("a"));
  await feed.emit(runtime(5));
  await feed.emit(runtime(6));
  await feed.emit(runtime(5));
  expect(load).toHaveBeenCalledTimes(1);
  expect(bundleOnly).toHaveBeenCalledTimes(1);
  pending.resolve("stale");
  await flush();
  expect(onValue.mock.calls).toEqual([["fresh"]]);
  expect(load).toHaveBeenCalledTimes(2);
  await feed.emit(runtime(0, "new"));
  expect(load).toHaveBeenCalledTimes(3);
  await session.close();
  expect(feed.frame.close).toHaveBeenCalledTimes(1);
  expect(onError).not.toHaveBeenCalled();
});

it("registers SSE first and shares paginated attention for a zero-duration wait", async () => {
  const calls: string[] = [];
  const item = {
    kind: "andon",
    taskId: "t",
    andonRev: 3,
    executionIds: [],
    summary: "blocked",
  };
  const scope = [{ field: "taskId", value: "t" }] as const;
  const version = { bundleCid: "a", runtimeId: "r", executionRev: 1 };
  const close = vi.fn();
  const client = createClient({
    transport: transport({
      subscribe: () => {
        calls.push("subscribe");
        return {
          kind: "sse",
          close,
          events: (async function* () {
            yield bundle("a");
            yield runtime(1);
            await new Promise(() => undefined);
          })(),
        };
      },
      rpc: (req) => {
        if (req.method !== "runtime.attention") throw new Error("unexpected");
        calls.push(req.params.page.cursor ?? "first");
        expect(req.params.scope).toEqual(scope);
        return reply(
          req,
          req.params.page.cursor === null
            ? { version, items: [], next: "second" }
            : { version, items: [item], next: null },
        );
      },
    }),
  });
  const result = await client.wait({
    squadId,
    scope: [...scope],
    conditions: ["need-user", "andon"],
    timeoutMs: 0,
  });
  expect(result).toEqual({
    outcome: "matched",
    matched: [{ condition: "andon", fact: item }],
  });
  expect(calls).toEqual(["subscribe", "first", "second"]);
  expect(close).toHaveBeenCalledTimes(1);
});

it("re-initializes same versions on reconnect, suppresses old reads and clears on revocation", async () => {
  const first = events();
  const second = events();
  const connected = Promise.withResolvers<void>();
  const subscribe = vi
    .fn()
    .mockReturnValueOnce(first.frame)
    .mockImplementationOnce(() => {
      connected.resolve();
      return second.frame;
    });
  const late = Promise.withResolvers<string>();
  const onValue = vi.fn();
  const onError = vi.fn();
  const client = createClient({
    transport: transport({
      subscribe,
      rpc: (req) => failure(req, "FORBIDDEN"),
    }),
  });
  const load = vi
    .fn(async () => {
      await client.call("policy.get", { squadId });
      return "unexpected";
    })
    .mockReturnValueOnce(late.promise)
    .mockResolvedValueOnce("reconnected");
  const session = client.observe({
    squadId,
    reconnect: { attempts: 1, withinMs: 200, backoffMs: 0 },
    views: [{ key: "runtime", domains: ["runtime"], load, onValue, onError }],
  });
  await flush();
  await first.emit(bundle("a"));
  await first.emit(runtime(1));
  first.frame.close();
  await connected.promise;
  await flush();
  await second.emit(runtime(1));
  await second.emit(bundle("a"));
  late.resolve("old");
  await flush();
  expect(onValue.mock.calls).toEqual([["reconnected"]]);
  await second.emit(runtime(2));
  await session.done;
  expect(onError.mock.calls.map(([, phase]) => phase)).toEqual([
    "disconnect",
    "terminal",
  ]);
  expect(second.frame.close).toHaveBeenCalledTimes(1);
});

it.each(["completed", "closed"] as const)(
  "returns the observed %s task",
  async (status) => {
    const feed = events();
    const item = {
      id: "t",
      title: "observed",
      status,
      currentStageId: null,
      priority: "normal",
      tags: [],
      blockers: [],
    };
    const client = createClient({
      transport: transport({
        subscribe: () => feed.frame,
        rpc: (req) => {
          expect(req.method).toBe("task.list");
          return reply(req, {
            generation,
            rev: 1,
            value: { items: [item], next: null },
          });
        },
      }),
    });
    const result = client.wait({
      squadId,
      scope: [],
      conditions: ["task-terminal"],
      timeoutMs: 1000,
    });
    await flush();
    await feed.emit(bundle("a"));
    await expect(result).resolves.toEqual({
      outcome: "matched",
      matched: [{ condition: "task-terminal", fact: item }],
    });
    expect(feed.frame.close).toHaveBeenCalledTimes(1);
  },
);

it.each(["idle", "working", "FORBIDDEN"] as const)(
  "verifies deadline outcomes against a final read (%s)",
  async (finalStatus) => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
    const feed = events();
    const first = Promise.withResolvers<unknown>();
    const version = { bundleCid: "a", runtimeId: "r", executionRev: 1 };
    const view = {
      version,
      squadStatus: "working",
      activeExecutions: 0,
      concurrencyLimit: 2,
      blockers: [],
    };
    const rpc = vi
      .fn()
      .mockImplementationOnce((req) =>
        first.promise.then((state) => reply(req, state)),
      )
      .mockImplementationOnce((req) =>
        finalStatus === "FORBIDDEN"
          ? failure(req, "FORBIDDEN")
          : reply(req, { ...view, squadStatus: finalStatus }),
      );
    try {
      const client = createClient({
        transport: transport({ subscribe: () => feed.frame, rpc }),
      });
      const wait = client.wait({
        squadId,
        scope: [],
        conditions: ["squad-idle"],
        timeoutMs: 10,
        finalIoMs: 100,
      });
      const assertion =
        finalStatus === "FORBIDDEN"
          ? expect(wait).rejects.toMatchObject({
              kind: "business",
              message: finalStatus,
            })
          : finalStatus === "idle"
            ? expect(wait).resolves.toMatchObject({
                outcome: "matched",
                matched: [{ fact: { squadStatus: "idle" } }],
              })
            : expect(wait).resolves.toEqual({
                outcome: "timeout",
                matched: [],
              });
      await flush();
      await feed.emit(bundle("a"));
      await feed.emit(runtime(1));
      expect(rpc).toHaveBeenCalledTimes(1);
      await vi.advanceTimersByTimeAsync(10);
      first.resolve(view);
      await assertion;
      expect(rpc).toHaveBeenCalledTimes(2);
      expect(feed.frame.close).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  },
);

it.each([false, true])(
  "only discards a late positive when its version was invalidated (%s)",
  async (changed) => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
    const feed = events();
    const first = Promise.withResolvers<string>();
    const view = {
      version: { bundleCid: "a", runtimeId: "r", executionRev: 1 },
      activeExecutions: 0,
      concurrencyLimit: 2,
      blockers: [],
    };
    const rpc = vi
      .fn()
      .mockImplementationOnce((req) =>
        first.promise.then((squadStatus) =>
          reply(req, { ...view, squadStatus }),
        ),
      )
      .mockImplementationOnce((req) =>
        reply(req, { ...view, squadStatus: "working" }),
      );
    try {
      const client = createClient({
        transport: transport({ subscribe: () => feed.frame, rpc }),
      });
      const wait = client.wait({
        squadId,
        scope: [],
        conditions: ["squad-idle"],
        timeoutMs: 10,
        finalIoMs: 100,
      });
      const assertion = expect(wait).resolves.toMatchObject({
        outcome: changed ? "timeout" : "matched",
      });
      await flush();
      await feed.emit(bundle("a"));
      await feed.emit(runtime(1));
      expect(rpc).toHaveBeenCalledTimes(1);
      await vi.advanceTimersByTimeAsync(10);
      if (changed) await feed.emit(runtime(2));
      first.resolve("idle");
      await assertion;
      expect(rpc).toHaveBeenCalledTimes(changed ? 2 : 1);
      expect(feed.frame.close).toHaveBeenCalledTimes(1);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  },
);

it.each([false, true])(
  "starts final verification from an idle view and enforces its budget (%s)",
  async (hangs) => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
    const feed = events();
    const blocked = Promise.withResolvers<unknown>();
    const view = {
      version: { bundleCid: "a", runtimeId: "r", executionRev: 1 },
      squadStatus: "working",
      activeExecutions: 0,
      concurrencyLimit: 2,
      blockers: [],
    };
    const rpc = vi
      .fn()
      .mockImplementationOnce((req) => reply(req, view))
      .mockImplementationOnce((req) =>
        hangs ? blocked.promise : reply(req, view),
      );
    try {
      const client = createClient({
        transport: transport({ subscribe: () => feed.frame, rpc }),
      });
      const wait = client.wait({
        squadId,
        scope: [],
        conditions: ["squad-idle"],
        timeoutMs: 10,
        finalIoMs: 20,
      });
      const assertion = hangs
        ? expect(wait).rejects.toMatchObject({ kind: "limit" })
        : expect(wait).resolves.toEqual({ outcome: "timeout", matched: [] });
      await flush();
      await feed.emit(bundle("a"));
      await feed.emit(runtime(1));
      expect(rpc).toHaveBeenCalledTimes(1);
      await vi.advanceTimersByTimeAsync(10);
      expect(rpc).toHaveBeenCalledTimes(2);
      if (hangs) {
        expect(feed.frame.close).not.toHaveBeenCalled();
        await vi.advanceTimersByTimeAsync(20);
      }
      await assertion;
      expect(feed.frame.close).toHaveBeenCalledTimes(1);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      blocked.resolve(undefined);
      vi.useRealTimers();
    }
  },
);

it("does not mistake cancellation or malformed SSE for a timeout", async () => {
  const feed = events();
  const client = createClient({
    transport: transport({ subscribe: () => feed.frame }),
  });
  const controller = new AbortController();
  const pending = client.wait({
    squadId,
    conditions: ["need-user"],
    scope: [],
    timeoutMs: 1000,
    signal: controller.signal,
  });
  await flush();
  controller.abort();
  await expect(pending).rejects.toMatchObject({ kind: "cancelled" });
  expect(feed.frame.close).toHaveBeenCalledTimes(1);
  const second = events();
  const next = createClient({
    transport: transport({ subscribe: () => second.frame }),
  }).wait({ squadId, conditions: ["need-user"], scope: [], timeoutMs: 1000 });
  const rejected = expect(next).rejects.toMatchObject({ kind: "protocol" });
  await flush();
  await second.emit(runtime(-1));
  await rejected;
});
