import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import type { Params, Result } from "@silvermoon-ai/runtime-protocol";
import type { RuntimeClient } from "./client.js";
import { cancelled, ClientError, positive } from "./errors.js";
import { deadline, observe, timeoutValue } from "./observe.js";
import type { ObserveOptions, View } from "./observe.js";

type Attention = Result<"runtime.attention">["items"][number];
export type WaitCondition =
  "need-user" | "andon" | "task-terminal" | "squad-idle";
export type WaitMatch =
  | {
      condition: "need-user";
      fact: Extract<Attention, { kind: "user-review" }>;
    }
  | { condition: "andon"; fact: Extract<Attention, { kind: "andon" }> }
  | {
      condition: "task-terminal";
      fact: Result<"task.list">["value"]["items"][number];
    }
  | { condition: "squad-idle"; fact: Result<"runtime.status"> };
export type WaitResult =
  | { outcome: "matched"; matched: [WaitMatch] }
  | { outcome: "timeout"; matched: [] };
export type WaitOptions = Pick<
  ObserveOptions,
  "reconnect" | "initializationMs" | "signal"
> & {
  squadId: string;
  scope: Params<"runtime.status">["scope"];
  conditions: readonly WaitCondition[];
  timeoutMs: number;
  finalIoMs?: number;
  limit?: number;
  maxPages?: number;
};

async function find(
  client: RuntimeClient,
  conditions: readonly WaitCondition[],
  query: Params<"runtime.status">,
  limit: number,
  maxPages: number,
  signal: AbortSignal,
): Promise<WaitMatch | undefined> {
  let checkedAttention = false;
  for (const condition of conditions) {
    if (condition === "squad-idle") {
      const fact = await client.call("runtime.status", query, { signal });
      if (fact.squadStatus === "idle") return { condition, fact };
    } else if (condition === "task-terminal") {
      for await (const page of client.pages(
        "task.list",
        { ...query, filter: [] },
        { limit, maxPages, signal },
      )) {
        const fact = page.items.find(
          (item) => item.status === "completed" || item.status === "closed",
        );
        if (fact) return { condition, fact };
      }
    } else if (!checkedAttention) {
      checkedAttention = true;
      for await (const page of client.pages("runtime.attention", query, {
        limit,
        maxPages,
        signal,
      })) {
        for (const item of conditions) {
          if (item === "need-user") {
            const fact = page.items.find(
              (entry) => entry.kind === "user-review",
            );
            if (fact) return { condition: item, fact };
          } else if (item === "andon") {
            const fact = page.items.find((entry) => entry.kind === "andon");
            if (fact) return { condition: item, fact };
          }
        }
      }
    }
  }
}

export async function wait(
  client: RuntimeClient,
  options: WaitOptions,
): Promise<WaitResult> {
  const {
    squadId,
    scope,
    signal,
    timeoutMs,
    finalIoMs = 5000,
    limit = 100,
    maxPages = 1000,
  } = options;
  timeoutValue(timeoutMs, "timeoutMs");
  positive(finalIoMs, "finalIoMs");
  positive(limit, "limit");
  positive(maxPages, "maxPages");
  cancelled(signal);
  const conditions = [...new Set(options.conditions)];
  if (
    !conditions.length ||
    conditions.some(
      (c) =>
        c !== "need-user" &&
        c !== "andon" &&
        c !== "task-terminal" &&
        c !== "squad-idle",
    )
  ) {
    throw new ClientError("input", "Invalid wait conditions");
  }
  const checked = checkRequest({
    jsonrpc: "2.0",
    id: "00000000-0000-7000-8000-000000000000",
    method: "runtime.status",
    params: { squadId, scope },
  });
  if (!checked.ok)
    throw new ClientError("input", "Invalid wait scope or squad", {
      issue: checked.issue,
    });
  if (checked.value.method !== "runtime.status")
    throw new ClientError("protocol", "Unexpected wait scope validation");
  const query = checked.value.params;
  const result = Promise.withResolvers<WaitResult>();
  let final = timeoutMs === 0;
  let stopFinal: (() => void) | undefined;
  let session: ReturnType<typeof observe> | undefined;
  const expire = () => {
    final = true;
    stopFinal = deadline(finalIoMs, () =>
      result.reject(
        new ClientError("limit", "Final wait verification did not complete"),
      ),
    );
    session?.refreshIfIdle();
  };
  const onAbort = () =>
    result.reject(new ClientError("cancelled", "Wait cancelled"));
  signal?.addEventListener("abort", onAbort, { once: true });
  const stop = final ? undefined : deadline(timeoutMs, expire);
  if (final) expire();
  const view: View<{ last: boolean; fact: WaitMatch | undefined }> = {
    key: "wait",
    domains: conditions.every((condition) => condition === "task-terminal")
      ? ["bundle"]
      : ["bundle", "runtime"],
    async load(io) {
      const last = final;
      const fact = await find(client, conditions, query, limit, maxPages, io);
      return { last, fact };
    },
    onValue({ last, fact }) {
      if (fact) result.resolve({ outcome: "matched", matched: [fact] });
      else if (last) result.resolve({ outcome: "timeout", matched: [] });
      else if (final) session?.refresh();
    },
    onError(error, phase) {
      if (phase !== "disconnect") result.reject(error);
    },
  };
  try {
    session = observe(client, { ...options, views: [view] });
    void session.done.catch(result.reject);
    return await result.promise;
  } finally {
    stop?.();
    stopFinal?.();
    signal?.removeEventListener("abort", onAbort);
    await session?.close();
  }
}
