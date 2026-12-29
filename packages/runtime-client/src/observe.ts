import type { Result } from "@silvermoon-ai/runtime-protocol";
import type { RuntimeClient } from "./client.js";
import { abortable, ClientError, positive } from "./errors.js";

export type Domain = "bundle" | "runtime";
export type View<T = unknown> = {
  key: string;
  domains: readonly Domain[];
  load(signal: AbortSignal): T | Promise<T>;
  onValue(value: T): void;
  onError(error: ClientError, phase: "read" | "disconnect" | "terminal"): void;
};
export type ObserveOptions = {
  squadId: string;
  views: readonly View[];
  signal?: AbortSignal;
  initializationMs?: number;
  reconnect?: { attempts: number; withinMs: number; backoffMs: number };
};
export type Observation = {
  close(): Promise<void>;
  refresh(): void;
  done: Promise<void>;
};

export function timeoutValue(value: number, label: string) {
  if (!Number.isSafeInteger(value) || value < 0)
    throw new ClientError(
      "input",
      `${label} must be a nonnegative safe integer`,
    );
  return value;
}

export function deadline(ms: number, expire: () => void) {
  const start = performance.now();
  let timer: ReturnType<typeof setTimeout>;
  const arm = (delay: number) => {
    timer = setTimeout(
      () => {
        const remaining = ms - (performance.now() - start);
        if (remaining <= 0) expire();
        else arm(remaining);
      },
      Math.min(Math.ceil(delay), 2 ** 31 - 1),
    );
  };
  arm(ms);
  return () => clearTimeout(timer);
}

function asError(error: unknown) {
  return error instanceof ClientError
    ? error
    : new ClientError("transport", "Observation I/O failed", { cause: error });
}

function code(error: ClientError) {
  return error.rpc && "data" in error.rpc ? error.rpc.data.code : undefined;
}

export function observe(
  client: RuntimeClient,
  options: ObserveOptions,
): Observation & { refreshIfIdle(): void } {
  const {
    squadId,
    signal,
    initializationMs = 5000,
    reconnect = { attempts: 2, withinMs: 10000, backoffMs: 100 },
  } = options;
  positive(initializationMs, "initializationMs");
  timeoutValue(reconnect.attempts, "reconnect.attempts");
  positive(reconnect.withinMs, "reconnect.withinMs");
  timeoutValue(reconnect.backoffMs, "reconnect.backoffMs");
  const keys = new Set<string>();
  const views = options.views.map((view) => {
    if (
      !view.key ||
      keys.has(view.key) ||
      !view.domains.length ||
      view.domains.some((d) => d !== "bundle" && d !== "runtime")
    ) {
      throw new ClientError("input", "Invalid observation view key or domains");
    }
    keys.add(view.key);
    return {
      view: { ...view, domains: [...view.domains] },
      demand: 0,
      served: 0,
      busy: false,
    };
  });
  if (!views.length)
    throw new ClientError("input", "Observation requires a view");
  const lifetime = new AbortController();
  const joined = signal
    ? AbortSignal.any([signal, lifetime.signal])
    : lifetime.signal;
  let epoch: AbortController | undefined;
  let initialized = new Set<Domain>();
  let terminal: ClientError | undefined;
  const notify = (error: ClientError, phase: "disconnect" | "terminal") => {
    for (const { view } of views) {
      if (joined.aborted) break;
      view.onError(error, phase);
    }
  };
  const pump = (state: (typeof views)[number]) => {
    const connection = epoch;
    if (
      !connection ||
      connection.signal.aborted ||
      state.busy ||
      state.served === state.demand ||
      !state.view.domains.every((domain) => initialized.has(domain))
    )
      return;
    const demand = state.demand;
    state.busy = true;
    const active = () =>
      epoch === connection && !connection.signal.aborted && !joined.aborted;
    void abortable(connection.signal, () => state.view.load(connection.signal))
      .then(
        (value) => {
          if (active() && demand === state.demand) state.view.onValue(value);
        },
        (cause) => {
          if (!active()) return;
          const error = asError(cause);
          if (code(error) === "FORBIDDEN") {
            terminal = error;
            connection.abort();
          } else state.view.onError(error, "read");
        },
      )
      .catch((cause) => {
        terminal = asError(cause);
        connection.abort();
      })
      .finally(() => {
        state.served = demand;
        state.busy = false;
        pump(state);
      });
  };
  const refresh = (domain?: Domain) => {
    for (const state of views) {
      if (domain && !state.view.domains.includes(domain)) continue;
      state.demand++;
      pump(state);
    }
  };
  const run = async () => {
    let recoveries = 0;
    let recoveringSince: number | undefined;
    while (!joined.aborted) {
      const connection = new AbortController();
      epoch = connection;
      const abort = () => connection.abort();
      joined.addEventListener("abort", abort, { once: true });
      initialized = new Set();
      let bundle: string | undefined;
      let runtime:
        | Extract<Result<"runtime.subscribe">, { event: "runtime" }>["data"]
        | undefined;
      let initExpired = false;
      const remaining =
        recoveringSince === undefined
          ? initializationMs
          : reconnect.withinMs - (performance.now() - recoveringSince);
      const stopTimer = deadline(
        Math.max(0, Math.min(initializationMs, remaining)),
        () => {
          initExpired = true;
          connection.abort();
        },
      );
      let error: ClientError;
      try {
        const stream = await client.call(
          "runtime.subscribe",
          { squadId },
          { signal: connection.signal },
        );
        for await (const event of stream.events) {
          if (connection.signal.aborted || epoch !== connection) break;
          if (event.event === "bundle" && bundle !== event.data.cid) {
            bundle = event.data.cid;
            initialized.add("bundle");
            refresh("bundle");
          } else if (
            event.event === "runtime" &&
            (!runtime ||
              runtime.runtimeId !== event.data.runtimeId ||
              runtime.rev < event.data.rev)
          ) {
            runtime = event.data;
            initialized.add("runtime");
            refresh("runtime");
          }
          if (initialized.size === 2) {
            stopTimer();
            recoveringSince = undefined;
          }
        }
        error = new ClientError(
          "transport",
          "Runtime subscription disconnected",
        );
      } catch (cause) {
        error = asError(cause);
      } finally {
        epoch = undefined;
        connection.abort();
        stopTimer();
        joined.removeEventListener("abort", abort);
      }
      if (joined.aborted) break;
      if (
        terminal ||
        initExpired ||
        (error.kind !== "transport" && code(error) !== "UNAVAILABLE")
      ) {
        notify(
          terminal ??
            (initExpired
              ? new ClientError(
                  "limit",
                  "Subscription initialization budget exhausted",
                )
              : error),
          "terminal",
        );
        break;
      }
      recoveringSince ??= performance.now();
      if (
        recoveries >= reconnect.attempts ||
        performance.now() - recoveringSince + reconnect.backoffMs >=
          reconnect.withinMs
      ) {
        notify(
          new ClientError(
            "transport",
            "Subscription reconnect budget exhausted",
            { cause: error },
          ),
          "terminal",
        );
        break;
      }
      notify(error, "disconnect");
      recoveries++;
      let stopBackoff: (() => void) | undefined;
      try {
        await abortable(
          joined,
          () =>
            new Promise<void>((resolve) => {
              stopBackoff = deadline(reconnect.backoffMs, resolve);
            }),
        );
      } catch (error) {
        if (!joined.aborted) throw error;
      } finally {
        stopBackoff?.();
      }
    }
  };
  const done = run();
  return {
    done,
    refresh: () => refresh(),
    refreshIfIdle: () => {
      for (const state of views) {
        if (state.busy) continue;
        state.demand++;
        pump(state);
      }
    },
    close: async () => {
      lifetime.abort();
      await done;
    },
  };
}
