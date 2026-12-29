import {
  actions,
  checkEvent,
  checkFile,
  checkProtocolError,
  checkRequest,
  checkResponse,
  responseChannel,
} from "@silvermoon-ai/runtime-protocol";
import type {
  Method,
  Params,
  Request,
  Result,
} from "@silvermoon-ai/runtime-protocol";
import { abortable, ClientError, NotSentError, positive } from "./errors.js";
import { collect, pages } from "./pages.js";
import type { PageMethod, PageOptions, PageQuery } from "./pages.js";
import { observe } from "./observe.js";
import type { Observation, ObserveOptions } from "./observe.js";
import { wait } from "./wait.js";
import type { WaitOptions } from "./wait.js";
import { importPreset } from "./preset-import.js";
import type { ImportOptions } from "./preset-import.js";
import { exportPreset } from "./preset-export.js";
import type { ExportOptions } from "./preset-export.js";

type Source<T> = AsyncIterable<T> | Iterable<T>;
type MaybePromise<T> = T | PromiseLike<T>;
type Close = () => MaybePromise<void>;
export type Binding = Readonly<{
  home: string;
  principal: string;
  dispatch: string | null;
}>;
export type FileMeta = Result<"artifact.read">;
export type FileRead<M extends FileMeta = FileMeta> = {
  meta: M;
  bytes: AsyncIterable<Uint8Array>;
  close: () => Promise<void>;
};
export type Subscription = {
  events: AsyncIterable<Result<"runtime.subscribe">>;
  close: () => Promise<void>;
};
type WireFile = {
  kind: "file";
  meta: unknown;
  bytes: Source<Uint8Array>;
  close: Close;
};
type WireEvents = { kind: "sse"; events: Source<unknown>; close: Close };
type WireError = { kind: "rpc"; response: unknown };
export type Transport = {
  binding: Binding;
  rpc: (
    request: Request,
    signal: AbortSignal,
    serialized: string,
  ) => MaybePromise<unknown>;
  file: (
    request: Request,
    signal: AbortSignal,
  ) => MaybePromise<WireFile | WireError>;
  subscribe: (
    request: Request,
    signal: AbortSignal,
  ) => MaybePromise<WireEvents | WireError>;
};
export type CallOptions = { signal?: AbortSignal };
export type ClientOptions = {
  transport: Transport;
  maxRequestBytes?: number;
  now?: () => number;
  random?: (bytes: Uint8Array) => void;
};
type AssetGet = "role.get" | "checker.get" | "template.get";
type CallArgs = {
  [M in Method]: [method: M, params: Params<M>, options?: CallOptions];
}[Method];
type CallResult<M extends Method, P> = M extends "runtime.subscribe"
  ? Subscription
  : M extends "wiki.get"
    ? FileRead<Result<"wiki.get">>
    : M extends "artifact.read"
      ? FileRead
      : M extends AssetGet
        ? P extends { read: { kind: "file" } }
          ? FileRead
          : P extends { read: { kind: "info" } }
            ? Result<M>
            : Result<M> | FileRead
        : Result<M>;
type WriteMethod =
  | {
      [M in Method]: Params<M> extends { generation: string } ? M : never;
    }[Method]
  | "squad.create"
  | "note.save"
  | "policy.put"
  | "batch";
type WriteArgs = {
  [M in WriteMethod]: [
    method: M,
    params: M extends "batch"
      ? Params<M> & { mode: { kind: "write" } }
      : Params<M>,
  ];
}[WriteMethod];
export type RetryOptions = CallOptions & {
  transport?: Transport;
  verified?: true;
};
export type WriteIntent<T> = {
  readonly id: string;
  send(options?: CallOptions): Promise<T>;
  retry(options?: RetryOptions): Promise<T>;
  dispose(): void;
};
type AnyResult = Result<Method> | FileRead | Subscription;
type Prepared = { request: Request; serialized: string; write: boolean };
const inert = new AbortController().signal;
const encoder = new TextEncoder();
const isWrite = (request: Request) =>
  request.method === "batch"
    ? request.params.mode.kind === "write"
    : actions[request.method].access === "write";

function uuidV7(time: number, random: (bytes: Uint8Array) => void) {
  if (!Number.isSafeInteger(time) || time < 0 || time >= 2 ** 48)
    throw new ClientError("input", "Invalid UUIDv7 timestamp");
  const bytes = new Uint8Array(16);
  random(bytes.subarray(6));
  for (let i = 5; i >= 0; i--) {
    bytes[i] = time % 256;
    time = Math.floor(time / 256);
  }
  bytes[6] = (bytes[6]! & 15) | 112;
  bytes[8] = (bytes[8]! & 63) | 128;
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join(
    "",
  );
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function freeze(value: unknown) {
  if (value !== null && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const child of Object.values(value)) freeze(child);
  }
}

function sameBinding(a: Binding, b: Binding) {
  return (
    a.home === b.home &&
    a.principal === b.principal &&
    a.dispatch === b.dispatch
  );
}

function closeOnce(close: Close, signal: AbortSignal) {
  const controller = new AbortController();
  let closing: Promise<void> | undefined;
  const onAbort = () => {
    void done().catch(() => undefined);
  };
  const done = () => {
    signal.removeEventListener("abort", onAbort);
    controller.abort();
    return (closing ??= Promise.resolve().then(close));
  };
  signal.addEventListener("abort", onAbort, { once: true });
  if (signal.aborted) onAbort();
  return { close: done, signal: controller.signal };
}

async function* stream<T, U>(
  source: Source<T>,
  request: Request,
  signal: AbortSignal,
  close: () => Promise<void>,
  transform: (item: T) => U,
  finish?: () => void,
) {
  const iterator = (async function* () {
    yield* source;
  })();
  let completed = false;
  try {
    while (true) {
      const step = await abortable(signal, () => iterator.next()).catch(
        (cause: unknown) => {
          throw new ClientError(
            signal.aborted ? "cancelled" : "transport",
            "Runtime stream read failed",
            { request, cause },
          );
        },
      );
      if (step.done) {
        completed = true;
        break;
      }
      yield transform(step.value);
    }
    finish?.();
  } finally {
    await close();
    if (!completed) void iterator.return(undefined).catch(() => undefined);
  }
}

function rpcResult(prepared: Prepared, raw: unknown) {
  const { request, write } = prepared;
  const unbound = checkProtocolError(raw);
  const checked = checkResponse(request, raw);
  if (!checked.ok)
    throw new ClientError("protocol", "Invalid or unassociated RPC response", {
      request,
      issue: checked.issue,
      ...(write ? { commit: "unknown" } : {}),
      ...(unbound.ok ? { rpc: unbound.value.error } : {}),
    });
  if ("result" in checked.value) return checked.value.result;
  const rpc = checked.value.error;
  const code = "data" in rpc ? rpc.data.code : null;
  const commit =
    code === "BUSY"
      ? "pending"
      : code === "COMMIT_UNKNOWN" ||
          code === "UNAVAILABLE" ||
          code === "REQUEST_EXPIRED" ||
          rpc.code === -32603
        ? "unknown"
        : "rejected";
  throw new ClientError(
    code === null ? "protocol" : "business",
    code ?? "RPC protocol error",
    {
      request,
      rpc,
      ...(write ? { commit } : {}),
    },
  );
}

export class RuntimeClient {
  readonly #binding: Binding;
  readonly #transport: Transport;
  readonly #now: () => number;
  readonly #random: (bytes: Uint8Array) => void;
  readonly #maxRequestBytes: number | undefined;

  constructor(options: ClientOptions) {
    this.#transport = options.transport;
    this.#binding = { ...options.transport.binding };
    if (
      !this.#binding.home ||
      !this.#binding.principal ||
      this.#binding.dispatch === ""
    )
      throw new ClientError("input", "Missing authenticated binding");
    this.#now = options.now ?? Date.now;
    this.#random =
      options.random ??
      ((bytes) => {
        crypto.getRandomValues(bytes);
      });
    this.#maxRequestBytes =
      options.maxRequestBytes === undefined
        ? undefined
        : positive(options.maxRequestBytes, "maxRequestBytes");
  }

  #prepare(method: Method, params: unknown): Prepared {
    const id = uuidV7(this.#now(), this.#random);
    const checked = checkRequest({ jsonrpc: "2.0", id, method, params });
    if (!checked.ok)
      throw new ClientError("input", "Invalid Runtime request", {
        issue: checked.issue,
      });
    const request = checked.value;
    const serialized = JSON.stringify(request);
    if (
      this.#maxRequestBytes !== undefined &&
      encoder.encode(serialized).length > this.#maxRequestBytes
    ) {
      throw new ClientError("limit", "Request byte budget exceeded", {
        request,
        commit: "not-sent",
      });
    }
    freeze(request);
    return { request, serialized, write: isWrite(request) };
  }

  async #send(
    prepared: Prepared,
    transport: Transport,
    signal = inert,
  ): Promise<AnyResult> {
    const { request, serialized, write } = prepared;
    if (!sameBinding(this.#binding, transport.binding))
      throw new ClientError("input", "Authenticated binding changed", {
        request,
        commit: "not-sent",
      });
    if (signal.aborted)
      throw new ClientError("cancelled", "Operation cancelled before sending", {
        request,
        ...(write ? { commit: "not-sent" } : {}),
      });
    const send = async <T>(
      fn: () => MaybePromise<T>,
      late?: (value: T) => MaybePromise<void>,
    ) => {
      let started = false;
      try {
        return await abortable(
          signal,
          () => {
            started = true;
            return fn();
          },
          late,
        );
      } catch (cause) {
        throw new ClientError(
          signal.aborted ? "cancelled" : "transport",
          signal.aborted ? "Operation cancelled" : "Runtime transport failed",
          {
            request,
            cause,
            ...(write
              ? {
                  commit:
                    cause instanceof NotSentError || !started
                      ? "not-sent"
                      : "unknown",
                }
              : {}),
          },
        );
      }
    };
    const expected = responseChannel(request);
    if (expected === "json") {
      return rpcResult(
        prepared,
        await send(() => transport.rpc(request, signal, serialized)),
      );
    }
    if (expected === "file") {
      const file = await send(
        () => transport.file(request, signal),
        (late) => {
          if (late.kind === "file") return late.close();
        },
      );
      if (file.kind === "rpc") return rpcResult(prepared, file.response);
      if (file.kind !== "file")
        throw new ClientError("protocol", "Expected a file response", {
          request,
        });
      const channel = closeOnce(() => file.close(), signal);
      const meta = checkFile(request, file.meta);
      if (!meta.ok) {
        await channel.close();
        throw new ClientError("protocol", "Invalid file metadata", {
          request,
          issue: meta.issue,
        });
      }
      let remaining = meta.value.length;
      const bytes = stream(
        file.bytes,
        request,
        channel.signal,
        channel.close,
        (chunk) => {
          if (
            !(chunk instanceof Uint8Array) ||
            (remaining -= chunk.length) < 0
          ) {
            throw new ClientError("protocol", "Invalid file stream length", {
              request,
            });
          }
          return chunk;
        },
        () => {
          if (remaining !== 0)
            throw new ClientError("protocol", "File stream ended early", {
              request,
            });
        },
      );
      return { meta: meta.value, bytes, close: channel.close };
    }
    const subscription = await send(
      () => transport.subscribe(request, signal),
      (late) => {
        if (late.kind === "sse") return late.close();
      },
    );
    if (subscription.kind === "rpc")
      return rpcResult(prepared, subscription.response);
    if (subscription.kind !== "sse")
      throw new ClientError("protocol", "Expected an SSE response", {
        request,
      });
    const channel = closeOnce(() => subscription.close(), signal);
    const events = stream(
      subscription.events,
      request,
      channel.signal,
      channel.close,
      (frame) => {
        const event = checkEvent(frame);
        if (!event.ok)
          throw new ClientError("protocol", "Invalid subscription event", {
            request,
            issue: event.issue,
          });
        return event.value;
      },
    );
    return { events, close: channel.close };
  }

  #intent(prepared: Prepared): WriteIntent<AnyResult> {
    const { request } = prepared;
    let state: "new" | "sending" | "retry" | "unknown" | "sealed" = "new";
    let disposed = false;
    const send = async (retry: boolean, options: RetryOptions = {}) => {
      const transport = options.transport ?? this.#transport;
      if (
        disposed ||
        !(retry
          ? state === "retry" ||
            (state === "unknown" && options.verified === true)
          : state === "new") ||
        !sameBinding(this.#binding, transport.binding)
      ) {
        throw new ClientError(
          "input",
          "Write intent cannot be sent in this state or binding",
          { request },
        );
      }
      state = "sending";
      try {
        const result = await this.#send(prepared, transport, options.signal);
        state = "sealed";
        return result;
      } catch (error) {
        state =
          error instanceof ClientError
            ? error.commit === "pending" || error.commit === "not-sent"
              ? "retry"
              : error.commit === "unknown" &&
                  (!error.rpc ||
                    !("data" in error.rpc) ||
                    error.rpc.data.code !== "REQUEST_EXPIRED")
                ? "unknown"
                : "sealed"
            : "sealed";
        throw error;
      }
    };
    return Object.freeze({
      id: request.id,
      send: (options) => send(false, options),
      retry: (options) => send(true, options),
      dispose: () => {
        disposed = true;
      },
    });
  }

  prepareWrite<A extends WriteArgs>(...args: A): WriteIntent<Result<A[0]>> {
    const prepared = this.#prepare(args[0], args[1]);
    if (!prepared.write)
      throw new ClientError("input", "Expected a write action", {
        request: prepared.request,
      });
    // The checked write has only a JSON success channel.
    return this.#intent(prepared) as WriteIntent<Result<A[0]>>;
  }

  async call<A extends CallArgs>(...args: A): Promise<CallResult<A[0], A[1]>>;
  async call(...[method, params, options]: CallArgs): Promise<AnyResult> {
    const prepared = this.#prepare(method, params);
    if (!prepared.write)
      return this.#send(prepared, this.#transport, options?.signal);
    const intent = this.#intent(prepared);
    try {
      return await intent.send(options);
    } catch (error) {
      if (error instanceof ClientError)
        Object.defineProperty(error, "intent", { value: intent });
      throw error;
    }
  }

  pages<M extends PageMethod>(
    method: M,
    query: PageQuery<NoInfer<M>>,
    options: PageOptions,
  ) {
    return pages(this, method, query, options);
  }

  collect<M extends PageMethod>(
    method: M,
    query: PageQuery<NoInfer<M>>,
    options: PageOptions & { maxItems?: number },
  ) {
    return collect(this, method, query, options);
  }

  observe(options: ObserveOptions): Observation {
    return observe(this, options);
  }

  wait(options: WaitOptions) {
    return wait(this, options);
  }

  importPreset(options: ImportOptions) {
    return importPreset(this, options, this.#maxRequestBytes);
  }

  exportPreset(options: ExportOptions) {
    return exportPreset(this, options);
  }
}

export const createClient = (options: ClientOptions) =>
  new RuntimeClient(options);
