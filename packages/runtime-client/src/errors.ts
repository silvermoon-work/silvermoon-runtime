import type { Issue, Request, Response } from "@silvermoon-ai/runtime-protocol";
import type { WriteIntent } from "./client.js";

type RpcError = Extract<Response, { error: object }>["error"];
type ErrorKind =
  | "input"
  | "protocol"
  | "business"
  | "transport"
  | "cancelled"
  | "limit"
  | "preset";
type Commit = "not-sent" | "pending" | "unknown" | "rejected";

export class ClientError extends Error {
  readonly method?: Request["method"];
  readonly id?: string;
  readonly commit?: Commit;
  readonly issue?: Pick<Issue, "rule" | "path">;
  readonly discardPages?: boolean;
  declare readonly rpc?: RpcError;
  declare readonly intent?: WriteIntent<
    Extract<Response, { result: unknown }>["result"]
  >;
  declare readonly preset?: {
    squadId?: string;
    retainedEmptySquad?: boolean;
    entry?: string;
  };

  constructor(
    readonly kind: ErrorKind,
    message: string,
    options: {
      request?: Request;
      commit?: Commit;
      issue?: Issue;
      rpc?: RpcError;
      cause?: unknown;
    } = {},
  ) {
    super(message, { cause: options.cause });
    this.name = "ClientError";
    if (options.request)
      ({ method: this.method, id: this.id } = options.request);
    if (options.commit) this.commit = options.commit;
    if (options.issue)
      this.issue = { rule: options.issue.rule, path: options.issue.path };
    if (options.rpc) {
      Object.defineProperty(this, "rpc", { value: options.rpc });
      if ("data" in options.rpc && options.rpc.data.code === "CURSOR_STALE")
        this.discardPages = true;
    }
  }
}

export class NotSentError extends Error {}

export function positive(value: number, label: string) {
  if (!Number.isSafeInteger(value) || value <= 0)
    throw new ClientError("input", `${label} must be a positive safe integer`);
  return value;
}

export function cancelled(signal?: AbortSignal) {
  if (signal?.aborted)
    throw new ClientError("cancelled", "Operation cancelled");
}

export async function abortable<T>(
  signal: AbortSignal,
  run: () => T | PromiseLike<T>,
  late?: (value: T) => void | PromiseLike<void>,
): Promise<T> {
  cancelled(signal);
  let onAbort: () => void = () => undefined;
  const task = Promise.resolve().then(() => {
    cancelled(signal);
    return run();
  });
  const abort = new Promise<never>((_, reject) => {
    onAbort = () => reject(new ClientError("cancelled", "Operation cancelled"));
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    const value = await Promise.race([task, abort]);
    cancelled(signal);
    return value;
  } catch (error) {
    if (signal.aborted && late)
      void task.then(late, () => undefined).catch(() => undefined);
    throw error;
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}
