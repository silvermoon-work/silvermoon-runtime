import { randomUUID } from "node:crypto";
import { BusinessError } from "./rpc.js";

type Lease = Readonly<{
  id: string;
  squadId: string;
  executionId: string;
  keys: readonly string[];
}>;

export class ResourcePool {
  readonly #leases = new Map<string, Lease>();
  readonly #keys = new Set<string>();
  readonly #counts = new Map<string, number>();
  readonly #squadLimits = new Map<string, number>();
  #limit: number;

  constructor(limit = 8) {
    this.#limit = limit;
    this.resize(limit);
  }

  resize(limit: number, squadId?: string) {
    if (!Number.isSafeInteger(limit) || limit < 0)
      throw new RangeError("INVALID_CONCURRENCY");
    if (squadId === undefined) this.#limit = limit;
    else this.#squadLimits.set(squadId, limit);
  }

  hasLease(squadId: string) {
    return this.#counts.has(squadId);
  }

  hasExecution(executionId: string) {
    return this.#leases.has(executionId);
  }

  reserve(
    squadId: string,
    executionId: string,
    keys: readonly string[],
  ): Lease | undefined {
    const count = this.#counts.get(squadId) ?? 0;
    if (
      this.#leases.size >= this.#limit ||
      count >= (this.#squadLimits.get(squadId) ?? this.#limit) ||
      this.#leases.has(executionId) ||
      keys.some((key) => this.#keys.has(key))
    )
      return;
    const lease = Object.freeze({
      id: randomUUID(),
      squadId,
      executionId,
      keys: Object.freeze([...new Set(keys)]),
    });
    this.#leases.set(executionId, lease);
    this.#counts.set(squadId, count + 1);
    for (const key of lease.keys) this.#keys.add(key);
    return lease;
  }

  release(executionId: string, leaseId: string) {
    const lease = this.#leases.get(executionId);
    if (!lease || lease.id !== leaseId) return false;
    const count = this.#counts.get(lease.squadId)! - 1;
    if (count) this.#counts.set(lease.squadId, count);
    else this.#counts.delete(lease.squadId);
    this.#leases.delete(executionId);
    for (const key of lease.keys) this.#keys.delete(key);
    return true;
  }
}

export type SquadInstance = {
  runtimeId: string;
  lifetime: AbortSignal;
  read(...args: unknown[]): unknown | Promise<unknown>;
  close(): Promise<void>;
};

type Entry = {
  opening: Promise<SquadInstance>;
  lifetime: AbortController;
  pending: number;
  ready?: boolean;
  stopping?: Promise<void>;
  idle?: NodeJS.Timeout;
};

export class SquadCleanupUnconfirmed extends Error {
  constructor(cause: unknown) {
    super("SQUAD_CLEANUP_UNCONFIRMED", { cause });
  }
}

export class SquadRouter {
  readonly #entries = new Map<string, Entry>();
  readonly #failures = new Map<
    string,
    { first: number; count: number; until: number }
  >();
  #stopped = false;

  constructor(
    readonly spawn: (
      squadId: string,
      runtimeId: string,
      signal: AbortSignal,
    ) => Promise<SquadInstance>,
    readonly isolate: (squadId: string) => void | Promise<void>,
    readonly now = Date.now,
    readonly busy: (squadId: string) => boolean = () => false,
    readonly reportCleanupFailure = () => {},
  ) {}

  available(squadId: string) {
    return (
      !this.#stopped &&
      (this.#failures.get(squadId)?.until ?? 0) <= this.now() &&
      !this.#entries.get(squadId)?.lifetime.signal.aborted
    );
  }

  loaded(squadId: string) {
    const entry = this.#entries.get(squadId);
    return entry?.ready === true && !entry.lifetime.signal.aborted;
  }

  async #close(squadId: string, entry: Entry, unexpected: boolean) {
    entry.stopping ??= Promise.resolve().then(async () => {
      entry.lifetime.abort();
      clearTimeout(entry.idle);
      if (unexpected) {
        const now = this.now();
        const previous = this.#failures.get(squadId);
        const count =
          previous && now - previous.first < 60_000 ? previous.count + 1 : 1;
        this.#failures.set(squadId, {
          first: count === 1 ? now : previous!.first,
          count,
          until: now + (count >= 3 ? 60_000 : 1000 * 2 ** (count - 1)),
        });
      }
      const results = await Promise.allSettled([
        Promise.resolve().then(() => this.isolate(squadId)),
        entry.opening.then(
          (instance) => instance.close(),
          (error: unknown) => {
            if (error instanceof SquadCleanupUnconfirmed) throw error;
          },
        ),
      ]);
      const errors = results.flatMap((result) =>
        result.status === "rejected" ? [result.reason] : [],
      );
      if (errors.length)
        throw new AggregateError(errors, "SQUAD_CLEANUP_UNCONFIRMED");
      if (this.#entries.get(squadId) === entry) this.#entries.delete(squadId);
    });
    return entry.stopping;
  }

  async use<T>(
    squadId: string,
    signal: AbortSignal,
    operation: (instance: SquadInstance, signal: AbortSignal) => T | Promise<T>,
  ): Promise<T> {
    if (!this.available(squadId)) throw new BusinessError("UNAVAILABLE");
    let entry = this.#entries.get(squadId);
    if (!entry) {
      const lifetime = new AbortController();
      const opening = Promise.resolve().then(() =>
        this.spawn(
          squadId,
          randomUUID(),
          AbortSignal.any([lifetime.signal, AbortSignal.timeout(10_000)]),
        ),
      );
      const created: Entry = { opening, lifetime, pending: 0 };
      entry = created;
      this.#entries.set(squadId, created);
      const fail = () => {
        if (!created.lifetime.signal.aborted) {
          created.lifetime.abort();
          // A failed cleanup stays in the map and keeps this Squad unavailable.
          void this.#close(squadId, created, true).catch(
            this.reportCleanupFailure,
          );
        }
      };
      void opening.then((instance) => {
        if (instance.lifetime.aborted) fail();
        else {
          created.ready = true;
          instance.lifetime.addEventListener("abort", fail, { once: true });
        }
      }, fail);
    }
    if (entry.lifetime.signal.aborted) throw new BusinessError("UNAVAILABLE");
    if (entry.pending >= 80) throw new BusinessError("BUSY");
    clearTimeout(entry.idle);
    entry.pending += 1;
    try {
      const active = AbortSignal.any([entry.lifetime.signal, signal]);
      return await abortable(
        entry.opening.then((instance) => {
          active.throwIfAborted();
          return operation(instance, active);
        }),
        active,
      );
    } catch (error) {
      if (error instanceof BusinessError) throw error;
      throw new BusinessError("UNAVAILABLE");
    } finally {
      entry.pending -= 1;
      if (!entry.pending && !entry.lifetime.signal.aborted) {
        const current = entry;
        const unload = () => {
          try {
            if (!this.busy(squadId)) {
              void this.#close(squadId, current, false).catch(
                this.reportCleanupFailure,
              );
              return;
            }
          } catch {
            this.reportCleanupFailure();
          }
          current.idle = setTimeout(unload, 300_000).unref();
        };
        current.idle = setTimeout(unload, 300_000).unref();
      }
    }
  }

  read(squadId: string, signal: AbortSignal, ...args: unknown[]) {
    return this.use(squadId, signal, (instance) => instance.read(...args));
  }

  async close() {
    this.#stopped = true;
    const results = await Promise.allSettled(
      [...this.#entries].map(([squadId, entry]) =>
        this.#close(squadId, entry, false),
      ),
    );
    if (results.some((result) => result.status === "rejected"))
      throw new Error("SQUAD_CLEANUP_UNCONFIRMED");
  }
}

export async function abortable<T>(operation: Promise<T>, signal: AbortSignal) {
  const { promise, reject } = Promise.withResolvers<never>();
  const abort = () => reject(signal.reason);
  try {
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
    return await Promise.race([operation, promise]);
  } finally {
    signal.removeEventListener("abort", abort);
  }
}
