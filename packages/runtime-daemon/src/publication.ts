import { randomUUID } from "node:crypto";
import {
  openFactStore,
  type Entry,
  type Pair,
  type Plan,
} from "./publication-store.js";
import { BusinessError } from "./rpc.js";

export type PrivatePublicationHost = {
  verify(): Promise<void>;
  pair(scope: string): Promise<Pair>;
  protect(scope: string, attempt: string, candidate: string): Promise<void>;
  protected(
    scope: string,
    attempt: string,
    candidate: string,
  ): Promise<boolean>;
  complete(candidate: string): Promise<boolean>;
  unprotect(scope: string, attempt: string, candidate: string): Promise<void>;
  pins?(scope: string): Promise<readonly { name: string; cid: string }[]>;
  token(value: string): Promise<string>;
  publish(scope: string, before: Pair, after: Pair): Promise<boolean>;
  cancel(
    scope: string,
    expected: string | null,
    fence: string,
  ): Promise<boolean>;
};

type Input = {
  key: string;
  fingerprint: string;
  scope: string;
  timestamp: number;
  retainUntil: number;
  generation?: string;
  authorize(): void;
  afterCommit?(): void;
  freeze?(): Promise<unknown>;
  authorizeInputs?(inputs: unknown): void;
  build(
    base: Readonly<Pair & { generation: string | null }>,
    inputs: unknown,
  ): Promise<Plan & { release?(): Promise<void> }>;
};
type Options = {
  home: string;
  homeId: string;
  host: PrivatePublicationHost;
  initialize?: boolean;
  report?: (code: "DEPENDENCY_FAILURE" | "COMMIT_UNKNOWN") => void;
};

const same = (left: Pair, right: Pair) =>
  left.root === right.root && left.fence === right.fence;

export function openPublication(options: Options) {
  const { host, report } = options;
  const store = openFactStore(
    options.home,
    options.homeId,
    options.initialize === true,
  );
  const queues = new Map<string, { tail: Promise<void>; count: number }>();
  const active = new Map<string, string>();
  const unrecorded = new Set<string>();
  let ready = false;
  let closed = false;
  let recovering = false;
  let fatal = false;

  function persist<T>(write: () => T): T {
    try {
      return write();
    } catch (error) {
      if (!(error instanceof BusinessError)) {
        fatal = true;
        report?.("DEPENDENCY_FAILURE");
      }
      throw error;
    }
  }

  async function verify() {
    try {
      await host.verify();
    } catch {
      report?.("DEPENDENCY_FAILURE");
      throw new BusinessError("UNAVAILABLE");
    }
  }

  function uncertain(current: Entry): never {
    unrecorded.add(current.scope);
    report?.("COMMIT_UNKNOWN");
    try {
      persist(() => store.unknown(current.key));
      unrecorded.delete(current.scope);
    } catch {
      // The durable prepared row remains the recovery evidence.
    }
    throw new BusinessError("COMMIT_UNKNOWN");
  }

  async function cleanup(current: Entry) {
    if (!current.cleanup || !current.candidate) return;
    try {
      await verify();
      await host.unprotect(current.scope, current.attempt, current.candidate);
    } catch {
      report?.("DEPENDENCY_FAILURE");
      return;
    }
    try {
      persist(() => store.cleaned(current.key));
    } catch {
      // The durable terminal result is independent of pin bookkeeping.
      report?.("DEPENDENCY_FAILURE");
    }
  }

  function get(key: string) {
    const current = store.entry(key);
    if (!current) throw new Error("REQUEST_MISSING");
    return current;
  }

  async function work(input: Input) {
    const { scope } = input;
    input.authorize();
    if (fatal) throw new BusinessError("UNAVAILABLE");
    if (blocked(scope)) throw new BusinessError("COMMIT_UNKNOWN");
    const before = store.checkpoint(scope);
    if (
      input.generation !== undefined &&
      before.generation !== input.generation
    )
      throw new BusinessError("STALE");
    await verify();
    if (!same(before, await host.pair(scope))) {
      persist(() => store.quarantine(scope));
      report?.("COMMIT_UNKNOWN");
      throw new BusinessError("COMMIT_UNKNOWN");
    }
    input.authorize();
    const inputs = input.freeze ? await input.freeze() : null;
    input.authorize();
    input.authorizeInputs?.(inputs);
    persist(() => store.claim({ ...input, attempt: randomUUID(), inputs }));
    let current = get(input.key);
    let sent = false;
    let committed = false;
    let diverged = false;
    let release: (() => Promise<void>) | undefined;
    try {
      const { release: dispose, ...plan } = await input.build(before, inputs);
      release = dispose;
      input.authorize();
      input.authorizeInputs?.(inputs);
      if (fatal) throw new BusinessError("UNAVAILABLE");
      if (plan.candidate !== before.root) {
        if (plan.candidate === null || plan.generation === null)
          throw new Error("INVALID_PUBLICATION_CANDIDATE");
        const candidate = plan.candidate;
        await verify();
        persist(() => store.protect(current.key, before, candidate));
        current = get(current.key);
        await host.protect(scope, current.attempt, candidate);
        if (
          !(await host.protected(scope, current.attempt, candidate)) ||
          !(await host.complete(candidate))
        )
          throw new BusinessError("UNAVAILABLE");
        const fence = await host.token(randomUUID());
        if (fence === before.fence) throw new Error("FENCE_REUSED");
        persist(() => store.prepare(current.key, fence, plan));
        current = get(current.key);
        try {
          await verify();
          if (!(await host.protected(scope, current.attempt, candidate)))
            throw new BusinessError("UNAVAILABLE");
        } catch {
          sent = true;
          throw new BusinessError("COMMIT_UNKNOWN");
        }
        input.authorize();
        input.authorizeInputs?.(inputs);
        if (fatal) throw new BusinessError("UNAVAILABLE");
        const after = { root: candidate, fence, generation: plan.generation };
        sent = true;
        if (!(await host.publish(scope, before, after))) {
          sent = false;
          diverged = !same(before, await host.pair(scope));
          throw new BusinessError("STALE");
        }
        persist(() => store.finish(current, after, plan));
      } else {
        if (plan.generation !== before.generation)
          throw new Error("GENERATION_CHANGED_WITHOUT_PUBLICATION");
        diverged = !same(before, await host.pair(scope));
        if (diverged) throw new BusinessError("COMMIT_UNKNOWN");
        input.authorize();
        input.authorizeInputs?.(inputs);
        persist(() => store.finish(current, before, plan));
      }
      committed = true;
      input.afterCommit?.();
      await cleanup(current);
      return plan.result;
    } catch (error) {
      if (committed) throw error;
      if (sent) {
        if (fatal) {
          unrecorded.add(scope);
          report?.("COMMIT_UNKNOWN");
          throw new BusinessError("COMMIT_UNKNOWN");
        }
        return uncertain(current);
      }
      if (fatal) throw error;
      const outcome =
        error instanceof BusinessError
          ? error
          : new BusinessError("UNAVAILABLE");
      if (!(error instanceof BusinessError)) report?.("DEPENDENCY_FAILURE");
      persist(() => store.finish(current, before, outcome));
      if (diverged) persist(() => store.quarantine(scope));
      await cleanup(current);
      throw outcome;
    } finally {
      try {
        await release?.();
      } catch {
        report?.("DEPENDENCY_FAILURE");
      }
    }
  }

  function blocked(scope: string) {
    return (
      !ready || fatal || closed || unrecorded.has(scope) || store.blocked(scope)
    );
  }

  async function execute(input: Input) {
    if (closed || fatal || !ready || recovering)
      throw new BusinessError("UNAVAILABLE");
    input.authorize();
    store.expiry(input.timestamp);
    const previous = store.entry(input.key);
    if (previous && previous.fingerprint !== input.fingerprint)
      throw new BusinessError("INVALID_ARGUMENT");
    if (
      input.generation !== undefined &&
      store.checkpoint(input.scope).generation !== input.generation
    )
      throw new BusinessError("STALE");
    const inflight = active.get(input.key);
    if (inflight !== undefined)
      throw new BusinessError(
        inflight === input.fingerprint ? "BUSY" : "INVALID_ARGUMENT",
      );
    if (blocked(input.scope)) throw new BusinessError("COMMIT_UNKNOWN");
    if (previous) {
      input.authorizeInputs?.(previous.inputs);
      if (previous.state === "committed" && previous.plan)
        return previous.plan.result;
      if (previous.state === "failed" && previous.failed) throw previous.failed;
      throw new BusinessError("COMMIT_UNKNOWN");
    }
    const queue = queues.get(input.scope) ?? {
      tail: Promise.resolve(),
      count: 0,
    };
    if (queue.count >= 65) throw new BusinessError("BUSY");
    const turn = queue.tail;
    const done = Promise.withResolvers<void>();
    queue.tail = done.promise;
    queue.count++;
    queues.set(input.scope, queue);
    active.set(input.key, input.fingerprint);
    try {
      await turn;
      return await work(input);
    } finally {
      active.delete(input.key);
      if (--queue.count === 0) queues.delete(input.scope);
      done.resolve();
    }
  }

  async function reconcile(current: Entry) {
    const { key, scope, base, candidate, fence, plan } = current;
    if (current.state === "committed" || current.state === "failed")
      return cleanup(current);
    if (current.state === "received") {
      persist(() =>
        store.finish(
          current,
          store.checkpoint(scope),
          new BusinessError("UNAVAILABLE"),
        ),
      );
      return cleanup(current);
    }
    if (
      !base ||
      !candidate ||
      !fence ||
      !plan ||
      base.root === candidate ||
      plan.candidate !== candidate
    )
      return uncertain(current);
    await verify();
    let pair = await host.pair(scope);
    let cancel = current.cancel;
    if (pair.fence === base.fence) {
      if (!cancel) {
        const value = randomUUID();
        cancel = await host.token(value);
        if (cancel === fence || cancel === base.fence)
          return uncertain(current);
        const token = cancel;
        persist(() => store.cancel(key, token, value));
      } else if (
        !current.cancelValue ||
        (await host.token(current.cancelValue)) !== cancel
      ) {
        return uncertain(current);
      }
      await verify();
      await host.cancel(scope, base.fence, cancel);
      pair = await host.pair(scope);
    }
    if (
      pair.root === candidate &&
      pair.fence === fence &&
      (await host.complete(candidate))
    ) {
      persist(() =>
        store.finish(current, { ...pair, generation: plan.generation }, plan),
      );
    } else if (
      pair.root === base.root &&
      cancel &&
      pair.fence === cancel &&
      (await host.protected(scope, current.attempt, candidate)) &&
      (await host.complete(candidate))
    ) {
      persist(() =>
        store.finish(
          current,
          { ...base, fence: cancel },
          new BusinessError("UNAVAILABLE"),
        ),
      );
    } else return uncertain(current);
    await cleanup(current);
  }

  return {
    execute,
    blocked,
    factVersion: store.factVersion,
    fact: store.fact,
    busy: (scope: string) => queues.has(scope),
    belongs: store.belongs,
    scopes: store.scopes,
    checkpoint: store.checkpoint,
    scope(key: string) {
      return store.entry(key)?.scope;
    },
    async drain() {
      await Promise.all([...queues.values()].map(({ tail }) => tail));
      if (unrecorded.size > 0) throw new BusinessError("COMMIT_UNKNOWN");
    },
    async recover(
      restore?: (blocked: (scope: string) => boolean) => Promise<void>,
    ) {
      if (closed || fatal || queues.size || recovering)
        throw new BusinessError("UNAVAILABLE");
      recovering = true;
      ready = false;
      try {
        await verify();
        for (const entry of store.pending()) {
          try {
            await reconcile(entry);
          } catch (error) {
            if (fatal) throw error;
            if (!(
              error instanceof BusinessError && error.code === "COMMIT_UNKNOWN"
            )) {
              report?.("COMMIT_UNKNOWN");
              persist(() => store.quarantine(entry.scope));
            }
          }
          for (const scope of store.scopes()) {
            if (store.blocked(scope)) continue;
            try {
              if (same(store.checkpoint(scope), await host.pair(scope)))
                continue;
            } catch {
              report?.("DEPENDENCY_FAILURE");
            }
            persist(() => store.quarantine(scope));
            report?.("COMMIT_UNKNOWN");
          }
        }
        await restore?.((scope) => store.blocked(scope));
        ready = true;
      } finally {
        recovering = false;
      }
    },
    async maintain(now: number, ttlMs: number) {
      if (!ready || closed || fatal) throw new BusinessError("UNAVAILABLE");
      for (const entry of store.pending()) {
        if (
          !queues.has(entry.scope) &&
          (entry.state === "committed" || entry.state === "failed")
        )
          await cleanup(entry);
      }
      if (host.pins) {
        for (const scope of store.scopes()) {
          if (queues.has(scope) || blocked(scope)) continue;
          try {
            await verify();
            for (const { name, cid } of await host.pins(scope)) {
              if (store.pinCanRemove(scope, name, cid))
                await host.unprotect(scope, name, cid);
              else if (!queues.has(scope)) report?.("COMMIT_UNKNOWN");
            }
          } catch {
            report?.("DEPENDENCY_FAILURE");
          }
        }
      }
      persist(() => store.expire(now, ttlMs));
    },
    async close() {
      if (closed) return;
      if (recovering) throw new BusinessError("BUSY");
      closed = true;
      await Promise.all([...queues.values()].map(({ tail }) => tail));
      store.close();
    },
  };
}
