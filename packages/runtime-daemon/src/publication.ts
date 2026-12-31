import { randomUUID } from "node:crypto";
import {
  openFactStore,
  type Checkpoint,
  type Entry,
  type Pair,
  type Plan,
  type Quarantine,
} from "./publication-store.js";
import { BusinessError } from "./rpc.js";

export type PrivatePublicationHost = {
  verify(probe?: "temporary-root"): Promise<void>;
  assertActive?(): void;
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
  cancel(scope: string, expected: Pair, fence: string): Promise<boolean | Pair>;
};

export type PublicationBuild = Plan & {
  release?(): Promise<void>;
  handoff?(): Promise<void>;
};

type Input = {
  key: string;
  fingerprint: string;
  scope: string;
  timestamp: number;
  retainUntil: number;
  generation?: string;
  authorize(): void;
  afterCommit?(plan: Plan): void;
  freeze?(): Promise<unknown>;
  authorizeInputs?(inputs: unknown): void;
  build(
    base: Readonly<Pair & { generation: string | null }>,
    inputs: unknown,
  ): Promise<PublicationBuild>;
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
const sameCheckpoint = (left: Checkpoint, right: Checkpoint) =>
  same(left, right) && left.generation === right.generation;

function preparedPublication(entry: Entry) {
  const { base, candidate, fence, cancel, cancelValue, plan } = entry;
  if (
    !base ||
    !candidate ||
    !fence ||
    !plan ||
    base.root === candidate ||
    base.fence === fence ||
    plan.candidate !== candidate ||
    (cancel !== null &&
      (!cancelValue || cancel === base.fence || cancel === fence))
  )
    return null;
  return { base, candidate, fence, plan, cancel, cancelValue };
}

export function resumePairMatches(
  checkpoint: Checkpoint,
  actual: Pair,
  pending?: Entry,
) {
  if (pending?.base && !sameCheckpoint(checkpoint, pending.base)) return false;
  if (same(checkpoint, actual)) return true;
  const prepared =
    pending && pending.state !== "received" && preparedPublication(pending);
  if (!prepared) return false;
  const { base, candidate, fence, cancel } = prepared;
  return (
    same(actual, { root: candidate, fence }) ||
    (cancel !== null && same(actual, { root: base.root, fence: cancel }))
  );
}

export function openPublication(options: Options) {
  const { host, report } = options;
  const store = openFactStore(
    options.home,
    options.homeId,
    options.initialize === true,
    host.assertActive,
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

  async function verify(probe?: "temporary-root") {
    try {
      await host.verify(probe);
    } catch {
      report?.("DEPENDENCY_FAILURE");
      try {
        host.assertActive?.();
      } catch {
        fatal = true;
      }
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

  function quarantine(scope: string, reason: Quarantine) {
    persist(() => store.quarantine(scope, reason));
    report?.("COMMIT_UNKNOWN");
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
      quarantine(scope, "checkpoint-mismatch");
      throw new BusinessError("COMMIT_UNKNOWN");
    }
    input.authorize();
    const inputs = input.freeze ? await input.freeze() : null;
    await verify();
    input.authorize();
    input.authorizeInputs?.(inputs);
    persist(() => store.claim({ ...input, attempt: randomUUID(), inputs }));
    let current = get(input.key);
    let sent = false;
    let committed = false;
    let diverged = false;
    let release: (() => Promise<void>) | undefined;
    try {
      const {
        release: dispose,
        handoff,
        ...plan
      } = await input.build(before, inputs);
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
        if (handoff) {
          await handoff();
          release = undefined;
        }
        const fence = await host.token(randomUUID());
        if (fence === before.fence) throw new Error("FENCE_REUSED");
        persist(() => store.prepare(current.key, fence, plan));
        current = get(current.key);
        try {
          await verify("temporary-root");
        } catch (error) {
          quarantine(scope, "continuity-unverified");
          throw error;
        }
        try {
          if (!(await host.protected(scope, current.attempt, candidate)))
            throw new BusinessError("COMMIT_UNKNOWN");
        } catch {
          quarantine(scope, "candidate-unverified");
          throw new BusinessError("COMMIT_UNKNOWN");
        }
        input.authorize();
        input.authorizeInputs?.(inputs);
        if (fatal) throw new BusinessError("UNAVAILABLE");
        const after = { root: candidate, fence, generation: plan.generation };
        sent = true;
        let published: boolean;
        try {
          published = await host.publish(scope, before, after);
        } catch (error) {
          if (error instanceof BusinessError && error.code === "UNAVAILABLE")
            quarantine(scope, "continuity-unverified");
          throw error;
        }
        if (!published) {
          sent = false;
          diverged = true;
          throw new BusinessError("STALE");
        }
        await verify();
        persist(() => store.finish(current, after, plan));
      } else {
        if (plan.generation !== before.generation)
          throw new Error("GENERATION_CHANGED_WITHOUT_PUBLICATION");
        diverged = !same(before, await host.pair(scope));
        if (diverged) throw new BusinessError("COMMIT_UNKNOWN");
        input.authorize();
        input.authorizeInputs?.(inputs);
        await verify();
        persist(() => store.finish(current, before, plan));
      }
      committed = true;
      input.afterCommit?.(plan);
      await cleanup(current);
      return plan.result;
    } catch (error) {
      if (committed) throw error;
      if (!fatal && store.quarantined(scope)) throw error;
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
      persist(() =>
        store.finish(
          current,
          before,
          outcome,
          diverged ? "unexpected-pair" : null,
        ),
      );
      if (diverged) report?.("COMMIT_UNKNOWN");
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
    host.assertActive?.();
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
    const { key, scope } = current;
    if (store.quarantined(scope)) return;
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
    const prepared = preparedPublication(current);
    if (!prepared || !sameCheckpoint(store.checkpoint(scope), prepared.base))
      return quarantine(scope, "invalid-prepared");
    const { base, candidate, fence, plan, cancelValue } = prepared;
    await verify();
    let pair = await host.pair(scope);
    let cancel = current.cancel;
    const published = () => same(pair, { root: candidate, fence });
    const canceled = () =>
      cancel !== null && same(pair, { root: base.root, fence: cancel });
    if (!same(pair, base) && !published() && !canceled())
      return quarantine(scope, "unexpected-pair");
    if (
      !(await host.protected(scope, current.attempt, candidate)) ||
      !(await host.complete(candidate))
    )
      return quarantine(scope, "candidate-unverified");
    if (cancel && (!cancelValue || (await host.token(cancelValue)) !== cancel))
      return quarantine(scope, "invalid-prepared");
    if (same(pair, base)) {
      if (!cancel) {
        const value = randomUUID();
        cancel = await host.token(value);
        if (cancel === fence || cancel === base.fence)
          return quarantine(scope, "invalid-prepared");
        const token = cancel;
        persist(() => store.cancel(key, token, value));
      }
      await verify("temporary-root");
      let canceledAt: boolean | Pair;
      try {
        canceledAt = await host.cancel(scope, base, cancel);
      } catch (error) {
        if (error instanceof BusinessError && error.code === "UNAVAILABLE")
          return quarantine(scope, "continuity-unverified");
        return uncertain(current);
      }
      // Do not discard a conflict snapshot in favor of a later matching value.
      pair =
        typeof canceledAt === "boolean" ? await host.pair(scope) : canceledAt;
      if (same(pair, base)) return uncertain(current);
    }
    if (published()) {
      persist(() =>
        store.finish(current, { ...pair, generation: plan.generation }, plan),
      );
    } else if (cancel && canceled()) {
      persist(() =>
        store.finish(
          current,
          { ...base, fence: cancel },
          new BusinessError("UNAVAILABLE"),
        ),
      );
    } else return quarantine(scope, "unexpected-pair");
    await cleanup(current);
  }

  return {
    execute,
    blocked,
    factVersion: store.factVersion,
    fact: store.fact,
    facts: store.facts,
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
        await verify("temporary-root");
        for (const entry of store.pending()) {
          try {
            await reconcile(entry);
          } catch (error) {
            if (fatal) throw error;
            if (!(
              error instanceof BusinessError && error.code === "COMMIT_UNKNOWN"
            )) {
              quarantine(entry.scope, "continuity-unverified");
            }
          }
        }
        for (const scope of store.scopes()) {
          if (store.blocked(scope)) continue;
          let reason: Quarantine = "checkpoint-mismatch";
          try {
            if (same(store.checkpoint(scope), await host.pair(scope))) continue;
          } catch {
            reason = "continuity-unverified";
            report?.("DEPENDENCY_FAILURE");
          }
          quarantine(scope, reason);
        }
        await verify();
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
      await verify();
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
