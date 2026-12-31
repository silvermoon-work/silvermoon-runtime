import assert from "node:assert/strict";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export async function makeFixture(backend) {
  const directory = await mkdtemp(join(tmpdir(), "sm-contract-"));
  const home = await realpath(directory);
  const pending = new Map();
  const calls = new Map();
  const commits = [];
  const pairReads = new Map();
  const leases = [];
  let connection;

  function wrap(op, operation) {
    return async (...args) => {
      const count = (calls.get(op) ?? 0) + 1;
      calls.set(op, count);
      if (op === "commit") commits.push(args[0]);
      if (op === "pair")
        pairReads.set(args[0], (pairReads.get(args[0]) ?? 0) + 1);
      const fault = pending.get(op);
      const hit = fault?.at === count;
      if (
        hit &&
        fault.phase !== "afterCommit" &&
        fault.phase !== "observeMissing"
      ) {
        pending.delete(op);
        if (fault.phase === "before") throw fault.error;
        await fault.effect(...args);
      }
      const result = await operation(...args);
      if (hit && fault.phase === "observeMissing") {
        assert.equal(
          result,
          true,
          `${op}: fault must mask an existing candidate`,
        );
        pending.delete(op);
        return false;
      }
      if (hit && fault.phase === "afterCommit") {
        assert.notEqual(result, false, `${op}: expected a committed write`);
        assert.ok(
          op !== "cancel" || result === true,
          "cancel returned a conflict snapshot instead of committing",
        );
        pending.delete(op);
        throw fault.error;
      }
      return result;
    };
  }

  function root(rawRoot, draft = false) {
    return {
      ...rawRoot,
      content: {
        ...rawRoot.content,
        commit: wrap(draft ? "draft.commit" : "commit", (input) =>
          rawRoot.content.commit(input),
        ),
      },
    };
  }

  async function connect(initialize) {
    connection = await backend.connect({
      home,
      initialize,
      wrapRoot: root,
      wrapCommit: (commit) => wrap("commit", commit),
    });
  }

  const fixture = {
    home,
    clock: backend.clock,
    get root() {
      const { raw } = connection;
      return {
        ...root(raw),
        async createTemporaryRoot(input) {
          const draft = await raw.createTemporaryRoot(input);
          let released = false;
          async function release() {
            await draft.release();
            released = true;
          }
          leases.push(() => (released ? undefined : release()));
          return {
            client: root(draft.client, true),
            renew: wrap("renew", (ttl) => draft.renew(ttl)),
            release,
          };
        },
      };
    },
    get peer() {
      return connection.peer();
    },
    get publisher() {
      return connection.publisher;
    },
    get host() {
      const { publisher } = connection;
      return Object.fromEntries(
        [
          "pair",
          "token",
          "pins",
          "verify",
          "protect",
          "protected",
          "complete",
          "unprotect",
          "publish",
          "cancel",
        ].map((op) => [op, wrap(op, publisher[op].bind(publisher))]),
      );
    },
    calls: (op) => calls.get(op) ?? 0,
    commitsSince: (offset) => commits.slice(offset),
    pairReads: (scope) => pairReads.get(scope) ?? 0,
    inject(op, phase, { nth = 1, effect } = {}) {
      assert.ok(!pending.has(op), `already armed: ${op}`);
      assert.ok(Number.isSafeInteger(nth) && nth > 0);
      assert.ok(
        phase === "before" ||
          (phase === "observeMissing" &&
            ["complete", "protected"].includes(op)) ||
          (phase === "afterCommit" &&
            ["commit", "publish", "cancel"].includes(op)) ||
          (phase === "barrier" && typeof effect === "function"),
        `invalid fault: ${op}/${phase}`,
      );
      pending.set(op, {
        at: (calls.get(op) ?? 0) + nth,
        phase,
        effect,
        error: Object.assign(new Error(`injected: ${op}/${phase}`), {
          code: "INJECTED",
        }),
      });
    },
    async reconnect() {
      await connection.publisher.stop();
      connection = undefined;
      await connect(false);
    },
    async dispose() {
      const errors = [];
      for (const cleanup of [
        ...leases.reverse(),
        () => connection?.publisher.stop(),
        () => backend.stop?.(),
        () => rm(directory, { recursive: true, force: true, maxRetries: 10 }),
      ]) {
        try {
          await cleanup();
        } catch (error) {
          errors.push(error);
        }
      }
      if (pending.size)
        errors.push(
          new Error(`unconsumed faults: ${[...pending.keys()].join(", ")}`),
        );
      if (errors.length) throw new AggregateError(errors, "fixture cleanup");
    },
  };
  try {
    await connect(true);
    return fixture;
  } catch (error) {
    await fixture.dispose();
    throw error;
  }
}
