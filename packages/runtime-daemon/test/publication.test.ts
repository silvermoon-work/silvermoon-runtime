import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { expect, test } from "vitest";
import { restoreIndexes } from "../src/derived-index.js";
import {
  openPublication,
  type PrivatePublicationHost,
} from "../src/publication.js";

test.each(["success", "failed-renewal", "missing-pin"] as const)(
  "R2: persistent protection gates lease handoff and publish (%s)",
  async (outcome) => {
    const home = await mkdtemp(join(tmpdir(), "sm-publication-"));
    const trace: string[] = [];
    let pair = { root: null as string | null, fence: null as string | null };
    let pin: string | null = null;
    const host: PrivatePublicationHost = {
      verify: async () => {},
      pair: async () => pair,
      protect: async (_scope, _attempt, cid) => {
        trace.push("pin");
        pin = cid;
      },
      protected: async (_scope, _attempt, cid) => {
        trace.push("read-pin");
        return outcome !== "missing-pin" && pin === cid;
      },
      complete: async (cid) => {
        trace.push("complete");
        return pin === cid;
      },
      token: async (value) => {
        trace.push("token");
        return value;
      },
      publish: async (_scope, _before, after) => {
        trace.push("publish");
        pair = after;
        return true;
      },
      cancel: async () => false,
      unprotect: async () => {
        trace.push("unpin");
        pin = null;
      },
    };
    const publication = openPublication({
      home,
      homeId: "test-home",
      host,
      initialize: true,
    });
    const release = async () => {
      trace.push("release");
    };
    try {
      await publication.recover();
      const request = publication.execute({
        key: "request",
        fingerprint: "fingerprint",
        scope: "squad",
        timestamp: 100,
        retainUntil: 200,
        authorize: () => {},
        build: async () => ({
          candidate: "candidate",
          generation: "generation",
          result: 42,
          release,
          handoff: async () => {
            if (outcome === "failed-renewal") throw new Error("lease lost");
            await release();
          },
        }),
      });
      if (outcome === "success") {
        await expect(request).resolves.toBe(42);
        expect(trace).toEqual([
          "pin",
          "read-pin",
          "complete",
          "release",
          "token",
          "read-pin",
          "publish",
          "unpin",
        ]);
        expect(pair.root).toBe("candidate");
      } else {
        await expect(request).rejects.toMatchObject({ code: "UNAVAILABLE" });
        expect(trace).not.toContain("token");
        expect(trace).not.toContain("publish");
        expect(trace.filter((item) => item === "release")).toHaveLength(1);
        expect(pair.root).toBeNull();
      }
      expect(pin).toBeNull();
    } finally {
      await publication.close();
      await rm(home, { recursive: true, force: true });
    }
  },
);

test.each([
  "published",
  "in-flight",
  "diverged",
  "root-only",
  "during-cancel",
] as const)(
  "AC-08/09: restart reconciles a %s publication without replay",
  async (boundary) => {
    const home = await mkdtemp(join(tmpdir(), "sm-publication-"));
    let fence: string | null = null;
    let root: string | null = null;
    let pin: string | null = null;
    let sends = 0;
    let builds = 0;
    let late: (() => boolean) | undefined;
    const host: PrivatePublicationHost = {
      verify: async () => {},
      pair: async () => ({ root, fence }),
      protect: async (_scope, _attempt, cid) => {
        pin = cid;
      },
      protected: async (_scope, _attempt, cid) => pin === cid,
      complete: async (cid) => root === cid || pin === cid,
      unprotect: async (_scope, _attempt, cid) => {
        if (pin === cid) pin = null;
      },
      token: async (value) => value,
      publish: async (_scope, before, after) => {
        sends++;
        late = () => {
          if (root !== before.root || fence !== before.fence) return false;
          ({ root, fence } = after);
          return true;
        };
        if (boundary === "published" || boundary === "diverged") late();
        if (boundary === "diverged" || boundary === "root-only")
          root = "bypass";
        throw new Error("lost acknowledgement");
      },
      cancel: async (_scope, expected, next) => {
        if (boundary === "during-cancel") return { root: "bypass", fence };
        if (root !== expected.root || fence !== expected.fence) return false;
        fence = next;
        return true;
      },
    };
    const args = { home, homeId: "test-home", host };
    const input = {
      key: "request",
      fingerprint: "fingerprint",
      scope: "squad",
      timestamp: 100,
      retainUntil: 200,
      authorize: () => {},
      build: async () => {
        builds++;
        return {
          candidate: "candidate",
          generation: "generation",
          result: { value: 42 },
        };
      },
    };
    try {
      const first = openPublication({ ...args, initialize: true });
      try {
        await first.recover();
        await expect(first.execute(input)).rejects.toMatchObject({
          code: "COMMIT_UNKNOWN",
        });
        expect(pin).toBe("candidate");
      } finally {
        await first.close();
      }

      const restart = openPublication(args);
      try {
        await restart.recover();
        if (boundary === "published") {
          await expect(restart.execute(input)).resolves.toEqual({ value: 42 });
          expect(pin).toBeNull();
        } else {
          await expect(restart.execute(input)).rejects.toMatchObject({
            code: boundary === "in-flight" ? "UNAVAILABLE" : "COMMIT_UNKNOWN",
          });
          expect(pin).toBe(boundary === "in-flight" ? null : "candidate");
        }
        if (boundary !== "during-cancel") expect(late?.()).toBe(false);
        expect(builds).toBe(1);
        expect(sends).toBe(1);
      } finally {
        await restart.close();
      }
      if (["diverged", "root-only", "during-cancel"].includes(boundary)) {
        if (boundary !== "diverged") expect(fence).toBeNull();
        using db = new DatabaseSync(join(home, "runtime.sqlite"), {
          readOnly: true,
        });
        expect(
          db.prepare("SELECT quarantine FROM squad_state").get()?.[
            "quarantine"
          ],
        ).toBe("unexpected-pair");
        root = boundary === "diverged" ? "candidate" : null;
        const again = openPublication(args);
        try {
          await again.recover();
          expect(again.blocked(input.scope)).toBe(true);
          await expect(again.execute(input)).rejects.toMatchObject({
            code: "COMMIT_UNKNOWN",
          });
          expect(pin).toBe("candidate");
          expect(builds).toBe(1);
          expect(sends).toBe(1);
        } finally {
          await again.close();
        }
      }
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  },
);

test.each([
  ["received", "INSERT", "NEW.state='received'", 0, "fresh"],
  ["prepared", "UPDATE", "NEW.state='prepared'", 0, "failed"],
  ["finish", "UPDATE", "NEW.state='committed'", 1, "committed"],
  ["unknown", "UPDATE", "NEW.state='unknown'", 1, "committed"],
  ["cleanup", "UPDATE", "OLD.cleanup=1 AND NEW.cleanup=0", 1, "committed"],
] as const)(
  "AC-08: restart after SQLite failure at %s",
  async (point, operation, predicate, expectedSends, outcome) => {
    const home = await mkdtemp(join(tmpdir(), "sm-sql-"));
    let fence: string | null = null;
    let root: string | null = null;
    let pin: string | null = null;
    let sends = 0;
    let builds = 0;
    let fault = true;
    const host: PrivatePublicationHost = {
      verify: async () => {},
      pair: async () => ({ root, fence }),
      protect: async (_scope, _attempt, cid) => {
        pin = cid;
      },
      protected: async (_scope, _attempt, cid) => pin === cid,
      complete: async (cid) => root === cid || pin === cid,
      unprotect: async () => {
        pin = null;
      },
      token: async (value) => value,
      publish: async (_scope, _before, after) => {
        sends++;
        ({ root, fence } = after);
        if (fault && point === "unknown") throw new Error("dropped response");
        return true;
      },
      cancel: async () => {
        throw new Error("unexpected cancellation");
      },
    };
    const args = { home, homeId: "test-home", host };
    const input = {
      key: "request",
      fingerprint: "fingerprint",
      scope: "squad",
      timestamp: 100,
      retainUntil: 200,
      authorize: () => {},
      build: async () => {
        builds++;
        return {
          candidate: "candidate",
          generation: "generation",
          result: 42,
          facts: [
            { table: "notes", key: "note", version: 1, value: "private" },
          ] as const,
        };
      },
    };
    const path = join(home, "runtime.sqlite");
    try {
      const first = openPublication({ ...args, initialize: true });
      try {
        await first.recover();
        using db = new DatabaseSync(path);
        db.exec(`CREATE TRIGGER injection BEFORE ${operation} ON requests
          WHEN ${predicate} BEGIN SELECT RAISE(ABORT,'injected'); END;`);
        if (point === "cleanup")
          await expect(first.execute(input)).resolves.toBe(42);
        else await expect(first.execute(input)).rejects.toThrow();
        expect(sends).toBe(expectedSends);
        expect(db.prepare("SELECT count(*) AS n FROM notes").get()?.["n"]).toBe(
          point === "cleanup" ? 1 : 0,
        );
        db.exec("DROP TRIGGER injection");
      } finally {
        await first.close();
      }
      fault = false;
      const next = openPublication(args);
      try {
        await next.recover();
        if (outcome === "failed") {
          await expect(next.execute(input)).rejects.toMatchObject({
            code: "UNAVAILABLE",
          });
        } else {
          await expect(next.execute(input)).resolves.toBe(42);
        }
        expect(builds).toBe(1);
        expect(sends).toBe(outcome === "failed" ? 0 : 1);
        expect(pin).toBeNull();
        using db = new DatabaseSync(path);
        expect(db.prepare("SELECT count(*) AS n FROM notes").get()?.["n"]).toBe(
          outcome === "failed" ? 0 : 1,
        );
      } finally {
        await next.close();
      }
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  },
);

test("AC-08/09/10: a lost cancellation acknowledgement can be reconciled, but a missing candidate stays unknown", async () => {
  const home = await mkdtemp(join(tmpdir(), "sm-cancel-"));
  let token: string | null = null;
  let pin: string | null = null;
  let published = 0;
  let canceled = 0;
  const host: PrivatePublicationHost = {
    verify: async () => {},
    pair: async () => ({ root: null, fence: token }),
    protect: async (_scope, _attempt, cid) => {
      pin = cid;
    },
    protected: async (_scope, _attempt, cid) => pin === cid,
    complete: async (cid) => pin === cid,
    unprotect: async () => {
      pin = null;
    },
    token: async (value) => value,
    publish: async () => {
      published++;
      throw new Error("not acknowledged");
    },
    cancel: async (_scope, before, after) => {
      expect(token).toBe(before.fence);
      canceled++;
      token = after;
      throw new Error("cancellation ACK lost");
    },
  };
  const args = { home, host, homeId: "test-home" };
  const input = {
    key: "request",
    fingerprint: "request",
    scope: "scope",
    timestamp: 100,
    retainUntil: 200,
    authorize() {},
    async build() {
      return {
        candidate: "candidate",
        generation: "generation",
        result: null,
      };
    },
  };
  try {
    let journal = openPublication({ ...args, initialize: true });
    try {
      await journal.recover();
      await expect(journal.execute(input)).rejects.toMatchObject({
        code: "COMMIT_UNKNOWN",
      });
    } finally {
      await journal.close();
    }
    journal = openPublication(args);
    try {
      await journal.recover();
      await expect(journal.execute(input)).rejects.toMatchObject({
        code: "COMMIT_UNKNOWN",
      });
      pin = null;
    } finally {
      await journal.close();
    }
    journal = openPublication(args);
    try {
      await journal.recover();
      await expect(journal.execute(input)).rejects.toMatchObject({
        code: "COMMIT_UNKNOWN",
      });
      pin = "candidate";
      await journal.close();
      journal = openPublication(args);
      await journal.recover();
      await expect(journal.execute(input)).rejects.toMatchObject({
        code: "COMMIT_UNKNOWN",
      });
      expect(pin).toBe("candidate");
      expect(canceled).toBe(1);
      expect(published).toBe(1);
    } finally {
      await journal.close();
    }
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});

test.each(["root", "fence"] as const)(
  "AC-07/11: recovery checks a clean checkpoint with only %s changed before restore",
  async (field) => {
    const home = await mkdtemp(join(tmpdir(), "sm-checkpoint-"));
    const pairs = new Map<
      string,
      { root: string | null; fence: string | null }
    >();
    const host: PrivatePublicationHost = {
      verify: async () => {},
      pair: async (scope) => pairs.get(scope) ?? { root: null, fence: null },
      protect: async () => {},
      protected: async () => true,
      complete: async () => true,
      unprotect: async () => {},
      token: async (value) => value,
      publish: async (scope, _before, after) => {
        pairs.set(scope, { ...after });
        return true;
      },
      cancel: async () => {
        throw new Error("unexpected cancellation");
      },
    };
    const args = { home, homeId: "test-home", host };
    const input = {
      key: "request",
      fingerprint: "request",
      scope: "scope",
      timestamp: 100,
      retainUntil: 200,
      authorize() {},
      async build() {
        return { candidate: "candidate", generation: "generation", result: 42 };
      },
    };
    const healthy = { ...input, key: "other", scope: "other" };
    const first = openPublication({ ...args, initialize: true });
    try {
      await first.recover();
      await first.execute(input);
      await first.execute(healthy);
      await first.close();
      const original = pairs.get(input.scope)!;
      pairs.set(input.scope, { ...original, [field]: "changed" });
      for (let boot = 0; boot < 2; boot++) {
        const next = openPublication(args);
        try {
          await next.recover(async (blocked) => {
            expect(blocked(input.scope)).toBe(true);
            expect(blocked(healthy.scope)).toBe(false);
            await expect(next.execute(healthy)).rejects.toMatchObject({
              code: "UNAVAILABLE",
            });
          });
          await expect(next.execute(input)).rejects.toMatchObject({
            code: "COMMIT_UNKNOWN",
          });
          await expect(next.execute(healthy)).resolves.toBe(42);
          pairs.set(input.scope, original);
        } finally {
          await next.close();
        }
      }
    } finally {
      await first.close();
      await rm(home, { recursive: true, force: true });
    }
  },
);

test("AC-01/11: discard damaged derived storage, reuse healthy partitions and refuse a changed source", async () => {
  const home = await mkdtemp(join(tmpdir(), "sm-derived-"));
  const root = join(home, "derived.sqlite");
  let source = "tasks-v1";
  let count = 0;
  let change = false;
  let fence = "initial";
  const input = {
    home,
    scopes: ["scope"],
    pair: async () => ({ root: "root", fence }),
    resolve: async (path: string) => (path === "/tasks" ? source : null),
    list: async () => {
      count++;
      if (change) fence = "next";
      return [{ name: "task" }];
    },
  };
  try {
    await restoreIndexes(input);
    await restoreIndexes(input);
    expect(count).toBe(1);
    source = "tasks-v2";
    change = true;
    await expect(restoreIndexes(input)).rejects.toThrow(
      "DERIVED_SOURCE_CHANGED",
    );
    {
      using db = new DatabaseSync(root, { readOnly: true });
      expect(
        db
          .prepare("SELECT source_cid FROM partitions WHERE path='/tasks'")
          .get()?.["source_cid"],
      ).toBe("tasks-v1");
    }
    await writeFile(root, "not a SQLite database");
    change = false;
    await restoreIndexes(input);
    expect(count).toBe(3);
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});
test("AC-03/05/10: cross-squad progress, duplicate exclusion, and expiry cannot resurrect a swept receipt", async () => {
  const home = await mkdtemp(join(tmpdir(), "sm-queue-"));
  const suspended = Promise.withResolvers<void>();
  const resume = Promise.withResolvers<void>();
  const host: PrivatePublicationHost = {
    verify: async () => {},
    pair: async () => ({ root: null, fence: null }),
    protect: async () => {
      throw new Error("unexpected pin");
    },
    protected: async () => false,
    complete: async () => false,
    unprotect: async () => {},
    token: async () => {
      throw new Error("unexpected token");
    },
    publish: async () => {
      throw new Error("unexpected publish");
    },
    cancel: async () => false,
  };
  const journal = openPublication({
    home,
    homeId: "test-home",
    host,
    initialize: true,
  });
  const input = {
    key: "request",
    fingerprint: "fingerprint",
    scope: "one",
    timestamp: 100,
    retainUntil: 200,
    authorize() {},
    async build() {
      suspended.resolve();
      await resume.promise;
      return { result: 42, candidate: null, generation: null };
    },
  };
  try {
    await journal.recover();
    const first = journal.execute(input);
    await suspended.promise;
    await expect(journal.execute(input)).rejects.toMatchObject({
      code: "BUSY",
    });
    await expect(
      journal.execute({
        ...input,
        scope: "two",
        fingerprint: "different",
      }),
    ).rejects.toMatchObject({ code: "INVALID_ARGUMENT" });
    const other = await journal.execute({
      ...input,
      scope: "two",
      key: "other",
      async build() {
        return { result: 17, candidate: null, generation: null };
      },
    });
    expect(other).toBe(17);
    resume.resolve();
    await expect(first).resolves.toBe(42);
    await journal.maintain(150, 25);
    await expect(journal.execute(input)).resolves.toBe(42);
    await journal.maintain(200, 25);
    await journal.maintain(140, 500);
    await expect(journal.execute(input)).rejects.toMatchObject({
      code: "REQUEST_EXPIRED",
    });
  } finally {
    resume.resolve();
    await journal.close();
    await rm(home, { recursive: true, force: true });
  }
});
