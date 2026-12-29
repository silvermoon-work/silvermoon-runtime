import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, test } from "vitest";
import {
  openPublication,
  type PrivatePublicationHost,
} from "../src/publication.js";

test.each(["published", "in-flight", "diverged"] as const)(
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
        if (boundary !== "in-flight") late();
        if (boundary === "diverged") root = "bypass";
        throw new Error("lost acknowledgement");
      },
      cancel: async (_scope, expected, next) => {
        if (fence !== expected) return false;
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
        expect(late?.()).toBe(false);
        expect(builds).toBe(1);
        expect(sends).toBe(1);
      } finally {
        await restart.close();
      }
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  },
);
