import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { restoreIndexes } from "../../packages/runtime-daemon/dist/derived-index.js";
import { uuidV7 } from "../../packages/runtime-daemon/dist/gateway.js";
import { openPublication } from "../../packages/runtime-daemon/dist/publication.js";
import { BusinessError } from "../../packages/runtime-daemon/dist/rpc.js";
import { memoryRoot } from "./memory.mjs";
import { managedMemoryPublisher } from "./r4-memory.mjs";

async function journalCase(operation) {
  const home = await mkdtemp(join(tmpdir(), "sm-r4-journal-"));
  const homeId = "contract";
  const now = Date.now();
  const root = memoryRoot({ now: () => now });
  const publisher = managedMemoryPublisher(root);
  const draft = await publisher.draft(null);
  try {
    const blob = await draft.client.uploadFile(
      Buffer.from("synthetic business"),
    );
    await draft.client.content.commit({
      expectedHead: await draft.candidate(),
      changes: [
        {
          path: "/business",
          kind: "bind",
          expect: { kind: "absent" },
          cid: blob.cid,
        },
      ],
    });
    const candidate = await draft.candidate();
    const generation = uuidV7(now);
    const write = {
      scope: "squad",
      key: "original-request",
      fingerprint: "request",
      timestamp: now,
      retainUntil: now + 60_000,
      authorize() {},
      async build() {
        return {
          candidate,
          generation,
          result: { stored: true },
          facts: [
            {
              table: "executions",
              key: "synthetic",
              version: 1,
              value: { status: "done" },
            },
          ],
        };
      },
    };
    const reports = [];
    const open = (host, initialize = false) =>
      openPublication({
        home,
        homeId,
        host,
        initialize,
        report: (code) => reports.push(code),
      });
    await operation({
      home,
      homeId,
      root,
      publisher,
      write,
      open,
      reports,
      candidate,
      generation,
    });
  } finally {
    try {
      await draft.release();
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  }
}

export async function recoverOriginalDelta(divergent) {
  await journalCase(
    async ({
      home,
      homeId,
      root,
      publisher,
      write,
      open,
      reports,
      candidate,
      generation,
    }) => {
      const before = await publisher.pair(write.scope);
      let transmissions = 0;
      const writer = open(
        {
          ...publisher,
          async publish(...args) {
            transmissions++;
            assert.equal(await publisher.publish(...args), true);
            throw new Error("test: acknowledgement dropped after root switch");
          },
        },
        true,
      );
      try {
        await writer.recover();
        const db = new DatabaseSync(join(home, "runtime.sqlite"));
        try {
          db.exec(`
          CREATE TRIGGER test_interrupt_unknown BEFORE UPDATE OF state ON requests
          WHEN NEW.state = 'unknown' BEGIN
            SELECT RAISE(ABORT, 'fixture: outcome not persisted');
          END;
        `);
          await assert.rejects(writer.execute(write), {
            code: "COMMIT_UNKNOWN",
          });
          assert.equal(
            db.prepare("SELECT state FROM requests").get().state,
            "prepared",
          );
        } finally {
          try {
            db.exec("DROP TRIGGER IF EXISTS test_interrupt_unknown");
          } finally {
            db.close();
          }
        }
      } finally {
        await writer.close();
      }
      const published = await publisher.pair(write.scope);
      assert.equal(published.root, candidate);
      assert.notEqual(published.fence, before.fence);
      assert.equal(transmissions, 1);
      const path = `/homes/${homeId}/squads/${write.scope}`;
      if (divergent) {
        await root.content.commit({
          expectedHead: null,
          changes: [
            { path, kind: "remove", expect: { kind: "equal", cid: candidate } },
          ],
        });
        assert.deepEqual(await publisher.pair(write.scope), {
          root: null,
          fence: published.fence,
        });
      }
      const retry = {
        ...write,
        build() {
          assert.fail("replayed original delta");
        },
      };
      for (let boot = 0; boot < 2; boot++) {
        const journal = open({
          ...publisher,
          publish() {
            assert.fail("retransmitted original publication");
          },
        });
        try {
          await journal.recover(async (blocked) => {
            assert.equal(blocked(write.scope), divergent);
            if (!divergent)
              assert.deepEqual(journal.checkpoint(write.scope), {
                ...published,
                generation,
              });
            await assert.rejects(journal.execute(retry), {
              code: "UNAVAILABLE",
            });
            await restoreIndexes({
              home,
              scopes: journal.scopes().filter((scope) => !blocked(scope)),
              pair: publisher.pair,
              resolve: publisher.resolve,
              list: publisher.list,
            });
          });
          if (divergent)
            await assert.rejects(journal.execute(retry), {
              code: "COMMIT_UNKNOWN",
            });
          else assert.deepEqual(await journal.execute(retry), { stored: true });
          assert.equal(
            (await publisher.pins(write.scope)).length,
            divergent ? 1 : 0,
          );
          if (divergent && boot === 0)
            await root.content.commit({
              expectedHead: null,
              changes: [
                {
                  path,
                  kind: "bind",
                  expect: { kind: "absent" },
                  cid: candidate,
                },
              ],
            });
          assert.deepEqual(await publisher.pair(write.scope), published);
          const db = new DatabaseSync(join(home, "runtime.sqlite"), {
            readOnly: true,
          });
          try {
            assert.equal(
              db.prepare("SELECT count(*) AS n FROM executions").get().n,
              divergent ? 0 : 1,
            );
            const row = db.prepare("SELECT state, cleanup FROM requests").get();
            assert.equal(row.state, divergent ? "prepared" : "committed");
            assert.equal(row.cleanup, divergent ? 1 : 0);
          } finally {
            db.close();
          }
        } finally {
          await journal.close();
        }
      }
      assert.ok(reports.includes("COMMIT_UNKNOWN"));
    },
  );
}

export async function rejectLostContinuity(mode) {
  await journalCase(async ({ publisher, write, open }) => {
    let continuityLost = false;
    let sends = 0;
    const host = {
      ...publisher,
      async verify(probe) {
        if (continuityLost) throw new BusinessError("UNAVAILABLE");
        return publisher.verify(probe);
      },
      async token(value) {
        const token = await publisher.token(value);
        continuityLost = true;
        return token;
      },
      async publish(...args) {
        sends++;
        return publisher.publish(...args);
      },
    };
    const journal = open(host, true);
    const before = await publisher.pair(write.scope);
    try {
      await journal.recover();
      await assert.rejects(
        journal.execute(write),
        { code: "UNAVAILABLE" },
        mode,
      );
      assert.equal(sends, 0);
      assert.deepEqual(await publisher.pair(write.scope), before);
      assert.equal((await publisher.pins(write.scope)).length, 1);
      continuityLost = false;
      await journal.recover();
      assert.equal(journal.blocked(write.scope), true);
      assert.deepEqual(await publisher.pair(write.scope), before);
    } finally {
      continuityLost = false;
      await journal.close();
    }
  });
}

export async function protectedCandidate() {
  await journalCase(
    async ({ publisher, write, open, candidate, generation }) => {
      const journal = open(publisher, true);
      try {
        await journal.recover();
        const { scope } = write;
        const before = await publisher.pair(scope);
        assert.deepEqual(await journal.execute(write), { stored: true });
        const published = await publisher.pair(scope);
        assert.equal(published.root, candidate);
        assert.notEqual(published.fence, before.fence);

        const unpublished = await publisher.draft(candidate);
        let retained;
        try {
          const { cid } = await unpublished.client.uploadFile(
            Buffer.from("only reachable through protection"),
          );
          await unpublished.client.content.commit({
            expectedHead: candidate,
            changes: [
              {
                path: "/retained",
                kind: "bind",
                cid,
                expect: { kind: "absent" },
              },
            ],
          });
          retained = await unpublished.candidate();
          assert.notEqual(retained, candidate);
          await publisher.protect(scope, "protected-only", retained);
        } finally {
          await unpublished.release();
        }

        const next = await publisher.token("stale publisher");
        assert.equal(
          await publisher.publish(scope, before, {
            root: retained,
            fence: next,
          }),
          false,
        );
        assert.equal(
          await publisher.publish(
            scope,
            { root: null, fence: published.fence },
            { root: retained, fence: next },
          ),
          false,
        );
        assert.deepEqual(
          await publisher.cancel(scope, before, next),
          published,
        );
        assert.deepEqual(await publisher.pair(scope), published);
        assert.equal(
          await publisher.protected(scope, "protected-only", retained),
          true,
        );

        await journal.close();
        const restarted = open(publisher);
        try {
          await restarted.recover();
          assert.deepEqual(restarted.checkpoint(scope), {
            ...published,
            generation,
          });
          await assert.rejects(
            restarted.execute({
              ...write,
              key: "stale-generation",
              generation: uuidV7(write.timestamp),
              build() {
                assert.fail("stale request reached draft construction");
              },
            }),
            { code: "STALE" },
          );
          assert.deepEqual(await publisher.pair(scope), published);
          assert.equal(await publisher.complete(retained), true);
          assert.equal(
            await publisher.protected(scope, "protected-only", retained),
            true,
          );
          await publisher.unprotect(scope, "protected-only", retained);
          assert.equal(
            await publisher.protected(scope, "protected-only", retained),
            false,
          );
        } finally {
          await restarted.close();
        }
      } finally {
        await journal.close();
      }
    },
  );
}
