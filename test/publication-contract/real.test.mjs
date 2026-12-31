import assert from "node:assert/strict";
import { test } from "node:test";
import { openPublication } from "../../packages/runtime-daemon/dist/publication.js";
import { compareVectors, runVectors } from "./vectors.mjs";

test("publication contract transcripts detect code, pin and fence drift", async (t) => {
  const entry = {
    id: "host",
    step: "conflict",
    outcome: { code: "expected", pins: ["pin"], reusedFence: false },
  };
  for (const [field, value] of [
    ["code", "wrong"],
    ["pins", []],
    ["reusedFence", true],
  ]) {
    await t.test(`detects drift in ${field}`, () =>
      assert.throws(
        () =>
          compareVectors(
            [entry],
            [{ ...entry, outcome: { ...entry.outcome, [field]: value } }],
          ),
        /host\/conflict/,
      ),
    );
  }
});

test(
  "publisher hands a real lease to the durable pin or aborts on renewal failure",
  { timeout: 60_000 },
  async (t) => {
    const { realFactory } = await import("./real.mjs");
    for (const failRenewal of [false, true]) {
      await t.test(
        failRenewal
          ? "renewal fails during pin confirmation"
          : "content survives lease release",
        async (t) => {
          const inputs = [];
          const trace = [];
          const pinRead = Promise.withResolvers();
          const confirmPin = Promise.withResolvers();
          const renewStarted = Promise.withResolvers();
          const renewal = Promise.withResolvers();
          let candidate;
          const fixture = await (
            await realFactory({
              wrapPublisherContent(port) {
                return {
                  ...port,
                  async uploadCar() {
                    assert.fail("publisher tried to upload an empty CAR");
                  },
                  async createTemporaryRoot(input) {
                    inputs.push(input);
                    const lease = await port.createTemporaryRoot(input);
                    return {
                      ...lease,
                      async renew(ttl) {
                        assert.equal(ttl, 300_000);
                        trace.push("renew");
                        renewStarted.resolve();
                        await renewal.promise;
                        if (failRenewal)
                          throw new Error("test: lost lease renewal");
                        return lease.renew(ttl);
                      },
                      async release() {
                        await lease.release();
                        trace.push("release");
                      },
                    };
                  },
                };
              },
            })
          )();
          const host = fixture.host;
          fixture.inject("protected", "barrier", {
            async effect() {
              pinRead.resolve();
              await confirmPin.promise;
            },
          });
          if (!failRenewal)
            fixture.inject("publish", "barrier", {
              async effect() {
                assert.ok(trace.includes("release"));
                const { stream } = await fixture.root.downloadFile({
                  target: { root: candidate, path: "/file" },
                });
                assert.equal(
                  Buffer.concat(await stream.toArray()).toString(),
                  "draft-only",
                );
              },
            });
          const journal = openPublication({
            home: fixture.home,
            homeId: "contract",
            host,
            initialize: true,
          });
          let request;
          try {
            await journal.recover();
            assert.deepEqual(inputs.splice(0), [{ cid: null, ttlMs: 300_000 }]);
            assert.deepEqual(trace.splice(0), ["release"]);
            t.mock.timers.enable({ apis: ["setInterval"] });
            request = journal.execute({
              key: "request",
              fingerprint: "request",
              scope: "r2",
              timestamp: 100,
              retainUntil: 200,
              authorize() {},
              async build() {
                const draft = await fixture.publisher.draft(null);
                try {
                  const { headCid } = await draft.client.content.snapshot();
                  const { cid } = await draft.client.uploadFile(
                    Buffer.from("draft-only"),
                  );
                  await draft.client.content.commit({
                    expectedHead: headCid,
                    changes: [
                      {
                        path: "/file",
                        kind: "bind",
                        expect: { kind: "absent" },
                        cid,
                      },
                    ],
                  });
                  candidate = await draft.candidate();
                  return {
                    candidate,
                    generation: "r2",
                    result: true,
                    release: draft.release,
                    handoff: draft.handoff,
                  };
                } catch (error) {
                  await draft.release();
                  throw error;
                }
              },
            });
            const reached = await Promise.race([
              pinRead.promise.then(() => true),
              request.then(() => false),
            ]);
            assert.ok(reached, "no candidate pin was confirmed");
            t.mock.timers.tick(149_999);
            assert.deepEqual(trace, []);
            t.mock.timers.tick(1);
            await renewStarted.promise;
            t.mock.timers.tick(150_000);
            assert.deepEqual(trace, ["renew"]);
            confirmPin.resolve();
            renewal.resolve();
            if (failRenewal) {
              await assert.rejects(request, { code: "UNAVAILABLE" });
              assert.equal(fixture.calls("publish"), 0);
              assert.deepEqual(await host.pair("r2"), {
                root: null,
                fence: null,
              });
            } else {
              assert.equal(await request, true);
              assert.equal(fixture.calls("publish"), 1);
              assert.equal((await host.pair("r2")).root, candidate);
            }
            assert.deepEqual(
              inputs,
              Array.from({ length: failRenewal ? 1 : 2 }, () => ({
                cid: null,
                ttlMs: 300_000,
              })),
            );
            assert.deepEqual(await host.pins("r2"), []);
          } finally {
            confirmPin.resolve();
            renewal.resolve();
            await journal.close();
            await fixture.dispose();
          }
        },
      );
    }
  },
);
test(
  "same publication vectors on memory and pinned real IPC",
  { timeout: 180_000 },
  async (t) => {
    const [{ realFactory }, { memoryFactory }] = await Promise.all([
      import("./real.mjs"),
      import("./memory.mjs"),
    ]);
    const memory = await runVectors(memoryFactory);
    const real = await runVectors(await realFactory());
    assert.deepEqual(
      real.map(({ id, step }) => [id, step]),
      memory.map(({ id, step }) => [id, step]),
    );
    for (const [i, { id, step, outcome }] of real.entries())
      await t.test(`${id}/${step}`, () =>
        assert.deepEqual(outcome, memory[i].outcome),
      );
  },
);
