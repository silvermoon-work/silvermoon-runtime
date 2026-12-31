import assert from "node:assert/strict";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { openPrivatePublisher } from "../../packages/runtime-daemon/dist/private-publisher.js";
import { makeFixture } from "./fixture.mjs";

export async function realFactory() {
  const ipab = process.env.SM_IPAB;
  assert.ok(ipab, "SM_IPAB must point to the workflow's built pinned checkout");
  const load = (name) =>
    import(
      pathToFileURL(join(ipab, "packages", name, "dist", "index.js")).href
    );
  const [{ L1Host }, { L1IpcClient, ensureSecureDirectory }, kernel] =
    await Promise.all([
      load("host"),
      load("host-client"),
      import("../publication-kernel.mjs"),
    ]);
  const options = await kernel.publicationKernelOptions(ipab);
  return () =>
    makeFixture({
      async connect({ home, initialize, wrapRoot }) {
        const stateDir = join(home, "publication-host");
        if (initialize) await ensureSecureDirectory(stateDir);
        const peer = () => new L1IpcClient({ stateDir });
        let raw;
        const publisher = await openPrivatePublisher({
          home,
          homeId: "contract",
          initialize,
          report: (code) => process.stderr.write(`${code}\n`),
          factories: {
            createStateDirectory: ensureSecureDirectory,
            createHost: (stateDir) =>
              new L1Host({
                stateDir,
                initTrust: true,
                maintenanceIntervalMs: 0,
                ...options,
              }),
            createClient() {
              const { endpoint, localContent } = peer();
              raw = localContent.private;
              return {
                endpoint,
                localContent: { private: wrapRoot(raw) },
              };
            },
          },
        });
        return { publisher, raw, peer: () => peer().localContent.private };
      },
      clock: {
        wallTolerance: 50,
        now: Date.now,
        before(timestamp) {
          assert.ok(
            Date.now() < timestamp - 50,
            "no unambiguous pre-expiry window",
          );
        },
        async reach(timestamp) {
          // Public TTL uses a wall clock; wait past its conversion uncertainty.
          const end = timestamp + 50;
          const wait = end - Date.now();
          assert.ok(wait <= 10_000, `unexpected TTL: ${wait}ms`);
          while (Date.now() < end) await delay(Math.max(1, end - Date.now()));
        },
      },
    });
}
