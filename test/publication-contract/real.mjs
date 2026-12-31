import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { openPrivatePublisher } from "../../packages/runtime-daemon/dist/private-publisher.js";
import {
  fixtureHostFactories,
  hostClient,
  L1Host,
} from "../publication-managed-fixture.mjs";
import { publicationKernelOptions } from "../publication-kernel.mjs";
import { makeFixture } from "./fixture.mjs";

export async function realFactory({
  wrapPublisherContent = (port) => port,
} = {}) {
  const ipab = process.env.SM_IPAB;
  assert.ok(ipab, "SM_IPAB must point to the workflow's built pinned checkout");
  const options = await publicationKernelOptions(ipab);
  return () => {
    let host;
    let identity;
    return makeFixture({
      async connect({ home, initialize, wrapCommit }) {
        const stateDir = join(home, "publication-host");
        if (host) await host.stop();
        else await hostClient.ensureSecureDirectory(stateDir);
        host = new L1Host({
          stateDir,
          initTrust: true,
          maintenanceIntervalMs: 0,
          ...options,
        });
        await host.start();
        let binding;
        const factories = fixtureHostFactories(stateDir, (client) => {
          async function capture(open) {
            binding = await open;
            identity = binding.identity;
            return { ...binding, commit: wrapCommit(binding.commit) };
          }
          return {
            initialize: (...args) => capture(client.initialize(...args)),
            resume: (...args) => capture(client.resume(...args)),
            close: () => client.close(),
          };
        });
        const { content: port } = await factories.openLocalContent();
        const publisher = await openPrivatePublisher({
          intent: initialize
            ? { kind: "initialize", homeId: "contract", initId: randomUUID() }
            : { kind: "resume", expected: identity },
          factories: {
            ...factories,
            async openLocalContent() {
              const local = await factories.openLocalContent();
              return { ...local, content: wrapPublisherContent(local.content) };
            },
          },
          verifyOwner: async () => {},
          report: (code) => process.stderr.write(`${code}\n`),
        });
        async function fixed({ target, ...input }) {
          const root = target.root ?? (await binding.snapshot()).headCid;
          return { ...input, target: { ...target, root } };
        }
        const raw = {
          ...port,
          content: {
            async snapshot() {
              const { headCid, cursor } = await binding.snapshot();
              return { headCid, cursor };
            },
            inspect: async (input) => port.content.inspect(await fixed(input)),
            list: async (input) => port.content.list(await fixed(input)),
            probe: port.content.probe,
            commit: async ({ expectedHead, changes }) =>
              binding.commit({
                expectedHead:
                  expectedHead ?? (await binding.snapshot()).headCid,
                changes,
              }),
          },
          downloadCar: async (input) => port.downloadCar(await fixed(input)),
          downloadFile: async (input) => port.downloadFile(await fixed(input)),
        };
        // A competing write uses the same exclusive binding, without the fault wrapper.
        return { publisher, raw, peer: () => raw };
      },
      stop: () => host?.stop(),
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
  };
}
