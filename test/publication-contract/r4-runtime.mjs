import assert from "node:assert/strict";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import {
  Gateway,
  Grants,
  uuidV7,
} from "../../packages/runtime-daemon/dist/gateway.js";
import { assembleManagedPublication } from "../../packages/runtime-daemon/dist/managed-publication.js";

export class FixtureCore {
  constructor({ root }) {
    this.root = root;
  }

  async query(query) {
    assert.deepEqual(query, { type: "squad.get" });
    const { stream } = await this.root.downloadFile({
      target: { path: "/squad.json", root: null },
    });
    return JSON.parse(Buffer.concat(await stream.toArray()).toString());
  }

  async batch(batch) {
    assert.fail(`unexpected Core batch: ${JSON.stringify(batch)}`);
  }
}

export async function openLightRuntime({
  home,
  clock,
  openHost,
  report,
  config,
}) {
  const bootId = uuidV7(clock.now());
  const runtime = await assembleManagedPublication(
    home,
    {
      homeId: "contract",
      core: { abiVersion: "0.2.0", SilvermoonCore: FixtureCore },
      ...config,
    },
    report,
    { verifyOwner: async () => {}, runtimeId: bootId },
    openHost,
  );
  const grants = new Grants(clock.now);
  const gateway = new Gateway({
    application: runtime.application,
    publication: runtime.driver,
    grants,
    now: clock.now,
    report,
  });
  return {
    bootId,
    grants,
    gateway,
    call(grant, method, params, id = uuidV7(clock.now())) {
      const checked = checkRequest({ jsonrpc: "2.0", id, method, params });
      assert.ok(checked.ok, JSON.stringify(checked));
      return gateway.call(checked.value, grant, grant.signal);
    },
    close() {
      grants.close();
      return runtime.close();
    },
  };
}
