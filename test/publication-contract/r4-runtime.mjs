import assert from "node:assert/strict";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  Gateway,
  Grants,
  uuidV7,
} from "../../packages/runtime-daemon/dist/gateway.js";
import { assembleManagedPublication } from "../../packages/runtime-daemon/dist/managed-publication.js";
import { handleRpc } from "../../packages/runtime-daemon/dist/rpc.js";
import { memoryRoot } from "./memory.mjs";
import { managedMemoryPublisher } from "./r4-memory.mjs";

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
  admitWorker,
  isLoaded,
  startBusiness,
  readExecutionEvidence,
  workerEndpoint,
  confirmIsolation,
}) {
  const bootId = uuidV7(clock.now());
  const grants = new Grants(clock.now, admitWorker);
  const workerHost = startBusiness && {
    grants,
    endpoint:
      workerEndpoint ??
      (() => assert.fail("preflight must not request an MCP endpoint")),
    hasExecutionLease: () => false,
    confirmIsolation:
      confirmIsolation ?? (() => assert.fail("no native execution to confirm")),
  };
  const runtime = await assembleManagedPublication(
    home,
    {
      homeId: "contract",
      core: { abiVersion: "0.2.0", SilvermoonCore: FixtureCore },
      ...config,
    },
    report,
    {
      verifyOwner: async () => {},
      runtimeId: bootId,
      isLoaded,
      startBusiness,
      workerHost,
      readExecutionEvidence,
    },
    async (intent) => {
      const host = await openHost(intent);
      const lifetime = new AbortController();
      return {
        ...host,
        revoked: lifetime.signal,
        async stop() {
          lifetime.abort();
          await host.stop();
        },
      };
    },
  );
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
    startRunner: runtime.startRunner,
    recordExecution: runtime.recordExecution,
    recordLaunch: runtime.recordLaunch,
    workerTools: runtime.workerTools,
    rollback: runtime.rollback,
    call(grant, method, params, id = uuidV7(clock.now())) {
      return handleRpc(
        { jsonrpc: "2.0", id, method, params },
        "json",
        (request) => gateway.call(request, grant, grant.signal),
      );
    },
    close() {
      grants.close();
      return runtime.close();
    },
  };
}

export async function lightCase(
  {
    config,
    wrapHost = (host) => host,
    admitWorker,
    isLoaded,
    startBusiness,
    readExecutionEvidence,
    workerEndpoint,
    confirmIsolation,
  },
  operation,
) {
  const home = await mkdtemp(join(tmpdir(), "sm-r4-case-"));
  const timestamp = Date.now();
  const clock = { now: () => timestamp };
  const root = memoryRoot(clock);
  const host = managedMemoryPublisher(root);
  const reports = [];
  let runtime;
  try {
    runtime = await openLightRuntime({
      home,
      clock,
      openHost: async () => wrapHost(host),
      report: (code) => reports.push(code),
      config: { initialize: true, ...config },
      admitWorker,
      isLoaded,
      startBusiness,
      readExecutionEvidence,
      workerEndpoint,
      confirmIsolation,
    });
    const issue = (squadIds, methods, actor = { actor: "Assistant" }) =>
      runtime.grants.issue({
        ...actor,
        principalId: actor.actor.toLowerCase(),
        squadIds,
        methods,
        expiresAt: timestamp + 60_000,
      }).grant;
    const create = async (name) => {
      const reply = await runtime.call(
        issue([], ["squad.create"]),
        "squad.create",
        {
          name,
          description: "",
        },
      );
      assert.ok(reply.result, JSON.stringify(reply));
      const {
        generation,
        value: { id: squadId },
      } = reply.result;
      return { squadId, generation };
    };
    await operation({
      ...runtime,
      home: await realpath(home),
      root,
      host,
      reports,
      clock,
      create,
      issue,
    });
  } finally {
    try {
      await runtime?.close();
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  }
}
