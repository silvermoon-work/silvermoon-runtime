import { randomUUID } from "node:crypto";
import { Gateway, Grants } from "./gateway.js";
import type { Application, Receipts } from "./gateway.js";
import { acquireHome, ensureLaunchDirectory } from "./home.js";
import { abortable, ResourcePool, SquadRouter } from "./supervisor.js";
import { startTransport } from "./transport.js";
import { bindWindowsPipe } from "./windows-pipe.js";
import { Executions, type BusinessSpec } from "./executions.js";
import { spawnSquad } from "./squad-process.js";
import {
  managedPublication,
  type PublicationConfig,
  type Rollback,
} from "./managed-publication.js";
import { BusinessError } from "./rpc.js";

export { Grants } from "./gateway.js";
export type {
  Application,
  FileSource,
  Grant,
  GrantSpec,
  Receipts,
  VersionSource,
} from "./gateway.js";
export { BusinessError, NotDelivered } from "./rpc.js";
export { ResourcePool, SquadRouter } from "./supervisor.js";
export type { SquadInstance } from "./supervisor.js";
export { publicationKernel, startControlled } from "./process-host.js";
export { Executions } from "./executions.js";
export { spawnSquad } from "./squad-process.js";
export { SquadVersions } from "./versions.js";
export { routeServices } from "./services.js";
export type { PublicationConfig, Rollback } from "./managed-publication.js";
export {
  managedHostFactories,
  type HostFactories,
  type Identity,
} from "./managed-host.js";
export {
  migratePublicationBinding,
  type PublicationMigrationManifest,
} from "./publication-migration.js";
export type { CoreModule } from "./application-core.js";
export type { ExecutionFact } from "./application.js";

type Options = {
  home: string;
  application?:
    | Application
    | ((runtime: {
        squads: SquadRouter;
        executions: Executions;
      }) => Application);
  squadModule?: string;
  recover: (home: string, bootId: string) => Promise<void>;
  admitWorker?: ConstructorParameters<typeof Grants>[1];
  stopExecutions: () => Promise<void>;
  report: NonNullable<ConstructorParameters<typeof Gateway>[0]["report"]>;
} & (
  | { publication: PublicationConfig; receipts?: never }
  | { publication?: never; receipts: Receipts }
);

export async function startDaemon(options: Options) {
  const owner = await acquireHome(options.home);
  const resources = new ResourcePool();
  let gateway: Gateway | undefined;
  let publication: Awaited<ReturnType<typeof managedPublication>> | undefined;
  let mcpEndpoint: string | undefined;
  const rollingBack = new Set<string>();
  const blocked = (scope: string) =>
    rollingBack.has(scope) ||
    (gateway?.blocked(scope) ?? options.receipts?.blocked(scope) ?? true);
  const grants = new Grants(
    Date.now,
    (dispatch) =>
      (!publication ||
        (!blocked(dispatch.squadId) &&
          publication.generation(dispatch.squadId) === dispatch.generation &&
          publication.workerCurrent(dispatch))) &&
      (options.admitWorker?.(dispatch) ?? false),
  );
  const revokeExecution = (executionId: string) =>
    grants.revokeWhere(
      (grant) =>
        grant.actor === "Worker" && grant.dispatch.executionId === executionId,
    );
  const executions = new Executions(
    resources,
    revokeExecution,
    () => options.report("DEPENDENCY_FAILURE"),
    blocked,
    (squadId) => squads.available(squadId),
  );
  const squads = new SquadRouter(
    (squadId, runtimeId, signal) => {
      if (!options.squadModule) throw new Error("SQUAD_SERVICE_UNAVAILABLE");
      return spawnSquad(options.squadModule, squadId, runtimeId, signal);
    },
    async (squadId) => {
      grants.revokeWhere(
        (grant) =>
          grant.actor === "Worker" && grant.dispatch.squadId === squadId,
      );
      await executions.cancelSquad(squadId);
    },
    Date.now,
    (squadId) => resources.hasLease(squadId) || blocked(squadId),
    () => options.report("DEPENDENCY_FAILURE"),
  );
  let close: (() => Promise<void>) | undefined;
  let hostCleaned = false;
  const cleanProcesses = async () => {
    await cleanup([
      () => executions.close(),
      () => squads.close(),
      async () => {
        if (hostCleaned) return;
        await options.stopExecutions();
        hostCleaned = true;
      },
    ]);
  };
  const startBusinessExecution = async (
    squadId: string,
    generation: string,
    executionId: string,
    keys: readonly string[],
    spec: BusinessSpec,
  ) => {
    const managed = publication;
    if (!managed) throw new BusinessError("UNAVAILABLE");
    const directory = managed.launchDirectory;
    await ensureLaunchDirectory(directory);
    const monitorId = randomUUID();
    return executions.startBusiness(squadId, executionId, keys, spec, {
      evidence: { directory, id: monitorId },
      beforeStart: (leaseId, signal) =>
        managed.recordLaunch(
          squadId,
          generation,
          executionId,
          { monitorId, leaseId },
          signal,
        ),
      beforeRelease: (identity, leaseId, signal) =>
        managed.recordLaunch(
          squadId,
          generation,
          executionId,
          { monitorId, leaseId, identity },
          signal,
        ),
    });
  };
  try {
    if (options.publication) {
      const { restore } = options.publication;
      publication = await managedPublication(
        owner.home,
        {
          ...options.publication,
          restore: async (blocked) => {
            await options.recover(owner.home, owner.bootId);
            await restore?.(blocked);
          },
        },
        options.report,
        {
          verifyOwner: owner.verify,
          runtimeId: owner.bootId,
          cancelExecution: (id) => executions.cancel(id),
          revokeExecution,
          isLoaded: (id) => squads.loaded(id),
          startBusiness: startBusinessExecution,
          workerHost: {
            grants,
            endpoint: () => mcpEndpoint,
            hasExecutionLease: (id) => resources.hasExecution(id),
            confirmIsolation: (id, leaseId) =>
              executions.confirmIsolation(id, leaseId),
          },
        },
      );
    } else await options.recover(owner.home, owner.bootId);
    const application =
      typeof options.application === "function"
        ? options.application({ squads, executions })
        : (options.application ?? publication?.application);
    if (!application) throw new BusinessError("UNAVAILABLE");
    const activeGateway = new Gateway({
      grants,
      application,
      ...(publication
        ? { publication: publication.driver }
        : { receipts: options.receipts! }),
      squadAvailable: (squadId) => squads.available(squadId),
      report: options.report,
    });
    gateway = activeGateway;
    const transport = await startTransport({
      gateway: activeGateway,
      ipc: owner.ipc,
      ...(publication ? { worker: publication.workerTools } : {}),
      ...(options.squadModule ? { squads } : {}),
      ...(process.platform === "win32" ? { bindIpc: bindWindowsPipe } : {}),
    });
    close = transport.stop;
    mcpEndpoint = `http://127.0.0.1:${transport.port}/mcp/worker`;
    await owner.publish(transport.port);
    publication?.startRunner();
    const addresses = {
      bootId: owner.bootId,
      ipc: owner.ipc,
      discovery: owner.discovery,
      mcp: `http://127.0.0.1:${transport.port}`,
    };
    let stopping: Promise<void> | undefined;
    let stopped = false;
    return {
      grants,
      resources,
      executions,
      addresses,
      resolveRole: (squadId: string, roleId: string, signal: AbortSignal) => {
        if (!publication || stopped || stopping)
          throw new BusinessError("UNAVAILABLE");
        return publication.resolveRole(squadId, roleId, signal);
      },
      recordExecution: (
        squadId: string,
        fact: import("./application.js").ExecutionFact,
      ) => {
        if (!publication || stopped || stopping)
          throw new BusinessError("UNAVAILABLE");
        return publication.recordExecution(squadId, fact);
      },
      async startBusinessExecution(
        squadId: string,
        generation: string,
        executionId: string,
        keys: readonly string[],
        spec: BusinessSpec,
      ) {
        if (stopped || stopping) throw new BusinessError("UNAVAILABLE");
        return startBusinessExecution(
          squadId,
          generation,
          executionId,
          keys,
          spec,
        );
      },
      rollback: async (intent: Rollback) => {
        if (!publication || stopped || stopping)
          throw new BusinessError("UNAVAILABLE");
        const scope = intent.scope;
        if (rollingBack.has(scope)) throw new BusinessError("BUSY");
        rollingBack.add(scope);
        try {
          return await publication.rollback(intent, async () => {
            grants.revokeWhere(
              (grant) =>
                grant.actor === "Worker" && grant.dispatch.squadId === scope,
            );
            await executions.cancelSquad(scope);
            if (resources.hasLease(scope)) throw new BusinessError("BUSY");
          });
        } finally {
          rollingBack.delete(scope);
        }
      },
      stop: () =>
        stopped
          ? Promise.resolve()
          : (stopping ??= (async () => {
              await publication?.stopRunner();
              await cleanup([
                transport.stop,
                () =>
                  abortable(activeGateway.drain(), AbortSignal.timeout(8000)),
                cleanProcesses,
              ]);
              await publication?.close();
              await owner.release();
              stopped = true;
            })().finally(() => {
              stopping = undefined;
            })),
    };
  } catch (error) {
    grants.close();
    try {
      await cleanup([
        async () => {
          await close?.();
        },
        cleanProcesses,
        async () => {
          if (gateway)
            await abortable(gateway.drain(), AbortSignal.timeout(8000));
          if (
            !close &&
            error instanceof AggregateError &&
            error.message === "TRANSPORT_START_ROLLBACK_FAILED"
          )
            throw error;
        },
      ]);
      await publication?.close();
      await owner.release();
    } catch (rollback) {
      throw new AggregateError(
        [error, rollback],
        "DAEMON_START_ROLLBACK_FAILED",
      );
    }
    throw error;
  }
}

async function cleanup(steps: readonly (() => Promise<void>)[]) {
  const results = await Promise.allSettled(
    steps.map((step) => Promise.resolve().then(step)),
  );
  const failures = results.flatMap((result) =>
    result.status === "rejected" ? [result.reason] : [],
  );
  if (failures.length)
    throw new AggregateError(failures, "DAEMON_CLEANUP_UNCONFIRMED");
}
