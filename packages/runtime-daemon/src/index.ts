import { Gateway, Grants } from "./gateway.js";
import type { Application, Receipts } from "./gateway.js";
import { acquireHome } from "./home.js";
import { abortable, ResourcePool, SquadRouter } from "./supervisor.js";
import { startTransport } from "./transport.js";
import { bindWindowsPipe } from "./windows-pipe.js";
import { Executions } from "./executions.js";
import { spawnSquad } from "./squad-process.js";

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
export { startControlled } from "./process-host.js";
export { Executions } from "./executions.js";
export { spawnSquad } from "./squad-process.js";
export { SquadVersions } from "./versions.js";
export { routeServices } from "./services.js";

type Options = {
  home: string;
  application:
    | Application
    | ((runtime: {
        squads: SquadRouter;
        executions: Executions;
      }) => Application);
  squadModule?: string;
  receipts: Receipts;
  recover: (home: string, bootId: string) => Promise<void>;
  admitWorker?: ConstructorParameters<typeof Grants>[1];
  stopExecutions: () => Promise<void>;
  report: NonNullable<ConstructorParameters<typeof Gateway>[0]["report"]>;
};

export async function startDaemon(options: Options) {
  const owner = await acquireHome(options.home);
  const grants = new Grants(Date.now, options.admitWorker);
  const resources = new ResourcePool();
  const executions = new Executions(
    resources,
    (executionId) =>
      grants.revokeWhere(
        (grant) =>
          grant.actor === "Worker" &&
          grant.dispatch.executionId === executionId,
      ),
    () => options.report("DEPENDENCY_FAILURE"),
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
  );
  let close: (() => Promise<void>) | undefined;
  try {
    await options.recover(owner.home, owner.bootId);
    const application =
      typeof options.application === "function"
        ? options.application({ squads, executions })
        : options.application;
    const gateway = new Gateway({
      grants,
      application,
      receipts: options.receipts,
      report: options.report,
    });
    const transport = await startTransport({
      gateway,
      ipc: owner.ipc,
      ...(process.platform === "win32" ? { bindIpc: bindWindowsPipe } : {}),
    });
    close = transport.stop;
    await owner.publish(transport.port);
    const addresses = {
      bootId: owner.bootId,
      ipc: owner.ipc,
      discovery: owner.discovery,
      mcp: `http://127.0.0.1:${transport.port}`,
    };
    let stopping: Promise<void> | undefined;
    return {
      grants,
      resources,
      executions,
      addresses,
      stop: () =>
        (stopping ??= (async () => {
          await transport.stop();
          await abortable(gateway.drain(), AbortSignal.timeout(8000));
          await Promise.all([squads.close(), executions.close()]);
          await options.stopExecutions();
          await owner.release();
        })()),
    };
  } catch (error) {
    await close?.();
    await Promise.all([squads.close(), executions.close()]);
    await owner.release();
    throw error;
  }
}
