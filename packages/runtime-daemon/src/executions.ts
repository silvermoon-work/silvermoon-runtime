import { HeldStartRejected, startControlled } from "./process-host.js";
import type { HeldLaunch } from "./process-host.js";
import { BusinessError } from "./rpc.js";
import type { ResourcePool } from "./supervisor.js";

type Running = Awaited<ReturnType<typeof startControlled>>;
type Managed = {
  squadId: string;
  leaseId: string;
  starting: Promise<Running>;
  state: "starting" | "running" | "cancelling";
  launch: AbortController;
};

type Launch = Pick<HeldLaunch, "evidence" | "business"> & {
  beforeStart?(leaseId: string, signal: AbortSignal): Promise<void>;
  beforeRelease(
    identity: Parameters<HeldLaunch["beforeRelease"]>[0],
    leaseId: string,
    signal: AbortSignal,
  ): Promise<void>;
};
export type BusinessSpec = {
  command: string;
  args: readonly string[];
  cwd: string;
  env?: Readonly<Record<string, string>>;
};

export class Executions {
  readonly #managed = new Map<string, Managed>();
  #closed = false;

  constructor(
    readonly resources: ResourcePool,
    readonly revoke: (executionId: string) => void,
    readonly report: (
      executionId: string,
      status: "PROCESS_CLEANUP_UNCONFIRMED",
    ) => void,
    readonly blocked: (squadId: string) => boolean = () => false,
    readonly available: (squadId: string) => boolean = () => true,
  ) {}

  async start(
    squadId: string,
    id: string,
    keys: readonly string[],
    command: string,
    args: readonly string[],
    options?: Launch,
  ) {
    if (this.#closed) throw new BusinessError("UNAVAILABLE");
    if (this.blocked(squadId)) throw new BusinessError("COMMIT_UNKNOWN");
    if (!this.available(squadId)) throw new BusinessError("UNAVAILABLE");
    const lease = this.resources.reserve(squadId, id, keys);
    if (!lease) throw new BusinessError("BUSY");
    const launch = new AbortController();
    const checkLive = () => {
      launch.signal.throwIfAborted();
      if (this.blocked(squadId)) throw new BusinessError("COMMIT_UNKNOWN");
      if (this.#closed || !this.available(squadId))
        throw new BusinessError("UNAVAILABLE");
    };
    const starting = Promise.resolve().then(async () => {
      try {
        checkLive();
        await options?.beforeStart?.(lease.id, launch.signal);
        checkLive();
      } catch (error) {
        throw new HeldStartRejected(error);
      }
      return startControlled(
        command,
        args,
        options && {
          ...options,
          signal: launch.signal,
          beforeRelease: async (identity, signal) => {
            await options.beforeRelease(identity, lease.id, signal);
            checkLive();
          },
        },
      );
    });
    const item: Managed = {
      squadId,
      leaseId: lease.id,
      starting,
      state: "starting",
      launch,
    };
    this.#managed.set(id, item);
    const confirmed = () => {
      this.confirmIsolation(id, lease.id);
    };
    try {
      const child = await starting;
      if (item.state === "starting") item.state = "running";
      void child.exited.then((evidence) => {
        if (this.#managed.get(id) !== item) return;
        this.revoke(id);
        if (evidence === "empty") confirmed();
        else {
          item.state = "cancelling";
          this.report(id, "PROCESS_CLEANUP_UNCONFIRMED");
        }
      });
      return child;
    } catch (reason) {
      if (reason instanceof HeldStartRejected) {
        confirmed();
        throw reason.cause;
      }
      if (
        reason instanceof Error &&
        reason.message === "PROCESS_ISOLATION_UNAVAILABLE"
      ) {
        confirmed();
      } else {
        item.state = "cancelling";
        this.report(id, "PROCESS_CLEANUP_UNCONFIRMED");
      }
      throw reason;
    }
  }

  confirmIsolation(id: string, leaseId: string) {
    if (this.#managed.get(id)?.leaseId !== leaseId) return;
    this.resources.release(id, leaseId);
    this.#managed.delete(id);
  }

  async startBusiness(
    squadId: string,
    id: string,
    keys: readonly string[],
    spec: BusinessSpec,
    launch: Omit<Launch, "business"> & Required<Pick<Launch, "evidence">>,
  ) {
    const managed = await this.start(
      squadId,
      id,
      keys,
      spec.command,
      spec.args,
      {
        ...launch,
        business: { cwd: spec.cwd, env: spec.env ?? {} },
      },
    );
    const { stdin, stdout, stderr, exit, stopped } = managed.business!;
    stderr.resume();
    return {
      child: { stdin, stdout, stderr },
      instance: launch.evidence.id,
      exit,
      stop: async () => {
        this.revoke(id);
        stdin.end();
        await managed.stop();
        return (await stopped) ? ("isolated" as const) : ("exited" as const);
      },
    };
  }

  async cancel(id: string) {
    this.revoke(id);
    const item = this.#managed.get(id);
    if (!item) return;
    item.state = "cancelling";
    item.launch.abort(new BusinessError("UNAVAILABLE"));
    let child: Running;
    try {
      child = await item.starting;
    } catch (error) {
      if (error instanceof HeldStartRejected) return;
      throw error;
    }
    await child.stop();
  }

  async cancelSquad(squadId: string) {
    await this.#cancelWhere((item) => item.squadId === squadId);
  }

  async close() {
    this.#closed = true;
    await this.#cancelWhere(() => true);
  }

  async #cancelWhere(match: (item: Managed) => boolean) {
    const results = await Promise.allSettled(
      [...this.#managed]
        .filter(([, item]) => match(item))
        .map(([id]) => this.cancel(id)),
    );
    if (results.some((result) => result.status === "rejected"))
      throw new Error("PROCESS_CLEANUP_UNCONFIRMED");
  }
}
