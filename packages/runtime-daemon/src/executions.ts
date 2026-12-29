import { startControlled } from "./process-host.js";
import { BusinessError } from "./rpc.js";
import type { ResourcePool } from "./supervisor.js";

type Running = Awaited<ReturnType<typeof startControlled>>;
type Managed = {
  squadId: string;
  starting: Promise<Running>;
  state: "starting" | "running" | "cancelling";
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
  ) {
    if (this.#closed) throw new BusinessError("UNAVAILABLE");
    if (this.blocked(squadId)) throw new BusinessError("COMMIT_UNKNOWN");
    if (!this.available(squadId)) throw new BusinessError("UNAVAILABLE");
    const lease = this.resources.reserve(squadId, id, keys);
    if (!lease) throw new BusinessError("BUSY");
    const starting = startControlled(command, args);
    const item: Managed = { squadId, starting, state: "starting" };
    this.#managed.set(id, item);
    const confirmed = () => {
      this.resources.release(id, lease.id);
      this.#managed.delete(id);
    };
    try {
      const child = await starting;
      if (item.state === "starting") item.state = "running";
      void child.exited.then((evidence) => {
        this.revoke(id);
        if (evidence === "empty") confirmed();
        else {
          item.state = "cancelling";
          this.report(id, "PROCESS_CLEANUP_UNCONFIRMED");
        }
      });
    } catch (reason) {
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

  async cancel(id: string) {
    this.revoke(id);
    const item = this.#managed.get(id);
    if (!item) return;
    item.state = "cancelling";
    await (await item.starting).stop();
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
