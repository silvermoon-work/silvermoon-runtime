import { checkEvent } from "@silvermoon-ai/runtime-protocol";
import type { VersionSource } from "./gateway.js";

type Version = Extract<ReturnType<typeof checkEvent>, { ok: true }>["value"];

export class SquadVersions implements VersionSource {
  readonly #listeners = new Set<(event: unknown) => void>();
  #root: string | undefined;
  #rev = 0;
  #reading: Promise<void> | undefined;
  #poller: NodeJS.Timeout | undefined;

  constructor(
    readonly runtimeId: string,
    readonly readAuthoritativeRoot: () => string | Promise<string>,
    readonly report: (code: "VERSION_SOURCE_UNAVAILABLE") => void,
  ) {}

  listen(notify: (event: unknown) => void) {
    this.#listeners.add(notify);
    this.#poller ??= setInterval(() => {
      void this.checkRoot().catch(() =>
        this.report("VERSION_SOURCE_UNAVAILABLE"),
      );
    }, 2000).unref();
    return () => {
      this.#listeners.delete(notify);
      if (!this.#listeners.size) {
        clearInterval(this.#poller);
        this.#poller = undefined;
      }
    };
  }

  checkRoot() {
    this.#reading ??= Promise.resolve()
      .then(async () => {
        const cid = await this.readAuthoritativeRoot();
        const event = checkEvent({ event: "bundle", data: { cid } });
        if (!event.ok) throw new Error("VERSION_SOURCE_UNAVAILABLE");
        if (cid !== this.#root) {
          this.#root = cid;
          this.#publish(event.value);
        }
      })
      .finally(() => {
        this.#reading = undefined;
      });
    return this.#reading;
  }

  async current(): Promise<readonly Version[]> {
    await this.checkRoot();
    if (!this.#root) throw new Error("VERSION_SOURCE_UNAVAILABLE");
    return [{ event: "bundle", data: { cid: this.#root } }, this.#runtime()];
  }

  runtimeChanged() {
    if (this.#rev === Number.MAX_SAFE_INTEGER)
      throw new Error("RUNTIME_REV_EXHAUSTED");
    this.#rev += 1;
    this.#publish(this.#runtime());
  }

  get revision() {
    return this.#rev;
  }

  #runtime(): Version {
    return {
      event: "runtime",
      data: { runtimeId: this.runtimeId, rev: this.#rev },
    };
  }

  #publish(event: Version) {
    for (const listener of this.#listeners) listener(event);
  }
}
