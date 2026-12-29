export class RunnerWakeup {
  readonly #pending = new Set<string>();
  #running: Promise<void> | undefined;
  #enabled = false;

  constructor(
    readonly scan: (scope: string) => Promise<void>,
    readonly report: () => void,
  ) {}

  start(scopes: readonly string[]) {
    this.#enabled = true;
    for (const scope of scopes) this.wake(scope);
  }

  wake(scope: string) {
    if (!this.#enabled) return;
    this.#pending.add(scope);
    this.#running ??= Promise.resolve().then(async () => {
      try {
        for (const scope of this.#pending) {
          this.#pending.delete(scope);
          try {
            await this.scan(scope);
          } catch {
            this.report();
          }
        }
      } finally {
        this.#running = undefined;
      }
    });
  }

  async stop() {
    this.#enabled = false;
    this.#pending.clear();
    await this.#running;
  }
}
