import { createHash, randomBytes, randomUUID } from "node:crypto";
import {
  actions,
  checkCaller,
  checkResponse,
  checkTime,
  responseChannel,
  uuidTime,
} from "@silvermoon-ai/runtime-protocol";
import type {
  CallerContext,
  Method,
  Request,
  Response,
} from "@silvermoon-ai/runtime-protocol";
import {
  BusinessError,
  NotDelivered,
  businessError,
  protocolError,
  record,
  withinLimits,
} from "./rpc.js";
import type { openPublication } from "./publication.js";
import type { Pair, Plan } from "./publication-store.js";

type Dispatch = NonNullable<CallerContext["dispatch"]> & {
  dispatchId: string;
  executionId: string;
  runtimeId: string;
  taskId: string;
  stageId: string;
  upstream?: readonly {
    taskId: string;
    stageId: string;
    submissionId: number;
  }[];
};

export type GrantSpec = {
  principalId: string;
  methods: readonly Method[];
  squadIds: readonly string[];
  expiresAt: number;
} & (
  | { actor: "Worker"; dispatch: Dispatch }
  | { actor: "Assistant"; allowPresetBootstrap?: true }
  | { actor: "Observer"; taskIds?: Readonly<Record<string, readonly string[]>> }
);

export type Grant = Readonly<GrantSpec & { id: string; signal: AbortSignal }>;

const digest = (token: string) =>
  createHash("sha256").update(token).digest("hex");

export class Grants {
  #closed = false;
  readonly #digests = new Map<string, Grant>();
  readonly #entries = new Map<
    string,
    {
      key: string;
      grant: Grant;
      controller: AbortController;
      timer: NodeJS.Timeout;
    }
  >();

  constructor(
    readonly now = Date.now,
    readonly admitWorker: (dispatch: Readonly<Dispatch>) => boolean = () =>
      false,
  ) {}

  issue(spec: GrantSpec): { token: string; grant: Grant } {
    if (this.#closed) throw new Error("GRANTS_CLOSED");
    if (
      spec.actor === "Worker" &&
      (!spec.dispatch.active ||
        spec.squadIds.length !== 1 ||
        spec.squadIds[0] !== spec.dispatch.squadId ||
        !this.admitWorker(spec.dispatch))
    )
      throw new Error("WORKER_ISOLATION_UNAVAILABLE");
    const remaining = spec.expiresAt - this.now();
    if (
      !Number.isSafeInteger(remaining) ||
      remaining < 1 ||
      remaining > 86_400_000
    )
      throw new Error("INVALID_GRANT_EXPIRY");
    const controller = new AbortController();
    const scope = {
      ...spec,
      methods: Object.freeze([...spec.methods]),
      squadIds: Object.freeze([...spec.squadIds]),
    };
    const grant: Grant = Object.freeze({
      ...scope,
      ...(spec.actor === "Worker"
        ? {
            dispatch: Object.freeze({
              ...spec.dispatch,
              assignment: Object.freeze({ ...spec.dispatch.assignment }),
              ...(spec.dispatch.upstream
                ? {
                    upstream: Object.freeze(
                      spec.dispatch.upstream.map((item) =>
                        Object.freeze({ ...item }),
                      ),
                    ),
                  }
                : {}),
              createdBacklogIds: new Set(spec.dispatch.createdBacklogIds),
            }),
          }
        : spec.actor === "Observer" && spec.taskIds
          ? {
              taskIds: Object.freeze(
                Object.fromEntries(
                  Object.entries(spec.taskIds).map(([scope, ids]) => [
                    scope,
                    Object.freeze([...ids]),
                  ]),
                ),
              ),
            }
          : {}),
      id: randomUUID(),
      signal: controller.signal,
    });
    const token = randomBytes(32).toString("base64url");
    const key = digest(token);
    const timer = setTimeout(() => this.revoke(grant.id), remaining).unref();
    this.#digests.set(key, grant);
    this.#entries.set(grant.id, { key, grant, controller, timer });
    return { token, grant };
  }

  valid(grant: Grant): boolean {
    if (this.#entries.get(grant.id)?.grant !== grant || grant.signal.aborted)
      return false;
    if (grant.expiresAt > this.now()) return true;
    this.revoke(grant.id);
    return false;
  }

  resolve(header: string | undefined) {
    if (!header || !/^Bearer [A-Za-z0-9_-]{43}$/.test(header)) return undefined;
    const grant = this.#digests.get(digest(header.slice(7)));
    return grant && this.valid(grant) ? grant : undefined;
  }

  revoke(id: string) {
    const entry = this.#entries.get(id);
    if (!entry) return;
    this.#entries.delete(id);
    this.#digests.delete(entry.key);
    clearTimeout(entry.timer);
    entry.controller.abort();
  }

  revokeWhere(matches: (grant: Grant) => boolean) {
    for (const { grant } of this.#entries.values())
      if (matches(grant)) this.revoke(grant.id);
  }

  revokeDispatch(dispatchId: string) {
    this.revokeWhere(
      (grant) =>
        grant.actor === "Worker" && grant.dispatch.dispatchId === dispatchId,
    );
  }

  revokeTask(squadId: string, generation: string, taskId: string) {
    this.revokeWhere(
      (grant) =>
        grant.actor === "Worker" &&
        grant.dispatch.squadId === squadId &&
        grant.dispatch.generation === generation &&
        grant.dispatch.taskId === taskId,
    );
  }

  close() {
    this.#closed = true;
    this.revokeWhere(() => true);
  }
}

export type FileSource = {
  metadata: unknown;
  chunks: AsyncIterable<Uint8Array>;
  close(): void | Promise<void>;
};

export type VersionSource = {
  listen(notify: (event: unknown) => void): () => void;
  current(): readonly unknown[] | Promise<readonly unknown[]>;
};

export type Call = {
  request: Request;
  grant: Grant;
  signal: AbortSignal;
  retryNotDelivered?: boolean;
};
type Prepared = { commit(): unknown | Promise<unknown>; discard?(): void };

export type PublicationDriver = Pick<
  ReturnType<typeof openPublication>,
  "execute" | "blocked" | "scope" | "drain"
> & {
  ttlMs: number;
  futureSkewMs: number;
  read?(call: Call): Promise<unknown>;
  watch?(call: Call): VersionSource | Promise<VersionSource>;
  committed?(call: Call, scope: string, plan: Plan): void;
  freeze?(call: Call): Promise<unknown>;
  authorizeInputs?(call: Call, inputs: unknown): void;
  build(
    call: Call,
    scope: string,
    base: Readonly<Pair & { generation: string | null }>,
    inputs: unknown,
  ): Promise<Plan & { release?(): Promise<void> }>;
};

export interface Application {
  authorize(
    grant: Grant,
    method: Method,
    params: Readonly<Record<string, unknown>>,
  ): boolean;
  reviewGate?(call: Call): CallerContext["reviewGate"];
  createdBacklogIds?(grant: Grant): ReadonlySet<string>;
  discover?(grant: Grant, method: Method): boolean;
  read?(call: Call): unknown | Promise<unknown>;
  readObserver?(call: Call): unknown | Promise<unknown>;
  prepare?(call: Call): Prepared | Promise<Prepared>;
  openFile?(call: Call): FileSource | Promise<FileSource>;
  watch?(call: Call): VersionSource | Promise<VersionSource>;
}

type Receipt =
  | { kind: "pending" | "unknown"; scope: string; fingerprint: string }
  | {
      kind: "terminal";
      scope: string;
      fingerprint: string;
      response: Response;
    };

export interface Receipts {
  get(key: string): Receipt | undefined;
  set(key: string, receipt: Receipt): void;
  blocked(scope: string): boolean;
}

export class MemoryReceipts implements Receipts {
  readonly #entries = new Map<string, Receipt>();
  get(key: string) {
    return this.#entries.get(key);
  }
  set(key: string, receipt: Receipt) {
    this.#entries.set(key, receipt);
  }
  blocked(scope: string) {
    return [...this.#entries.values()].some(
      (entry) => entry.scope === scope && entry.kind === "unknown",
    );
  }
}

export function uuidV7(now = Date.now()): string {
  const bytes = randomBytes(16);
  bytes.writeUIntBE(now, 0, 6);
  bytes[6] = 0x70 | (bytes.readUInt8(6) & 0x0f);
  bytes[8] = 0x80 | (bytes.readUInt8(8) & 0x3f);
  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

export function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (record(value))
    return `{${Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`)
      .join(",")}}`;
  return JSON.stringify(value);
}

export const isWrite = (request: Request) =>
  request.method === "batch"
    ? request.params.mode.kind === "write"
    : actions[request.method].access === "write";

type GatewayOptions = {
  grants: Grants;
  application: Application;
  squadAvailable?: (squadId: string) => boolean;
  now?: () => number;
  report?: (
    code: "CONTRACT_FAILURE" | "DEPENDENCY_FAILURE" | "COMMIT_UNKNOWN",
  ) => void;
} & (
  | { publication: PublicationDriver; receipts?: never }
  | { publication?: never; receipts: Receipts }
);

export class Gateway {
  readonly #presetBootstrap = new WeakMap<
    Grant,
    { squadId: string; generation: string; batchId?: string }
  >();
  readonly #unrecorded = new Map<string, Map<string, string>>();
  readonly #pendingKeys = new Set<string>();
  readonly #writes = new Map<string, { tail: Promise<void>; count: number }>();
  readonly #now: () => number;

  constructor(readonly options: GatewayOptions) {
    this.#now = options.now ?? Date.now;
  }

  allows(grant: Grant, method: Method) {
    return (
      this.options.grants.valid(grant) &&
      grant.methods.includes(method) &&
      actions[method].actors.includes(grant.actor) &&
      (grant.actor !== "Worker" || method !== "task.resolveAndon")
    );
  }

  discover(grant: Grant, method: Method) {
    return (
      this.allows(grant, method) &&
      this.options.application.discover?.(grant, method) === true
    );
  }

  #authorize(call: Call) {
    const { grant, request } = call;
    const { application } = this.options;
    const bootstrap = this.#presetBootstrap.get(grant);
    const bootstrapped =
      request.method === "batch" &&
      request.params.mode.kind === "write" &&
      bootstrap?.squadId === request.params.squadId &&
      bootstrap.generation === request.params.mode.generation &&
      (bootstrap.batchId === undefined || bootstrap.batchId === request.id) &&
      request.params.operations.every(
        (operation) =>
          (operation.method === "role.put" ||
            operation.method === "checker.put" ||
            operation.method === "template.put" ||
            operation.method === "wiki.put") &&
          operation.params.expectedRef === null,
      );
    if (
      !this.allows(grant, request.method) ||
      ("squadId" in request.params &&
        !bootstrapped &&
        !grant.squadIds.includes(request.params.squadId))
    )
      throw new BusinessError("FORBIDDEN");
    const gate =
      actions[request.method].context === "review"
        ? application.reviewGate?.(call)
        : undefined;
    const outcome = checkCaller(request, {
      actor: grant.actor,
      ...(grant.actor === "Worker"
        ? {
            dispatch: {
              ...grant.dispatch,
              createdBacklogIds:
                application.createdBacklogIds?.(grant) ??
                grant.dispatch.createdBacklogIds,
            },
          }
        : {}),
      ...(gate ? { reviewGate: gate } : {}),
      authorize: (method, params) => {
        if (!this.allows(grant, method)) return false;
        if (
          "squadId" in params &&
          !bootstrapped &&
          (typeof params["squadId"] !== "string" ||
            !grant.squadIds.includes(params["squadId"]))
        )
          return false;
        if (
          grant.actor === "Worker" &&
          (("stageId" in params &&
            params["stageId"] !== grant.dispatch.stageId &&
            !(
              actions[method].access === "read" &&
              grant.dispatch.upstream?.some(
                (item) =>
                  item.taskId === params["taskId"] &&
                  item.stageId === params["stageId"] &&
                  item.submissionId === params["submissionId"],
              )
            )) ||
            ("role" in params && params["role"] !== grant.dispatch.role) ||
            ("executionId" in params &&
              params["executionId"] !== grant.dispatch.executionId) ||
            ("runtimeId" in params &&
              params["runtimeId"] !== grant.dispatch.runtimeId) ||
            (actions[method].access === "write" &&
              "taskId" in params &&
              params["taskId"] !== grant.dispatch.taskId &&
              !(
                application.createdBacklogIds?.(grant) ??
                grant.dispatch.createdBacklogIds
              ).has(String(params["taskId"]))))
        )
          return false;
        return application.authorize(grant, method, params);
      },
    });
    if (!outcome.ok) {
      const location = /^\/params\/operations\/(\d+)\//.exec(
        outcome.issue.path,
      );
      throw new BusinessError(
        "FORBIDDEN",
        location ? Number(location[1]) : undefined,
      );
    }
    if (bootstrapped && bootstrap) bootstrap.batchId ??= request.id;
  }

  authorize(request: Request, grant: Grant, signal: AbortSignal) {
    this.#authorize({ request, grant, signal });
  }

  #validated(request: Request, response: unknown) {
    const checked = checkResponse(request, response);
    if (!checked.ok) throw new Error("INVALID_APPLICATION_RESPONSE");
    return checked.value;
  }

  async #deliver<T>(call: Call, operation: () => T | Promise<T>): Promise<T> {
    try {
      return await operation();
    } catch (error) {
      if (!(error instanceof NotDelivered)) throw error;
      if (!call.retryNotDelivered) throw new BusinessError("UNAVAILABLE");
      this.#authorize(call);
      try {
        return await operation();
      } catch (second) {
        if (second instanceof NotDelivered)
          throw new BusinessError("UNAVAILABLE");
        throw second;
      }
    }
  }

  failure(request: Request, error: unknown) {
    if (error instanceof BusinessError) {
      const checked = checkResponse(request, businessError(request, error));
      if (checked.ok && "error" in checked.value) return checked.value;
      this.options.report?.("CONTRACT_FAILURE");
    } else {
      this.options.report?.("DEPENDENCY_FAILURE");
    }
    return protocolError(-32603, request.id);
  }

  async call(
    request: Request,
    grant: Grant,
    signal: AbortSignal,
    retryNotDelivered = false,
  ) {
    const call = {
      request,
      grant,
      signal: AbortSignal.any([signal, grant.signal]),
      retryNotDelivered,
    };
    try {
      this.#authorize(call);
      if (responseChannel(request) !== "json" || !withinLimits(request))
        return protocolError(-32602, request.id);
      if (isWrite(request)) {
        const response = await this.#write(call);
        if (
          request.method === "squad.create" &&
          grant.actor === "Assistant" &&
          grant.allowPresetBootstrap &&
          !this.#presetBootstrap.has(grant) &&
          this.options.grants.valid(grant) &&
          "result" in response
        ) {
          const created = actions["squad.create"].success.safeParse(
            response.result,
          );
          if (created.success)
            this.#presetBootstrap.set(grant, {
              squadId: created.data.value.id,
              generation: created.data.generation,
            });
        }
        return response;
      }
      const read =
        this.options.publication?.read &&
        (request.method === "squad.get" || request.method === "policy.get")
          ? this.options.publication.read
          : grant.actor === "Observer"
            ? this.options.application.readObserver
            : this.options.application.read;
      if (!read) throw new BusinessError("UNAVAILABLE");
      const result = await this.#deliver(call, () =>
        read.call(this.options.application, call),
      );
      this.#authorize(call);
      return this.#validated(request, {
        jsonrpc: "2.0",
        id: request.id,
        result,
      });
    } catch (error) {
      return this.failure(request, error);
    }
  }

  async file(request: Request, grant: Grant, signal: AbortSignal) {
    const call = {
      request,
      grant,
      signal: AbortSignal.any([signal, grant.signal]),
    };
    this.#authorize(call);
    const path =
      "path" in request.params
        ? request.params.path
        : "read" in request.params && request.params.read.kind === "file"
          ? request.params.read.path
          : undefined;
    if (
      !path ||
      /[\\:\0]/.test(path) ||
      path
        .split("/")
        .some((part) => part === "" || part === "." || part === "..")
    )
      throw new BusinessError("INVALID_ARGUMENT");
    const app = this.options.application;
    if (!app.openFile || grant.actor === "Observer")
      throw new BusinessError("FORBIDDEN");
    const source = await app.openFile(call);
    try {
      this.#authorize(call);
      call.signal.throwIfAborted();
      return source;
    } catch (error) {
      await source.close();
      throw error;
    }
  }

  async watch(request: Request, grant: Grant, signal: AbortSignal) {
    const call = {
      request,
      grant,
      signal: AbortSignal.any([signal, grant.signal]),
    };
    this.#authorize(call);
    const app = this.options.application;
    const watch = this.options.publication?.watch ?? app.watch?.bind(app);
    if (!watch) throw new BusinessError("UNAVAILABLE");
    const source = await watch(call);
    this.#authorize(call);
    return source;
  }

  async drain() {
    if (this.options.publication) return this.options.publication.drain();
    await Promise.all([...this.#writes.values()].map(({ tail }) => tail));
    for (const scope of this.#unrecorded.keys())
      if (this.#unrecordedIn(scope))
        throw new Error("COMMIT_RECOVERY_EVIDENCE_UNAVAILABLE");
  }

  #unrecordedIn(scope: string) {
    const receipts = this.options.receipts;
    if (!receipts) return false;
    const keys = this.#unrecorded.get(scope);
    if (!keys) return false;
    for (const [key, fingerprint] of keys) {
      const receipt = receipts.get(key);
      if (
        receipt?.scope === scope &&
        receipt.fingerprint === fingerprint &&
        (receipt.kind === "terminal" || receipt.kind === "unknown")
      )
        keys.delete(key);
    }
    if (!keys.size) this.#unrecorded.delete(scope);
    return keys.size > 0;
  }

  blocked(scope: string) {
    if (this.options.publication)
      return this.options.publication.blocked(scope);
    return this.#unrecordedIn(scope) || this.options.receipts.blocked(scope);
  }

  async #publish(
    call: Call,
    publication: PublicationDriver,
  ): Promise<Response> {
    const { request, grant } = call;
    const authorize = () => {
      this.#authorize(call);
      const time = checkTime(request, {
        nowMs: this.#now(),
        ttlMs: publication.ttlMs,
        futureSkewMs: publication.futureSkewMs,
      });
      if (!time.ok)
        throw new BusinessError(
          time.issue.rule === "REQUEST_EXPIRED"
            ? "REQUEST_EXPIRED"
            : "INVALID_ARGUMENT",
        );
    };
    authorize();
    const timestamp = uuidTime(request.id);
    if (timestamp === null) throw new BusinessError("INVALID_ARGUMENT");
    const key = canonical([
      grant.actor,
      grant.principalId,
      grant.actor === "Worker" ? grant.dispatch.dispatchId : "",
      request.id.toLowerCase(),
    ]);
    const scope =
      "squadId" in request.params
        ? request.params.squadId
        : (publication.scope(key) ?? uuidV7(this.#now()));
    const generation =
      "generation" in request.params
        ? request.params.generation
        : request.method === "batch" && request.params.mode.kind === "write"
          ? request.params.mode.generation
          : grant.actor === "Worker"
            ? grant.dispatch.generation
            : undefined;
    const result = await publication.execute({
      key,
      fingerprint: digest(canonical([request.method, request.params])),
      scope,
      timestamp,
      retainUntil: timestamp + publication.ttlMs,
      ...(generation === undefined ? {} : { generation }),
      authorize,
      afterCommit: (plan) => {
        publication.committed?.(call, scope, plan);
        if (request.method === "task.raiseAndon" && grant.actor === "Worker") {
          const { squadId, generation, taskId } = grant.dispatch;
          this.options.grants.revokeTask(squadId, generation, taskId);
        } else if (
          request.method === "task.deactivate" ||
          request.method === "task.close"
        ) {
          const { squadId, generation, taskId } = request.params;
          this.options.grants.revokeTask(squadId, generation, taskId);
        }
      },
      freeze: async () => {
        if (
          "squadId" in request.params &&
          this.options.squadAvailable?.(scope) === false
        )
          throw new BusinessError("UNAVAILABLE");
        return publication.freeze ? publication.freeze(call) : null;
      },
      authorizeInputs: (inputs) => publication.authorizeInputs?.(call, inputs),
      build: async (base, inputs) => {
        const plan = await publication.build(
          { ...call, signal: grant.signal },
          scope,
          base,
          inputs,
        );
        try {
          this.#validated(request, {
            jsonrpc: "2.0",
            id: request.id,
            result: plan.result,
          });
          return plan;
        } catch (error) {
          await plan.release?.();
          throw error;
        }
      },
    });
    if (request.method !== "task.raiseAndon" || grant.actor !== "Worker")
      this.#authorize(call);
    return this.#validated(request, { jsonrpc: "2.0", id: request.id, result });
  }

  async #write(call: Call): Promise<Response> {
    const { request, grant } = call;
    const { receipts, application } = this.options;
    if (!receipts) return this.#publish(call, this.options.publication);
    const time = checkTime(request, {
      nowMs: this.#now(),
      ttlMs: 86_400_000,
      futureSkewMs: 60_000,
    });
    if (!time.ok)
      throw new BusinessError(
        time.issue.rule === "REQUEST_EXPIRED"
          ? "REQUEST_EXPIRED"
          : "INVALID_ARGUMENT",
      );
    const scope = "squadId" in request.params ? request.params.squadId : "home";
    const ensureAvailable = () => {
      if (scope !== "home" && this.options.squadAvailable?.(scope) === false)
        throw new BusinessError("UNAVAILABLE");
    };
    const key = canonical([
      grant.principalId,
      grant.actor,
      grant.actor === "Worker" ? grant.dispatch.dispatchId : null,
      request.id.toLowerCase(),
    ]);
    const fingerprint = canonical([request.method, request.params]);
    const prior = receipts.get(key);
    if (prior) {
      if (prior.fingerprint !== fingerprint)
        throw new BusinessError("INVALID_ARGUMENT");
      if (prior.kind === "terminal")
        return { ...prior.response, id: request.id };
      throw new BusinessError(
        prior.kind === "pending" &&
          this.#pendingKeys.has(key) &&
          !this.blocked(scope)
          ? "BUSY"
          : "COMMIT_UNKNOWN",
      );
    }
    if (this.blocked(scope)) throw new BusinessError("COMMIT_UNKNOWN");
    ensureAvailable();
    if (!application.prepare) throw new BusinessError("UNAVAILABLE");
    const queue = this.#writes.get(scope) ?? {
      tail: Promise.resolve(),
      count: 0,
    };
    if (queue.count >= 65) throw new BusinessError("BUSY");
    receipts.set(key, { kind: "pending", scope, fingerprint });
    this.#pendingKeys.add(key);
    this.#writes.set(scope, queue);
    queue.count += 1;
    const turn = queue.tail;
    const done = Promise.withResolvers<void>();
    queue.tail = done.promise;
    await turn;
    let prepared: Prepared | undefined;
    let committing = false;
    try {
      this.#authorize(call);
      if (this.blocked(scope)) throw new BusinessError("COMMIT_UNKNOWN");
      ensureAvailable();
      const write = { ...call, signal: grant.signal };
      const prepare = application.prepare;
      prepared = await this.#deliver(write, () =>
        prepare.call(application, write),
      );
      this.#authorize(write);
      ensureAvailable();
      committing = true;
      const result = await prepared.commit();
      const response = this.#validated(request, {
        jsonrpc: "2.0",
        id: request.id,
        result,
      });
      receipts.set(key, { kind: "terminal", scope, fingerprint, response });
      committing = false;
      if (request.method === "task.raiseAndon" && grant.actor === "Worker") {
        const { squadId, generation, taskId } = grant.dispatch;
        this.options.grants.revokeTask(squadId, generation, taskId);
        return response;
      }
      if (request.method === "task.deactivate") {
        const { squadId, generation, taskId } = request.params;
        this.options.grants.revokeTask(squadId, generation, taskId);
        return response;
      }
      if (!this.options.grants.valid(grant))
        return this.#validated(
          request,
          businessError(request, new BusinessError("FORBIDDEN")),
        );
      return response;
    } catch (error) {
      if (
        !committing ||
        (error instanceof BusinessError && error.code !== "COMMIT_UNKNOWN")
      ) {
        try {
          prepared?.discard?.();
        } catch {
          this.options.report?.("DEPENDENCY_FAILURE");
        }
      }
      if (
        (committing && !(error instanceof BusinessError)) ||
        (error instanceof BusinessError && error.code === "COMMIT_UNKNOWN")
      ) {
        this.options.report?.("COMMIT_UNKNOWN");
        try {
          receipts.set(key, { kind: "unknown", scope, fingerprint });
        } catch {
          const keys = this.#unrecorded.get(scope) ?? new Map<string, string>();
          keys.set(key, fingerprint);
          this.#unrecorded.set(scope, keys);
          this.options.report?.("DEPENDENCY_FAILURE");
        }
        throw new BusinessError("COMMIT_UNKNOWN");
      }
      const response = this.failure(request, error);
      if (response.id === null) throw new Error("MISSING_WRITE_ID");
      receipts.set(key, {
        kind: "terminal",
        scope,
        fingerprint,
        response: this.#validated(request, response),
      });
      return this.#validated(request, response);
    } finally {
      this.#pendingKeys.delete(key);
      queue.count -= 1;
      if (!queue.count) this.#writes.delete(scope);
      done.resolve();
    }
  }
}
