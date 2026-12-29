import { Fault, fail, record, strictJson, text } from "./internal.ts";
import type { ManagedProcess } from "./process.ts";

const frameLimit = 1024 * 1024;
type Id = string | number;
type Reply = { value: Record<string, unknown>; seq: number };
type Pending = {
  resolve(reply: Reply): void;
  reject(error: Fault): void;
  recoverySession: string | undefined;
};
const idValue = (x: unknown): x is Id =>
  typeof x === "string" || (typeof x === "number" && Number.isSafeInteger(x));

export class AcpConnection {
  readonly pending = new Map<number, Pending>();
  rpcId = 0;
  seq = 0;
  fault: string | null = null;
  #auth = { seq: 0, ready: false };
  receive?: (method: string, params: unknown, seq: number, id?: Id) => void;
  onFault?: (code: string) => void;
  onAuthLoss?: () => void;

  constructor(readonly process: ManagedProcess) {
    let tail: Buffer<ArrayBufferLike> = Buffer.alloc(0);
    const output = process.child.stdout;
    output.on("data", (chunk: Buffer) => {
      try {
        let start = 0;
        while (start < chunk.length && !this.fault) {
          const end = chunk.indexOf(10, start);
          const part = chunk.subarray(start, end === -1 ? chunk.length : end);
          if (tail.length + part.length > frameLimit) fail("LIMIT");
          const bytes = tail.length ? Buffer.concat([tail, part]) : part;
          if (end === -1) {
            tail = bytes;
            return;
          }
          tail = Buffer.alloc(0);
          this.#read(strictJson(bytes, "PROTOCOL"));
          start = end + 1;
        }
      } catch (error) {
        this.break(error instanceof Fault ? error.code : "PROTOCOL");
      }
    });
    output.once("end", () =>
      this.break(tail.length ? "PROTOCOL" : "DISCONNECTED"),
    );
    output.once("error", () => this.break("DISCONNECTED"));
    process.child.stdin.once("error", () => this.break("DISCONNECTED"));
  }

  break(code: string) {
    if (this.fault) return;
    this.fault = code;
    for (const pending of this.pending.values())
      pending.reject(new Fault(code));
    this.pending.clear();
    this.onFault?.(code);
  }

  #read(frame: unknown) {
    if (!record(frame) || frame.jsonrpc !== "2.0") fail("PROTOCOL");
    const seq = ++this.seq;
    if (Object.hasOwn(frame, "method")) {
      if (
        !text(frame.method) ||
        (frame.id !== undefined && !idValue(frame.id)) ||
        Object.hasOwn(frame, "result") ||
        Object.hasOwn(frame, "error")
      )
        fail("PROTOCOL");
      if (frame.method === "auth/status_update" && frame.id === undefined) {
        this.#observeAuth(frame.params, seq);
        return;
      }
      if (this.receive) this.receive(frame.method, frame.params, seq, frame.id);
      else if (frame.id !== undefined) this.replyError(frame.id, -32601);
      return;
    }
    if (typeof frame.id !== "number" || !this.pending.has(frame.id))
      fail("PROTOCOL");
    const pending = this.pending.get(frame.id)!;
    if (Object.hasOwn(frame, "result") === Object.hasOwn(frame, "error"))
      fail("PROTOCOL");
    if (Object.hasOwn(frame, "error")) {
      if (
        !record(frame.error) ||
        !Number.isInteger(frame.error.code) ||
        typeof frame.error.message !== "string"
      )
        fail("PROTOCOL");
      this.pending.delete(frame.id);
      pending.reject(
        new Fault(
          frame.error.code === -32000
            ? "AUTH_REQUIRED"
            : frame.error.code === -32002 &&
                pending.recoverySession !== undefined &&
                record(frame.error.data) &&
                frame.error.data.sessionId === pending.recoverySession
              ? "HISTORY_MISSING"
              : "ACP_ERROR",
        ),
      );
      if (frame.error.code === -32000) this.#observeAuth(null, seq);
    } else {
      // Some methods have empty results; their callers validate method-specific requirements.
      if (frame.result !== null && !record(frame.result)) fail("PROTOCOL");
      this.pending.delete(frame.id);
      pending.resolve({ value: record(frame.result) ? frame.result : {}, seq });
    }
  }

  #observeAuth(value: unknown, seq: number) {
    // A later notification can be read before the query's promise resumes.
    if (seq < this.#auth.seq) return;
    const ready =
      record(value) &&
      (value.state === "authenticated" || value.state === "not_required");
    this.#auth = { seq, ready };
    if (!ready) this.onAuthLoss?.();
  }

  async authReady() {
    const { value, seq } = await this.call("auth/status", {});
    this.#observeAuth(value, seq);
    return this.#auth.ready;
  }

  monitorAuth(onLoss: () => void) {
    if (!this.#auth.ready) fail("AUTH_REQUIRED");
    this.onAuthLoss = onLoss;
  }

  #send(frame: object) {
    if (this.fault) fail(this.fault);
    const output = this.process.child.stdin;
    const line = `${JSON.stringify({ jsonrpc: "2.0", ...frame })}\n`;
    if (Buffer.byteLength(line) + output.writableLength > frameLimit)
      fail("LIMIT");
    if (output.destroyed || output.writableEnded) fail("DISCONNECTED");
    output.write(line);
  }

  call(method: string, params: object): Promise<Reply> {
    if (this.pending.size >= 32) fail("LIMIT");
    const id = ++this.rpcId;
    this.#send({ id, method, params });
    const recoverySession =
      (method === "session/load" || method === "session/resume") &&
      record(params) &&
      text(params.sessionId)
        ? params.sessionId
        : undefined;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject, recoverySession });
    });
  }

  notify(method: string, params: object) {
    this.#send({ method, params });
  }
  reply(id: Id, result: object) {
    this.#send({ id, result });
  }
  replyError(id: Id, code: number) {
    this.#send({
      id,
      error: {
        code,
        message: code === -32601 ? "Method not found" : "Invalid request",
      },
    });
  }
}

export type Capabilities = {
  version: 1;
  append: boolean;
  http: boolean;
  load: boolean;
  resume: boolean;
  options: boolean;
};
export async function initialize(
  conn: AcpConnection,
  checked: (caps: Capabilities) => void,
  methodId?: string,
  onAuthLoss = () => conn.break("AUTH_REQUIRED"),
) {
  const { value } = await conn.call("initialize", {
    protocolVersion: 1,
    clientInfo: { name: "silvermoon-runtime", version: "0.1.0" },
    clientCapabilities: { session: { configOptions: { boolean: {} } } },
  });
  if (value.protocolVersion !== 1) fail("VERSION");
  const agent = record(value.agentCapabilities) ? value.agentCapabilities : {};
  const session = record(agent.sessionCapabilities)
    ? agent.sessionCapabilities
    : {};
  const caps: Capabilities = {
    version: 1,
    append: record(session.systemPrompt),
    http: record(agent.mcpCapabilities) && agent.mcpCapabilities.http === true,
    load: agent.loadSession === true,
    resume: record(session.resume),
    options: record(session.options),
  };
  checked(caps);
  if (!caps.append) fail("APPEND_REQUIRED");
  if (!caps.http) fail("HTTP_REQUIRED");
  if (record(agent.auth) && record(agent.auth.status)) {
    if (!(await conn.authReady())) {
      if (!methodId) fail("AUTH_REQUIRED");
      const methods = Array.isArray(value.authMethods) ? value.authMethods : [];
      const match = methods.find(
        (method) => record(method) && method.id === methodId,
      );
      if (!match || match.type === "terminal") fail("INTERACTIVE");
      await conn.call("authenticate", { methodId });
      await conn.authReady();
    }
    conn.monitorAuth(onAuthLoss);
  }
  return caps;
}

export type Config = {
  id: string;
  category: string | null;
} & (
  | { type: "boolean"; current: boolean; values: boolean[] }
  | {
      type: "select";
      current: string;
      values: string[];
      labels: { id: string; name: string }[];
    }
);
const allowed = new Set(["model_config", "speed", "thought_level"]);
export const policyOption = (option: Config) =>
  option.category !== null && allowed.has(option.category);

export function configOptions(value: unknown): Config[] | null {
  if (value === undefined || value === null) return null;
  if (!Array.isArray(value)) fail("OPTION_MISMATCH");
  const ids = new Set<string>();
  const configs: Config[] = [];
  for (const row of value) {
    if (!record(row) || !text(row.id) || !text(row.name) || ids.has(row.id))
      fail("OPTION_MISMATCH");
    ids.add(row.id);
    const base = {
      id: row.id,
      category: typeof row.category === "string" ? row.category : null,
    };
    if (row.type === "boolean" && typeof row.currentValue === "boolean") {
      configs.push({
        ...base,
        type: "boolean",
        current: row.currentValue,
        values: [false, true],
      });
    } else if (
      row.type === "select" &&
      text(row.currentValue) &&
      Array.isArray(row.options)
    ) {
      const groups = row.options.every(
        (group) =>
          record(group) && text(group.group) && Array.isArray(group.options),
      );
      const values: string[] = [];
      const labels: { id: string; name: string }[] = [];
      for (const entry of groups
        ? row.options.flatMap((group) => group.options)
        : row.options) {
        if (
          !record(entry) ||
          !text(entry.value) ||
          !text(entry.name) ||
          values.includes(entry.value)
        )
          fail("OPTION_MISMATCH");
        values.push(entry.value);
        labels.push({ id: entry.value, name: entry.name });
      }
      if (!values.includes(row.currentValue)) fail("OPTION_MISMATCH");
      configs.push({
        ...base,
        type: "select",
        current: row.currentValue,
        values,
        labels,
      });
    } else if (
      row.type === "boolean" ||
      row.type === "select" ||
      row.category === "model"
    ) {
      fail("OPTION_MISMATCH");
    }
  }
  return configs;
}

export function modelOption(configs: Config[] | null) {
  const models = configs?.filter((option) => option.category === "model") ?? [];
  if (models.length > 1 || (models[0] && models[0].type !== "select"))
    fail("MODEL_UNVERIFIED");
  return models[0]?.type === "select" ? models[0] : null;
}
