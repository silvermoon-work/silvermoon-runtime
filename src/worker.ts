import {
  AcpConnection,
  configOptions,
  initialize,
  modelOption,
  policyOption,
} from "./acp.ts";
import type { Config } from "./acp.ts";
import type { Adapter } from "./adapters.ts";
import {
  deadline,
  diagnostic,
  errorCode,
  fail,
  observer,
  record,
  sha,
  text,
  unresolved,
} from "./internal.ts";
import type { Handle, Observation, State } from "./internal.ts";
import { identity } from "./process.ts";
import type { ManagedProcess, Supervisor } from "./process.ts";
import type { Params, Result } from "@silvermoon-ai/runtime-protocol";

type Value = string | boolean;
type PolicyBinding = NonNullable<Result<"policy.get">["defaultBinding"]>;
export type Binding = Readonly<
  Omit<PolicyBinding, "options"> & {
    options: Readonly<PolicyBinding["options"]>;
  }
>;
export const resolveBinding = (
  role: Binding | null,
  fallback: Binding | null,
) => role ?? fallback ?? fail("BINDING_MISSING");
type Key = Pick<Params<"squad.setName">, "squadId" | "generation"> & {
  taskId: string;
  roleId: string;
};
export type History = { compatibility: string; sessionId: string };
type Receipt = "confirmed" | "absent" | "unknown";
type Stop =
  "end_turn" | "max_tokens" | "max_turn_requests" | "refusal" | "cancelled";
const stops: ReadonlySet<unknown> = new Set([
  "end_turn",
  "max_tokens",
  "max_turn_requests",
  "refusal",
  "cancelled",
]);
export interface WorkerPlan {
  executionId: string;
  key: Key;
  adapter: Adapter;
  binding: Binding;
  cwd: string;
  scope: readonly string[];
  rolePrompt: string;
  prompt: string;
  timeoutMs: number;
  history?: History;
  fixed?: { model: string; options: Readonly<Record<string, Value>> };
  authenticate?: { methodId: string }; // Deployment has verified this method is non-interactive.
  isCurrent(): boolean;
  authorizePermission(
    request: Record<string, unknown>,
    signal: AbortSignal,
  ): Promise<boolean>;
  observe?(event: Observation): void;
}
export interface Grant {
  url: string;
  headers: readonly { name: string; value: string }[];
  refreshed: boolean;
  confirm(signal: AbortSignal): Promise<boolean>;
  activate(): void;
  /** Synchronously close the commit gate, even if asynchronous revocation fails. */
  close(): void;
  revoke(signal: AbortSignal): Promise<void>;
}
export interface Authority {
  prepare(
    executionId: string,
    key: Readonly<Key>,
    scope: readonly string[],
    signal: AbortSignal,
  ): Promise<Grant>;
  lookup(executionId: string, signal: AbortSignal): Promise<Receipt>;
}
export interface WorkerResult {
  diagnostics: string[];
  stopReason: Stop | null;
  receipt: Receipt;
  instance: string | null;
  history: History | null;
}

function endpoint(grant: Grant) {
  try {
    const url = new URL(grant.url);
    if (
      !["http:", "https:"].includes(url.protocol) ||
      url.username ||
      url.password ||
      url.search ||
      url.hash ||
      grant.headers.length === 0 ||
      grant.headers.some(
        (h) =>
          !/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(h.name) ||
          !text(h.value) ||
          /[\r\n]/.test(h.value) ||
          grant.url.includes(h.value),
      )
    )
      fail("MCP_DENIED");
  } catch {
    fail("MCP_DENIED");
  }
  return {
    type: "http",
    name: "worker",
    url: grant.url,
    headers: grant.headers,
  };
}

function matches(
  options: Config[] | null,
  binding: Binding,
  fixed?: WorkerPlan["fixed"],
) {
  const model = modelOption(options);
  if ((model?.current ?? fixed?.model) !== binding.model) return false;
  for (const [id, value] of Object.entries(binding.options)) {
    const option = options?.find((o) => o.id === id);
    if (
      option
        ? !policyOption(option) || option.current !== value
        : !fixed ||
          !Object.hasOwn(fixed.options, id) ||
          fixed.options[id] !== value
    )
      return false;
  }
  return true;
}

async function bounded<T>(
  task: (signal: AbortSignal) => Promise<T>,
  ms: number,
  fallback: T,
): Promise<T> {
  const controller = new AbortController();
  let clear = () => {};
  const timeout = new Promise<T>((resolve) => {
    clear = deadline(ms, () => {
      controller.abort();
      resolve(fallback);
    });
  });
  try {
    return await Promise.race([task(controller.signal), timeout]);
  } finally {
    clear();
  }
}

export function startWorker(
  input: WorkerPlan,
  supervisor: Supervisor,
  authority: Authority,
): Handle<WorkerResult> {
  const { isCurrent, authorizePermission, observe, ...data } = input;
  const plan = structuredClone(data);
  const emit = observer(observe);
  const cancellation = new AbortController();
  const errors = new Set<string>();
  const pending = new Map<number | string, () => void>();
  const lifecycle: { state: State } = { state: "starting" };
  let phase = "preflight";
  let grant: Grant | undefined;
  let grantClosed = false;
  let gateSafe = true;
  let child: ManagedProcess | undefined;
  let conn: AcpConnection | undefined;
  let session: string | undefined;
  let stopReason: Stop | null = null;
  let prompting = false;
  let grace: (() => void) | undefined;
  let seq = -1;
  const configuration: { options: Config[] | null } = { options: null };
  let buffered: { session: unknown; seq: number; data: unknown } | undefined;
  const note = (code: string) => {
    if (!errors.has(code)) {
      errors.add(code);
      emit({ phase, diagnostic: code });
    }
  };
  const change = (state: State) => {
    lifecycle.state = state;
    emit({ state, phase });
  };
  const closeGate = () => {
    if (!grant || grantClosed) return;
    grantClosed = true;
    try {
      grant.close();
    } catch {
      gateSafe = false;
      note("REVOKE");
    }
  };
  const cancel = (reason: string) => {
    if (lifecycle.state === "finished" || cancellation.signal.aborted) return;
    closeGate();
    note(reason);
    change("cancelling");
    cancellation.abort();
    for (const finish of pending.values()) finish();
    if (prompting && session && conn && !conn.fault) {
      try {
        conn.notify("session/cancel", { sessionId: session });
        const active = conn;
        grace = deadline(1000, () => active.break("PROMPT_UNKNOWN"));
      } catch (error) {
        conn.break(diagnostic(error, "DISCONNECTED"));
      }
    } else conn?.break(reason);
  };
  const current = () => {
    if (performance.now() >= until) cancel("TIMEOUT");
    if (cancellation.signal.aborted) fail("CANCELLED");
    if (!isCurrent()) fail("STALE_EXECUTION");
  };
  function snapshot(value: unknown, order: number) {
    if (order < seq) return;
    configuration.options = configOptions(value);
    seq = order;
  }

  function route(
    method: string,
    value: unknown,
    order: number,
    id?: number | string,
  ) {
    if (method === "session/update" && id === undefined) {
      if (!record(value) || !record(value.update)) fail("PROTOCOL");
      if (session && value.sessionId !== session) return;
      emit({ phase: "update", historical: !prompting });
      if (value.update.sessionUpdate === "config_option_update") {
        if (!session)
          buffered = {
            session: value.sessionId,
            seq: order,
            data: value.update.configOptions,
          };
        else {
          snapshot(value.update.configOptions, order);
          if (
            prompting &&
            !matches(configuration.options, plan.binding, plan.fixed)
          )
            cancel("OPTION_MISMATCH");
        }
      }
      return;
    }
    if (id === undefined) return;
    const connection = conn!;
    if (method !== "session/request_permission") {
      connection.replyError(id, -32601);
      return;
    }
    if (pending.has(id) || pending.size >= 32) fail("LIMIT");
    const finish = (option?: string) => {
      if (!pending.delete(id) || connection.fault) return;
      try {
        connection.reply(id, {
          outcome: option
            ? { outcome: "selected", optionId: option }
            : { outcome: "cancelled" },
        });
      } catch (error) {
        connection.break(diagnostic(error, "DISCONNECTED"));
      }
    };
    pending.set(id, finish);
    if (
      !prompting ||
      cancellation.signal.aborted ||
      !session ||
      !record(value) ||
      value.sessionId !== session ||
      !record(value.toolCall) ||
      !text(value.toolCall.toolCallId) ||
      !Array.isArray(value.options)
    ) {
      finish();
      return;
    }
    const options = value.options.filter(
      (option) => record(option) && text(option.optionId) && text(option.kind),
    );
    if (
      options.length !== value.options.length ||
      new Set(options.map((option) => option.optionId)).size !== options.length
    ) {
      finish();
      return;
    }
    const allowed = options.find(
      (option) => option.kind === "allow_once",
    )?.optionId;
    const denied = options.find(
      (option) => option.kind === "reject_once",
    )?.optionId;
    const deny = typeof denied === "string" ? denied : undefined;
    if (typeof allowed !== "string") {
      finish(deny);
      return;
    }
    void Promise.resolve()
      .then(() => authorizePermission(value, cancellation.signal))
      .then((ok) =>
        finish(
          ok && isCurrent() && !cancellation.signal.aborted ? allowed : deny,
        ),
      )
      .catch(() => {
        note("PERMISSION_POLICY");
        finish();
      });
  }

  const until = performance.now() + plan.timeoutMs;
  const done = (async (): Promise<WorkerResult> => {
    change("starting");
    let clear: (() => void) | undefined;
    let compatibility: string | undefined;
    let startUnconfirmed = false;
    try {
      clear = deadline(plan.timeoutMs, () => cancel("TIMEOUT"));
      current();
      if (!text(plan.binding.model) || plan.binding.adapter !== plan.adapter.id)
        fail("BINDING_MISMATCH");
      const cwd = plan.cwd === "" ? plan.adapter.startDir : plan.cwd;
      const dir = await identity(cwd, true);
      const program = await identity(plan.adapter.command, false);
      compatibility = sha(
        JSON.stringify([
          plan.key.squadId,
          plan.key.generation,
          plan.key.taskId,
          plan.key.roleId,
          plan.adapter.id,
          cwd,
          dir,
          program,
          plan.adapter.args,
          plan.binding.model,
          Object.entries(plan.binding.options).sort(),
          plan.fixed?.model,
          Object.entries(plan.fixed?.options ?? {}).sort(),
          [...new Set(plan.scope)].sort(),
        ]),
      );
      current();
      phase = "initialize";
      child = await supervisor.start({
        command: plan.adapter.command,
        args: plan.adapter.args,
        cwd,
      });
      emit({ phase, instance: child.instance });
      conn = new AcpConnection(child);
      conn.receive = route;
      conn.onFault = (code) => {
        if (!grantClosed) cancel(code);
      };
      current();
      const caps = await initialize(
        conn,
        (capabilities) => emit({ phase, capabilities }),
        plan.authenticate?.methodId,
        () => cancel("AUTH_REQUIRED"),
      );
      current();
      phase = "authority";
      const prepare = () =>
        authority.prepare(
          plan.executionId,
          plan.key,
          plan.scope,
          cancellation.signal,
        );
      grant = await prepare();
      current();
      phase = "setup";
      const historyId =
        grant.refreshed && plan.history?.compatibility === compatibility
          ? plan.history.sessionId
          : undefined;
      const recovery = caps.load
        ? "session/load"
        : caps.resume
          ? "session/resume"
          : null;
      const setupSession = (
        access: Grant,
        method: string,
        sessionId?: string,
      ) =>
        conn!.call(method, {
          cwd,
          mcpServers: [endpoint(access)],
          systemPrompt: {
            mode: "append",
            content: [{ type: "text", text: plan.rolePrompt }],
          },
          ...(sessionId ? { sessionId } : {}),
        });
      let selected: unknown;
      let setup;
      if (recovery && text(historyId)) {
        try {
          setup = await setupSession(grant, recovery, historyId);
          selected = historyId;
        } catch (error) {
          if (diagnostic(error, "ACP_ERROR") !== "HISTORY_MISSING") throw error;
          // The setup grant has never been activated; retire it before retrying.
          const previous = grant;
          closeGate();
          if (!gateSafe) fail("REVOKE");
          const revoked = await bounded(
            (signal) => previous.revoke(signal).then(() => true),
            1000,
            false,
          ).catch(() => false);
          if (!revoked) fail("REVOKE");
          grant = undefined;
          grantClosed = false;
          buffered = undefined;
          current();
          emit({ phase: "history-missing" });
          grant = await prepare();
          current();
        }
      }
      if (!setup) {
        setup = await setupSession(grant, "session/new");
        selected = setup.value.sessionId;
      }
      if (!text(selected)) fail("PROTOCOL");
      session = selected;
      snapshot(setup.value.configOptions, setup.seq);
      if (buffered && buffered.session === session)
        snapshot(buffered.data, buffered.seq);
      phase = "configuration";
      const model = modelOption(configuration.options);
      if (model) {
        if (!model.values.includes(plan.binding.model))
          fail("MODEL_UNVERIFIED");
        if (model.current !== plan.binding.model) {
          const reply = await conn.call("session/set_config_option", {
            sessionId: session,
            configId: model.id,
            value: plan.binding.model,
          });
          snapshot(reply.value.configOptions, reply.seq);
        }
        if (modelOption(configuration.options)?.current !== plan.binding.model)
          fail("MODEL_UNVERIFIED");
      } else if (plan.fixed?.model !== plan.binding.model)
        fail("MODEL_UNVERIFIED");
      for (const [id, value] of Object.entries(plan.binding.options).sort()) {
        current();
        const option = configuration.options?.find((o) => o.id === id);
        if (!option) {
          if (
            !plan.fixed ||
            !Object.hasOwn(plan.fixed.options, id) ||
            plan.fixed.options[id] !== value
          )
            fail("OPTION_MISMATCH");
        } else {
          if (
            !policyOption(option) ||
            !option.values.some((choice) => choice === value)
          )
            fail("OPTION_MISMATCH");
          if (option.current !== value) {
            const reply = await conn.call("session/set_config_option", {
              sessionId: session,
              configId: id,
              value,
              ...(typeof value === "boolean" ? { type: "boolean" } : {}),
            });
            snapshot(reply.value.configOptions, reply.seq);
          }
        }
      }
      phase = "mcp";
      if (!(await grant.confirm(cancellation.signal))) fail("MCP_DENIED");
      current();
      if (!matches(configuration.options, plan.binding, plan.fixed))
        fail("OPTION_MISMATCH");
      grant.activate();
      phase = "prompt";
      const reply = conn.call("session/prompt", {
        sessionId: session,
        prompt: [{ type: "text", text: plan.prompt }],
      });
      prompting = true;
      change("running");
      const { value } = await reply;
      if (!stops.has(value.stopReason)) fail("PROTOCOL");
      stopReason = value.stopReason as Stop;
    } catch (error) {
      startUnconfirmed = errorCode(error) === "PROCESS_CLEANUP_UNCONFIRMED";
      const code = startUnconfirmed
        ? "ISOLATION"
        : diagnostic(error, "WORKER_ERROR");
      if (code !== "CANCELLED" || !cancellation.signal.aborted) note(code);
    } finally {
      clear?.();
      grace?.();
      closeGate();
      prompting = false;
      if (conn) {
        delete conn.onFault;
        delete conn.onAuthLoss;
      }
      for (const finish of pending.values()) finish();
    }
    phase = "cleanup";
    emit({ phase: "prompt-terminal", stopReason });
    const revocation =
      grant &&
      bounded(
        (signal) => grant!.revoke(signal).then(() => true),
        1000,
        false,
      ).then(
        (ok) => {
          if (ok) gateSafe = true;
          else note("REVOKE");
        },
        () => note("REVOKE"),
      );
    if (child) {
      const proof = await child.stop().catch(() => null);
      if (!proof) {
        if (lifecycle.state !== "cancelling") change("cancelling");
        note("ISOLATION");
        await revocation;
        return unresolved();
      }
      emit({ phase, termination: proof });
      if (proof === "exited") {
        const exit = await child.exit;
        emit({ phase, exitCode: exit.code, signal: exit.signal });
        if (exit.code !== 0 || exit.signal) note("EXIT");
      }
    }
    await revocation;
    if (!gateSafe || startUnconfirmed) {
      if (lifecycle.state !== "cancelling") change("cancelling");
      return unresolved();
    }
    const receipt = await bounded(
      (signal) => authority.lookup(plan.executionId, signal),
      1000,
      "unknown",
    ).catch(() => "unknown" as const);
    change("finished");
    return {
      diagnostics: [...errors],
      stopReason,
      receipt,
      instance: child?.instance ?? null,
      history:
        stopReason === "end_turn" && !errors.size && compatibility && session
          ? { compatibility, sessionId: session }
          : null,
    };
  })();
  return { done, cancel: () => cancel("CANCELLED") };
}
