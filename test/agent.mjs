import { createInterface } from "node:readline";
import { appendFile, readFile, writeFile } from "node:fs/promises";
import { spawn } from "node:child_process";
import { wire } from "./acp-schema.mjs";

const [mode, stateFile, traceFile] = process.argv.slice(2);
const trace = async (...fields) => {
  if (traceFile) await appendFile(traceFile, `${JSON.stringify(fields)}\n`);
};
let batch;
const send = (value) => {
  if (value.method) wire(value.method, value.params);
  const frame = `${JSON.stringify({ jsonrpc: "2.0", ...value })}\n`;
  if (batch) batch.push(frame);
  else process.stdout.write(frame);
};
const sendBatch = (sendFrames) => {
  batch = [];
  try {
    sendFrames();
    process.stdout.write(batch.join(""));
  } finally {
    batch = undefined;
  }
};
const options = [
  {
    id: "vendor-model",
    name: "Model",
    category: "model",
    type: "select",
    currentValue: "model-a",
    options: ["model-a", "model-b"].map((value, i) => ({
      value,
      name: ["Model A", "Model B"][i],
    })),
  },
  {
    id: "reasoning",
    name: "Reasoning",
    category: "thought_level",
    type: "select",
    currentValue: "low",
    options: ["low", "high"].map((value) => ({ value, name: value })),
  },
  {
    id: "strict",
    name: "Strict",
    category: "model_config",
    type: "boolean",
    currentValue: false,
  },
];
let sessionId;
let mcp;
let prompt;
let initialized = false;
let permission = 0;
const settlements = new Map();
const missing = [
  "missing-history",
  "other-missing",
  "uncertain-history",
].includes(mode);
const incoming = new Map();
const respond = (id, result) => {
  wire(incoming.get(id), result, true);
  incoming.delete(id);
  send({ id, result });
};
const update = (update) =>
  send({ method: "session/update", params: { sessionId, update } });
const requestPermission = (kind, id) => {
  permission = id;
  send({
    id,
    method: "session/request_permission",
    params: {
      sessionId,
      toolCall: { toolCallId: "call", title: "Fixture operation" },
      options: [
        { optionId: "once", name: "Once", kind },
        { optionId: "deny", name: "Deny", kind: "reject_once" },
      ],
    },
  });
};
const call = (method, params, notification = false) =>
  fetch(mcp.url, {
    method: "POST",
    headers: {
      ...Object.fromEntries(mcp.headers.map((h) => [h.name, h.value])),
      "Content-Type": "application/json",
      Accept: "application/json, text/event-stream",
    },
    body: JSON.stringify({
      jsonrpc: "2.0",
      ...(notification ? {} : { id: 1 }),
      method,
      params,
    }),
  });

for await (const line of createInterface({
  input: process.stdin,
  crlfDelay: Infinity,
})) {
  const { id, method, params, result, error } = JSON.parse(line);
  if (method) {
    const observed =
      method === "session/set_config_option"
        ? [params.configId, params.value, params.type ?? null]
        : method === "session/prompt"
          ? [params.prompt[0]?.text]
          : ["session/new", "session/load", "session/resume"].includes(method)
            ? [params.sessionId ?? null, params.systemPrompt.content[0]?.text]
            : [];
    await trace(method, ...observed);
  } else {
    await trace("reverse/reply", id, result?.outcome ?? error?.code);
  }
  if (method) {
    wire(method, params);
    if (id !== undefined) incoming.set(id, method);
  }
  if (!method) {
    if (mode === "routing" && id === 98) {
      if (error?.code !== -32601) process.exit(76);
      continue;
    }
    wire("session/request_permission", result, true);
    settlements.set(id, (settlements.get(id) ?? 0) + 1);
    if (settlements.get(id) !== 1) process.exit(60);
    if (id === 97) {
      if (result.outcome.outcome !== "cancelled") process.exit(62);
      continue;
    }
    if (mode === "routing" && id === 99) {
      if (result.outcome.outcome !== "cancelled") process.exit(77);
      requestPermission("allow_once", 100);
      continue;
    }
    if (id !== permission) process.exit(61);
    if (mode === "cancel" || mode === "auth-running") {
      if (result.outcome.outcome !== "cancelled") process.exit(62);
      continue;
    }
    if (mode === "policy-denied") {
      if (result.outcome.optionId !== "deny") process.exit(64);
      respond(prompt, { stopReason: "end_turn" });
      continue;
    }
    if (id === 100) {
      if (result.outcome.optionId !== "once") process.exit(63);
      requestPermission("allow_always", 101);
      continue;
    }
    if (result.outcome.optionId !== "deny") process.exit(64);
    if (
      mode !== "no-receipt" &&
      !(await call("tools/call", { name: "submit", arguments: {} })).ok
    )
      process.exit(65);
    if (mode === "disconnect") {
      const child = spawn(
        process.execPath,
        ["-e", "setInterval(() => {}, 1000)"],
        { stdio: "ignore" },
      );
      await new Promise((resolve) => child.once("spawn", resolve));
      await writeFile(`${stateFile}.child`, String(child.pid));
      // Leaving the loop closes the Windows pipe without waiting for the descendant.
      if (process.platform === "win32") {
        child.unref();
        process.stdin.unref();
        break;
      }
      process.stdout.end();
      continue;
    }
    respond(prompt, { stopReason: "end_turn" });
  } else if (method === "initialize" && !initialized) {
    initialized = true;
    respond(id, {
      protocolVersion: mode === "version" ? 2 : 1,
      agentInfo: { name: "controlled", version: "1" },
      ...(["auth-interactive", "auth-ready"].includes(mode)
        ? {
            authMethods: [
              {
                id: "sign-in",
                name: "Sign in",
                type: mode === "auth-interactive" ? "terminal" : "agent",
              },
            ],
          }
        : {}),
      agentCapabilities: {
        loadSession: mode === "load" || missing,
        mcpCapabilities: { http: mode !== "http" },
        ...(mode.startsWith("auth") ? { auth: { status: {} } } : {}),
        sessionCapabilities: {
          ...(mode === "append-absent"
            ? {}
            : { systemPrompt: mode === "append" ? null : {} }),
          ...(mode === "probe-no-options" ? {} : { options: {} }),
          ...(mode === "resume" || mode === "load" ? { resume: {} } : {}),
        },
      },
    });
  } else if (!initialized) process.exit(66);
  else if (method === "auth/status" && mode.startsWith("auth")) {
    // Corking can still issue separate writes on Windows pipes.
    sendBatch(() => {
      if (mode === "auth-newer-response")
        send({
          method: "auth/status_update",
          params: { state: "unauthenticated" },
        });
      respond(id, {
        state: ["auth", "auth-interactive"].includes(mode)
          ? "unauthenticated"
          : "authenticated",
      });
      if (mode === "auth-newer-update")
        send({
          method: "auth/status_update",
          params: { state: "unauthenticated" },
        });
    });
  } else if (method === "session/options" && mode === "probe-auth")
    send({ id, error: { code: -32000, message: "Authentication required" } });
  else if (method === "session/options" && mode === "auth-probe-expired") {
    sendBatch(() => {
      respond(id, { configOptions: options });
      send({
        method: "auth/status_update",
        params: { state: "unauthenticated" },
      });
    });
  } else if (method === "session/options" && mode === "probe") {
    if (Object.keys(params).join(",") !== "cwd") process.exit(67);
    respond(id, { configOptions: options });
  } else if (
    method === "session/new" ||
    method === "session/load" ||
    method === "session/resume"
  ) {
    if (
      mode.startsWith("probe") ||
      ["append", "append-absent", "http", "version", "auth"].includes(mode)
    )
      process.exit(68);
    if (
      params.systemPrompt.mode !== "append" ||
      params.systemPrompt.content.length !== 1 ||
      params.mcpServers.length !== 1 ||
      params.mcpServers[0].name !== "worker" ||
      params.cwd !== process.cwd()
    )
      process.exit(69);
    if (
      (method === "session/load" && mode !== "load" && !missing) ||
      (method === "session/resume" && mode !== "resume")
    )
      process.exit(69);
    [mcp] = params.mcpServers;
    if (missing && method !== "session/new") {
      send({
        id,
        error: {
          code: mode === "uncertain-history" ? -32603 : -32002,
          message: "Recovery fixture",
          data: {
            sessionId:
              mode === "other-missing" ? "another-session" : params.sessionId,
          },
        },
      });
      continue;
    }
    if (
      !(
        await call("initialize", {
          protocolVersion: "2025-11-25",
          capabilities: {},
          clientInfo: { name: "fixture", version: "1" },
        })
      ).ok ||
      !(await call("notifications/initialized", {}, true)).ok ||
      !(await call("tools/list", {})).ok
    )
      process.exit(70);
    if (method === "session/new") sessionId = `session-${process.pid}`;
    else {
      sessionId = await readFile(stateFile, "utf8");
      if (
        params.sessionId !== sessionId ||
        params.systemPrompt.content[0].text !== "role-v2"
      )
        process.exit(71);
      update({
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "historical text" },
      });
    }
    if (mode === "load" || mode === "resume") {
      const forbidden = await call("tools/call", {
        name: "submit",
        arguments: {},
      });
      await trace("mcp/prepared", forbidden.status);
      if (forbidden.status !== 403) process.exit(70);
      requestPermission("allow_once", 97);
    }
    await writeFile(stateFile, sessionId);
    if (mode === "auth-expired")
      send({
        method: "auth/status_update",
        params: { state: "unauthenticated" },
      });
    respond(id, {
      ...(method === "session/new" ? { sessionId } : {}),
      ...(mode === "fixed"
        ? {}
        : {
            configOptions:
              mode === "ambiguous" ? [...options, options[1]] : options,
          }),
    });
  } else if (method === "session/set_config_option") {
    const option = options.find((o) => o.id === params.configId);
    if (
      !option ||
      (typeof params.value === "boolean" && params.type !== "boolean")
    )
      process.exit(72);
    if (
      mode !== "option" &&
      (mode !== "stuck-option" || option.category === "model")
    )
      option.currentValue = params.value;
    respond(id, { configOptions: options });
  } else if (method === "session/prompt") {
    prompt = id;
    if (mode === "pollution") {
      process.stdout.write("SECRET_SENTINEL\n");
      continue;
    }
    if (mode === "exit") {
      process.exitCode = 17;
      process.stdin.unref();
      break;
    }
    if (mode === "timeout") continue;
    if (mode === "drift") {
      options[1].currentValue = "low";
      update({ sessionUpdate: "config_option_update", configOptions: options });
      continue;
    }
    if (!params.prompt[0].text.includes("directive")) process.exit(74);
    update({
      sessionUpdate: "agent_message_chunk",
      content: { type: "text", text: "done" },
    });
    if (mode === "routing") {
      const current = sessionId;
      sessionId = "wrong-session";
      update({
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "wrong session" },
      });
      process.stdout.write(
        '{"jsonrpc":"2.0","id":98,"method":"unsupported/test","params":{}}\n',
      );
      requestPermission("allow_once", 99);
      sessionId = current;
      continue;
    }
    requestPermission("allow_once", 100);
    if (mode === "auth-running")
      send({
        method: "auth/status_update",
        params: { state: "unauthenticated" },
      });
  } else if (
    method === "session/cancel" &&
    ["cancel", "drift", "auth-running"].includes(mode) &&
    id === undefined
  ) {
    if (mode !== "drift" && settlements.get(100) !== 1) process.exit(62);
    respond(prompt, { stopReason: "cancelled" });
  } else process.exit(75);
}
