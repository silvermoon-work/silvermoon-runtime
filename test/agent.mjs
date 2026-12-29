import { createInterface } from "node:readline";
import { appendFile, readFile, writeFile } from "node:fs/promises";
import { spawn } from "node:child_process";
import { realpathSync } from "node:fs";
import { request } from "node:http";
import { text } from "node:stream/consumers";
import { setTimeout as delay } from "node:timers/promises";
import { wire } from "./acp-schema.mjs";

const [mode, stateFile, traceFile, reviewControl] = process.argv.slice(2);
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
let mcpSession;
let runtimeSquad;
let discoveredTools;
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
const call = (method, params, notification = false) => {
  const headers = {
    ...Object.fromEntries(mcp.headers.map((h) => [h.name, h.value])),
    "Content-Type": "application/json",
    Accept: "application/json, text/event-stream",
    ...(mcpSession
      ? { "mcp-session-id": mcpSession, "mcp-protocol-version": "2025-11-25" }
      : {}),
  };
  const body = JSON.stringify({
    jsonrpc: "2.0",
    ...(notification ? {} : { id: 1 }),
    method,
    params,
  });
  if (!mode.startsWith("runtime-"))
    return fetch(mcp.url, { method: "POST", headers, body });
  return new Promise((resolve, reject) => {
    const req = request(mcp.url, { method: "POST", headers }, (res) => {
      resolve({
        status: res.statusCode,
        ok: res.statusCode >= 200 && res.statusCode < 300,
        headers: { get: (name) => res.headers[name] },
        json: async () => JSON.parse(await text(res)),
      });
      if (method !== "tools/call" && method !== "tools/list") res.resume();
    });
    req.once("error", reject);
    req.end(body);
  });
};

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
    if (mode === "runtime-parallel-andon" && id === 102) {
      if (result.outcome.outcome !== "cancelled") process.exit(62);
      respond(prompt, { stopReason: "cancelled" });
      continue;
    }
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
        loadSession: ["load", "runtime-rework"].includes(mode) || missing,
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
      realpathSync(params.cwd) !== realpathSync(process.cwd())
    )
      process.exit(69);
    if (
      (method === "session/load" &&
        !["load", "runtime-rework"].includes(mode) &&
        !missing) ||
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
    const handshake = await call("initialize", {
      protocolVersion: "2025-11-25",
      capabilities: {},
      clientInfo: { name: "fixture", version: "1" },
    });
    if (mode.startsWith("runtime-"))
      mcpSession = handshake.headers.get("mcp-session-id");
    if (!handshake.ok) {
      await trace("mcp-handshake", handshake.status);
      process.exit(70);
    }
    const initialized = await call("notifications/initialized", {}, true);
    const listed = await call("tools/list", {});
    if (!initialized.ok || !listed.ok) {
      await trace("mcp-discovery", initialized.status, listed.status);
      process.exit(70);
    }
    if (mode.startsWith("runtime-"))
      discoveredTools = (await listed.json()).result.tools.map(
        ({ name }) => name,
      );
    if (method === "session/new") sessionId = `session-${process.pid}`;
    else {
      sessionId = await readFile(stateFile, "utf8");
      if (
        params.sessionId !== sessionId ||
        (!mode.startsWith("runtime-") &&
          params.systemPrompt.content[0].text !== "role-v2")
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
      ...(["fixed", "runtime-fixed"].includes(mode)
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
    if (mode === "runtime-text-only") {
      update({
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "done" },
      });
      respond(id, { stopReason: "end_turn" });
      continue;
    }
    if (mode.startsWith("runtime-")) {
      const { squadId, assignment, basis, feedback } = JSON.parse(
        params.prompt[0].text,
      );
      runtimeSquad = squadId;
      const runTool = async (name, args) => {
        const reply = await call("tools/call", { name, arguments: args });
        const response = await reply.json();
        if (!reply.ok || response.error || response.result?.isError) {
          await trace("tool-denied", name, reply.status, response);
          process.exit(78);
        }
        return response.result.structuredContent;
      };
      if (mode === "runtime-note-only") {
        await runTool("note.save", { squadId, text: "not a submission" });
        await trace("note-saved");
        respond(id, { stopReason: "end_turn" });
        continue;
      }
      if (
        discoveredTools.includes("task.resolveAndon") ||
        discoveredTools.includes("ipab.stage.put") !==
          (assignment.kind === "proposal")
      )
        process.exit(79);
      const common = {
        squadId,
        generation: basis.generation,
        taskId: assignment.taskId,
        stageId: assignment.stageId,
      };
      if (
        assignment.taskId === "interrupted" &&
        (mode === "runtime-cancel-deactivate" ||
          (mode === "runtime-cancel-reject" &&
            assignment.kind === "review" &&
            !(await readFile(traceFile, "utf8")).includes(
              '["awaiting-cancel"]',
            )))
      ) {
        await trace("awaiting-cancel");
        continue;
      }
      if (mode === "runtime-raise") {
        await runTool("task.raiseAndon", {
          squadId,
          generation: basis.generation,
          expectedTaskRev: basis.taskRev,
          reason: "crash while cancelling",
        });
        continue;
      }
      if (assignment.kind === "proposal") {
        const revising = assignment.baseSubmissionId !== null;
        if (mode === "runtime-rework" && reviewControl && !revising) {
          while ((await readFile(reviewControl, "utf8")) !== "go")
            await delay(25);
        }
        if (
          mode === "runtime-rework" &&
          revising &&
          !feedback.some(
            ({ decision, reason }) =>
              decision === "fail" && reason === "revise delivery",
          )
        )
          process.exit(82);
        if (
          mode === "runtime-review-rework" &&
          revising &&
          !feedback.some(
            ({ decision, reason }) =>
              decision === "reject" &&
              /^(role|user) requested revision$/.test(reason),
          )
        )
          process.exit(82);
        if (
          ["runtime-rework", "runtime-review-rework"].includes(mode) &&
          !revising
        )
          await runTool("ipab.stage.put", {
            path: "preserved.md",
            base64: Buffer.from("keep across rework\n").toString("base64"),
          });
        const bytes = ["runtime-rework", "runtime-parallel-andon"].includes(
          mode,
        )
          ? revising
            ? "yes"
            : "X"
          : "controlled delivery\n";
        const source = await runTool("ipab.stage.put", {
          path: "result.md",
          base64: Buffer.from(bytes).toString("base64"),
        });
        const proposal = {
          squadId,
          generation: basis.generation,
          source,
          summary: "controlled delivery",
          expectedTaskRev: basis.taskRev,
        };
        await runTool("task.stage.submission.propose", proposal);
        const duplicate = await call("tools/call", {
          name: "task.stage.submission.propose",
          arguments: proposal,
        });
        const outcome = await duplicate.json();
        if (!outcome.error && !outcome.result?.isError) process.exit(80);
        await trace("duplicate-denied");
      } else {
        if (mode === "runtime-parallel-andon") {
          // Keep the ACP receive loop open while the test waits for both launches.
          void fetch(reviewControl)
            .then(async (reply) => {
              if (!reply.ok) throw new Error("Review barrier failed");
              if ((await reply.text()) === "andon") {
                await runTool("task.raiseAndon", {
                  squadId,
                  generation: basis.generation,
                  expectedTaskRev: basis.taskRev,
                  reason: "parallel stop fixture",
                });
                return;
              }
              await runTool("task.stage.submission.review", {
                ...common,
                submissionId: assignment.submissionId,
                gateId: assignment.gateId,
                decision: { kind: "approve", comment: "controlled review" },
                reviewAs: { kind: "worker" },
              });
              respond(id, { stopReason: "end_turn" });
            })
            .catch(async (error) => {
              await trace("review-control-error", error.message);
              process.exit(84);
            });
          continue;
        }
        const attachment = await runTool("artifact.list", {
          squadId,
          taskId: assignment.taskId,
          stageId: assignment.stageId,
          submissionId: assignment.submissionId,
          path: "",
          page: { cursor: null, limit: 10 },
        });
        if (!attachment.value.items.some(({ path }) => path === "result.md"))
          process.exit(81);
        if (
          ["runtime-rework", "runtime-review-rework"].includes(mode) &&
          !attachment.value.items.some(({ path }) => path === "preserved.md")
        )
          process.exit(83);
        const reject =
          mode === "runtime-review-rework" &&
          !(await readFile(traceFile, "utf8")).includes('["role-rejected"]');
        if (reject) await trace("role-rejected");
        await runTool("task.stage.submission.review", {
          ...common,
          submissionId: assignment.submissionId,
          gateId: assignment.gateId,
          decision: reject
            ? { kind: "reject", reason: "role requested revision" }
            : { kind: "approve", comment: "controlled review" },
          reviewAs: { kind: "worker" },
        });
      }
      await trace("committed", assignment.kind);
      if (mode === "runtime-disconnect") process.exit(0);
      respond(id, { stopReason: "end_turn" });
      continue;
    }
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
  } else if (method === "session/cancel" && mode === "runtime-parallel-andon") {
    const reply = await call("tools/call", {
      name: "note.save",
      arguments: { squadId: runtimeSquad, text: "late write" },
    });
    if (reply.status !== 401) process.exit(85);
    await trace("revoked-grant-denied");
    requestPermission("allow_once", 102);
  } else if (
    method === "session/cancel" &&
    ["cancel", "drift", "auth-running"].includes(mode) &&
    id === undefined
  ) {
    if (mode !== "drift" && settlements.get(100) !== 1) process.exit(62);
    respond(prompt, { stopReason: "cancelled" });
  } else process.exit(75);
}
