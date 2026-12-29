import { readFileSync } from "node:fs";
import Ajv2020 from "ajv/dist/2020.js";

const schema = JSON.parse(
  readFileSync(
    new URL("./vendor/acp-v1.39.1/schema.json", import.meta.url),
    "utf8",
  ),
);
const ajv = new Ajv2020({ strict: false }).addSchema(schema, "acp-v1");
const requests = new Map([
  ["initialize", ["InitializeRequest", "InitializeResponse"]],
  ["auth/status", ["AuthStatusRequest", "AuthStatusResponse"]],
  ["auth/status_update", ["AuthStatusUpdateNotification"]],
  ["session/options", ["SessionOptionsRequest", "SessionOptionsResponse"]],
  ["session/new", ["NewSessionRequest", "NewSessionResponse"]],
  ["session/load", ["LoadSessionRequest", "LoadSessionResponse"]],
  ["session/resume", ["ResumeSessionRequest", "ResumeSessionResponse"]],
  [
    "session/set_config_option",
    ["SetSessionConfigOptionRequest", "SetSessionConfigOptionResponse"],
  ],
  ["session/prompt", ["PromptRequest", "PromptResponse"]],
  ["session/cancel", ["CancelNotification"]],
  [
    "session/request_permission",
    ["RequestPermissionRequest", "RequestPermissionResponse"],
  ],
  ["session/update", ["SessionNotification"]],
]);
export const wire = (method, value, response = false) => {
  const definition = requests.get(method)?.[Number(response)];
  const validate = definition && ajv.getSchema(`acp-v1#/$defs/${definition}`);
  if (!validate?.(value))
    throw new Error(
      `ACP schema-v1.39.1: ${method} ${response ? "result" : "params"}`,
    );
};
