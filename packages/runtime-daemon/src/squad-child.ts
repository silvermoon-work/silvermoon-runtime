import { pathToFileURL } from "node:url";
import { record } from "./rpc.js";

type Handler = (
  operation: "read" | "prepare",
  content: unknown,
  context: Readonly<{ squadId: string; runtimeId: string }>,
) => unknown | Promise<unknown>;

const [file, squadId, runtimeId] = process.argv.slice(2);
if (!file || !squadId || !runtimeId || !process.send) process.exit(2);
const service: { handle?: Handler } = await import(pathToFileURL(file).href);
if (typeof service.handle !== "function") process.exit(2);
const handler = service.handle;
const context = Object.freeze({ squadId, runtimeId });
const send = (payload: unknown) => {
  const text = JSON.stringify(payload);
  if (Buffer.byteLength(text) > 1024 * 1024) process.exit(2);
  process.send?.(text, (error) => {
    if (error) process.exit(2);
  });
};
process.on("disconnect", () => process.exit(0));
process.on("message", (text: unknown) => {
  if (typeof text !== "string" || Buffer.byteLength(text) > 1024 * 1024)
    process.exit(2);
  const message: unknown = JSON.parse(text);
  if (!record(message) || message["runtimeId"] !== runtimeId) process.exit(2);
  const { operation, id, content } = message;
  if (operation === "heartbeat") return send({ runtimeId, state: "heartbeat" });
  if (
    (operation !== "read" && operation !== "prepare") ||
    typeof id !== "string"
  )
    process.exit(2);
  void Promise.resolve()
    .then(() => handler(operation, content, context))
    .then(
      (value) => send({ runtimeId, id, state: "success", value }),
      () => send({ runtimeId, id, state: "failure" }),
    )
    .catch(() => process.exit(2));
});
send({ runtimeId, state: "ready" });
