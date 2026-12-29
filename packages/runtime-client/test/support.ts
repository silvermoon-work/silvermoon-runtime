import { businessCodes } from "@silvermoon-ai/runtime-protocol";
import type { Request } from "@silvermoon-ai/runtime-protocol";
import type { Transport } from "../src/index.js";

export const binding = { home: "home", principal: "assistant", dispatch: null };
export const reply = (request: Request, result: unknown) => ({
  jsonrpc: "2.0",
  id: request.id,
  result,
});
export const failure = (
  request: Request,
  code: keyof typeof businessCodes,
) => ({
  jsonrpc: "2.0",
  id: request.id,
  error: {
    code: businessCodes[code],
    message: code,
    data: { code, message: code, details: {} },
  },
});
export const transport = (overrides: Partial<Transport> = {}): Transport => ({
  binding,
  rpc: () => {
    throw new Error("unexpected rpc");
  },
  file: () => {
    throw new Error("unexpected file");
  },
  subscribe: () => {
    throw new Error("unexpected subscription");
  },
  ...overrides,
});
