import assert from "node:assert/strict";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
import { createClient } from "@silvermoon-ai/runtime-client";
import { startDaemon } from "@silvermoon-ai/runtime-daemon";

const request = {
  jsonrpc: "2.0",
  id: "01952cb3-4272-7fc2-8daa-45c5db338942",
  method: "squad.list",
  params: { page: { limit: 1, cursor: null } },
};
assert.deepEqual(checkRequest(request), { ok: true, value: request });
assert.equal(checkRequest({ ...request, id: null }).ok, false);
assert.equal(typeof startDaemon, "function");
const unexpected = () => {
  throw new Error("unexpected channel");
};
const client = createClient({
  transport: {
    binding: { home: "fixture", principal: "assistant", dispatch: null },
    rpc: ({ id }) => ({
      jsonrpc: "2.0",
      id,
      result: { items: [], next: null },
    }),
    file: unexpected,
    subscribe: unexpected,
  },
});
assert.deepEqual(await client.call("squad.list", request.params), {
  items: [],
  next: null,
});
