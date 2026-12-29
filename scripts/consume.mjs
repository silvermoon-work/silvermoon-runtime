import assert from "node:assert/strict";
import { checkRequest } from "@silvermoon-ai/runtime-protocol";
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
