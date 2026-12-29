import assert from "node:assert/strict";
import { createClient } from "@silvermoon-ai/runtime-client";
import type { View } from "@silvermoon-ai/runtime-client";
import { fixture, squadId } from "./runtime.mts";

const mock = fixture();
const sdk = createClient({ transport: mock.observer });
let display: { status?: string; tasks?: number; attention?: number } = {};
const unavailableByView = { overview: true, tasks: true };
const unavailable = () => Object.values(unavailableByView).some(Boolean);
const loaded = { overview: 0, tasks: 0 };
let taskReadFailures = 0;
const status = (key: keyof typeof unavailableByView, phase: string) => {
  if (phase === "terminal") {
    display = {};
    unavailableByView.overview = unavailableByView.tasks = true;
  } else {
    unavailableByView[key] = true;
    if (key === "tasks") delete display.tasks;
    else {
      delete display.status;
      delete display.attention;
    }
  }
};
const overview: View<{ status: string; attention: number }> = {
  key: "overview",
  domains: ["bundle", "runtime"],
  async load(signal) {
    const state = await sdk.call(
      "runtime.status",
      { squadId, scope: [] },
      { signal },
    );
    const inbox = await sdk.collect(
      "runtime.attention",
      { squadId, scope: [] },
      { limit: 20, signal },
    );
    return { status: state.squadStatus, attention: inbox.items.length };
  },
  onValue(value) {
    Object.assign(display, value);
    unavailableByView.overview = false;
    loaded.overview++;
  },
  onError(_error, phase) {
    status("overview", phase);
  },
};
const tasks: View<number> = {
  key: "tasks",
  domains: ["bundle"],
  async load(signal) {
    return (
      await sdk.collect(
        "task.list",
        { squadId, scope: [], filter: [] },
        { limit: 20, signal },
      )
    ).items.length;
  },
  onValue(value) {
    display.tasks = value;
    unavailableByView.tasks = false;
    loaded.tasks++;
  },
  onError(_error, phase) {
    if (phase === "read") taskReadFailures++;
    status("tasks", phase);
  },
};
const ready = async (test: () => boolean) => {
  for (let turn = 0; turn < 200; turn++) {
    if (test()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error("Fixture did not reach expected view state");
};
const session = sdk.observe({
  squadId,
  views: [overview, tasks],
  reconnect: { attempts: 3, withinMs: 500, backoffMs: 1 },
});
try {
  await ready(() => loaded.overview === 1 && loaded.tasks === 1);
  console.log(JSON.stringify({ ...display, unavailable: unavailable() }));
  mock.runtimeChange();
  await ready(() => loaded.overview === 2);
  assert.equal(loaded.tasks, 1);
  mock.disconnect();
  await ready(() => loaded.overview === 3 && loaded.tasks === 2);
  mock.taskReadAvailability(false);
  await ready(() => taskReadFailures === 1 && loaded.overview === 4);
  mock.runtimeChange();
  await ready(() => loaded.overview === 5);
  assert.equal(loaded.tasks, 2);
  assert.equal(
    unavailable(),
    true,
    "Overview success cannot revive unavailable tasks",
  );
  assert.deepEqual(unavailableByView, { tasks: true, overview: false });
  assert.equal(display.tasks, undefined);
  console.log(
    JSON.stringify({
      ...display,
      unavailable: unavailable(),
      failedView: "tasks",
    }),
  );
  mock.taskReadAvailability(true);
  await ready(() => loaded.overview === 6 && loaded.tasks === 3);
  assert.equal(unavailable(), false, "Task recovery clears its own failure");
  assert.equal(display.tasks, 0);
  for (const request of [
    () =>
      sdk.call("runtime.status", {
        squadId,
        scope: [{ field: "workspace", value: "private" }],
      }),
    () => sdk.call("policy.get", { squadId }),
    () => sdk.call("squad.create", { name: "unauthorized", description: "" }),
    () =>
      sdk.call("artifact.read", {
        squadId,
        taskId: "task-1",
        stageId: "implementation",
        submissionId: 1,
        path: "private.md",
        range: { kind: "all" },
      }),
  ])
    await assert.rejects(request, { kind: "business", message: "FORBIDDEN" });
  mock.revoke();
  await ready(() => unavailable() && Object.keys(display).length === 0);
  console.log(
    JSON.stringify({
      unavailable: unavailable(),
      message: "权限已撤回，旧数据已清除",
      loaded,
    }),
  );
} finally {
  await session.close();
}
assert.equal(mock.listeners(), 0);
