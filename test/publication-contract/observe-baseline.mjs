// Opt-in Node preload for the locked R3 baseline. Writes counts, not IPC data.
import assert from "node:assert/strict";
import { appendFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const { SM_IPAB: ipab, SM_R3_EVENTS: output, SM_R3_SUITE: suite } = process.env;
assert.ok(ipab && output && suite, "set SM_IPAB, SM_R3_EVENTS and SM_R3_SUITE");
const hostModule = (file) =>
  import(pathToFileURL(join(ipab, "packages", "host", "dist", file)).href);
const [{ L1Host }, { L1KernelWatchdog }] = await Promise.all([
  hostModule("index.js"),
  hostModule("l1-watchdog.js"),
]);
function event(type, boot) {
  appendFileSync(output, `${JSON.stringify({ suite, type, boot })}\n`);
}

const startHost = L1Host.prototype.start;
L1Host.prototype.start = async function (...args) {
  event("host-attempt");
  try {
    const result = await startHost.apply(this, args);
    event("host-ready");
    return result;
  } catch (error) {
    event("host-failed");
    throw error;
  }
};

const startWatchdog = L1KernelWatchdog.prototype.start;
L1KernelWatchdog.prototype.start = function (...args) {
  const callbacks = this.options.callbacks;
  this.options.callbacks = {
    ...callbacks,
    onHealthy(info) {
      // The boot ID comes from the real Kernel handshake, not the native
      // launcher's PID. Repeated health reports for that boot count once.
      event("kernel-ready", info.cursor.split(":")[0]);
      callbacks?.onHealthy?.(info);
    },
  };
  return startWatchdog.apply(this, args);
};
