import { pathToFileURL } from "node:url";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { managedHostFactories } from "../packages/runtime-daemon/dist/index.js";

function load(name, file) {
  if (!process.env.SM_IPAB) throw new Error("Missing pinned checkout: SM_IPAB");
  return import(
    pathToFileURL(join(process.env.SM_IPAB, "packages", name, "dist", file))
      .href
  );
}

export const hostClient = await load("host-client", "index.js");
export const { L1Host } = await load("host", "index.js");
// Fixture-only: real same-user handshake without touching managed locations
// or the shared account's registered service.
const { connectHomeEndpoint } = await load("host", "managed-home-client.js");

export function fixtureHostFactories(stateDir, wrap = (client) => client) {
  const { L1IpcClient, deriveL1Endpoint } = hostClient;
  let location;
  const selected = () => (location ??= deriveL1Endpoint(stateDir));
  return managedHostFactories(
    {
      async connectManagedHome() {
        const status = await new L1IpcClient({ stateDir }).hostStatus();
        return wrap(await connectHomeEndpoint(selected().endpoint, status));
      },
      async resolveManagedHomeScope() {
        return { endpoint: selected() };
      },
    },
    hostClient,
  );
}

export function factIdentity(home) {
  using db = new DatabaseSync(join(home, "runtime.sqlite"), { readOnly: true });
  return JSON.parse(
    db.prepare("SELECT home_id FROM home_meta").get().home_id,
  )[1];
}
