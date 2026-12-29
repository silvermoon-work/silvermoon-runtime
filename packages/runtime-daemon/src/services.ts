import { actions } from "@silvermoon-ai/runtime-protocol";
import type { Application } from "./gateway.js";
import { BusinessError } from "./rpc.js";

type Service = Omit<Application, "authorize" | "discover" | "reviewGate">;
type Checks = Pick<Application, "authorize" | "discover" | "reviewGate">;
type Call = Parameters<NonNullable<Service["read"]>>[0];

export function routeServices({
  home,
  squad,
  checks,
}: {
  home: Service;
  squad: (squadId: string) => Service;
  checks: Checks;
}): Application {
  const service = ({ request }: Call): Service => {
    if (actions[request.method].scope === "home") return home;
    if (!("squadId" in request.params))
      throw new BusinessError("INVALID_ARGUMENT");
    return squad(request.params.squadId);
  };
  return {
    ...checks,
    read(call) {
      const selected = service(call);
      if (!selected.read) throw new BusinessError("UNAVAILABLE");
      return selected.read(call);
    },
    readObserver(call) {
      const selected = service(call);
      if (!selected.readObserver) throw new BusinessError("FORBIDDEN");
      return selected.readObserver(call);
    },
    prepare(call) {
      const selected = service(call);
      if (!selected.prepare) throw new BusinessError("UNAVAILABLE");
      return selected.prepare(call);
    },
    openFile(call) {
      const selected = service(call);
      if (!selected.openFile) throw new BusinessError("UNAVAILABLE");
      return selected.openFile(call);
    },
    watch(call) {
      const selected = service(call);
      if (!selected.watch) throw new BusinessError("UNAVAILABLE");
      return selected.watch(call);
    },
  };
}
