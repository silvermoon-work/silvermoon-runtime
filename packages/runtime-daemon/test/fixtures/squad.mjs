export function handle(operation, input, context) {
  if (input[0] === "crash") process.exit(9);
  if (input[0] === "hang")
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
  return { squadId: context.squadId, runtimeId: context.runtimeId, operation };
}
