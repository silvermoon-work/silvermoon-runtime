export function handle(operation, input, context) {
  if (input[0] === "crash") process.exit(9);
  return { squadId: context.squadId, runtimeId: context.runtimeId, operation };
}
