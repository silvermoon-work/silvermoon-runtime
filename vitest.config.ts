import { defineConfig } from "vitest/config";

const thresholds = { lines: 90, statements: 90, functions: 90, branches: 85 };

export default defineConfig({
  test: {
    include: [
      "packages/{runtime-protocol,runtime-client,runtime-daemon,silvermoon-cli}/test/**/*.test.ts",
    ],
    coverage: {
      provider: "v8",
      include: [
        "packages/{runtime-protocol,runtime-client,runtime-daemon,silvermoon-cli}/src/**/*.ts",
      ],
      exclude: ["**/*.d.ts"],
      reporter: ["text", "json-summary"],
      thresholds: {
        "packages/runtime-protocol/src/**/*.ts": thresholds,
        "packages/runtime-{protocol,client}/src/**/*.ts": thresholds,
      },
    },
  },
});
