import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: ["packages/runtime-{protocol,client}/test/**/*.test.ts"],
    coverage: {
      provider: "v8",
      include: ["packages/runtime-{protocol,client}/src/**/*.ts"],
      exclude: ["**/*.d.ts"],
      reporter: ["text", "json-summary"],
      thresholds: { lines: 90, statements: 90, functions: 90, branches: 85 },
    },
  },
});
