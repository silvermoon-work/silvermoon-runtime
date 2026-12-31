import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

const crash = (point) => `Runner recovers an abnormal daemon exit at ${point}`;
const H = [
  "application uses real Core for positional batch reads and atomic failures",
  "application scopes diagnostics and lists loaded squads without loading others",
  "application moves Wiki subtrees and typed tags in one published root",
  "application imports SDK assets and keeps in-use Checker content after removal",
  "Runner revokes a native Checker and Worker on the same task before explicit restart",
  ...[
    "claim",
    "identity",
    "prepared",
    "published",
    "cancelling",
    "cancel-deactivate",
    "cancel-reject",
    "late-proof",
  ].map(crash),
  "Runner quarantines a committed execution locally until tree evidence arrives",
  ...["checker-claim", "checker-identity"].map(crash),
  ...[
    ["BINDING_MISSING", "unbound configuration"],
    ["ROLE_INVALID", "missing-role"],
    ["ROLE_INVALID", "missing-skill"],
    ["APPEND_REQUIRED", "append-absent"],
    ["APPEND_REQUIRED", "http"],
    ["AUTH_REQUIRED", "auth"],
    ["MODEL_UNVERIFIED", "runtime-fixed"],
    ["CWD", "bad-workspace"],
    ["CWD", "bad-start-dir"],
    ["DISCONNECTED", "startup-exit"],
    ["EXECUTION_RECEIPT_MISSING", "runtime-text-only"],
    ["EXECUTION_RECEIPT_MISSING", "runtime-note-only"],
  ].map(([diagnostic, mode]) => `Runner records ${diagnostic} for ${mode}`),
  "Runner automatically stages, submits and reviews without replay after ACP disconnect",
  "Runner automatically reworks a Checker rejection from the frozen delivery",
  "Runner automatically reworks role and user rejections from frozen deliveries",
  "Runner signs frozen Checker decisions once but stops on Checker faults",
  "guarded execution persists its native identity before releasing business code",
  "application denies Worker MCP resolveAndon and waits for verified isolation",
  "silvermoon-cli uses real IPC and private source leases for official Preset round trips",
  "application reconciles a lost publication ACK after restart and rejects a real Host CAS conflict",
  "ack",
  "cas",
  "H1/H5: private daemon publication, real Core update, no shared changes",
  "H2/H3/H5: real P/F atomic conflict, stale request, durable pin and remote denial",
  "H5: reconnect and prepared writes reject lost private route or changed endpoint",
  "H4: recover the original delta once after actual Host switch",
  "H4: observed divergence stays fenced after actual Host switch",
];
const G = [
  "guarded shutdown distinguishes supervisor cleanup from a natural nonzero exit",
  "the guarded Checker consumes isolated pipes and distinguishes a verdict from a WASM trap",
  "the guarded ACP Agent missing append cannot prepare authority or receive a prompt",
  "end_turn with no business call remains an absent receipt under guarded ACP",
];
const C = [
  ...[
    "received-before",
    "received-after",
    "received-commit-before",
    "received-commit-after",
    "draft",
    "protect-intent-commit-before",
    "protect-intent-commit-after",
    "pin-before",
    "pin-after",
    "prepared-after",
    "prepared-commit-before",
    "prepared-commit-after",
    "send",
    "switch-before",
    "switch-after",
    "finish-before",
    "finish-after",
    "finish-commit-before",
    "finish-commit-after",
    "unlink-before",
    "unlink-after",
    "cleaned-before",
    "cleaned-after",
    "response",
  ].map((point) => `AC-08: kill writer at ${point}`),
  ...["unknown-before", "unknown-after"].map(
    (point) => `AC-08: kill after lost P/F ACK at ${point}`,
  ),
  ...["pin-ack", "delay-pin"].map(
    (fault) => `AC-08/10: ${fault} never sends P/F and reclaims D`,
  ),
  ...["x-before", "x-after", "cancel-before", "cancel-after"].map(
    (point) => `AC-08: crash a second process at ${point}`,
  ),
  ...["watermark", "index"].flatMap((point) =>
    ["before", "after"].map(
      (side) => `AC-10/11: kill around ${point} commit (${side})`,
    ),
  ),
  ...["before", "after"].map(
    (side) =>
      `AC-06/08: pure local delta and receipt at finish commit (${side})`,
  ),
];

const smoke = [
  "P-01 same Host: Home exclusivity, cross-root rejection and unchanged main",
  "P-02/P-05 Core draft, durable handoff, IPC subscription and CLI private source",
  "P-03 simultaneous real P/F compare-and-swap has exactly one winner",
  "P-04 real switch loses ACK, then reconciles durable receipt without re-publishing",
  H[5],
  H[32],
  H[33],
  ...G.slice(0, 3),
  C[14],
];

export function audit(report, expected) {
  assert.ok(
    expected.length && new Set(expected).size === expected.length,
    "Empty or duplicate coverage contract",
  );
  assert.match(report, /^TAP version 13$/m);
  const counts = new Map();
  for (const [, failed, status] of report.matchAll(
    /^\s*(not )?ok \d+ - (.+)$/gm,
  )) {
    assert.ok(!failed, `Failed test: ${status}`);
    assert.doesNotMatch(status, / # (SKIP|TODO)\b/i, `Skipped test: ${status}`);
    counts.set(status, (counts.get(status) ?? 0) + 1);
  }
  for (const name of expected) {
    const observed = counts.get(name);
    assert.ok(observed, `Missing test: ${name}`);
    assert.equal(observed, 1, `Duplicate test: ${name}`);
  }
}

if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  const [, , suite, file] = process.argv;
  assert.deepEqual([H.length, G.length, C.length], [43, 4, 38]);
  const expected = {
    smoke,
    "host-app": [...H.slice(0, 4), ...H.slice(32)],
    "host-crash": H.slice(5, 16),
    "host-runner": [H[4], ...H.slice(16, 32)],
    boundaries: [
      ...G,
      ...C,
      "R1 shares one real H6 Host, rejects a swapped fact store and resumes after Host restart",
      "publication contract transcripts detect code, pin and fence drift",
      "publisher hands a real lease to the durable pin or aborts on renewal failure",
      "same publication vectors on memory and pinned real IPC",
    ],
  }[suite];
  assert.ok(expected, `Unknown coverage tier: ${suite}`);
  const bytes = readFileSync(file);
  const report = bytes
    .toString(bytes[0] === 255 && bytes[1] === 254 ? "utf16le" : "utf8")
    .replace(/^\uFEFF/, "")
    .replace(/\r\n/g, "\n");
  audit(report, expected);
  if (suite === "smoke") assert.match(report, /P-06 cleanup: completed/);
  console.log(
    `Publication ${suite} coverage: ${expected.length}/${expected.length}`,
  );
}
