import assert from "node:assert/strict";

// Scenario keys are independent of registration. They do not count as an
// assertion-level migration map.
export const expectedCases = {
  H01: [""],
  H02: [""],
  H03: [""],
  H04: [""],
  H06: ["claim"],
  H07: ["identity"],
  H08: ["prepared"],
  H09: ["published"],
  H10: ["cancelling"],
  H11: ["cancel-deactivate"],
  H12: ["cancel-reject"],
  H13: ["late-proof"],
  H14: [""],
  H15: ["checker-claim"],
  H16: ["checker-identity"],
  H17: ["unbound"],
  H18: ["missing-role"],
  H19: ["missing-skill"],
  H20: ["append-absent"],
  H21: ["http"],
  H22: ["auth"],
  H23: ["runtime-fixed"],
  H24: ["bad-workspace"],
  H25: ["bad-start-dir"],
  H26: ["startup-exit"],
  H27: ["runtime-text-only"],
  H28: ["note-only"],
  H29: [""],
  H30: [""],
  H31: ["qa-then-user"],
  H32: ["pass", "fail", "trap", "timeout", "output", "digest"],
  H34: [""],
  H35: [
    "reject/json",
    "reject/text",
    "batch-ack/json",
    "batch-ack/text",
    "create-ack/json",
    "create-ack/text",
    "roundtrip",
    "official-layout",
  ],
  H37: ["ack"],
  H38: ["cas"],
  H39: [""],
  H40: [""],
  H41: [""],
  H42: [""],
  H43: [""],
};

const key = (id, variant) => (variant ? `${id}/${variant}` : id);
export const caseKeys = Object.entries(expectedCases).flatMap(
  ([id, variants]) => variants.map((variant) => key(id, variant)),
);

export function trackCases(t, expected = caseKeys) {
  const wanted = new Set(expected);
  assert.equal(wanted.size, expected.length, "duplicate expectation");
  assert.ok(wanted.size, "no expected cases");
  const registered = new Set();
  const completed = new Set();
  function run(id, variant, label, operation) {
    const name = key(id, variant);
    assert.ok(!registered.has(name), `duplicate case: ${name}`);
    registered.add(name);
    return t.test(`${id}: ${label}`, async () => {
      await operation();
      completed.add(name);
    });
  }
  function verify() {
    const differences = {
      missing: [...wanted].filter((name) => !registered.has(name)),
      unexpected: [...registered].filter((name) => !wanted.has(name)),
      incomplete: [...registered].filter((name) => !completed.has(name)),
    };
    assert.deepEqual(differences, {
      missing: [],
      unexpected: [],
      incomplete: [],
    });
    t.diagnostic(JSON.stringify({ cases: completed.size, ...differences }));
  }
  return { run, verify };
}
