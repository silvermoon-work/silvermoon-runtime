import assert from "node:assert/strict";

export async function overlappingCommits(run, timeoutMs = 5_000) {
  const ready = Promise.withResolvers();
  const submissions = [];
  const sends = [];
  const timer = setTimeout(
    () =>
      ready.reject(
        new Error("Both real commits did not reach the boundary together"),
      ),
    timeoutMs,
  );
  // The pending responder cannot wait forever if the first path never arrives.
  void ready.promise.catch(() => {});
  try {
    const outcome = await run(async (input, send) => {
      submissions.push(input);
      if (submissions.length === 2) ready.resolve();
      await ready.promise;
      sends.push(input);
      try {
        return await send(input);
      } finally {
        assert.equal(
          sends.length,
          2,
          "A commit settled before both real sends",
        );
      }
    });
    assert.equal(sends.length, 2);
    return outcome;
  } finally {
    clearTimeout(timer);
  }
}
