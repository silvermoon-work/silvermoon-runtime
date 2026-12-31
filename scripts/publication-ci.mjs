import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

const sha = /^[a-f0-9]{40}$/;
const sensitive =
  /^(?:(?:packages|src|scripts|test|\.github)\/|[^/]+(?:\.json|\.ya?ml|\.mjs|\.ts|\.lock)$|\.node-version$|\.gitattributes$|\.npmrc$)/;

export function needsRegression(diff) {
  if (diff === null || (diff && !diff.endsWith("\0"))) return true;
  const fields = diff.split("\0");
  fields.pop();
  for (let i = 0; i < fields.length;) {
    const status = fields[i++];
    if (!/^(?:[ADMTUXB]|[RC]\d+)$/.test(status)) return true;
    const count = /^[RC]/.test(status) ? 2 : 1;
    for (let j = 0; j < count; j++) {
      const path = fields[i++];
      if (!path || sensitive.test(path)) return true;
    }
  }
  return false;
}

export function gate(required, selection, regression) {
  if (
    selection !== "success" ||
    regression !== (required ? "success" : "skipped")
  )
    throw new Error(
      `Publication regression gate: ${selection}/${regression}, required=${required}`,
    );
}

const git = (...args) =>
  execFileSync("git", args, {
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
  }).trimEnd();

function select(event, candidate, base, head) {
  const actual = git("rev-parse", "HEAD");
  verifyRunSha(actual);
  if (candidate || ["workflow_dispatch", "workflow_call"].includes(event)) {
    verifyRunSha(candidate);
    return true;
  }
  if (event === "schedule") return true;
  if (
    !["pull_request", "push"].includes(event) ||
    !sha.test(base) ||
    !sha.test(head)
  )
    return true;
  try {
    const from =
      event === "pull_request" ? git("merge-base", base, head) : base;
    return needsRegression(
      git("diff", "--name-status", "-z", "--find-renames", from, head, "--"),
    );
  } catch (error) {
    console.error(
      `Full diff unavailable; running publication regression: ${error.message}`,
    );
    return true;
  }
}

function verifyRunSha(actual) {
  if (!sha.test(actual ?? "") || actual !== process.env.GITHUB_SHA)
    throw new Error(
      "Publication regression requires checkout and candidate to match the run SHA",
    );
}

if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  const [, , command, ...args] = process.argv;
  if (command === "select") {
    const required = select(...args);
    appendFileSync(
      process.env.GITHUB_OUTPUT,
      `required=${required}\nsha=${git("rev-parse", "HEAD")}\n`,
    );
    console.log(`Publication regression required=${required}`);
  } else if (command === "gate") {
    if (!["true", "false"].includes(args[0]))
      throw new Error("Missing regression selection");
    verifyRunSha(git("rev-parse", "HEAD"));
    verifyRunSha(args[3]);
    if (args[4]) {
      verifyRunSha(args[4]);
      if (args[0] !== "true")
        throw new Error("Release regression was not selected");
    }
    gate(args[0] === "true", args[1], args[2]);
  } else throw new Error(`Unknown publication CI command: ${command}`);
}
