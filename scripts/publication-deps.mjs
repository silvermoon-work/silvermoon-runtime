import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import {
  appendFileSync,
  chmodSync,
  copyFileSync,
  cpSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  realpathSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import {
  delimiter,
  dirname,
  isAbsolute,
  join,
  relative,
  resolve,
  sep,
} from "node:path";
import { pathToFileURL } from "node:url";

const inputs = JSON.parse(
  readFileSync(new URL("./publication-deps.json", import.meta.url)),
);
const layout = "inventory.json";
const hash = (bytes) => createHash("sha256").update(bytes).digest("hex");
const json = (file) => JSON.parse(readFileSync(file, "utf8"));
const normalize = (path) => path.split(sep).join("/");
const canonical = (value) =>
  JSON.stringify(value, (_key, item) =>
    item && Object.getPrototypeOf(item) === Object.prototype
      ? Object.fromEntries(
          Object.keys(item)
            .sort()
            .map((key) => [key, item[key]]),
        )
      : item,
  );

export function artifactKey(identity) {
  return `pub-v${identity.schema}-${identity.platform}-${identity.arch}-${hash(canonical(identity))}`;
}

function safe(root, path) {
  assert.ok(
    typeof path === "string" &&
      path
        .split("/")
        .every(
          (part) =>
            /^[^\\:\x00-\x1f]+$/.test(part) &&
            ![".", ".."].includes(part) &&
            !/[. ]$/.test(part),
        ),
    `Unsafe artifact path: ${path}`,
  );
  return join(root, path);
}

function inventory(root) {
  const files = {};
  function walk(dir, prefix) {
    for (const name of readdirSync(dir)) {
      if (!prefix && name === layout) continue;
      const path = `${prefix}${name}`;
      const file = safe(root, path);
      const meta = lstatSync(file);
      if (meta.isDirectory()) walk(file, `${path}/`);
      else {
        assert.ok(meta.isFile(), `Not a regular artifact file: ${path}`);
        files[path] = [meta.size, hash(readFileSync(file)), meta.mode & 0o111];
      }
    }
  }
  walk(root, "");
  return files;
}

export function seal(root, identity, links) {
  writeFileSync(
    join(root, layout),
    canonical({ identity, links, files: inventory(root) }),
  );
}

export async function verify(root, identity) {
  assert.ok(lstatSync(root).isDirectory(), "Invalid artifact directory");
  assert.ok(
    lstatSync(join(root, layout)).isFile(),
    "Invalid artifact manifest",
  );
  const manifest = json(join(root, layout));
  assert.equal(
    canonical(manifest.identity),
    canonical(identity),
    "Artifact identity mismatch",
  );
  assert.deepEqual(
    inventory(root),
    manifest.files,
    "Artifact inventory mismatch",
  );
  for (const [source, target] of Object.entries(manifest.links)) {
    const link = safe(root, source);
    const dest = safe(root, target);
    assert.match(
      source,
      /^(ipab|core)\/(?:packages\/[^/]+|store\/\d+)\/node_modules\/(?:@[^/]+\/)?[^/]+$/,
    );
    assert.match(target, /^(ipab|core)\/(?:packages\/[^/]+|store\/\d+)$/);
    assert.equal(
      source.split("/")[0],
      target.split("/")[0],
      "Cross-component dependency",
    );
    assert.ok(lstatSync(dest).isDirectory(), `Invalid link target: ${target}`);
    assert.ok(
      lstatSync(join(dest, "package.json")).isFile(),
      `Not a package directory: ${target}`,
    );
    assert.ok(!existsSync(link), `Artifact link overlaps files: ${source}`);
  }
  return manifest.links;
}

function packageClosure(source, root, entries) {
  const packages = new Map();
  const links = {};
  for (const name of entries) {
    const path = `packages/${name}`;
    packages.set(realpathSync(join(source, path)), path);
  }
  function copy(absolute, path, workspace) {
    const destination = safe(root, path);
    mkdirSync(destination, { recursive: true });
    for (const entry of readdirSync(absolute)) {
      if (
        workspace
          ? !["dist", "package.json"].includes(entry)
          : [".git", "node_modules"].includes(entry)
      )
        continue;
      const from = join(absolute, entry);
      const meta = lstatSync(from);
      assert.ok(!meta.isSymbolicLink(), `Unexpected file link: ${from}`);
      if (meta.isDirectory()) copy(from, `${path}/${entry}`, false);
      else {
        assert.ok(meta.isFile(), `Unexpected package entry: ${from}`);
        const to = safe(root, `${path}/${entry}`);
        copyFileSync(from, to);
        chmodSync(to, meta.mode);
      }
    }
  }
  function visit(absolute, path) {
    copy(
      absolute,
      path,
      path.startsWith("packages/") ||
        !absolute.includes(`${sep}node_modules${sep}`),
    );
    const pkg = json(join(absolute, "package.json"));
    const required = pkg.dependencies ?? {};
    for (const name of Object.keys({
      ...required,
      ...pkg.optionalDependencies,
      ...pkg.peerDependencies,
    })) {
      let found;
      for (let dir = absolute; ; dir = dirname(dir)) {
        const probe = join(dir, "node_modules", name);
        const sibling = join(dir, name);
        if (existsSync(probe)) found = realpathSync(probe);
        else if (dir.endsWith(`${sep}node_modules`) && existsSync(sibling))
          found = realpathSync(sibling);
        if (found || dir === source || dir === dirname(dir)) break;
      }
      if (!found) {
        assert.ok(
          !Object.hasOwn(required, name),
          `Missing dependency ${pkg.name} -> ${name}`,
        );
        continue;
      }
      const rel = relative(source, found);
      assert.ok(
        !isAbsolute(rel) && !rel.startsWith(".."),
        `External dependency: ${name}`,
      );
      let target = packages.get(found);
      if (!target) {
        target = `store/${packages.size}`;
        packages.set(found, target);
        visit(found, target);
      }
      links[`${path}/node_modules/${name}`] = target;
    }
  }
  for (const name of entries) {
    const path = `packages/${name}`;
    visit(realpathSync(join(source, path)), path);
  }
  return links;
}

const run = (file, args, cwd, env = process.env) =>
  new Promise((ok, fail) => {
    const child = spawn(file, args, {
      cwd,
      env,
      stdio: "inherit",
      windowsHide: true,
    });
    child.once("error", fail);
    child.once("exit", (code, signal) =>
      code === 0
        ? ok()
        : fail(new Error(`${file} ${args.join(" ")}: ${code ?? signal}`)),
    );
  });
async function parallelBuild(jobs) {
  const results = await Promise.allSettled(jobs);
  const failures = results.filter(({ status }) => status === "rejected");
  if (failures.length)
    throw new AggregateError(
      failures.map(({ reason }) => reason),
      "Publication builds failed",
    );
}
const git = (cwd, ...args) =>
  execFileSync("git", args, { cwd, encoding: "utf8" }).trim();

async function prepare(base, id, pin) {
  const cwd = join(base, id);
  mkdirSync(cwd, { recursive: true });
  await run("git", ["init", "-q"], cwd);
  await run(
    "git",
    [
      "fetch",
      "--no-tags",
      "--depth=1",
      `https://github.com/silvermoon-work/${pin.repo}.git`,
      pin.sha,
    ],
    cwd,
  );
  await run(
    "git",
    ["-c", "core.autocrlf=false", "checkout", "--detach", "-q", "FETCH_HEAD"],
    cwd,
  );
  assert.equal(git(cwd, "rev-parse", "HEAD"), pin.sha);
  if (id === "presets") {
    assert.equal(git(cwd, "rev-parse", "HEAD:presets"), pin.tree);
  } else {
    const lock = readFileSync(join(cwd, "pnpm-lock.yaml"));
    assert.equal(hash(lock), pin.lock, `${id} lock mismatch`);
    assert.equal(
      readFileSync(join(cwd, ".node-version"), "utf8").trim(),
      inputs.buildNode,
    );
    assert.equal(
      json(join(cwd, "package.json")).packageManager,
      `pnpm@${pin.pnpm}`,
    );
    const npm = process.env.SM_NPM_CLI;
    const pnpm = (...args) =>
      run(
        process.execPath,
        [
          npm,
          "exec",
          "--yes",
          `--package=pnpm@${pin.pnpm}`,
          "--",
          "pnpm",
          ...args,
        ],
        cwd,
        {
          ...process.env,
          PATH: `${dirname(process.execPath)}${delimiter}${process.env.PATH}`,
        },
      );
    await pnpm("install", "--frozen-lockfile");
    if (id === "ipab")
      await pnpm(
        "exec",
        "turbo",
        "run",
        "build",
        "--filter=@ipab/host",
        "--filter=@ipab/gateway",
      );
    else await pnpm("--filter", "@silvermoon-ai/core", "run", "build");
  }
}

function copyPresets(source, root) {
  const files = git(
    source,
    "ls-tree",
    "-r",
    "--name-only",
    "HEAD",
    "presets",
  ).split(/\r?\n/);
  assert.ok(files.length > 0);
  for (const path of files) {
    const to = safe(root, path);
    const from = safe(source, path);
    assert.ok(lstatSync(from).isFile(), `Unexpected preset type: ${path}`);
    mkdirSync(dirname(to), { recursive: true });
    copyFileSync(from, to);
  }
}

async function runtimeBuild() {
  assert.equal(process.versions.node, inputs.runtimeNode);
  const systemNpm = resolve(
    dirname(process.execPath),
    process.platform === "win32"
      ? "node_modules/npm/bin/npm-cli.js"
      : "../lib/node_modules/npm/bin/npm-cli.js",
  );
  const current = execFileSync(process.execPath, [systemNpm, "--version"], {
    encoding: "utf8",
  }).trim();
  const npm = (...args) =>
    run(
      process.execPath,
      current === inputs.npm
        ? [systemNpm, ...args]
        : [
            systemNpm,
            "exec",
            "--yes",
            `--package=npm@${inputs.npm}`,
            "--",
            "npm",
            ...args,
          ],
    );
  const start = performance.now();
  await npm("ci");
  const installed = performance.now();
  console.log(
    `Runtime npm ci: ${((installed - start) / 1000).toFixed(2)}s (npm ${inputs.npm})`,
  );
  await npm("run", "build");
  console.log(
    `Runtime build: ${((performance.now() - installed) / 1000).toFixed(2)}s`,
  );
}

async function main(command, directory, sourceDir) {
  const identity = {
    ...inputs,
    platform: process.platform,
    arch: process.arch,
    lock: hash(readFileSync("package-lock.json")),
    scripts: [
      import.meta.url,
      "../.github/actions/publication-deps/action.yml",
      "../.node-version",
    ].map((path) => hash(readFileSync(new URL(path, import.meta.url)))),
  };
  const key = artifactKey(identity);
  const root = resolve(directory);
  console.log(`Publication dependency artifact: ${command} ${key}`);
  if (command === "key") {
    appendFileSync(process.env.GITHUB_OUTPUT, `key=${key}\n`);
  } else if (command === "prepare") {
    const builder = process.env.PUB_BUILD_NODE;
    await parallelBuild([
      runtimeBuild(),
      ...(builder
        ? [run(builder, [process.argv[1], "build", root, sourceDir])]
        : []),
    ]);
  } else if (command === "build") {
    assert.equal(process.versions.node, inputs.buildNode);
    assert.ok(process.env.SM_NPM_CLI, "Missing build npm executable");
    const base = resolve(sourceDir);
    const start = performance.now();
    await parallelBuild(
      Object.entries(inputs.sources).map(([id, pin]) => prepare(base, id, pin)),
    );
    console.log(
      `Pinned source fetch and build: ${((performance.now() - start) / 1000).toFixed(2)}s`,
    );
    mkdirSync(root);
    const links = {};
    for (const id of ["ipab", "core"]) {
      for (const [from, to] of Object.entries(
        packageClosure(
          realpathSync(join(base, id)),
          join(root, id),
          inputs.sources[id].packages,
        ),
      ))
        links[`${id}/${from}`] = `${id}/${to}`;
    }
    copyPresets(join(base, "presets"), join(root, "presets"));
    seal(root, identity, links);
  } else if (command === "consume") {
    assert.equal(process.versions.node, inputs.runtimeNode);
    assert.equal(process.versions.modules, inputs.runtimeAbi);
    const links = await verify(root, identity);
    const dest = resolve(sourceDir);
    mkdirSync(dest);
    // Keep the cache tree link-free. Only the consumer tree gets junctions.
    for (const id of Object.keys(inputs.sources)) {
      cpSync(join(root, id), join(dest, id), { recursive: true });
    }
    for (const [from, to] of Object.entries(links)) {
      const link = safe(dest, from);
      const target = safe(dest, to);
      mkdirSync(dirname(link), { recursive: true });
      symlinkSync(
        process.platform === "win32" ? target : relative(dirname(link), target),
        link,
        process.platform === "win32" ? "junction" : "dir",
      );
    }
    for (const [id, pin] of Object.entries(inputs.sources)) {
      for (const name of pin.packages ?? [])
        await import(
          pathToFileURL(join(dest, id, "packages", name, "dist", "index.js"))
            .href
        );
    }
    const kernel = join(
      dest,
      "ipab",
      "packages",
      "host",
      "node_modules",
      "@ipab",
      "kernel",
    );
    assert.equal(
      json(join(kernel, "package.json")).version,
      inputs.kernel.version,
    );
    const { resolveKernelBinaryPath } = await import(
      pathToFileURL(join(kernel, "dist", "index.js")).href
    );
    const binary = realpathSync(resolveKernelBinaryPath({ env: {} }));
    assert.ok(
      normalize(relative(dest, binary)).startsWith("ipab/store/"),
      "External kernel binary",
    );
    const native = inputs.kernel[`${process.platform}-${process.arch}`];
    assert.ok(native, "Unlisted Kernel platform/architecture");
    const binaryPackage = json(join(dirname(dirname(binary)), "package.json"));
    assert.equal(binaryPackage.name, `@ipab/kernel-${native.suffix}`);
    assert.equal(binaryPackage.version, inputs.kernel.version);
    assert.equal(
      hash(readFileSync(binary)),
      native.sha256,
      "Kernel executable digest mismatch",
    );
    appendFileSync(
      process.env.GITHUB_ENV,
      `SM_IPAB=${join(dest, "ipab")}\nSM_CORE=${join(dest, "core")}\nSM_PRESETS=${join(dest, "presets")}\n`,
    );
  } else throw new Error(`Unknown dependency command: ${command}`);
}

if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  await main(...process.argv.slice(2));
}
