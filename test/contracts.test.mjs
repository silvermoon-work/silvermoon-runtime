import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, readdir, readFile, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import wabtFactory from 'wabt';

const digest = bytes => createHash('sha256').update(bytes).digest('hex');
const wabt = await wabtFactory();
const compile = source => {
  const module = wabt.parseWat('fixture.wat', source);
  try { return Buffer.from(module.toBinary({}).buffer); }
  finally { module.destroy(); }
};
const fixture = file => new URL(file, import.meta.url);

test('G1: discovery is stable and probing never creates a session', async t => {
  const { AdapterDirectory } = await import('../dist/adapters.js');
  const { linuxSupervisor } = await import('../dist/process.js');
  const home = await mkdtemp(join(tmpdir(), 'sm-adapters-'));
  t.after(() => rm(home, { recursive: true, force: true }));
  const args = [fixture('./agent.mjs').pathname, 'probe'];
  const adapter = { id: 'alpha', name: 'same', command: process.execPath, args, startDir: home };
  const config = adapters => writeFile(join(home, 'adapters.json'), JSON.stringify({ version: 1, adapters }));
  let spawned = 0;
  const directory = new AdapterDirectory(home, { async start(spec) {
    spawned++;
    return linuxSupervisor.start(spec);
  } });
  assert.deepEqual(await directory.list({ limit: 1, cursor: null }), { items: [], cursor: null });
  await config([{ ...adapter, id: 'beta' }, adapter]);
  const page = await directory.list({ limit: 1, cursor: null });
  assert.deepEqual(page.items, [{ id: 'alpha', name: 'same', status: 'unprobed' }]);
  assert.equal(spawned, 0);
  assert.equal((await directory.probe('alpha', null)).options, null);
  const result = await directory.probe('alpha', 'model-a');
  assert.equal(result.status, 'available');
  assert.deepEqual(result.models, ['model-a', 'model-b']);
  assert.deepEqual(result.options, [
    { id: 'reasoning', type: 'select', values: ['low', 'high'] },
    { id: 'strict', type: 'boolean', values: [false, true] },
  ]);
  assert.equal((await directory.probe('alpha', 'unknown')).diagnostic, 'MODEL_UNKNOWN');
  assert.equal((await directory.probe('alpha', 'model-b')).diagnostic, 'OPTIONS_UNVERIFIED');
  assert.equal((await directory.list({ limit: 2, cursor: null })).items[0].status, 'available');
  await config([{ ...adapter, name: 'renamed' }]);
  await assert.rejects(directory.list({ limit: 1, cursor: page.cursor }), { code: 'CURSOR_STALE' });
  await config([adapter, adapter]);
  await assert.rejects(directory.probe('alpha', null), { code: 'CONFIG_INVALID' });
  await config([{ ...adapter, command: join(home, 'uninstalled') }]);
  assert.equal((await directory.probe('alpha', null)).diagnostic, 'SPAWN');
  assert.equal((await directory.list({ limit: 1, cursor: null })).items[0].status, 'unavailable');
  await assert.rejects(directory.probe('beta', null), { code: 'NOT_FOUND' });
});

test('G5/G6: isolated Checker returns decisions only for bound, valid output', async t => {
  const { startCheck } = await import('../dist/checker.js');
  const { linuxSupervisor } = await import('../dist/process.js');
  const home = await mkdtemp(join(tmpdir(), 'sm-check-input-'));
  t.after(() => rm(home, { recursive: true, force: true }));
  const bytes = Buffer.from('heading\n');
  const file = join(home, 'index.md');
  await writeFile(file, bytes);
  const binding = { executionId: 'e', submissionId: 's', gateId: 'g', artifactDigest: digest(bytes) };
  const outcome = { version: 1, binding, verdict: 'fail', reason: 'needs review',
    evidence: [{ path: 'index.md', rule: 'heading', line: 1 }] };
  const code = (json, body = '', imports = '') => {
    const raw = Buffer.from(json);
    const encoded = Array.from(raw, b => `\\${b.toString(16).padStart(2, '0')}`).join('');
    return compile(`(module ${imports} (memory (export "memory") 1 2)
      (data (i32.const 16) "${encoded}")
      (func (export "alloc") (param i32) (result i32) i32.const 4096)
      (func (export "check") (param i32 i32) (result i64)
        ${body} i64.const ${(16n << 32n) | BigInt(raw.length)}))`);
  };
  const manifest = Buffer.from('{"version":1,"entry":"check.wasm","parameters":{"strict":{"type":"boolean","required":true}}}');
  const start = (module, changes = {}, supervisor) => {
    const checker = [
      { path: 'checker.json', kind: 'file', bytes: manifest, digest: digest(manifest) },
      { path: 'check.wasm', kind: 'file', bytes: module, digest: digest(module) },
    ];
    const checkerRef = digest(Buffer.from(JSON.stringify(checker.map(({ path, digest }) => [path, digest]).sort())));
    return startCheck({
      binding, checkerRef, checker, authorized: ref => ref === checkerRef,
      input: [{ path: 'index.md', kind: 'file', bytes, digest: digest(bytes) }], timeoutMs: 2000,
      verifyArtifact: files => digest(files[0].bytes) === binding.artifactDigest,
      parameters: { strict: true }, isCurrent: () => true, ...changes,
    }, supervisor);
  };
  const run = (...args) => start(...args).done;
  const fail = code(JSON.stringify(outcome), 'local.get 0 i32.const 0 i32.store8');
  let isolation;
  const inspectHost = { async start(spec) {
    const managed = await linuxSupervisor.start(spec);
    isolation = Promise.all([readdir(spec.cwd), readFile(`/proc/${managed.child.pid}/environ`)]);
    return managed;
  } };
  assert.deepEqual(await run(fail, {}, inspectHost), { kind: 'decision', verdict: 'fail', reason: outcome.reason, evidence: outcome.evidence });
  const [workdirFiles, hostEnvironment] = await isolation;
  assert.deepEqual(workdirFiles, []);
  assert.equal(hostEnvironment.length, 0);
  assert.equal((await run(code(JSON.stringify({ ...outcome, verdict: 'pass', reason: null })))).verdict, 'pass');
  assert.deepEqual(await readFile(file), bytes);
  const errors = [
    [fail, { authorized: () => false }, 'CHECK_UNAUTHORIZED'],
    [fail, { parameters: { strict: 'true' } }, 'CHECK_PARAMETERS'],
    [fail, { parameters: { strict: true, extra: true } }, 'CHECK_PARAMETERS'],
    [fail, { input: [{ path: '../index.md', kind: 'file', bytes, digest: digest(bytes) }] }, 'CHECK_PATH'],
    [fail, { input: [{ path: 'index.md', kind: 'link', bytes, digest: digest(bytes) }] }, 'CHECK_PATH'],
    [fail, { verifyArtifact: () => false }, 'DIGEST_MISMATCH'],
    [fail, { isCurrent: () => false }, 'BINDING_MISMATCH'],
    [code(JSON.stringify(outcome), 'unreachable'), {}, 'CHECK_TRAP'],
    [code(JSON.stringify(outcome), '(loop $spin br $spin)'), { timeoutMs: 400 }, 'TIMEOUT'],
    [code(JSON.stringify(outcome), '', '(import "env" "readFile" (func))'), {}, 'ISOLATION'],
    [code(JSON.stringify(outcome), '', '(import "env" "getenv" (func))'), {}, 'ISOLATION'],
    [code(JSON.stringify(outcome), '', '(import "env" "connect" (func))'), {}, 'ISOLATION'],
    [code(''), {}, 'CHECK_OUTPUT'],
    [code(`${JSON.stringify(outcome)} {}`), {}, 'CHECK_OUTPUT'],
    [code(JSON.stringify(outcome).replace('"line":1', '"line":1,"line":2')), {}, 'CHECK_OUTPUT'],
    [code(JSON.stringify(outcome).replace('"line":1', '"line":99')), {}, 'CHECK_OUTPUT'],
    [code(JSON.stringify({ ...outcome, binding: { ...binding, gateId: 'other' } })), {}, 'BINDING_MISMATCH'],
  ];
  for (const [module, changes, diagnostic] of errors) {
    assert.deepEqual(await run(module, changes), { kind: 'error', diagnostic });
  }
  let inProgress;
  const running = new Promise(resolve => { inProgress = resolve; });
  const stopped = start(code(JSON.stringify(outcome), '(loop $spin br $spin)'), {
    observe: event => { if (event.state === 'running') inProgress(); },
  });
  await running;
  stopped.cancel();
  assert.deepEqual(await stopped.done, { kind: 'cancelled' });
  assert.equal((await run(fail)).verdict, 'fail');
});
