/**
 * A publish that is frozen for longer than SPANNERCG_JOB_TTL_MS, and wakes up
 * after a newer publish finished, still writes to the graph. Both tests FAIL
 * while the bug is there.
 *
 * Copy to __tests__/, run `npm run build`, start Spanner Omni, then:
 *   SPANNERCG_OMNI_ENDPOINT=127.0.0.1:15000 npx vitest run __tests__/frozen-run-omni.test.ts
 */
import { expect, it } from 'vitest';
import { execFileSync, spawn } from 'child_process';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { SpannerStore } from '../src/db/spanner-store';
import { RegistryStore } from '../src/registry/registry-store';
import { OMNI_ENDPOINT, describeOmni, omniGraphConfig, omniRegistryCoords } from './helpers/omni-test-env';

const DIST = path.join(__dirname, '..', 'dist');
const CLI = path.join(DIST, 'bin', 'codegraph.js');
const TTL_MS = 4_000;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Publish commit two, freeze it (SIGSTOP) right before `freezeAt`, publish
 *  commit three from another clone, wake the first run up, and report. */
async function overtake(label: string, freezeAt: string) {
  const id = `${label}-${process.pid % 10000}-${Date.now() % 10000}`;
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cg-frozen-'));
  const [slow, fast] = [path.join(root, 'slow'), path.join(root, 'fast')];
  const env = {
    ...process.env,
    SPANNERCG_SPANNER_BACKEND: 'omni',
    SPANNERCG_SPANNER_ENDPOINT: OMNI_ENDPOINT,
    SPANNERCG_SPANNER_DATABASE: `cg-it-frz-g-${id}`,
    SPANNERCG_REGISTRY_DATABASE: `cg-it-frz-r-${id}`,
    SPANNERCG_REGISTRY_REPO_ID: 'org/frozen',
    SPANNERCG_JOB_TTL_MS: String(TTL_MS),
    SPANNERCG_NO_WATCHDOG: '1',
    SPANNERCG_PPID_POLL_MS: '0',
    SPANNERCG_WASM_RELAUNCHED: '1', // the spawned pid is the worker itself
  };
  const git = (cwd: string, ...args: string[]) =>
    execFileSync('git', ['-c', 'user.email=t@t', '-c', 'user.name=t', ...args], { cwd, encoding: 'utf-8' }).trim();
  const cli = (cwd: string, ...args: string[]) => execFileSync(process.execPath, [CLI, ...args], { cwd, env, stdio: 'pipe' });
  const commit = (cwd: string, text: string, message: string) => {
    fs.writeFileSync(path.join(cwd, 'a.ts'), text);
    git(cwd, 'add', '-A');
    git(cwd, 'commit', '-qm', message);
  };
  const graph = SpannerStore.open(omniGraphConfig(env.SPANNERCG_SPANNER_DATABASE));
  const registry = RegistryStore.open(omniRegistryCoords(env.SPANNERCG_REGISTRY_DATABASE));
  try {
    fs.mkdirSync(slow);
    git(slow, 'init', '-q');
    commit(slow, 'export function one(): void {}\n', 'one');
    cli(slow, 'index', '--no-local-state');
    commit(slow, 'export function removedInThree(): void {}\n', 'two');
    git(root, 'clone', '-q', slow, fast);
    commit(fast, 'export function three(): void {}\n', 'three');

    const preload = path.join(root, 'freeze.cjs');
    fs.writeFileSync(preload, `
      const { SpannerStore } = require(${JSON.stringify(path.join(DIST, 'db', 'spanner-store.js'))});
      let frozen = false;
      const freeze = () => { if (!frozen) { frozen = true; process.kill(process.pid, 'SIGSTOP'); } };
      ${freezeAt}`);
    const run = spawn(process.execPath, ['--require', preload, CLI, 'sync', '--no-local-state'], { cwd: slow, env });
    let output = '';
    run.stdout.on('data', (d) => (output += d));
    run.stderr.on('data', (d) => (output += d));
    const exited = new Promise<number | null>((r) => run.on('exit', r));
    const stopped = () => /^State:\s+T/m.test(fs.readFileSync(`/proc/${run.pid}/status`, 'utf-8')); // Linux only
    for (let i = 0; !stopped(); i++) {
      if (i > 300) throw new Error(`never froze:\n${output}`);
      await sleep(100);
    }

    await sleep(TTL_MS + 1_500);
    cli(fast, 'sync', '--no-local-state');
    const three = git(fast, 'rev-parse', 'HEAD');
    const names = async () => {
      const dump = await graph.dumpGraphForVerification();
      return dump.nodes.map((n) => (JSON.parse(n) as { kind: string; name: string })).filter((n) => n.kind === 'function').map((n) => n.name).sort();
    };
    const before = { functions: await names(), stampIsHead: (await graph.getMetadata('indexed_commit_sha')) === three };
    run.kill('SIGCONT');
    const code = await exited;
    const after = { functions: await names(), stampIsHead: (await graph.getMetadata('indexed_commit_sha')) === three };
    console.log(JSON.stringify({ label, before, after, exitCode: code, output: output.trim().split('\n').slice(-2) }));
    expect(await registry.getRepoHeadSha('org/frozen')).toBe(three); // the newer run is the published one
    return { before, after };
  } finally {
    await graph.dropDatabase().catch(() => undefined);
    await registry.dropDatabase().catch(() => undefined);
    await Promise.all([graph.close(), registry.close()]);
    fs.rmSync(root, { recursive: true, force: true });
  }
}

describeOmni('a run that wakes up after a newer run has published', () => {
  it('does not write its files over the newer graph', async () => {
    const { before, after } = await overtake('data', `
      const real = SpannerStore.prototype.storeFileBundles;
      SpannerStore.prototype.storeFileBundles = function (...args) { freeze(); return real.apply(this, args); };`);
    expect(before.functions).toEqual(['three']);
    expect(after.functions).toEqual(['three']);
  }, 180_000);

  it('does not write its commit over the newer one', async () => {
    const { before, after } = await overtake('stamp', `
      const real = SpannerStore.prototype.setMetadata;
      SpannerStore.prototype.setMetadata = function (key, value) {
        if (key === 'indexed_commit_sha') freeze();
        return real.call(this, key, value);
      };`);
    expect(before.stampIsHead).toBe(true);
    expect(after.stampIsHead).toBe(true);
  }, 180_000);
});
