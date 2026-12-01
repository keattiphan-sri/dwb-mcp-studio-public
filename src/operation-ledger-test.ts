import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import test from 'node:test';
import { validateOperationId } from './broker-protocol.js';
import { CoreStore } from './core-store.js';
import { OperationLedger, operationFingerprint } from './operation-ledger.js';

test('operation IDs are stable opaque keys and fingerprints ignore object key order', () => {
  assert.equal(validateOperationId('task:op-0001'), 'task:op-0001');
  assert.throws(() => validateOperationId('task with spaces'), /DWB_INVALID_OPERATION_ID/);
  assert.equal(
    operationFingerprint({ tool: 'write_file', arguments: { path: '/a', content: 'x' } }),
    operationFingerprint({ tool: 'write_file', arguments: { content: 'x', path: '/a' } }),
  );
});

test('same operation ID is claimed once and completed duplicates reuse its receipt', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dwb-operation-ledger-'));
  const path = join(root, 'workspaces.db');
  const firstStore = new CoreStore(path);
  const secondStore = new CoreStore(path);
  const first = new OperationLedger(firstStore, 'broker-one');
  const second = new OperationLedger(secondStore, 'broker-two');

  try {
    assert.deepEqual(first.claim('task:op-0001', 'sha256:write-a'), {
      disposition: 'claimed',
    });
    assert.deepEqual(second.claim('task:op-0001', 'sha256:write-a'), {
      disposition: 'pending',
    });

    const completed = first.complete('task:op-0001', 'sha256:write-a', {
      isError: false,
      text: 'write completed',
    });
    const duplicate = second.claim('task:op-0001', 'sha256:write-a');
    assert.equal(duplicate.disposition, 'completed');
    assert.equal(duplicate.receipt?.resultSha256, completed.resultSha256);
    assert.equal(duplicate.receipt?.resultIsError, false);
    assert.equal(second.claim('task:op-0001', 'sha256:write-b').disposition, 'conflict');
  } finally {
    firstStore.close();
    secondStore.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('an operation claim can only be released or completed by its owner', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dwb-operation-owner-fence-'));
  const path = join(root, 'workspaces.db');
  const ownerStore = new CoreStore(path);
  const otherStore = new CoreStore(path);
  const owner = new OperationLedger(ownerStore, 'broker-owner');
  const other = new OperationLedger(otherStore, 'broker-other');

  try {
    assert.deepEqual(owner.claim('task:owner-fence-0001', 'sha256:owner-write'), {
      disposition: 'claimed',
    });
    assert.equal(other.claim('task:owner-fence-0001', 'sha256:owner-write').disposition, 'pending');

    other.abandonBeforeDispatch('task:owner-fence-0001', 'sha256:owner-write');
    assert.equal(other.claim('task:owner-fence-0001', 'sha256:owner-write').disposition, 'pending');
    assert.throws(
      () => other.complete('task:owner-fence-0001', 'sha256:owner-write', { isError: false }),
      /DWB_OPERATION_CLAIM_LOST/,
    );

    const receipt = owner.complete('task:owner-fence-0001', 'sha256:owner-write', {
      isError: false,
      text: 'owner completed mutation',
    });
    const duplicate = other.claim('task:owner-fence-0001', 'sha256:owner-write');
    assert.equal(duplicate.disposition, 'completed');
    assert.equal(duplicate.receipt?.resultSha256, receipt.resultSha256);
  } finally {
    ownerStore.close();
    otherStore.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('independent processes share one running claim and recover its completed receipt', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dwb-operation-processes-'));
  const path = join(root, 'workspaces.db');
  const coreStoreUrl = new URL('./core-store.ts', import.meta.url).href;
  const operationLedgerUrl = new URL('./operation-ledger.ts', import.meta.url).href;
  const source = (role: 'first' | 'second') =>
    [
      `import { CoreStore } from ${JSON.stringify(coreStoreUrl)};`,
      `import { OperationLedger } from ${JSON.stringify(operationLedgerUrl)};`,
      `const store = new CoreStore(${JSON.stringify(path)});`,
      `const ledger = new OperationLedger(store, ${JSON.stringify(`broker-${role}`)});`,
      "const id = 'task:cross-process-0001';",
      "const fingerprint = 'sha256:cross-process';",
      role === 'first'
        ? 'console.log(ledger.claim(id, fingerprint).disposition);'
        : 'console.log(ledger.claim(id, fingerprint).disposition);',
      "process.stdin.once('data', () => {",
      role === 'first'
        ? "  const receipt = ledger.complete(id, fingerprint, { isError: false, text: 'done' }); console.log(receipt.resultSha256);"
        : '  console.log(ledger.claim(id, fingerprint).disposition);',
      '  process.stdin.pause(); store.close(); process.exit(0);',
      '});',
    ].join('\n');
  const start = (role: 'first' | 'second') => {
    const child = spawn(
      process.execPath,
      ['--import', 'tsx', '--input-type=module', '-e', source(role)],
      { cwd: process.cwd(), stdio: ['pipe', 'pipe', 'pipe'] },
    );
    const lines = createInterface({ input: child.stdout! });
    const pending: string[] = [];
    const waiters: ((line: string) => void)[] = [];
    let exitCode: number | null | undefined;
    let stderr = '';
    lines.on('line', (line) => {
      const waiter = waiters.shift();
      if (waiter) waiter(line);
      else pending.push(line);
    });
    child.once('error', (error) => {
      exitCode = -1;
      stderr += error.message;
      for (const waiter of waiters.splice(0)) waiter(`ERROR ${error.message}`);
    });
    child.once('exit', (code) => {
      exitCode = code;
      for (const waiter of waiters.splice(0)) waiter(`EXIT ${code}: ${stderr}`);
    });
    child.stderr!.on('data', (chunk: Buffer) => (stderr += chunk.toString()));
    return {
      child,
      lines,
      nextLine: () =>
        pending.length
          ? Promise.resolve(pending.shift()!)
          : exitCode !== undefined
            ? Promise.resolve(`EXIT ${exitCode}: ${stderr}`)
            : new Promise<string>((resolve) => waiters.push(resolve)),
    };
  };
  const children: ReturnType<typeof start>[] = [];
  try {
    const first = start('first');
    children.push(first);
    assert.equal(await first.nextLine(), 'claimed');
    const second = start('second');
    children.push(second);
    assert.equal(await second.nextLine(), 'pending');
    const firstExit = once(first.child, 'exit');
    first.child.stdin!.write('complete');
    assert.match(await first.nextLine(), /^[a-f0-9]{64}$/);
    assert.equal((await firstExit)[0], 0);
    const secondExit = once(second.child, 'exit');
    second.child.stdin!.write('inspect');
    assert.equal(await second.nextLine(), 'completed');
    assert.equal((await secondExit)[0], 0);
    first.lines.close();
    second.lines.close();
  } finally {
    for (const current of children) {
      if (current.child.exitCode === null) current.child.kill();
      current.lines.close();
    }
    await rm(root, { recursive: true, force: true });
  }
});

test('an operation left running across broker restart becomes unknown and is not replayed', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dwb-operation-restart-'));
  const path = join(root, 'workspaces.db');
  const firstStore = new CoreStore(path);
  const first = new OperationLedger(firstStore, 'broker-before-restart');
  first.claim('task:op-0002', 'sha256:write-c');
  firstStore.close();

  const restartedStore = new CoreStore(path);
  const restarted = new OperationLedger(restartedStore, 'broker-after-restart');
  try {
    restarted.recoverInterrupted();
    assert.equal(restarted.claim('task:op-0002', 'sha256:write-c').disposition, 'unknown');
    assert.equal(restarted.claim('task:op-0002', 'sha256:write-c').disposition, 'unknown');
  } finally {
    restartedStore.close();
    await rm(root, { recursive: true, force: true });
  }
});

test('a claim can be released only before dispatch', async () => {
  const root = await mkdtemp(join(tmpdir(), 'dwb-operation-abandon-'));
  const store = new CoreStore(join(root, 'workspaces.db'));
  const ledger = new OperationLedger(store, 'broker-one');
  try {
    ledger.claim('task:op-0003', 'sha256:write-d');
    ledger.abandonBeforeDispatch('task:op-0003', 'sha256:write-d');
    assert.equal(ledger.claim('task:op-0003', 'sha256:write-d').disposition, 'claimed');
  } finally {
    store.close();
    await rm(root, { recursive: true, force: true });
  }
});

