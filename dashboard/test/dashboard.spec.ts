import { test, expect, type Page } from '@playwright/test';
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Client } from '../src/lib/server/client';
import { deleteBulk } from '../src/lib/server/operations';
import type { Session } from '../src/lib/server/session';

let directory: string;
let dbPort: string;
let origin: string;
let manager: string;
const children: ChildProcess[] = [];

async function unusedPort() {
  const listener = createServer().listen(0, '127.0.0.1');
  await once(listener, 'listening');
  const address = listener.address();
  listener.close();
  if (!address || typeof address === 'string') throw new Error('No free TCP port.');
  return String(address.port);
}

test.beforeAll(async () => {
  const binary = process.env.KVSTORE_TEST_BINARY;
  if (!binary) throw new Error('Set KVSTORE_TEST_BINARY to the absolute path of a kvstore executable.');
  directory = await mkdtemp(join(tmpdir(), 'kvstore-dashboard-'));
  const keys = join(directory, 'keys');
  manager = execFileSync(binary, ['apikey', 'create', '--dir', keys, '--name', 'manager',
    '--read', '--write', '--manage'], { encoding: 'utf8' }).trim();
  dbPort = await unusedPort();
  const address = '127.0.0.1:' + dbPort;
  const env = {
    ...process.env, KVSTORE_MODE: 'standalone', KVSTORE_LISTEN_ADDR: address, KVSTORE_HEALTH_ADDR: address,
    KVSTORE_DATA_DIR: join(directory, 'db'), KVSTORE_API_KEYS_DIR: keys
  };
  children.push(spawn(binary, [], { cwd: directory, env, stdio: 'inherit' }));
  await expect.poll(() => {
    try { execFileSync(binary, ['healthcheck', 'readiness'], { env, stdio: 'ignore' }); return true; }
    catch { return false; }
  }, { timeout: 15000 }).toBe(true);
  const port = await unusedPort();
  origin = 'http://127.0.0.1:' + port;
  children.push(spawn('bun', ['build/index.js'], {
    env: { ...process.env, HOST: '127.0.0.1', PORT: port, ORIGIN: origin }, stdio: 'inherit'
  }));
  await expect.poll(() => fetch(origin).then(response => response.status).catch(() => 0)).toBe(200);
});

test.afterAll(async () => {
  for (const child of children.reverse()) {
    if (child.exitCode !== null || child.signalCode) continue;
    const exited = once(child, 'exit');
    child.kill();
    await exited;
  }
  if (directory) await rm(directory, { recursive: true, force: true, maxRetries: 5 });
});

async function login(page: Page, apiKey: string) {
  await page.goto(origin);
  await page.getByLabel('Server address').fill('127.0.0.1');
  await page.getByLabel('gRPC port').fill(dbPort);
  await page.getByLabel('Encryption').selectOption('off');
  await page.getByLabel('API key').fill(apiKey);
  await page.getByRole('button', { name: 'Connect' }).click();
}

test('records, conflict detection, watch, grants and revocation', async ({ page, browser }) => {
  const button = (name: string) => page.getByRole('button', { name, exact: true });
  const dialog = page.getByRole('dialog');
  await login(page, 'invalid');
  await expect(page.getByRole('alert')).toContainText('rejected');
  await login(page, manager);
  await expect(button('Add record')).toBeVisible();
  const cookie = (await page.context().cookies()).find(c => c.name === 'kvstore_session');
  expect(cookie).toMatchObject({ httpOnly: true, sameSite: 'Strict' });
  expect(await page.content()).not.toContain(manager);
  await button('Add record').click();
  await dialog.getByLabel('Namespace').fill('players');
  await dialog.getByLabel('Key').fill('alex');
  await dialog.getByLabel('Format').selectOption('json');
  await dialog.getByLabel('Value').fill('invalid');
  await button('Save record').click();
  await expect(dialog.getByRole('alert')).toContainText('JSON');
  await dialog.getByLabel('Value').fill('{"level":27}');
  await dialog.getByLabel('Expires').fill('2099-12-01T10:00:00.123');
  await button('Save record').click();
  await expect(page.getByText('{"level":27}')).toBeVisible();
  const watcher = await page.context().newPage();
  await watcher.goto(origin + '/?namespace=players&view=watch');
  await expect(watcher.getByText('Live', { exact: true })).toBeVisible();
  const stale = await page.context().newPage();
  await stale.goto(origin);
  await stale.getByRole('button', { name: 'alex', exact: true }).click();
  await expect(stale.getByRole('dialog')).toBeVisible();
  await button('alex').click();
  await expect(dialog.getByLabel('Expires')).toHaveValue('2099-12-01T10:00:00.123');
  await dialog.getByLabel('Format').selectOption('base64');
  await dialog.getByLabel('Value').fill('AP8=');
  await button('Save record').click();
  await expect(watcher.getByText('AP8=')).toBeVisible();
  await watcher.close();
  await stale.getByRole('button', { name: 'Save record' }).click();
  await expect(stale.getByRole('alert')).toContainText('changed or expired');
  await stale.close();
  await button('alex').click();
  await expect(dialog.getByLabel('Value')).toHaveValue('AP8=');
  await expect(dialog.getByLabel('Format')).toHaveValue('base64');
  await button('Cancel').click();

  await page.getByRole('link', { name: 'Access keys' }).click();
  await button('Create API key').click();
  await dialog.getByLabel('Name', { exact: true }).fill('viewer');
  await dialog.getByLabel('Data namespaces').fill('players');
  await dialog.getByRole('button', { name: 'Create API key' }).click();
  const secret = await dialog.getByLabel('API key', { exact: true }).inputValue();
  await button('Done').click();
  await expect(page.getByText('viewer')).toBeVisible();

  const reader = await browser.newPage({ viewport: { width: 390, height: 844 } });
  await login(reader, secret);
  await expect(reader.getByText('alex', { exact: true })).toBeVisible();
  await expect(reader.getByRole('button', { name: 'Add record' })).toHaveCount(0);
  await expect(reader.getByRole('checkbox', { name: 'Select namespace players', includeHidden: true })).toHaveCount(0);
  for (const action of ['save', 'delete', 'createAccess', 'revoke', 'previewBatch', 'deleteBulk', 'confirm']) {
    const response = await reader.request.post(origin + '/?/' + action, {
      form: { namespace: 'players', key: 'alex', revision: '1' },
      headers: { origin, accept: 'application/json', 'x-sveltekit-action': 'true' }
    });
    expect(await response.json()).toMatchObject({ type: 'failure', status: 403 });
  }
  await reader.goto(origin + '/?namespace=private');
  await expect(reader.getByRole('alert')).toContainText('does not grant access');
  await page.getByRole('row').filter({ hasText: 'viewer' }).getByText('Revoke').click();
  await button('Revoke key').click();
  await expect(page.getByText('API key revoked.')).toBeVisible();
  await reader.reload();
  await expect(reader.getByText('Connect to KVStore')).toBeVisible();
  await reader.close();

  await page.getByRole('link', { name: 'players' }).click();
  await button('Delete alex').click();
  await button('Delete record').click();
  await expect(page.getByText('Record deleted.')).toBeVisible();
  await expect(button('alex')).toHaveCount(0);
  await button('Sign out').click();
  await expect(page.getByText('Connect to KVStore')).toBeVisible();
});

test('pagination, key search and stale forms after signing in again', async ({ page }) => {
  await login(page, manager);
  const dialog = page.getByRole('dialog');
  for (let i = 0; i < 26; i++) {
    await page.getByRole('button', { name: i === 0 ? 'New namespace' : 'Add record' }).click();
    if (i === 0) await dialog.getByLabel('Namespace').fill('pages');
    await dialog.getByLabel('Key').fill('user-' + String(i).padStart(2, '0'));
    await dialog.getByLabel('Value').fill('line one\nline two');
    await dialog.getByRole('button', { name: 'Save record' }).click();
    await expect(dialog).toHaveCount(0);
    await expect(page.locator('tbody tr')).toHaveCount(Math.min(25, i + 1));
  }
  await page.getByRole('link', { name: 'Next' }).click();
  await expect(page.locator('tbody tr')).toHaveCount(1);
  await page.getByLabel('Search keys').fill('user-1');
  await page.getByRole('button', { name: 'Search', exact: true }).click();
  await expect(page.locator('tbody tr')).toHaveCount(10);
  await page.getByLabel('Exact key').check();
  await page.getByRole('button', { name: 'Search', exact: true }).click();
  await expect(page.getByText('No matching records')).toBeVisible();
  await page.getByLabel('Search keys').fill('user-12');
  await page.getByRole('button', { name: 'Search', exact: true }).click();
  await page.getByRole('button', { name: 'user-12', exact: true }).click();
  await expect(dialog.getByLabel('Value')).toHaveValue('line one\nline two');
  const other = await page.context().newPage();
  await other.goto(origin);
  await other.getByRole('button', { name: 'Sign out' }).click();
  await expect(other.getByText('Connect to KVStore')).toBeVisible();
  await login(other, manager);
  await expect(other.getByText('Add record')).toBeVisible();
  await dialog.getByRole('button', { name: 'Save record' }).click();
  await expect(dialog.getByRole('alert')).toContainText('connection changed');
});

async function command(page: Page, text: string) {
  await page.keyboard.press('Control+k');
  const command = page.getByRole('textbox', { name: 'Command', exact: true });
  await command.fill(text);
  await command.press('Enter');
  await expect(command).toHaveCount(0);
}

async function batch(page: Page, operations: object[]) {
  const dialog = page.getByRole('dialog');
  await page.getByRole('button', { name: 'Batch write' }).click();
  await dialog.getByLabel('Operations (JSON)').fill(JSON.stringify(operations));
  await dialog.getByRole('button', { name: 'Review batch' }).click();
  await expect(dialog.locator('tbody tr')).toHaveCount(operations.length);
  await dialog.getByRole('button', { name: 'Apply batch' }).click();
  await expect(dialog.getByText('Batch results')).toBeVisible();
  await expect(dialog.getByText(operations.length + ' of ' + operations.length + ' operations applied.')).toBeVisible();
  await dialog.getByText('Done').click();
}

test('kvctl commands, cluster status, binary editor, TTL and background watch', async ({ page }) => {
  await login(page, manager);
  await expect(page.getByText('Commands', { exact: true })).toBeVisible();
  await command(page, 'use cache:dev');
  await expect(page.getByRole('heading', { name: 'cache:dev' })).toBeVisible();
  await page.keyboard.press('b');
  const dialog = page.getByRole('dialog');
  await dialog.getByLabel('Operations (JSON)').fill('[{"key":"invalid","value":"hello","delete":true}]');
  await dialog.getByText('Review batch').click();
  await expect(dialog.getByRole('alert')).toContainText('operation 1');
  await dialog.getByRole('button', { name: 'Cancel' }).click();
  await batch(page, [
    { key: 'binary', hex: '00ff', ttl: '1h15m' },
    { key: 'settings', value: '{"a":1}' }
  ]);
  await page.keyboard.press('Control+k');
  const input = page.getByRole('textbox', { name: 'Command', exact: true });
  await input.fill('get bin');
  await input.press('Tab');
  await expect(input).toHaveValue('get binary');
  await input.press('Enter');
  await expect(dialog.getByLabel('Value')).toHaveValue('AP8=');
  await dialog.getByRole('button', { name: 'Hex', exact: true }).click();
  await expect(dialog.locator('pre')).toContainText('00 ff');
  await dialog.getByText('Input', { exact: true }).click();
  await dialog.getByLabel('Format').selectOption('hex');
  await dialog.getByLabel('Value').fill('616263');
  await dialog.getByRole('checkbox').check();
  await dialog.locator('[name=ttl]').fill('15m');
  await dialog.getByText('Save record').click();
  await expect(page.getByText('abc', { exact: true })).toBeVisible();
  await command(page, 'watch binary');
  await expect(page.getByText('Live', { exact: true })).toBeVisible();
  await page.keyboard.press('3');
  await expect(page.getByText('Oldest revision')).toBeVisible();
  await page.keyboard.press('1');
  await expect(page.getByText('Batch write')).toBeVisible();
  await batch(page, [{ key: 'settings', delete: true }, { key: 'binary', value: 'watched' }]);
  await page.keyboard.press('2');
  await expect(page.getByRole('cell', { name: 'watched' })).toBeVisible();
  await expect(page.locator('tbody tr')).toHaveCount(1);
  await command(page, 'stop');
  await expect(page.getByText('Stopped', { exact: true })).toBeVisible();
});

test('bulk deletion checks selected revisions and confirms patterns without a preview', async ({ page }) => {
  await login(page, manager);
  await expect(page.getByText('Batch write')).toBeVisible();
  await command(page, 'use cleanup');
  await expect(page.getByRole('heading', { name: 'cleanup' })).toBeVisible();
  await batch(page, [
    { key: 'old:a', value: 'one' }, { key: 'old:b', value: 'two' }, { key: 'keep', value: 'three' },
    { namespace: 'temp:a', key: 'one', value: 'one' }, { namespace: 'temp:b', key: 'two', value: 'two' }
  ]);
  const dialog = page.getByRole('dialog');
  const submit = dialog.getByRole('button', { name: 'Delete', exact: true });
  const client = new Client('127.0.0.1:' + dbPort, false, manager, {});
  try {
    await page.getByLabel('Select old:a').check();
    await page.getByLabel('Select old:b').check();
    await page.getByText('Delete selected (2)').click();
    await expect(dialog.getByRole('heading')).toHaveText('Delete selected records?');
    await client.call('Set', { namespace: 'cleanup', key: 'old:a', value: Buffer.from('changed') });
    await submit.click();
    await expect(dialog.getByRole('alert')).toContainText('changed or expired');
    expect((await client.call('Get', { namespace: 'cleanup', key: 'old:b' })).found).toBe(true);
    await page.reload();
    await page.getByLabel('Select old:a').check();
    await page.getByLabel('Select old:b').check();
    await page.getByText('Delete selected (2)').click();
    await client.call('Set', { namespace: 'cleanup', key: 'old:new', value: Buffer.from('unselected') });
    await submit.click();
    await expect(page.getByText('Deleted 2 records.')).toBeVisible();
    await expect(page.getByText('old:new', { exact: true })).toBeVisible();
    await page.getByText('Bulk delete', { exact: true }).click();
    await dialog.getByLabel('Key pattern').fill('old:*');
    await submit.click();
    await expect(dialog.getByRole('heading')).toHaveText('Delete matching records?');
    await submit.click();
    await expect(page.getByText('Deleted 1 record.')).toBeVisible();
    await expect(page.getByText('keep', { exact: true })).toBeVisible();
    await page.getByText('Bulk delete', { exact: true }).click();
    await dialog.getByLabel('Delete scope').selectOption('namespaces');
    await dialog.getByLabel('Match mode').selectOption('regex');
    await dialog.getByLabel('Namespace pattern').fill('temp:(a|b)');
    await submit.click();
    await submit.click();
    await expect(page.getByText('Deleted 2 records.')).toBeVisible();
    await expect(page.getByRole('link', { name: 'temp:a' })).toHaveCount(0);
  } finally { client.close(); }
});

test('filtered deletion spans pages and namespace reset stays scoped', async ({ page }) => {
  await login(page, manager);
  await expect(page.getByText('Batch write')).toBeVisible();
  await command(page, 'use archived');
  await expect(page.getByRole('heading', { name: 'archived' })).toBeVisible();
  await batch(page, [
    ...Array.from({ length: 28 }, (_, i) => ({ key: 'drop-' + i, value: 'sample' })),
    { key: 'line\nbreak', value: 'untouched' },
    { key: 'shared', namespace: 'archive-neighbor', value: 'neighbor' }
  ]);
  await page.getByText('Load more').click();
  await expect(page.locator('tbody tr')).toHaveCount(29);
  await page.getByLabel('Search keys').fill('drop-');
  await page.getByRole('button', { name: 'Search', exact: true }).click();
  await expect(page.locator('tbody tr')).toHaveCount(25);
  await page.getByText('Delete matching').click();
  const dialog = page.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Delete', exact: true }).click();
  await expect(page.getByText('Deleted 28 records.')).toBeVisible();
  await page.getByRole('link', { name: 'Clear' }).click();
  await expect(page.locator('tbody tr')).toHaveCount(1);
  await command(page, 'get "line\\nbreak"');
  await expect(dialog.getByLabel('Value')).toHaveValue('untouched');
  await dialog.getByRole('button', { name: 'Cancel' }).click();
  await page.getByText('Bulk delete').click();
  await dialog.getByLabel('Delete scope').selectOption('namespace');
  await dialog.getByRole('button', { name: 'Delete', exact: true }).click();
  await dialog.getByRole('button', { name: 'Delete', exact: true }).click();
  await expect(page.getByText('Deleted 1 record.')).toBeVisible();
  await page.getByRole('link', { name: 'archive-neighbor' }).click();
  await expect(page.getByRole('cell', { name: 'neighbor', exact: true })).toBeVisible();
});

test('manager-only and scoped write-only commands, including self revocation', async ({ page, browser }) => {
  const create = (name: string, ...args: string[]) => execFileSync(process.env.KVSTORE_TEST_BINARY!,
    ['apikey', 'create', '--dir', join(directory, 'keys'), '--name', name, ...args], { encoding: 'utf8' }).trim();
  await login(page, create('limited-writer', '--write', '--namespace', 'write-scope'));
  await expect(page.getByText('Write-only access')).toBeVisible();
  await expect(page.getByText('Bulk delete')).toHaveCount(0);
  await expect(page.getByLabel('Select namespace write-scope')).toHaveCount(0);
  const dialog = page.getByRole('dialog');
  await command(page, 'set demo');
  await dialog.getByLabel('Value').fill('write-only');
  await dialog.getByText('Save record').click();
  await expect(page.getByRole('status')).toContainText('Saved at revision');
  await command(page, 'delete demo');
  await dialog.getByText('Delete record', { exact: true }).click();
  await expect(page.getByRole('status')).toContainText('Record deleted');
  await page.getByRole('button', { name: 'Batch write' }).click();
  await dialog.getByLabel('Operations (JSON)').fill('[{"namespace":"other","key":"demo","delete":true}]');
  await dialog.getByRole('button', { name: 'Review batch' }).click();
  await expect(dialog.getByRole('alert')).toContainText('namespace covered');

  const admin = await browser.newPage();
  await login(admin, create('key-admin', '--manage'));
  await expect(admin.getByRole('heading', { name: 'Access keys' })).toBeVisible();
  await expect(admin.getByText('Batch write')).toHaveCount(0);
  await command(admin, 'revoke-key key-admin');
  await admin.getByLabel('Type key-admin').fill('wrong');
  await admin.getByRole('button', { name: 'Revoke key' }).click();
  await expect(admin.getByRole('alert')).toContainText('current key name');
  await admin.getByLabel('Type key-admin').fill('key-admin');
  await admin.getByRole('button', { name: 'Revoke key' }).click();
  await expect(admin.getByText('Connect to KVStore')).toBeVisible();
  await admin.close();
});

test('checked namespaces open a local confirmation and delete with one request', async ({ page }) => {
  await login(page, manager);
  await expect(page.getByText('Batch write')).toBeVisible();
  await batch(page, [
    { namespace: 'clean:*', key: 'a', value: 'one' },
    { namespace: 'clean:*', key: 'b', value: 'two' },
    { namespace: 'clean:keep', key: 'a', value: 'keep' },
    { namespace: 'spare', key: 'a', value: 'three' }
  ]);
  const pick = (name: string) => page.getByLabel('Select namespace ' + name, { exact: true });
  const filter = page.getByLabel('Find a namespace');
  const remove = page.getByRole('button', { name: 'Delete selected namespaces (2)' });
  await page.getByRole('link', { name: 'clean:*', exact: true }).click();
  await expect(page.getByRole('heading', { name: 'clean:*' })).toBeVisible();
  await filter.fill('clean:');
  await page.getByLabel('Select visible namespaces').check();
  await page.getByRole('button', { name: 'Clear namespace selection' }).click();
  await expect(pick('clean:keep')).not.toBeChecked();
  await pick('clean:*').check();
  await filter.fill('spare');
  await pick('spare').check();
  const dialog = page.getByRole('dialog');
  const posts: string[] = [];
  page.on('request', request => { if (request.method() === 'POST') posts.push(request.url()); });
  await remove.click();
  await expect(dialog.getByRole('heading')).toHaveText('Delete 2 namespaces?');
  await expect(dialog.locator('table,input:not([type=hidden])')).toHaveCount(0);
  await dialog.getByRole('button', { name: 'Cancel' }).click();
  expect(posts).toHaveLength(0);
  await filter.clear();
  await expect(pick('clean:*')).toBeChecked();
  await expect(pick('spare')).toBeChecked();
  await remove.click();
  await dialog.getByRole('button', { name: 'Delete', exact: true }).click();
  await expect(page.getByText('Deleted 3 records.')).toBeVisible();
  expect(posts).toHaveLength(1);
  expect(posts[0]).toContain('/deleteBulk');
  await expect(remove).toHaveCount(0);
  await expect(pick('clean:*')).toHaveCount(0);
  await expect(pick('spare')).toHaveCount(0);
  await page.getByRole('link', { name: 'clean:keep' }).click();
  await expect(page.getByRole('cell', { name: 'keep', exact: true })).toBeVisible();
});

async function seed(client: Client, namespace: string, count: number, prefix = '') {
  for (let start = 0; start < count; start += 128) {
    const operations = Array.from({ length: Math.min(128, count - start) }, (_, index) =>
      ({ namespace, key: prefix + (start + index), value: Buffer.from('original') }));
    const { results } = await client.call('BatchWrite', { operations });
    expect(results.length).toBe(operations.length);
    expect(results.every(result => result.grpcCode === 0)).toBe(true);
  }
}

test('large deletion includes all selected namespaces and records added before confirmation', async ({ page }) => {
  const client = new Client('127.0.0.1:' + dbPort, false, manager, {});
  const first = 'large:first';
  const last = 'large:last';
  try {
    await seed(client, first, 4096);
    await seed(client, last, 2);
    await login(page, manager);
    await page.getByLabel('Select namespace ' + first).check();
    await page.getByLabel('Select namespace ' + last).check();
    const remove = page.getByRole('button', { name: 'Delete selected namespaces (2)' });
    const dialog = page.getByRole('dialog');
    await remove.click();
    await expect(dialog.getByRole('heading')).toHaveText('Delete 2 namespaces?');
    await client.call('Set', { namespace: last, key: 'fresh', value: Buffer.from('new') });
    await dialog.getByRole('button', { name: 'Delete', exact: true }).click();
    await expect(page.getByText('Deleted 4099 records.')).toBeVisible();
    const { namespaces } = await client.call('ListNamespaces');
    expect(namespaces).not.toContain(first);
    expect(namespaces).not.toContain(last);
  } finally { client.close(); }
});

test('one namespace with over 1 MiB of key names is deleted after a single confirmation', async ({ page }) => {
  const client = new Client('127.0.0.1:' + dbPort, false, manager, {});
  const namespace = 'long-keys';
  try {
    await seed(client, namespace, 1100, 'ü'.repeat(500));
    await login(page, manager);
    await page.getByLabel('Select namespace ' + namespace).check();
    await page.getByRole('button', { name: 'Delete selected namespaces (1)' }).click();
    const dialog = page.getByRole('dialog');
    await dialog.getByRole('button', { name: 'Delete', exact: true }).click();
    await expect(page.getByText('Deleted 1100 records.')).toBeVisible();
    expect((await client.call('ListNamespaces')).namespaces).not.toContain(namespace);
  } finally { client.close(); }
});

test('bulk deletion requires confirmation and stops after a partial conflict', async () => {
  const namespace = 'partial';
  const client = new Client('127.0.0.1:' + dbPort, false, manager, {});
  const session: Session = {
    client, user: (await client.call('GetSession')).key, server: '127.0.0.1:' + dbPort,
    tls: false, formId: 'test', expires: Date.now() + 60_000
  };
  try {
    await seed(client, namespace, 4097);
    const selected = [];
    for await (const item of client.stream('Scan', { namespace }, Date.now() + 5000)) {
      if (!item.checkpoint) selected.push([item.key, item.revision]);
    }
    const form = new FormData();
    form.set('namespace', namespace);
    form.set('scope', 'selected');
    form.set('selected', JSON.stringify(selected));
    await expect(deleteBulk(session, form)).rejects.toThrow('Confirm deletion first');
    const key = selected[4096][0];
    await client.call('Set', { namespace, key, value: Buffer.from('changed') });
    form.set('confirmed', 'yes');
    const result = await deleteBulk(session, form);
    expect(result.warning).toContain('4096 confirmed deletions');
    expect((await client.call('Get', { namespace, key })).value.toString()).toBe('changed');
  } finally { client.close(); }
});
