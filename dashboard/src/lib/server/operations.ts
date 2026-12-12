import { randomUUID } from 'node:crypto';
import { RE2JS } from 're2js';
import type { Outcome, Review, Target } from '../records';
import type { Session } from './session';
import { field, hex, identifier, InputError, required, ttl } from './input';

type Check = Target & { revision: string };
type Mutation = Target & ({ delete: true } | { value: Buffer; ttl: string });
export type Pending = { token: string; expires: number; operations: Mutation[] };

function array(raw: string): unknown[] {
  try {
    const input = JSON.parse(raw);
    if (Array.isArray(input) && input.length) return input;
  } catch { /* use the same validation message */ }
  throw new InputError('Enter a nonempty JSON array.');
}

function allowed(session: Session, namespace: string) {
  const scope = session.user.namespaces;
  if (!namespace || (scope.length && !scope.includes(namespace))) {
    throw new InputError('Choose a namespace covered by your API key.');
  }
}

export function previewBatch(session: Session, form: FormData): Review {
  session.pending = undefined;
  const input = array(field(form, 'operations'));
  if (input.length > 128) throw new InputError('A batch accepts up to 128 operations.');
  let bytes = 0;
  const operations = input.map((item, i): Mutation => {
    const invalid = new InputError('Check operation ' + (i + 1) + '. Supply a key and one of value, hex or delete.');
    if (!item || typeof item !== 'object' ||
        Object.keys(item).some(k => !['namespace', 'key', 'value', 'hex', 'ttl', 'delete'].includes(k))) throw invalid;
    const op = item as Record<string, unknown>;
    const { key, namespace: ns = '', ttl: duration = '', delete: remove = false } = op;
    if (typeof key !== 'string' || !key || typeof ns !== 'string' || typeof duration !== 'string' ||
        typeof remove !== 'boolean') throw invalid;
    const namespace = ns || identifier(form, 'namespace');
    allowed(session, namespace);
    if (remove) {
      if ('value' in op || 'hex' in op || duration) throw invalid;
      return { namespace, key, delete: true };
    }
    if (('value' in op) === ('hex' in op)) throw invalid;
    const raw = 'hex' in op ? op.hex : op.value;
    if (typeof raw !== 'string') throw invalid;
    const value = 'hex' in op ? hex(raw) : Buffer.from(raw);
    bytes += value.length;
    ttl(duration);
    return { namespace, key, value, ttl: duration };
  });
  if (bytes > 192 * 1024) throw new InputError('Batch values exceed 192 KiB.');
  const pending = { token: randomUUID(), expires: Date.now() + 300_000, operations };
  session.pending = pending;
  return {
    token: pending.token,
    items: operations.map(op => ({
      namespace: op.namespace, key: op.key,
      detail: 'delete' in op ? 'Delete' : 'Set · ' + op.value.length + ' B' + (op.ttl ? ' · ' + op.ttl : '')
    }))
  };
}

function matcher(pattern: string, mode: string) {
  if (!pattern || Buffer.byteLength(pattern) > 2048 || !['glob', 'regex'].includes(mode)) {
    throw new InputError('Choose wildcard or regex and enter a pattern of up to 2048 bytes.');
  }
  try {
    const expression = mode === 'regex' ? pattern : pattern.split(/([*?])/).map(part =>
      part === '*' ? '.*' : part === '?' ? '.' : RE2JS.quote(part)).join('');
    const compiled = RE2JS.compile(expression, mode === 'glob' ? RE2JS.DOTALL : 0);
    return (value: string) => compiled.matches(value);
  } catch {
    throw new InputError('Invalid pattern. Use RE2 regular expression syntax.');
  }
}

const transactionBytes = 2 * 1024 * 1024 - 64; // reserve the request ID

// Each name occurs in both a revision check and a delete. Count Go JSON escapes
// too. The coordinator's 3 MiB limit leaves another 256 bytes per pair at 4096.
function pairBytes(namespace: string, key: string) {
  const escaped = JSON.stringify([namespace, key]).replace(/[<>&\u2028\u2029]/g, '\\u0000');
  return 48 + 2 * Buffer.byteLength(escaped);
}

export async function deleteBulk(session: Session, form: FormData) {
  if (!session.user.read) throw new InputError('Bulk deletion requires read and write permissions.');
  if (field(form, 'confirmed') !== 'yes') throw new InputError('Confirm deletion first.');
  const scope = field(form, 'scope');
  const namespace = scope === 'namespaces' || scope === 'selectedNamespaces' ? '' : identifier(form, 'namespace');
  let namespaces = [namespace];
  let matches = (_key: string) => true;
  const selection = new Map<string, string>();
  switch (scope) {
    case 'selectedNamespaces': {
      const names = array(field(form, 'namespaces'));
      if (!names.every((name): name is string => typeof name === 'string' && !!name && name.isWellFormed())) {
        throw new InputError('Select valid namespace names.');
      }
      namespaces = [...new Set(names)];
      break;
    }
    case 'namespaces':
    case 'keys': {
      const match = matcher(field(form, 'pattern'), field(form, 'match'));
      if (scope === 'namespaces') {
        namespaces = (await session.client.call('ListNamespaces')).namespaces.filter(match);
      } else matches = match;
      break;
    }
    case 'filtered': {
      const search = required(form, 'search');
      matches = form.has('exact') ? key => key === search : key => key.includes(search);
      break;
    }
    case 'selected':
      for (const pair of array(field(form, 'selected'))) {
        if (!Array.isArray(pair) || pair.length !== 2 || typeof pair[0] !== 'string' || !pair[0] ||
            !pair[0].isWellFormed() || typeof pair[1] !== 'string' || !/^[1-9]\d{0,19}$/.test(pair[1]) ||
            BigInt(pair[1]) > 0xffffffffffffffffn) throw new InputError('Select valid records.');
        selection.set(pair[0], pair[1]);
      }
      break;
    case 'namespace': break;
    default: throw new InputError('Choose a deletion scope.');
  }
  for (const name of namespaces) allowed(session, name);

  let checks: Check[] = [];
  let size = 0;
  let deleted = 0;
  let inFlight = false;
  async function flush() {
    if (!checks.length) return;
    inFlight = true;
    const { committed } = await session.client.call('Transact', {
      requestId: randomUUID(), checks,
      operations: checks.map(({ namespace, key }) => ({ namespace, key, delete: true }))
    });
    inFlight = false;
    if (!committed) throw new InputError('A record changed or expired. Refresh and try again.');
    deleted += checks.length;
    checks = [];
    size = 0;
  }

  // Read only a bounded window. Older servers return one full record per frame.
  async function collect(name: string, items: { key: string; revision: string }[]) {
    for (const { key, revision } of items) {
      if (!matches(key)) continue;
      const bytes = pairBytes(name, key);
      if (bytes > transactionBytes) throw new InputError('A single key is too large for a checked deletion.');
      if (checks.length >= 4096 || size + bytes > transactionBytes) await flush();
      size += bytes;
      checks.push({ namespace: name, key, revision });
    }
  }

  try {
    if (scope === 'selected') {
      // The visible rows already carry the exact revisions to check.
      await collect(namespace, Array.from(selection, ([key, revision]) => ({ key, revision })));
    } else {
      for (const name of namespaces) {
        const stream = session.client.stream('Scan', { namespace: name, keyRevisionsOnly: true }, Date.now() + 120_000);
        try {
          for await (const item of stream) {
            if (!item.checkpoint) await collect(name, item.keyRevisions?.length ? item.keyRevisions : [item]);
          }
        } finally { stream.cancel(); }
      }
    }
    await flush();
  } catch (error) {
    if (!deleted && !inFlight) throw error;
    const reason = inFlight ? 'The last transaction may have committed. Check the records before retrying.'
      : error instanceof InputError ? error.message : 'The scan failed. Refresh before retrying.';
    return { warning: 'Deletion stopped after ' + deleted + ' confirmed deletions. ' + reason };
  }
  return { message: deleted ? 'Deleted ' + deleted + (deleted === 1 ? ' record.' : ' records.') : 'No matching records.' };
}

export async function confirm(session: Session, form: FormData) {
  const pending = session.pending;
  if (!pending || pending.expires <= Date.now() || field(form, 'token') !== pending.token) {
    throw new InputError('Preview expired or already used. Create a fresh preview.');
  }
  session.pending = undefined;
  const now = Date.now();
  const operations = pending.operations.map(op => {
    if ('delete' in op) return op;
    const { ttl: duration, ...write } = op;
    return { ...write, expiresAtUnixMs: ttl(duration, now) };
  });
  const { results } = await session.client.call('BatchWrite', { operations });
  const report: Outcome[] = operations.map((op, index) => {
    const reply = results[index];
    const target = { namespace: op.namespace, key: op.key };
    if (!reply || reply.grpcCode) return {
      ...target, applied: false, detail: reply ? 'Failed · gRPC ' + reply.grpcCode : 'Unconfirmed'
    };
    if ('delete' in op) return { ...target, applied: reply.deleted, detail: reply.deleted ? 'Deleted' : 'Key not found' };
    return { ...target, applied: true, detail: 'Saved at revision ' + reply.revision };
  });
  return { report, message: report.filter(row => row.applied).length + ' of ' + report.length + ' operations applied.' };
}
