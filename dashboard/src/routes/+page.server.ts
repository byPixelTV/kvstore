import { randomUUID } from 'node:crypto';
import { fail, redirect, type RequestEvent } from '@sveltejs/kit';
import { code, status, type Head } from '../lib/server/client';
import { certificates, decode, endpointHost, endpointPort, expiration, field, identifier, InputError, required } from '../lib/server/input';
import { confirm, deleteBulk, previewBatch } from '../lib/server/operations';
import { describe, records } from '../lib/server/records';
import { connect, current, logout, type Session } from '../lib/server/session';
import type { AccessKey, Outcome, Review, Row } from '../lib/records';
import type { Actions, PageServerLoad } from './$types';

export const load: PageServerLoad = async ({ cookies, url, setHeaders }) => {
  setHeaders({ 'cache-control': 'private, no-store' });
  const session = current(cookies);
  if (!session) return { user: null };

  const { user, client, server, tls } = session;
  const params = url.searchParams;
  const access = user.manage && (params.get('view') === 'access' || (!user.read && !user.write));
  const watch = user.read && params.get('view') === 'watch';
  const cluster = params.get('view') === 'cluster';
  let head: Head | undefined;
  const search = params.get('search') ?? '';
  const exact = params.has('exact') && !!search;
  const page = exact ? 1 : Math.max(1, Math.min(1_000_000, Number(params.get('page')) | 0));
  const limit = Math.max(25, Math.min(1000, (Number(params.get('pages')) | 0) * 25));
  let namespace = params.get('namespace') ?? '';
  let namespaces: string[] = [];
  let keys: AccessKey[] = [];
  let result: { rows: Row[]; more: boolean } = { rows: [], more: false };
  let issue = '';
  try {
    if (user.read || user.write) {
      const available = await client.call('ListNamespaces');
      namespaces = [...new Set([...available.namespaces, ...user.namespaces])].sort();
      namespace ||= namespaces[0] ?? '';
    }
    if (cluster) {
      if (user.read) head = await client.call('Head', { useVectorCursor: true });
    } else if (access) {
      keys = (await client.call('ListAccessKeys')).keys;
    } else if (namespace && user.read && !watch) {
      result = await records(client, namespace, search, exact, page, limit);
    }
  } catch (error) {
    if (code(error) === status.UNAUTHENTICATED) {
      logout(cookies);
      return { user: null, issue: 'Session expired or API key revoked. Sign in again.' };
    }
    issue = code(error) === status.PERMISSION_DENIED ? 'Your key does not grant access to this namespace.'
      : 'Could not load data from KVStore. Check the connection or try an exact key lookup.';
  }
  return { user, formId: session.formId, server, tls, namespaces, namespace, access: access && !cluster,
    cluster, head, watch, keys, search, exact, page, limit, issue, ...result };
};

type Result = { message?: string; warning?: string; namespace?: string; record?: Row; secret?: string; review?: Review; report?: Outcome[] };

function authorized(grant: 'read' | 'write' | 'manage', action: (session: Session, form: FormData) => Promise<Result>) {
  return async ({ cookies, request }: RequestEvent) => {
    const session = current(cookies);
    if (!session) redirect(303, '/');
    if (!session.user[grant]) return fail(403, { error: 'Your key lacks the required permission.' });
    try {
      const form = await request.formData();
      // Another tab can replace the cookie by signing into a different server.
      if (field(form, 'formId') !== session.formId) {
        return fail(409, { error: 'Your connection changed. Reload this tab before continuing.' });
      }
      return await action(session, form);
    } catch (error) {
      if (error instanceof InputError) return fail(400, { error: error.message });
      switch (code(error)) {
        case status.UNAUTHENTICATED:
          logout(cookies);
          redirect(303, '/');
        case status.PERMISSION_DENIED: return fail(403, { error: 'Access denied for this namespace or operation.' });
        case status.ALREADY_EXISTS: return fail(409, { error: 'That API key name is already in use.' });
        case status.INVALID_ARGUMENT: return fail(400, { error: 'KVStore rejected the input. Check names and permissions.' });
        case status.RESOURCE_EXHAUSTED: return fail(413, { error: 'The request exceeds a KVStore limit.' });
        default: return fail(502, { error: 'KVStore did not confirm the action. Refresh before trying again.' });
      }
    }
  };
}

function mutate(remove: boolean) {
  return authorized('write', async ({ client, user }, form) => {
    const namespace = identifier(form, 'namespace');
    const key = identifier(form, 'key');
    const revision = field(form, 'revision');
    const change = remove ? { delete: true } : { value: decode(form), expiresAtUnixMs: expiration(form) };
    if (!user.read || (!remove && form.get('overwrite') === 'yes')) {
      if (remove) {
        const { deleted } = await client.call('Delete', { namespace, key });
        return { namespace, message: deleted ? 'Record deleted.' : 'Key not found.' };
      }
      const { revision } = await client.call('Set', { namespace, key, ...change });
      return { namespace, message: 'Saved at revision ' + revision + '.' };
    }
    if (!/^\d{1,20}$/.test(revision) || (remove && revision === '0')) {
      throw new InputError('Reload the record before editing.');
    }
    const { committed } = await client.call('Transact', {
      requestId: randomUUID(),
      checks: [{ namespace, key, revision }],
      operations: [{ namespace, key, ...change }]
    });
    if (!committed) throw new InputError(revision === '0'
      ? 'This key already exists. Open the existing record to edit it.'
      : 'The record changed or expired. Refresh before trying again.');
    return { namespace, message: remove ? 'Record deleted.' : 'Record saved.' };
  });
}

export const actions = {
  login: async ({ request, cookies, url }) => {
    if (current(cookies)) redirect(303, '/');
    const form = await request.formData();
    const connection = { host: field(form, 'host').trim(), port: field(form, 'port').trim(), tls: field(form, 'tls') };
    try {
      const apiKey = required(form, 'apiKey').trim();
      if (!/^[!-~]{1,4000}$/.test(apiKey)) throw new InputError('Enter a valid API key.');
      if (!['on', 'off'].includes(connection.tls)) throw new InputError('Choose an encryption mode.');
      await connect(cookies, url.protocol === 'https:', endpointHost(connection.host),
        endpointPort(connection.port), connection.tls === 'on', apiKey, await certificates(form, connection.tls === 'on'));
    } catch (error) {
      if (error instanceof InputError) return fail(400, { connection, error: error.message });
      if (code(error) === status.UNAUTHENTICATED) return fail(401, { connection, error: 'That API key was rejected.' });
      return fail(502, { connection, error: 'Cannot connect. Check the address, TLS setting and KVStore console support.' });
    }
    redirect(303, '/');
  },
  logout: ({ cookies }) => {
    logout(cookies);
    redirect(303, '/');
  },
  inspect: authorized('read', async ({ client }, form) => {
    const namespace = identifier(form, 'namespace');
    const key = identifier(form, 'key');
    const entry = await client.call('Get', { namespace, key });
    if (!entry.found) throw new InputError('This record no longer exists.');
    return { record: describe(key, entry, true) };
  }),
  save: mutate(false),
  delete: mutate(true),
  deleteBulk: authorized('write', deleteBulk),
  previewBatch: authorized('write', async (session, form) => ({ review: previewBatch(session, form) })),
  confirm: authorized('write', confirm),
  createAccess: authorized('manage', async ({ client }, form) => {
    const name = required(form, 'name').trim();
    const scope = field(form, 'namespaces');
    let namespaces: string[];
    if (scope.trimStart().startsWith('[')) {
      try { namespaces = JSON.parse(scope); } catch { throw new InputError('Enter a JSON array of namespaces.'); }
      if (!Array.isArray(namespaces) || namespaces.some(n => typeof n !== 'string' || !n)) {
        throw new InputError('Enter a JSON array of nonempty namespace names.');
      }
    } else {
      namespaces = scope.split(/\r?\n/).filter(Boolean);
      if (namespaces.some(ns => ns !== ns.trim())) throw new InputError('Remove spaces at the start or end of namespace names.');
    }
    if (new Set(namespaces).size !== namespaces.length) throw new InputError('Remove duplicate namespaces.');
    const read = form.has('read'), write = form.has('write'), manage = form.has('manage');
    if (!read && !write && !manage) throw new InputError('Choose at least one permission.');
    return client.call('CreateAccessKey', { key: { name, namespaces, read, write, manage } });
  }),
  revoke: authorized('manage', async ({ client, user }, form) => {
    const name = required(form, 'name');
    if (name === user.name && field(form, 'confirmation') !== name) throw new InputError('Type the current key name to revoke it.');
    await client.call('RevokeAccessKey', { name });
    return { message: 'API key revoked.' };
  })
} satisfies Actions;
