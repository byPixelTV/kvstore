import { randomUUID } from 'node:crypto';
import type { Cookies } from '@sveltejs/kit';
import { Client, type Certificates } from './client';
import type { Pending } from './operations';
import { InputError } from './input';
import type { AccessKey } from '../records';

const cookie = 'kvstore_session';
const maxAge = 8 * 60 * 60;

export type Session = {
  formId: string;
  server: string;
  tls: boolean;
  user: AccessKey;
  client: Client;
  expires: number;
  pending?: Pending;
};

const sessions = new Map<string, Session>();

function remove(id: string) {
  sessions.get(id)?.client.close();
  sessions.delete(id);
}

setInterval(() => {
  for (const [id, session] of sessions) {
    if (session.expires <= Date.now()) remove(id);
    else if (session.pending && session.pending.expires <= Date.now()) session.pending = undefined;
  }
}, 60_000).unref();

export function current(cookies: Cookies) {
  const id = cookies.get(cookie);
  if (!id) return;
  const session = sessions.get(id);
  if (session && session.expires > Date.now()) return session;
  remove(id);
}

export function logout(cookies: Cookies) {
  const id = cookies.get(cookie);
  if (id) remove(id);
  cookies.delete(cookie, { path: '/' });
}

export async function connect(cookies: Cookies, secure: boolean, host: string, port: number, tls: boolean, key: string, files: Certificates) {
  const server = (host.includes(':') ? '[' + host + ']' : host) + ':' + port;
  const client = new Client(server, tls, key, files);
  try {
    const { key: user } = await client.call('GetSession');
    if (!user?.name) throw new InputError('The server returned an invalid session.');
    if (sessions.size >= 128) throw new InputError('All dashboard sessions are in use. Try again later.');
    const id = randomUUID();
    cookies.set(cookie, id, { path: '/', httpOnly: true, sameSite: 'strict', secure, maxAge });
    sessions.set(id, { formId: randomUUID(), server, tls, client, user, expires: Date.now() + maxAge * 1000 });
  } catch (error) {
    client.close();
    throw error;
  }
}
