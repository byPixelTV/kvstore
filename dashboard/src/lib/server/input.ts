import { isIP } from 'node:net';
import type { Certificates } from './client';

export class InputError extends Error {}

export function field(form: FormData, name: string): string {
  const value = form.get(name);
  return typeof value === 'string' ? value : '';
}

export function endpointHost(value: string) {
  if (value.startsWith('[') && value.endsWith(']') && isIP(value.slice(1, -1)) === 6) {
    return value.slice(1, -1);
  }
  const labels = value.replace(/\.$/, '').split('.');
  if (isIP(value) || (value.length <= 253 && labels.every((label) => /^[a-z\d_](?:[a-z\d_-]{0,61}[a-z\d_])?$/i.test(label)))) {
    return value;
  }
  throw new InputError('Enter a hostname or IP address. Enter the port separately.');
}

export function endpointPort(value: string) {
  const port = Number(value);
  if (!/^\d{1,5}$/.test(value) || port < 1 || port > 65535) {
    throw new InputError('Enter a TCP port from 1 to 65535.');
  }
  return port;
}

export function required(form: FormData, name: string) {
  const value = field(form, name);
  if (!value || /[\0\r\n]/.test(value)) throw new InputError('Enter a valid ' + name + '.');
  return value;
}

export function identifier(form: FormData, name: string) {
  const raw = required(form, name);
  if (!raw.startsWith('"')) return raw;
  try {
    const parsed = JSON.parse(raw);
    if (typeof parsed === 'string' && parsed.length && parsed.isWellFormed()) return parsed;
  } catch { /* report invalid names consistently */ }
  throw new InputError('Check the double quotes and escapes in the ' + name + '.');
}

export function decode(form: FormData) {
  const value = field(form, 'value').replace(/\r\n/g, '\n');
  switch (field(form, 'encoding')) {
    case 'text': return Buffer.from(value);
    case 'hex': return hex(value.trim());
    case 'json':
      try { JSON.parse(value); } catch { throw new InputError('Enter valid JSON.'); }
      return Buffer.from(value);
    case 'base64': {
      const clean = value.replace(/\s/g, '');
      const bytes = Buffer.from(clean, 'base64');
      if (bytes.toString('base64') !== clean) throw new InputError('Enter valid Base64 including any padding.');
      return bytes;
    }
    default: throw new InputError('Choose a value format.');
  }
}

export function hex(value: string) {
  if (value.length % 2 || /[^a-f0-9]/i.test(value)) throw new InputError('Enter pairs of hex digits.');
  return Buffer.from(value, 'hex');
}

export async function certificates(form: FormData, tls: boolean) {
  const files: Certificates = {};
  for (const name of ['ca', 'cert', 'key'] as const) {
    const file = form.get(name);
    if (!file || typeof file === 'string' || !file.name) continue;
    if (!tls || !file.size || file.size > 128 * 1024) throw new InputError('Select TLS and PEM files of up to 128 KiB each.');
    files[name] = Buffer.from(await file.arrayBuffer());
  }
  if (!!files.cert !== !!files.key) throw new InputError('Provide both the client certificate and its private key.');
  return files;
}

const units: Record<string, number> = { ns: 1e-6, us: .001, 'µs': .001, 'μs': .001, ms: 1, s: 1000, m: 60000, h: 3600000 };

export function ttl(raw: string, now = Date.now()) {
  const value = raw.trim();
  if (!value) return '0';
  if (/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$/.test(value)) {
    const ms = Date.parse(value);
    const date = new Date(value.slice(0, 10) + 'T00:00:00Z');
    if (!Number.isFinite(ms) || ms <= now || date.toISOString().slice(0, 10) !== value.slice(0, 10)) {
      throw new InputError('Choose a valid future timestamp.');
    }
    return String(ms);
  }
  let total = 0;
  const part = /(\d+(?:\.\d*)?|\.\d+)(ns|[uµμ]s|ms|s|m|h)/y;
  part.lastIndex = value.startsWith('+') ? 1 : 0;
  while (part.lastIndex < value.length) {
    const match = part.exec(value);
    if (!match) throw new InputError('Enter a TTL such as 15m or a future RFC3339 timestamp.');
    total += Number(match[1]) * units[match[2]];
  }
  if (total < 1 || total > 9223372036854) throw new InputError('Enter a duration between 1 ms and 292 years.');
  return String(now + Math.floor(total));
}

export function expiration(form: FormData) {
  const absolute = field(form, 'expires');
  const relative = field(form, 'ttl');
  if (!absolute) return ttl(relative);
  if (relative) throw new InputError('Choose either a TTL or a UTC expiration.');
  return ttl(absolute + (absolute.length === 16 ? ':00Z' : 'Z'));
}
