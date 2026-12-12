import type { Row } from '../records';
import type { Client } from './client';

type Entry = { value: Buffer; revision: string; expiresAtUnixMs: string };

// Textarea and HTML form normalization would otherwise change CR and NUL bytes.
export function describe(key: string, entry: Entry, full = false): Row {
  const { value, revision, expiresAtUnixMs } = entry;
  const sample = full ? value : value.subarray(0, 100);
  const text = new TextDecoder('utf-8', { ignoreBOM: true }).decode(sample, { stream: sample.length < value.length });
  const binary = /[\x00-\x08\x0b-\x1f]/.test(text) || (text.includes('\ufffd') && !Buffer.from(text).equals(sample));
  const preview = binary ? sample.toString('base64') : text;
  const expires = new Date(Number(expiresAtUnixMs));
  return {
    key, revision, size: value.length,
    expires: expiresAtUnixMs === '0' ? '' : Number.isFinite(+expires) ? expires.toISOString().slice(0, -1) : expiresAtUnixMs,
    encoding: binary ? 'base64' : 'text',
    preview: sample.length === value.length ? preview : preview + '…'
  };
}

export async function records(client: Client, namespace: string, search: string, exact: boolean, page: number, limit: number) {
  if (exact && search) {
    const entry = await client.call('Get', { namespace, key: search });
    return { rows: entry.found ? [describe(search, entry)] : [], more: false };
  }
  const rows: Row[] = [];
  const pageSize = 25;
  let skip = (page - 1) * pageSize;
  const stream = client.stream('Scan', { namespace }, Date.now() + 12_000);
  try {
    for await (const item of stream) {
      if (item.checkpoint || !item.key.includes(search)) continue;
      if (skip-- > 0) continue;
      if (rows.length === limit) return { rows, more: true };
      rows.push(describe(item.key, item));
    }
    return { rows, more: false };
  } finally {
    stream.cancel();
  }
}
