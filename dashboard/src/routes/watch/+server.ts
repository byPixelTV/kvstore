import { error } from '@sveltejs/kit';
import { current } from '../../lib/server/session';
import { describe } from '../../lib/server/records';
import type { RequestHandler } from './$types';

export const GET: RequestHandler = async ({ cookies, url }) => {
  const session = current(cookies);
  if (!session?.user.read) error(403, 'Read permission required.');
  const namespace = url.searchParams.get('namespace');
  if (!namespace) error(400, 'Namespace required.');
  const { client, expires } = session;
  const { cursor, revision } = await client.call('Head', { useVectorCursor: true });
  const watch = client.stream('Watch', {
    namespace, key: url.searchParams.get('key') ?? '', cursor, afterRevision: revision
  }, expires);
  const encoder = new TextEncoder();
  let closed = false;
  let heartbeat: NodeJS.Timeout;
  const body = new ReadableStream({
    start(controller) {
      controller.enqueue(encoder.encode(': connected\n\n'));
      heartbeat = setInterval(() => controller.enqueue(encoder.encode(': keepalive\n\n')), 15_000);
      watch.on('data', item => {
        if (closed || item.checkpoint) return;
        const row = { ...describe(item.key, item), deleted: item.deleted };
        controller.enqueue(encoder.encode('data: ' + JSON.stringify(row) + '\n\n'));
        if ((controller.desiredSize ?? 0) <= 0) watch.pause();
      });
      watch.on('error', () => watch.destroy());
      watch.once('close', () => {
        clearInterval(heartbeat);
        if (!closed) controller.close();
        closed = true;
      });
    },
    pull() { watch.resume(); },
    cancel() {
      closed = true;
      clearInterval(heartbeat);
      watch.cancel();
    }
  });
  return new Response(body, {
    headers: { 'content-type': 'text/event-stream', 'cache-control': 'private, no-store', 'x-accel-buffering': 'no' }
  });
};
