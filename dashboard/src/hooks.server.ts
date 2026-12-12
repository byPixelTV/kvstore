import type { Handle } from '@sveltejs/kit/hooks';

// Action responses may contain a newly issued API key.
export const handle: Handle = async ({ event, resolve }) => {
  const response = await resolve(event);
  if (event.request.method === 'POST') response.headers.set('cache-control', 'private, no-store');
  return response;
};
