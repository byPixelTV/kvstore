import adapter from '@sveltejs/adapter-node';
import { sveltekit } from '@sveltejs/kit/vite';
import { defineConfig } from 'vite';
import { readFileSync } from 'node:fs';

export default defineConfig({
  define: { __KVSTORE_VERSION__: JSON.stringify(readFileSync('../VERSION', 'utf8').trim()) },
  plugins: [sveltekit({ adapter: adapter() })]
});
