import { realpathSync } from 'node:fs';

const tasks = {
  dev: [['vite', 'dev']],
  check: [['svelte-kit', 'sync'], ['svelte-check', '--tsconfig', './tsconfig.json']],
  build: [['vite', 'build']]
} satisfies Record<string, string[][]>;

const [task, ...args] = process.argv.slice(2);
if (task !== 'dev' && task !== 'check' && task !== 'build') throw new Error('Expected dev, check, or build.');

// SvelteKit generates route types relative to the real path. Use that same
// directory for each tool when the repository is reached through a drive alias.
const cwd = realpathSync(import.meta.dirname);
for (const command of tasks[task]) {
  const child = Bun.spawn([process.execPath, '--bun', ...command, ...args], {
    cwd, stdin: 'inherit', stdout: 'inherit', stderr: 'inherit'
  });
  const code = await child.exited;
  if (code !== 0) process.exit(code);
}
