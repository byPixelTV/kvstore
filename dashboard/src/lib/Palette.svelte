<script lang="ts">
  import { tick } from 'svelte';
  import { CornerDownLeft } from '@lucide/svelte';
  import { literal, type AccessKey, type Row } from './records';
  import Dialog from './Dialog.svelte';

  let { user, initial, namespaces, rows, keys, onclose, run }: {
    user: AccessKey; initial: string; namespaces: string[]; rows: Row[]; keys: AccessKey[];
    onclose: () => void; run: (word: string, arg: string) => void;
  } = $props();

  const commands = $derived([
    ['use', 'Open a namespace', 'N', user.read || user.write],
    ['get', 'Get a key', 'G', user.read],
    ['set', 'Set a value', 'S', user.write],
    ['delete', 'Delete a key', 'D', user.write],
    ['bulk', 'Delete multiple records', '', user.read && user.write],
    ['watch', 'Watch a namespace or key', 'W', user.read],
    ['stop', 'Stop watching', 'X', user.read],
    ['batch', 'Apply a JSON batch', 'B', user.write],
    ['head', 'Cluster status', '3', true],
    ['keys', 'Access keys', '4', user.manage],
    ['create-key', 'Issue an API key', 'C', user.manage],
    ['revoke-key', 'Revoke an API key', 'D', user.manage],
    ['refresh', 'Refresh current view', 'R', true],
    ['quit', 'Sign out', 'Q', true]
  ].filter(([, , , allowed]) => allowed).map(([name, description, shortcut]) =>
    ({ name: String(name), description: String(description), shortcut: String(shortcut) })));

  let input: HTMLInputElement;
  let value = $state('');
  let problem = $state('');
  let index = $state(-1);
  let completions = $state<string[]>([]);
  $effect(() => { value = initial; });

  function candidates(raw: string) {
    const [word, ...rest] = raw.trimStart().split(' ');
    if (!rest.length) return commands.filter(c => c.name.startsWith(word.toLowerCase()));
    const arg = rest.join(' ');
    const names = word === 'use' ? namespaces : word === 'revoke-key' ? keys.map(k => k.name)
      : ['get','set','delete','watch'].includes(word) ? rows.map(row => row.key) : [];
    return names.map(name => ({
      name: word + ' ' + literal(name),
      description: '', shortcut: ''
    })).filter(c => c.name.startsWith(word + ' ' + arg));
  }
  const options = $derived(candidates(value));

  async function fill(next: string) {
    value = next;
    problem = '';
    await tick();
    input.focus();
    input.setSelectionRange(value.length, value.length);
  }

  function complete(event: KeyboardEvent) {
    if (!['Tab','ArrowDown','ArrowUp'].includes(event.key)) return;
    if (!completions.length && !options.length) return;
    event.preventDefault();
    if (['get','use','set','delete','watch','revoke-key'].includes(value) && !completions.length) {
      fill(value + ' ');
      return;
    }
    if (!completions.length) completions = options.map(c => c.name);
    const reverse = event.shiftKey || event.key === 'ArrowUp';
    index = index < 0 ? (reverse ? completions.length - 1 : 0)
      : (index + (reverse ? -1 : 1) + completions.length) % completions.length;
    fill(completions[index]);
  }

  function submit(raw: string) {
    const [word, ...rest] = raw.trimStart().split(' ');
    if (!commands.some(c => c.name === word)) {
      problem = 'Choose a listed command or press Tab to complete.';
      return;
    }
    let arg = rest.join(' ');
    if (arg.startsWith('"')) {
      try { arg = JSON.parse(arg); }
      catch { problem = 'Check the quotes and escapes in the name.'; return; }
    }
    if (!arg && ['get','use','delete'].includes(word)) {
      completions = [];
      index = -1;
      fill(word + ' ');
      return;
    }
    if (word === 'use' && user.namespaces.length && !user.namespaces.includes(arg)) {
      problem = 'Your key does not cover that namespace.';
      return;
    }
    if (word === 'revoke-key' && arg && !keys.some(k => k.name === arg)) {
      problem = 'Open Access keys and select a listed key.';
      return;
    }
    run(word, arg);
  }
</script>

<Dialog title="Commands" {onclose}>
  <form class="dialog-form" onsubmit={event => { event.preventDefault(); submit(value); }}>
    <div class="command-line">
      <input bind:this={input} bind:value aria-label="Command" placeholder="Type a command…" spellcheck="false"
        oninput={() => { index = -1; completions = []; problem = ''; }} onkeydown={complete} />
      <button class="button" aria-label="Run command"><CornerDownLeft size={16} /></button>
    </div>
    {#if problem}<p class="notice error" role="alert">{problem}</p>{/if}
    <div class="command-list">
      {#each options as option}
        <button type="button" class="button quiet" onclick={() => submit(option.name)}>
          <span class="mono">{option.name}</span><span class="muted">{option.description}</span>
          {#if option.shortcut}<kbd>{option.shortcut}</kbd>{/if}
        </button>
      {/each}
    </div>
    <small class="muted">Tab completes commands and names. ↑ ↓ cycle matches. Esc closes.</small>
  </form>
</Dialog>

<style>
  .command-line { display: flex; gap: 8px; }
  .command-list { max-height: 45dvh; overflow-y: auto; }
  .command-list button { width: 100%; justify-content: start; white-space: pre-wrap; text-align: left; overflow-wrap: anywhere; }
  .command-list .muted { font-weight: 400; }
  kbd { margin-left: auto; }
</style>
