<script lang="ts">
  import { untrack } from 'svelte';
  import type { Row } from './records';

  let { record, writable, showPreview = false }: { record?: Row; writable: boolean; showPreview?: boolean } = $props();
  let encoding = $state<string>(untrack(() => record?.encoding ?? 'text'));
  let value = $state(untrack(() => record?.preview ?? ''));
  let relative = $state(false);
  let view = $state(untrack(() => showPreview ? 1 : -1));
  const views = ['Text', 'JSON', 'Hex'];

  function display() {
    try {
      let bytes: Uint8Array;
      if (encoding === 'base64') bytes = Uint8Array.from(atob(value), c => c.charCodeAt(0));
      else if (encoding === 'hex') {
        if (value.length % 2 || /[^\da-f]/i.test(value)) return 'Invalid hex bytes.';
        bytes = Uint8Array.from(value.match(/../g) ?? [], h => parseInt(h, 16));
      } else bytes = new TextEncoder().encode(value);
      if (view === 2) {
        const lines = [];
        for (let i = 0; i < bytes.length; i += 16) {
          const line = Array.from(bytes.subarray(i, i + 16));
          lines.push(i.toString(16).padStart(8, '0') + '  ' +
            line.map(n => n.toString(16).padStart(2, '0')).join(' ').padEnd(47) + '  ' +
            line.map(n => n >= 32 && n < 127 ? String.fromCharCode(n) : '.').join(''));
        }
        return lines.join('\n');
      }
      const text = new TextDecoder().decode(bytes);
      if (view === 0) return text;
      // Indent the original tokens to preserve large integers and duplicate object keys.
      JSON.parse(text);
      let depth = 0;
      const newline = () => '\n' + '  '.repeat(Math.min(depth, 40));
      return text.replace(/"(?:\\.|[^"\\])*"|\s+|[{}[\],:]/g, token => {
        if (token.startsWith('"')) return token;
        if (token === '{' || token === '[') { depth++; return token + newline(); }
        if (token === '}' || token === ']') { depth--; return newline() + token; }
        return token === ',' ? ',' + newline() : token === ':' ? ': ' : '';
      });
    } catch { return 'This value is not valid ' + (view === 1 ? 'JSON' : encoding) + '.'; }
  }

  export function cycle() { view = (view + 1) % views.length; }
</script>

{#if writable}
  <label>Format
    <select name="encoding" bind:value={encoding}>
      <option value="text">Text</option><option value="json">JSON</option>
      <option value="hex">Hex</option><option value="base64">Base64</option>
    </select>
    <small class="muted">Choose how to interpret the input. Preview preserves the original bytes.</small>
  </label>
{/if}
{#if record}
  <div class="tabs formats">
    <button class:active={view === -1} type="button" onclick={() => view = -1}>{writable ? 'Input' : 'Raw · ' + encoding}</button>
    {#each views as label, i}
      <button type="button" class:active={view === i} onclick={() => view = i}>{label}</button>
    {/each}
  </div>
{/if}
<label hidden={view !== -1}>Value<textarea rows="7" class="mono" name="value" spellcheck="false" readonly={!writable} bind:value></textarea></label>
{#if view !== -1}<pre class="mono">{display() || '(empty value)'}</pre>{/if}
{#if writable}
  <label class="check"><input type="checkbox" bind:checked={relative} />Use a TTL or RFC3339 timestamp</label>
{/if}
{#if relative}
  <label>TTL<input name="ttl" placeholder="15m or 2035-01-02T15:04:05Z" required /></label>
{:else}
  <label>Expires (UTC)<input type="datetime-local" step="0.001" name="expires" readonly={!writable} value={record?.expires ?? ''} />
    {#if writable}<small class="muted">Leave empty to keep the record indefinitely.</small>{/if}
  </label>
{/if}

<style>
  .formats { margin: 0; flex-wrap: wrap; }
  .formats button { padding: 6px 9px; color: var(--muted); background: transparent; border: 0; border-radius: 6px; font-size: 13px; }
  .formats button.active { background: var(--surface); color: var(--foreground); }
  pre { margin: 0; max-height: 36dvh; min-width: 0; padding: 12px; line-height: 1.5; background: var(--input); border-radius: 7px; overflow: auto; }
</style>
