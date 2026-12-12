<script lang="ts">
  import { Activity, Radio } from '@lucide/svelte';
  import { untrack } from 'svelte';
  import { literal, type Row } from './records';

  let { namespace, initial, running = $bindable(true) }: { namespace: string; initial: string; running: boolean } = $props();
  let changes = $state<(Row & { deleted: boolean })[]>([]);
  let key = $state(untrack(() => literal(initial)));
  let filter = $state(untrack(() => initial));
  let total = $state(0);
  let status = $state('Connecting…');
  let problem = $state('');

  function apply() {
    try {
      filter = key.startsWith('"') ? JSON.parse(key) : key;
      problem = '';
      running = true;
    } catch { problem = 'Check the quotes and escapes in the key.'; }
  }

  $effect(() => {
    if (!running) {
      if (untrack(() => status) !== 'Disconnected') status = 'Stopped';
      return;
    }
    changes = [];
    total = 0;
    status = 'Connecting…';
    const source = new EventSource('/watch?' + new URLSearchParams({ namespace, key: filter }));
    source.onopen = () => status = 'Live';
    source.onmessage = event => {
      changes.unshift(JSON.parse(event.data));
      if (changes.length > 500) changes.pop();
      total++;
    };
    source.onerror = () => {
      source.close();
      running = false;
      status = 'Disconnected';
    };
    return () => source.close();
  });
</script>

<section class="panel">
  <div class="panel-heading">
    <div><h2>Live changes</h2><p class="muted">{literal(namespace)}{filter ? ' / ' + literal(filter) : ''} · {total} changes · Latest 500 shown</p></div>
    <span class="badge"><Radio size={15} />{status}</span>
  </div>
  <form class="filters" onsubmit={event => {
    event.preventDefault();
    apply();
  }}>
    <input aria-label="Watch exact key" placeholder="All keys or enter an exact key" bind:value={key} />
    <button class="button" disabled={running && key === literal(filter)}>{running ? 'Apply' : 'Reconnect'}</button>
    {#if running}
      <button class="button" type="button" onclick={() => { running = false; status = 'Stopped'; }}>Stop</button>
    {/if}
  </form>
  {#if problem}<p class="notice error" role="alert">{problem}</p>{/if}
  {#if changes.length}
    <div class="table-scroll"><table>
      <thead><tr><th>Operation</th><th>Key</th><th>Value preview</th><th>Revision</th></tr></thead>
      <tbody>
        {#each changes as row (row)}
          <tr><td><span class="badge">{row.deleted ? 'Delete' : 'Set'}</span></td>
            <td class="mono clip" title={literal(row.key)}>{literal(row.key)}</td><td class="mono clip" title={row.preview}>{row.deleted ? '—' : row.preview}</td>
            <td class="mono">{row.revision}</td></tr>
        {/each}
      </tbody>
    </table></div>
  {:else}
    <div class="empty-state"><Activity size={25} /><h3>{running ? 'Waiting for changes' : 'Watch stopped'}</h3>
      <p class="muted">{filter ? 'Watching key ' + filter : 'All keys in ' + namespace}</p>
    </div>
  {/if}
</section>
