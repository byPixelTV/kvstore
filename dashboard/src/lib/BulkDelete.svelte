<script lang="ts">
  import { enhance, type SubmitFunction } from '$app/forms';
  import { untrack } from 'svelte';
  import { literal, type Row } from './records';
  import Dialog from './Dialog.svelte';

  let { namespace, selected, search, exact, picked, direct, issue, busy, save, onclose }: {
    namespace: string; selected: Row[]; search: string; exact: boolean; picked?: string[];
    direct: boolean; issue?: string; busy: boolean; save: SubmitFunction; onclose: () => void;
  } = $props();

  let scope = $state(untrack(() => picked ? 'selectedNamespaces' : selected.length ? 'selected'
    : search ? 'filtered' : namespace ? 'keys' : 'namespaces'));
  let pattern = $state('');
  let match = $state('glob');
  let confirming = $state(untrack(() => direct));
  const title = $derived(picked ? picked.length === 1 ? 'Delete namespace?' : 'Delete ' + picked.length + ' namespaces?'
    : scope === 'namespace' ? 'Delete namespace?' : scope === 'selected' ? 'Delete selected records?' : 'Delete matching records?');
</script>

{#if confirming}
  <Dialog {title} locked={busy} {onclose}>
    <form class="dialog-form" method="POST" action="?/deleteBulk" use:enhance={save}>
      <input type="hidden" name="scope" value={scope} />
      <input type="hidden" name="namespace" value={literal(namespace)} />
      {#if picked}
        <input type="hidden" name="namespaces" value={JSON.stringify(picked)} />
      {:else if scope === 'selected'}
        <input type="hidden" name="selected" value={JSON.stringify(selected.map(row => [row.key, row.revision]))} />
      {:else if scope === 'filtered'}
        <input type="hidden" name="search" value={search} />
        {#if exact}<input type="hidden" name="exact" value="1" />{/if}
      {:else if scope === 'keys' || scope === 'namespaces'}
        <input type="hidden" name="pattern" value={pattern} />
        <input type="hidden" name="match" value={match} />
      {/if}
      <p>
        {#if scope === 'namespaces'}
          All records in matching namespaces will be deleted.
        {:else if picked || scope === 'namespace'}
          All records in {(picked?.length ?? 1) > 1 ? 'the selected namespaces' : 'this namespace'} will be deleted.
        {:else if scope === 'filtered'}
          This includes results on every page.
        {/if}
        This cannot be undone.
      </p>
      {#if issue}<div class="notice error" role="alert">{issue}</div>{/if}
      <div class="dialog-actions">
        <button type="button" class="button" disabled={busy} onclick={onclose}>Cancel</button>
        <button class="button danger" name="confirmed" value="yes" disabled={busy}>{busy ? 'Deleting…' : 'Delete'}</button>
      </div>
    </form>
  </Dialog>
{:else}
  <Dialog title="Bulk delete" {onclose}>
    <form class="dialog-form" onsubmit={event => { event.preventDefault(); confirming = true; }}>
      <label>Delete scope
        <select bind:value={scope}>
          {#if selected.length}<option value="selected">Selected records ({selected.length})</option>{/if}
          {#if search}<option value="filtered">All search results for “{search}”</option>{/if}
          {#if namespace}
            <option value="keys">Matching keys in {namespace}</option>
            <option value="namespace">All records in {namespace}</option>
          {/if}
          <option value="namespaces">All records in matching namespaces</option>
        </select>
      </label>
      {#if scope === 'keys' || scope === 'namespaces'}
        <label>Match mode<select bind:value={match}><option value="glob">Wildcard</option><option value="regex">Regular expression (RE2)</option></select></label>
        <label>{scope === 'keys' ? 'Key pattern' : 'Namespace pattern'}
          <input bind:value={pattern} required placeholder={match === 'glob' ? 'cache:*' : 'cache:(dev|test)'} />
          <small class="muted">Matches the entire name, case-sensitive. {match === 'glob' ? '* matches any number of characters. ? matches one.' : ''}</small>
        </label>
      {/if}
      <div class="dialog-actions">
        <button type="button" class="button" onclick={onclose}>Cancel</button>
        <button class="button danger-outline">Delete</button>
      </div>
    </form>
  </Dialog>
{/if}
