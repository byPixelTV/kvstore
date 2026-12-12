<script lang="ts">
  import { enhance, type SubmitFunction } from '$app/forms';
  import { literal, type Outcome, type Review } from './records';
  import Dialog from './Dialog.svelte';

  let { namespace, review, report, message, issue, busy, committing, save, onclose }: {
    namespace: string; committing: boolean;
    review?: Review; report?: Outcome[]; message: string; issue?: string; busy: boolean;
    save: SubmitFunction; onclose: () => void;
  } = $props();
  let operations = $state('[\n  {"key": "example", "value": "hello", "ttl": "15m"}\n]');
  const title = $derived(report ? 'Batch results' : review ? 'Review batch' : 'Batch write');
</script>

<Dialog {title} {onclose} locked={committing} wide>
  {#if report}
    <p class="dialog-description">{message}</p>
  {:else if review}
    {@const deletes = review.items.filter(item => item.detail === 'Delete').length}
    <p class="dialog-description">{review.items.length - deletes} sets · {deletes} {deletes === 1 ? 'deletion' : 'deletions'}.</p>
    <p class="muted">Sets can overwrite records. Shards may apply independently. Check every result before retrying.</p>
  {/if}
  {#if review || report}
    <div class="operation-list">
      <table>
        <thead><tr><th>Namespace</th><th>Key</th><th>{report ? 'Result' : 'Operation'}</th></tr></thead>
        <tbody>
          {#each report ?? review?.items ?? [] as item}
            <tr><td class="mono">{literal(item.namespace)}</td><td class="mono">{literal(item.key)}</td>
              <td class:failed={'applied' in item && !item.applied}>{item.detail}</td></tr>
          {/each}
        </tbody>
      </table>
    </div>
  {/if}
  {#if report}
    <div class="dialog-actions"><button class="button primary" onclick={onclose}>Done</button></div>
  {:else}
    <form class="dialog-form" method="POST" action={review ? '?/confirm' : '?/previewBatch'} use:enhance={save}>
      {#if review}
        <input type="hidden" name="token" value={review.token} />
      {:else}
        <input type="hidden" name="namespace" value={literal(namespace)} />
        <p class="muted">Default namespace · {namespace || 'Specify a namespace in each operation'}</p>
        <label>Operations (JSON)<textarea class="mono" name="operations" rows="10" bind:value={operations} spellcheck="false" required></textarea></label>
        <small class="muted">1–128 operations, up to 192 KiB of values. Use value, hex or delete. Sets accept an optional ttl.</small>
      {/if}
      {#if issue}<div class="notice error" role="alert">{issue}</div>{/if}
      <div class="dialog-actions">
        <button type="button" class="button" disabled={committing} onclick={onclose}>Cancel</button>
        <button class="button primary" disabled={busy}>{busy ? 'Working…' : review ? 'Apply batch' : 'Review batch'}</button>
      </div>
    </form>
  {/if}
</Dialog>

<style>
  .operation-list { margin: 16px 0; overflow: auto; max-height: 38dvh; border: 1px solid var(--border); border-radius: 7px; }
  th { position: sticky; top: 0; border-top: 0; }
  .mono { white-space: pre-wrap; overflow-wrap: anywhere; }
  .failed { color: var(--red); }
  @media (max-width: 480px) {
    .operation-list :is(th, td) { padding: 9px 7px; }
  }
</style>
