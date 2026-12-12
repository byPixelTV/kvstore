<script lang="ts">
  import { X } from '@lucide/svelte';
  import { onMount, type Snippet } from 'svelte';

  let { title, description, children, onclose, wide = false, locked = false }: {
    title: string; description?: string; children: Snippet; onclose: () => void; wide?: boolean; locked?: boolean;
  } = $props();
  let dialog: HTMLDialogElement;
  const heading = $props.id();

  onMount(() => {
    dialog.showModal();
    dialog.querySelector<HTMLElement>('input:not([type=hidden]):not([readonly]), textarea:not([readonly]), select')?.focus();
  });
</script>

<dialog bind:this={dialog} class:wide onclose={onclose} oncancel={event => { if (locked) event.preventDefault(); }} aria-labelledby={heading}>
  <div class="dialog-heading">
    <h2 id={heading}>{title}</h2>
    <button class="button icon-button quiet" aria-label="Close dialog" disabled={locked} onclick={() => dialog.close()}><X size={17} /></button>
  </div>
  {#if description}<p class="muted dialog-description">{description}</p>{/if}
  {@render children()}
</dialog>
