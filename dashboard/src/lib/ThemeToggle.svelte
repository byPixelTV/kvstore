<script lang="ts">
  import { Moon, Sun } from '@lucide/svelte';
  import { onMount } from 'svelte';

  let light = $state(false);
  const label = $derived(light ? 'Switch to dark mode' : 'Switch to light mode');

  onMount(() => {
    light = document.documentElement.dataset.theme === 'light';
  });

  function toggle() {
    light = !light;
    const theme = light ? 'light' : 'dark';
    document.documentElement.dataset.theme = theme;
    try {
      localStorage.setItem('kvstore-theme', theme);
    } catch {
      // The switch still works for the current page.
    }
  }
</script>

<button type="button" class="button quiet icon-button" aria-label={label} title={label} onclick={toggle}>
  {#if light}<Moon size={17} />{:else}<Sun size={17} />{/if}
</button>
