<script lang="ts">
  import { X } from '@lucide/svelte';
  import { onMount, type Snippet } from 'svelte';

  let { title, description, children, onclose }: {
    title: string; description?: string; children: Snippet; onclose: () => void;
  } = $props();
  let dialog: HTMLDialogElement;
  const heading = $props.id();

  onMount(() => {
    dialog.showModal();
  });
</script>

<dialog bind:this={dialog} onclose={onclose} aria-labelledby={heading}>
  <div class="dialog-heading">
    <h2 id={heading}>{title}</h2>
    <button class="button icon-button quiet" aria-label="Close dialog" onclick={() => dialog.close()}><X size={17} /></button>
  </div>
  {#if description}<p class="muted dialog-description">{description}</p>{/if}
  {@render children()}
</dialog>
