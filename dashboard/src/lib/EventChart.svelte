<script lang="ts">
  let { rows }: { rows: { time: string; value: number }[] } = $props();
  const values = $derived(rows.toReversed());
  const scale = $derived(Math.max(...values.map((row) => Math.abs(row.value)), Number.MIN_VALUE));
  const low = $derived(Math.min(0, ...values.map((row) => row.value / scale)));
  const high = $derived(Math.max(0, ...values.map((row) => row.value / scale)));
  const range = $derived(high - low || 1);
  const number = new Intl.NumberFormat('en', { maximumSignificantDigits: 4, notation: 'compact' });
  const date = new Intl.DateTimeFormat('en', { month: 'short', day: 'numeric', timeZone: 'UTC' });
</script>

<section class="activity panel" aria-label="Event activity">
  <div class="activity-heading">
    <div><h2>Event activity</h2><p class="muted">Values across the events on this page.</p></div>
    <span class="badge">{values.length} events</span>
  </div>
  <div class="plot">
    <div class="plot-axis"><span>{number.format(high * scale)}</span><span>{number.format(low * scale)}</span></div>
    <div class="plot-area" role="img" aria-label="Event values in chronological order">
      {#each values as row, index (index)}
        {@const value = row.value / scale}
        <div class="plot-column" title={number.format(row.value)}>
          <div class="plot-bar" style:--bottom={`${(Math.min(0, value) - low) / range * 100}%`} style:--height={`${Math.abs(value) / range * 100}%`}></div>
        </div>
      {/each}
    </div>
  </div>
  <div class="plot-dates"><span>{date.format(new Date(values[0].time))}</span><span>{date.format(new Date(values[values.length - 1].time))} · UTC</span></div>
</section>
