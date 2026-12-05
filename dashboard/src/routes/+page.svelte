<script lang="ts">
  import { enhance, type SubmitFunction } from '$app/forms';
  import { goto } from '$app/navigation';
  import { page } from '$app/state';
  import { Activity, ArrowDown, ArrowLeft, ArrowRight, ChartNoAxesColumn, ChevronRight, CircleAlert,
    CircleCheck, Database, Flame, KeyRound, ListFilter, LogOut, PanelLeft, Pencil, Plus, Search, ShieldCheck,
    Table2, Trash2, TriangleAlert } from '@lucide/svelte';
  import Dialog from '../lib/Dialog.svelte';
  import EventChart from '../lib/EventChart.svelte';
  import ThemeToggle from '../lib/ThemeToggle.svelte';
  import type { ActionData, PageData } from './$types';

  let { data, form }: { data: PageData; form: ActionData } = $props();
  type Entry = { entity_id: string; score: number };
  type EventRow = { timestamp: string; time: string; value: number; tags: Record<string, string> };
  type Mode = 'newMetric' | 'addEvent' | 'editEvent' | 'deleteEvent' | 'deleteMatching' | 'setScore' | 'deleteScore' | 'bulkReset';
  let mode = $state<Mode | null>(null);
  let selectedEvent = $state<EventRow>();
  let selectedScore = $state<Entry>();
  let metricSearch = $state('');
  let sidebarOpen = $state(false);
  let busy = $state(false);
  let matchMode = $state('glob');
  let pattern = $state('');
  let legacyTag = $state('');
  type Preview = NonNullable<Extract<NonNullable<ActionData>, { preview?: unknown }>['preview']>;
  type BulkPreview = NonNullable<Extract<NonNullable<ActionData>, { bulkPreview?: unknown }>['bulkPreview']>;
  let retainedPreview = $state<Preview>();
  let retainedBulkPreview = $state<BulkPreview>();
  let message = $derived(form && 'message' in form ? form.message : undefined);
  let connection = $derived(form && 'connection' in form ? form.connection : undefined);
  let issue = $derived(form && 'error' in form ? form.error : undefined);
  let unmappedEvents = $derived(form && 'unmappedEvents' in form ? form.unmappedEvents : undefined);
  let newPreview = $derived(form && 'preview' in form ? form.preview : undefined);
  let preview = $derived(retainedPreview ?? newPreview);
  let bulkPreview = $derived(retainedBulkPreview ?? (form && 'bulkPreview' in form ? form.bulkPreview : undefined));
  let bulkReport = $derived(form && 'bulkReport' in form ? form.bulkReport : undefined);
  let eventRows = $derived((data.tab === 'events' ? data.rows : []) as EventRow[]);
  let scores = $derived((data.tab === 'leaderboard' ? data.rows : []) as Entry[]);
  let visibleMetrics = $derived(data.metrics?.filter((metric) => metric.toLowerCase().includes(metricSearch.toLowerCase())) ?? []);
  let filtered = $derived(Boolean(data.inputs && Object.values(data.inputs).some(Boolean)));
  const valueFormat = new Intl.NumberFormat('en', { maximumSignificantDigits: 17 });
  const timeFormat = new Intl.DateTimeFormat('en', { dateStyle: 'medium', timeStyle: 'medium', timeZone: 'UTC' });

  function urlFor(next: Record<string, string | number | undefined>, preserve = false) {
    const url = new URLSearchParams(preserve ? page.url.search : '');
    for (const [key, value] of Object.entries(next)) {
      if (value) url.set(key, String(value));
      else url.delete(key);
    }
    return url.size ? `/?${url}` : '/';
  }

  function actionFor(action: string) {
    const search = new URLSearchParams(page.url.search);
    for (const key of Array.from(search.keys())) {
      if (key.startsWith('/')) search.delete(key);
    }
    return `?/${action}${search.size ? `&${search}` : ''}`;
  }

  function open(next: Mode, row?: EventRow | Entry) {
    form = null;
    legacyTag = '';
    selectedEvent = row && 'timestamp' in row ? row : undefined;
    selectedScore = row && 'entity_id' in row ? row : undefined;
    mode = next;
  }

  const save: SubmitFunction = ({ action, formData, cancel }) => {
    if (busy) {
      cancel();
      return;
    }
    busy = true;
    return async ({ result, update }) => {
      try {
        if (result.type === 'failure' && action.searchParams.has('/confirm')) {
          retainedPreview = preview;
          retainedBulkPreview = bulkPreview;
        }
        if (result.type === 'success') {
          retainedPreview = undefined;
          retainedBulkPreview = undefined;
        }
        await update({ reset: false });
        if (result.type === 'success') {
          if (mode === 'newMetric') {
            const metric = String(formData.get('metric') ?? '').trim();
            await goto(urlFor({ metric }), { invalidateAll: true });
          }
          if (!action.searchParams.has('/preview') || mode === 'deleteMatching') mode = null;
        }
      } finally {
        busy = false;
      }
    };
  };

  function closePreview() {
    retainedPreview = undefined;
    retainedBulkPreview = undefined;
    form = null;
  }
</script>

<svelte:head>
  <title>{data.metric ? `${data.metric} · ` : ''}FlameDB Dashboard</title>
  <meta name="description" content="Browse and manage FlameDB metrics, events, and leaderboards." />
</svelte:head>

{#if !data.user}
  <div class="login-layout">
    <section class="login-aside">
      <a class="brand" href="/"><span class="brand-icon"><Flame size={20} /></span><span>FlameDB<small>Management console</small></span></a>
      <div class="login-intro">
        <div class="login-art" aria-hidden="true">
          <div class="art-panel art-panel-back"></div>
          <div class="art-panel art-panel-front">
            <Activity size={21} />
            <div class="art-bars">{#each [23, 36, 27, 49, 42, 63, 54, 75, 58, 84, 70, 93] as bar}<i style:--bar={bar + '%'}></i>{/each}</div>
          </div>
        </div>
        <h1>FlameDB console</h1>
        <p>Browse events, manage leaderboards, and maintain your metrics from one workspace.</p>
      </div>
    </section>
    <main class="login-main">
      <div class="login-theme"><ThemeToggle /></div>
      <form class="login-form" method="POST" action="?/login" autocomplete="off" use:enhance={save}>
        <span class="login-key"><KeyRound size={22} strokeWidth={1.7} /></span>
        <h2>Connect to FlameDB</h2>
        <p class="muted">Enter the connection details and API key for your FlameDB server.</p>
        <div class="login-endpoint">
          <label>Server address
            <input name="host" value={connection?.host ?? ''} maxlength="253" placeholder="e.g. 127.0.0.1" autocapitalize="off" spellcheck="false" required />
          </label>
          <label>TCP port
            <input name="port" value={connection?.port ?? ''} inputmode="numeric" pattern={'[0-9]{1,5}'} maxlength="5" placeholder="e.g. 7777" required />
          </label>
        </div>
        <label class="login-transport">Encryption
          <select name="tls" value={connection?.tls ?? ''} required>
            <option value="" disabled>Select encryption</option>
            <option value="on">TLS</option>
            <option value="off">No TLS</option>
          </select>
        </label>
        <label for="api-key">API key</label>
        <input id="api-key" name="apiKey" type="password" maxlength="4000" placeholder="Enter your API key" required />
        {#if issue}<div class="notice error" role="alert"><CircleAlert size={16} />{issue}</div>{/if}
        <button class="button primary connect" disabled={busy}>{busy ? 'Connecting…' : 'Connect'} <ArrowRight size={17} /></button>
        <p class="login-note"><ShieldCheck size={16} /> Your API key determines your access.</p>
      </form>
    </main>
  </div>
{:else}
  <div class="workspace">
    <aside class:sidebar-open={sidebarOpen} class="sidebar">
      <a class="brand" href="/"><span class="brand-icon"><Flame size={20} /></span><span>FlameDB<small>Management console</small></span></a>
      <div class="sidebar-body">
        <div class="sidebar-label"><span>Metrics</span>{#if data.user.canWrite}<button class="button quiet icon-button" aria-label="New metric" title="New metric" onclick={() => open('newMetric')}><Plus size={16} /></button>{/if}</div>
        <label class="metric-search"><Search size={16} /><input type="search" bind:value={metricSearch} placeholder="Find a metric…" aria-label="Find a metric" /></label>
        {#if data.user.canWrite}
          <button class="button danger-outline sidebar-bulk" onclick={() => open('bulkReset')}><Trash2 size={15} /> Bulk reset</button>
        {/if}
        <nav class="metric-nav" aria-label="Metrics">
          {#each visibleMetrics as metric (metric)}
            <a class:current={data.metric === metric} aria-current={data.metric === metric ? 'page' : undefined} href={urlFor({ metric })} onclick={() => sidebarOpen = false}><Activity size={16} /><span>{metric}</span></a>
          {:else}
            <p class="muted">{metricSearch ? 'No matching metrics' : 'No metrics yet'}</p>
          {/each}
        </nav>
      </div>
      <div class="sidebar-footer">
        <span class="server-icon"><Database size={16} /></span>
        <span><strong>FlameDB server</strong><small>{data.server}</small></span>
      </div>
    </aside>

    <div class="workspace-main">
      <header class="topbar">
        <div class="breadcrumbs"><button class="button quiet mobile-menu icon-button" aria-label="Toggle metrics sidebar" aria-expanded={sidebarOpen} onclick={() => sidebarOpen = !sidebarOpen}><PanelLeft size={18} /></button><a href="/">Metrics</a>{#if data.metric}<ChevronRight size={14} /><span>{data.metric}</span>{/if}</div>
        <div class="account">
          <span class="badge access"><ShieldCheck size={14} />{data.user.canWrite ? 'Read / write' : 'Read only'}</span>
          <span class="account-name" title={data.user.name}>{data.user.name}</span>
          <ThemeToggle />
          <form method="POST" action={actionFor('logout')}><button class="button quiet icon-button" title="Sign out" aria-label="Sign out"><LogOut size={17} /></button></form>
        </div>
      </header>

      <main class="content">
        {#if message}<div class="notice success" role="status"><CircleCheck size={17} />{message}</div>{/if}
        {#if unmappedEvents}
          <div class="notice error" role="status"><CircleAlert size={17} />Could not determine the leaderboard contribution for {valueFormat.format(unmappedEvents)} older {unmappedEvents === 1 ? 'event' : 'events'}.</div>
        {/if}
        {#if bulkReport}
          <div class="notice" class:error={bulkReport.unconfirmed.length > 0} role="status">
            {#if bulkReport.unconfirmed.length}<CircleAlert size={17} />{:else}<CircleCheck size={17} />{/if}
            <div>
              <p>FlameDB confirmed {valueFormat.format(bulkReport.confirmed)} metric resets and reported {valueFormat.format(bulkReport.events)} deleted events and {valueFormat.format(bulkReport.leaderboard_entries)} deleted leaderboard entries.</p>
              {#if bulkReport.unconfirmed.length}
                <details>
                  <summary>{valueFormat.format(bulkReport.unconfirmed.length)} unconfirmed. Check these metrics before retrying.</summary>
                  <ul class="bulk-unconfirmed">{#each bulkReport.unconfirmed as metric (metric)}<li class="mono">{metric}</li>{/each}</ul>
                </details>
              {/if}
            </div>
          </div>
        {/if}
        {#if issue}<div class="notice error" role="alert"><CircleAlert size={17} />{issue}</div>{/if}
        {#if data.issue}<div class="notice error" role="alert"><CircleAlert size={17} />{data.issue}</div>{/if}
        {#if data.metric}
          <div class="metric-heading">
            <div class="title-group"><span class="metric-icon"><Activity size={24} strokeWidth={1.7} /></span><div><h1>{data.metric}</h1><p class="muted">Events and leaderboard entries for this metric.</p></div></div>
            {#if data.user.canWrite}
              <div class="heading-actions">
                <form method="POST" action={actionFor('preview')} use:enhance={save}>
                  <input type="hidden" name="metric" value={data.metric} /><input type="hidden" name="scope" value="metric" />
                  <button class="button danger-outline" disabled={busy}><Trash2 size={16} /> Reset metric</button>
                </form>
                <button class="button primary" onclick={() => open(data.tab === 'events' ? 'addEvent' : 'setScore')}><Plus size={17} />{data.tab === 'events' ? 'Add event' : 'Set score'}</button>
              </div>
            {/if}
          </div>

          <nav class="view-tabs" aria-label="Metric views">
            <a class:active={data.tab === 'events'} aria-current={data.tab === 'events' ? 'page' : undefined} href={urlFor({ metric: data.metric })}><Table2 size={16} /> Events</a>
            <a class:active={data.tab === 'leaderboard'} aria-current={data.tab === 'leaderboard' ? 'page' : undefined} href={urlFor({ metric: data.metric, view: 'leaderboard' })}><ChartNoAxesColumn size={17} /> Leaderboard</a>
          </nav>

          {#if data.tab === 'events'}
            {#if eventRows.length}<EventChart rows={eventRows} />{/if}
            <section class="panel records">
              <div class="panel-heading">
                <div><h2>Events</h2><p class="muted">Raw events ordered by timestamp.</p></div>
                {#if filtered && data.user.canWrite}
                  <button class="button danger-outline" disabled={busy || !!data.issue} onclick={() => open('deleteMatching')}><Trash2 size={15} /> Delete matching</button>
                {/if}
              </div>
              {#key page.url.search}
                <form class="filters" method="GET" action="/">
                  <input type="hidden" name="metric" value={data.metric} />
                  <label>Tag key<input name="tag" value={data.inputs?.tag} placeholder="e.g. player" /></label>
                  <label>Tag value<input name="match" value={data.inputs?.match} placeholder="Exact value" /></label>
                  <label>From (UTC)<input type="datetime-local" name="from" value={data.inputs?.from} /></label>
                  <label>To (UTC, exclusive)<input type="datetime-local" name="to" value={data.inputs?.to} /></label>
                  <button class="button"><ListFilter size={16} /> Filter</button>
                  {#if filtered}<a class="button quiet" href={urlFor({ metric: data.metric })}>Clear</a>{/if}
                </form>
              {/key}
              {#if eventRows.length}
                <div class="table-scroll">
                  <table>
                    <thead><tr><th><span>Timestamp (UTC) <ArrowDown size={13} /></span></th><th class="numeric">Value</th><th>Tags</th>{#if data.user.canWrite}<th class="right">Actions</th>{/if}</tr></thead>
                    <tbody>
                      {#each eventRows as row}
                        <tr>
                          <td class="mono timestamp" title={row.timestamp ? `${row.timestamp} ns since Unix epoch` : undefined}>{timeFormat.format(new Date(row.time))}</td>
                          <td class="numeric mono value">{valueFormat.format(row.value)}</td>
                          <td><div class="tag-list">{#each Object.entries(row.tags) as [key, value]}<span class="tag" title={`${key}=${value}`}>{key}<span>=</span>{value}</span>{:else}<span class="muted">—</span>{/each}</div></td>
                          {#if data.user.canWrite}<td><div class="row-actions">
                            <button class="button quiet icon-button" aria-label="Edit event" title="Edit event" disabled={!row.timestamp} onclick={() => open('editEvent', row)}><Pencil size={15} /></button>
                            <button class="button quiet icon-button row-danger" aria-label="Delete event" title="Delete event" disabled={!row.timestamp} onclick={() => open('deleteEvent', row)}><Trash2 size={15} /></button>
                          </div></td>{/if}
                        </tr>
                      {/each}
                    </tbody>
                  </table>
                </div>
              {:else}
                <div class="empty-state"><Activity size={24} /><h3>No events to show</h3><p class="muted">{filtered ? 'Adjust the filters to see more events.' : 'Events will appear here after they are recorded.'}</p></div>
              {/if}
            </section>
          {:else}
            <section class="panel records">
              <div class="panel-heading">
                <div><h2>All-time leaderboard</h2><p class="muted">Stored scores by entity.</p></div>
                <form class="board-form" method="GET" action="/">
                  <input type="hidden" name="metric" value={data.metric} /><input type="hidden" name="view" value="leaderboard" />
                  <div class="board-field">
                    <label for="board-select">Board</label>
                    <select id="board-select" name="board" value={data.requestedBoard}><option value="">Default</option>
                      {#if data.requestedBoard && !data.boards?.some((name) => name === data.requestedBoard)}<option value={data.requestedBoard}>{data.requestedBoard}</option>{/if}
                      {#each data.boards ?? [] as board}<option value={board}>{board}</option>{/each}
                    </select>
                  </div>
                  <button class="button">View</button>
                </form>
              </div>
              {#if scores.length}
                <div class="table-scroll">
                  <table>
                    <thead><tr><th class="rank">Rank</th><th>Entity</th><th class="numeric">Score</th>{#if data.user.canWrite}<th class="right">Actions</th>{/if}</tr></thead>
                    <tbody>
                      {#each scores as row, index (row.entity_id)}
                        <tr>
                          <td class="mono rank">{((data.page ?? 1) - 1) * 25 + index + 1}</td><td class="mono">{row.entity_id}</td><td class="numeric mono value">{valueFormat.format(row.score)}</td>
                          {#if data.user.canWrite}<td><div class="row-actions">
                            <button class="button quiet icon-button" aria-label="Edit score" title="Edit score" onclick={() => open('setScore', row)}><Pencil size={15} /></button>
                            <button class="button quiet icon-button row-danger" aria-label="Remove score" title="Remove score" onclick={() => open('deleteScore', row)}><Trash2 size={15} /></button>
                          </div></td>{/if}
                        </tr>
                      {/each}
                    </tbody>
                  </table>
                </div>
              {:else}
                <div class="empty-state"><ChartNoAxesColumn size={24} /><h3>No leaderboard entries</h3><p class="muted">Scores for this board will appear here.</p></div>
              {/if}
            </section>
          {/if}

          {#if (data.page ?? 1) > 1 || data.more}
            <nav class="pagination" aria-label="Pagination">
              <span class="muted">Page {data.page}</span>
              {#if (data.page ?? 1) > 1}<a class="button" rel="prev" href={urlFor({ page: (data.page ?? 1) - 1 }, true)}><ArrowLeft size={16} /> Previous</a>{/if}
              {#if data.more}<a class="button" rel="next" href={urlFor({ page: (data.page ?? 1) + 1 }, true)}>Next <ArrowRight size={16} /></a>{/if}
            </nav>
          {/if}
        {:else}
          <div class="metric-heading"><div class="title-group"><span class="metric-icon"><Database size={24} /></span><div><h1>Metrics</h1><p class="muted">Browse your FlameDB data.</p></div></div></div>
          <div class="panel empty-state large"><Activity size={28} /><h2>No metrics yet</h2><p class="muted">A metric appears when it receives its first event or leaderboard entry.</p>
            {#if data.user.canWrite}<button class="button primary" onclick={() => open('newMetric')}><Plus size={17} /> New metric</button>{/if}
          </div>
        {/if}
      </main>
    </div>
  </div>
{/if}

{#if mode === 'bulkReset' && !bulkPreview}
  <Dialog title="Bulk reset" description="Find metrics by name and preview the events and leaderboard entries their reset would remove." onclose={() => mode = null}>
    <form class="dialog-form" method="POST" action={actionFor('previewBulk')} use:enhance={save}>
      <label>Match mode<select name="matchMode" bind:value={matchMode}><option value="glob">Wildcard</option><option value="regex">Regular expression</option></select></label>
      <label>Metric pattern
        <input name="pattern" bind:value={pattern} required maxlength="2048" placeholder={matchMode === 'glob' ? 'craftattack:*' : 'craftattack:(kills|deaths)'} autocomplete="off" spellcheck="false" />
        <small class="muted">{matchMode === 'glob' ? '* matches any number of characters. ? matches one character.' : 'Go regular expression syntax. The expression matches the entire metric name.'}</small>
      </label>
      {#if issue}<div class="notice error" role="alert"><CircleAlert size={15} />{issue}</div>{/if}
      <div class="dialog-actions"><button type="button" class="button" onclick={() => mode = null}>Cancel</button><button class="button primary" disabled={busy}>{busy ? 'Loading preview…' : 'Preview reset'}</button></div>
    </form>
  </Dialog>
{/if}

{#if bulkPreview}
  <Dialog title="Confirm bulk reset" description="This clears the event history and every all-time leaderboard for the metrics listed below." onclose={closePreview}>
    <div class="reset-summary"><TriangleAlert size={18} /><div><strong>{valueFormat.format(bulkPreview.entries.length)} matching metrics</strong><p>{valueFormat.format(bulkPreview.events)} events · {valueFormat.format(bulkPreview.leaderboard_entries)} leaderboard entries</p></div></div>
    <div class="table-scroll bulk-matches">
      <table aria-label="Metrics to reset">
        <thead><tr><th>Metric</th><th class="numeric">Events</th><th class="numeric">Scores</th></tr></thead>
        <tbody>
          {#each bulkPreview.entries as entry (entry.metric)}
            <tr><td class="mono">{entry.metric}</td><td class="numeric">{valueFormat.format(entry.events)}</td><td class="numeric">{valueFormat.format(entry.leaderboard_entries)}</td></tr>
          {/each}
        </tbody>
      </table>
    </div>
    <form class="dialog-form" method="POST" action={actionFor('confirm')} use:enhance={save}>
      <input type="hidden" name="token" value={bulkPreview.token} />
      <label>Type the pattern to confirm<input name="confirmation" required autocomplete="off" spellcheck="false" placeholder={bulkPreview.pattern} /></label>
      <p class="muted form-hint">Only the listed metrics are targeted. Counts can change while FlameDB is receiving writes.</p>
      {#if issue}<div class="notice error" role="alert"><CircleAlert size={15} />{issue}</div>{/if}
      <div class="dialog-actions"><button type="button" class="button" onclick={closePreview} disabled={busy}>Cancel</button><button class="button danger" disabled={busy}>{busy ? 'Resetting…' : 'Reset matching metrics'}</button></div>
    </form>
  </Dialog>
{/if}

{#snippet legacyInput()}
  <label>Older events' entity tag <span class="muted">(optional)</span>
    <input name="legacyEntityTag" bind:value={legacyTag} placeholder="e.g. player" spellcheck="false" />
    <small class="muted">For older events, enter the tag used as the entity ID in the default leaderboard.</small>
  </label>
{/snippet}

{#if mode === 'deleteMatching' && !preview}
  <Dialog title="Delete matching events" description="Preview the filtered events and their linked leaderboard contributions." onclose={() => mode = null}>
    <form class="dialog-form" method="POST" action={actionFor('preview')} use:enhance={save}>
      <input type="hidden" name="metric" value={data.metric} />
      <input type="hidden" name="scope" value="events" />
      {#each Object.entries(data.inputs ?? {}) as [key, value]}<input type="hidden" name={key} {value} />{/each}
      {@render legacyInput()}
      {#if issue}<div class="notice error" role="alert"><CircleAlert size={15} />{issue}</div>{/if}
      <div class="dialog-actions"><button type="button" class="button" onclick={() => mode = null}>Cancel</button><button class="button primary" disabled={busy}>{busy ? 'Loading preview…' : 'Preview deletion'}</button></div>
    </form>
  </Dialog>
{/if}

{#if preview}
  {@const scoreSummary = preview.reset
    ? `${valueFormat.format(preview.leaderboard_entries)} leaderboard entries`
    : `${valueFormat.format(preview.scores_adjusted ?? 0)} leaderboard scores affected`}
  <Dialog title={preview.reset ? 'Reset metric' : 'Confirm deletion'} description={preview.reset ? 'This clears the event history and every all-time leaderboard for this metric.' : 'This removes the matching raw events and their active leaderboard contributions.'} onclose={closePreview}>
    <div class="reset-summary"><TriangleAlert size={18} /><div>
      <strong>{preview.metric}</strong>
      <p>{valueFormat.format(preview.events)} events · {scoreSummary}</p>
      {#if preview.unmapped_events}<p>{valueFormat.format(preview.unmapped_events)} older {preview.unmapped_events === 1 ? 'event has' : 'events have'} no confirmed leaderboard link.</p>{/if}
    </div></div>
    <form class="dialog-form" method="POST" action={actionFor('confirm')} use:enhance={save}>
      <input type="hidden" name="token" value={preview.token} />
      <label>Type the metric name to confirm<input name="confirmation" required autocomplete="off" placeholder={preview.metric} /></label>
      <p class="muted form-hint">Counts can change while FlameDB is receiving writes.</p>
      {#if issue}<div class="notice error" role="alert"><CircleAlert size={15} />{issue}</div>{/if}
      <div class="dialog-actions">
        <button type="button" class="button" onclick={closePreview}>Cancel</button>
        {#if !preview.reset && preview.unmapped_events}
          <button type="button" class="button" onclick={() => { closePreview(); mode = 'deleteMatching'; }}>Change entity tag</button>
        {/if}
        <button class="button danger" disabled={busy}>{preview.reset ? 'Reset metric' : 'Delete events'}</button>
      </div>
    </form>
  </Dialog>
{/if}

{#if mode === 'newMetric' || mode === 'addEvent' || mode === 'editEvent'}
  {@const editing = mode === 'editEvent'}
  <Dialog title={editing ? 'Edit event value' : mode === 'newMetric' ? 'New metric' : 'Add event'} description={editing ? 'The event keeps its timestamp and tags. All-time leaderboard scores are kept.' : mode === 'newMetric' ? 'Record the first event for a metric.' : `Record a raw event for ${data.metric}.`} onclose={() => mode = null}>
    <form class="dialog-form" method="POST" action={actionFor(editing ? 'editEvent' : 'addEvent')} use:enhance={save}>
      {#if mode === 'newMetric'}<label>Metric name<input name="metric" placeholder="e.g. player:kills" required /></label>
      {:else}<input type="hidden" name="metric" value={data.metric} />{/if}
      {#if editing}<input type="hidden" name="timestamp" value={selectedEvent?.timestamp} />{/if}
      <label>Value<input name="value" type="number" step="any" value={selectedEvent?.value} placeholder="0" required /></label>
      {#if !editing}<label>Tags <span class="muted">(optional)</span><textarea name="tags" rows="3" placeholder={'player=alex\nregion=eu'}></textarea><small class="muted">One key=value pair per line.</small></label>{/if}
      {#if issue}<div class="notice error" role="alert"><CircleAlert size={15} />{issue}</div>{/if}
      <div class="dialog-actions"><button type="button" class="button" onclick={() => mode = null}>Cancel</button><button class="button primary" disabled={busy}>{editing ? 'Save value' : 'Add event'}</button></div>
    </form>
  </Dialog>
{/if}

{#if mode === 'setScore'}
  <Dialog title={selectedScore ? 'Edit score' : 'Set leaderboard score'} description="Save an absolute score for an entity." onclose={() => mode = null}>
    <form class="dialog-form" method="POST" action={actionFor('setScore')} use:enhance={save}>
      <input type="hidden" name="metric" value={data.metric} />
      <label>Entity ID<input name="entity" value={selectedScore?.entity_id} readonly={!!selectedScore} required /></label>
      <label>Score<input name="value" type="number" step="any" value={selectedScore?.score} required /></label>
      <label>Board name<input name="board" list="available-boards" value={data.requestedBoard} placeholder="Default board" readonly={!!selectedScore} /></label>
      <datalist id="available-boards">{#each data.boards ?? [] as board}<option value={board}></option>{/each}</datalist>
      {#if issue}<div class="notice error" role="alert"><CircleAlert size={15} />{issue}</div>{/if}
      <div class="dialog-actions"><button type="button" class="button" onclick={() => mode = null}>Cancel</button><button class="button primary" disabled={busy}>Save score</button></div>
    </form>
  </Dialog>
{/if}

{#if mode === 'deleteEvent' || mode === 'deleteScore'}
  {@const deletingEvent = mode === 'deleteEvent'}
  <Dialog title={deletingEvent ? 'Delete this event?' : 'Remove this entry?'} description={deletingEvent ? 'This removes the event and its active leaderboard contributions.' : `This removes the all-time entry for ${selectedScore?.entity_id}. Raw events are kept.`} onclose={() => mode = null}>
    <form class="dialog-form" method="POST" action={actionFor(deletingEvent ? 'deleteEvent' : 'deleteScore')} use:enhance={save}>
      <input type="hidden" name="metric" value={data.metric} />
      <input type="hidden" name="timestamp" value={selectedEvent?.timestamp} />
      <input type="hidden" name="entity" value={selectedScore?.entity_id} />
      <input type="hidden" name="board" value={data.requestedBoard} />
      {#if deletingEvent}{@render legacyInput()}{/if}
      {#if issue}<div class="notice error" role="alert"><CircleAlert size={15} />{issue}</div>{/if}
      <div class="dialog-actions"><button type="button" class="button" onclick={() => mode = null}>Cancel</button><button class="button danger" disabled={busy}>{deletingEvent ? 'Delete event' : 'Remove entry'}</button></div>
    </form>
  </Dialog>
{/if}
