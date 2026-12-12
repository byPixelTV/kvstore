<script module lang="ts">
  declare const __KVSTORE_VERSION__: string;
</script>

<script lang="ts">
  import { enhance, type SubmitFunction } from '$app/forms';
  import { beforeNavigate, goto, invalidateAll } from '$app/navigation';
  import { tick, untrack } from 'svelte';
  import { SvelteSet } from 'svelte/reactivity';
  import { Activity, ArrowLeft, ArrowRight, ChevronRight, CircleAlert, CircleCheck, Database,
    Folder, KeyRound, Layers, LogOut, PanelLeft, Plus, RefreshCw, Search, ShieldCheck, Table2,
    Trash2, Terminal, Server, ListChecks, X } from '@lucide/svelte';
  import Dialog from '../lib/Dialog.svelte';
  import Login from '../lib/Login.svelte';
  import ThemeToggle from '../lib/ThemeToggle.svelte';
  import Watch from '../lib/Watch.svelte';
  import Palette from '../lib/Palette.svelte';
  import Operations from '../lib/Operations.svelte';
  import BulkDelete from '../lib/BulkDelete.svelte';
  import ValueFields from '../lib/ValueFields.svelte';
  import { bytes, grants, literal, type Row, type Review, type Outcome } from '../lib/records';
  import type { ActionData, PageData } from './$types';

  let { data, form }: { data: PageData; form: ActionData } = $props();
  const version = __KVSTORE_VERSION__;
  type Mode = 'new' | 'namespace' | 'edit' | 'delete' | 'createAccess' | 'revoke' | 'secret' | 'palette' | 'batch' | 'bulk' | 'deleteMatches' | 'deleteNamespaces' | 'set';
  let mode = $state<Mode | null>(null);
  let selected = $state<Row>();
  let accessName = $state('');
  let secret = $state('');
  let sidebarOpen = $state(false);
  let filter = $state('');
  let busy = $state(false);
  let committing = $state(false);
  let warning = $state(false);
  let dialogVersion = 0;
  let message = $state('');
  let review = $state<Review>();
  let report = $state<Outcome[]>();
  let command = $state('');
  let keyArg = $state('');
  let previewValue = $state(false);
  let fields = $state<ValueFields>();
  let pickedUsingKeyboard = $state(false);
  let lookup = $state<HTMLFormElement>();
  let localSearch = $state('');
  let filtering = $state(false);
  let index = $state(0);
  let checked = $state<string[]>([]);
  let copyLabel = $state('Copy');
  let watch = $state<{ namespace: string; key: string } | undefined>(untrack(() =>
    data.watch && data.namespace ? { namespace: data.namespace, key: '' } : undefined));
  let running = $state(true);
  $effect(() => {
    if (data.watch && data.namespace && watch?.namespace !== data.namespace) {
      watch = { namespace: data.namespace, key: '' };
      running = true;
    }
  });
  let rows = $derived(data.rows?.filter(row => row.key.toLowerCase().includes(localSearch.toLowerCase())) ?? []);
  let selection = $derived(data.rows?.filter(row => checked.includes(row.key)) ?? []);
  let itemCount = $derived(data.access ? data.keys.length : rows.length);
  let issue = $derived(form && 'error' in form ? form.error : undefined);
  let visible = $derived(data.namespaces?.filter(ns => ns.toLowerCase().includes(filter.toLowerCase())) ?? []);
  const pickedNamespaces = new SvelteSet<string>();
  const visibleCount = $derived(visible.filter(name => pickedNamespaces.has(name)).length);

  function selectNamespace(name: string, checked: boolean) {
    if (checked) pickedNamespaces.add(name);
    else pickedNamespaces.delete(name);
  }

  $effect(() => {
    const available = new Set(data.namespaces);
    for (const name of pickedNamespaces) {
      if (!available.has(name)) pickedNamespaces.delete(name);
    }
  });

  function link(namespace: string, view = '') {
    const params = new URLSearchParams({ namespace });
    if (view) params.set('view', view);
    return '/?' + params;
  }

  function pageLink(page: number) {
    return link(data.namespace!) + '&' + new URLSearchParams({ search: data.search!, page: String(page) });
  }

  function open(next: Mode | null, record?: Row) {
    dialogVersion++;
    form = null;
    mode = next;
    selected = record;
    secret = '';
    message = '';
    warning = false;
    sidebarOpen = false;
    review = undefined;
    report = undefined;
    copyLabel = 'Copy';
    if (next !== 'edit') previewValue = false;
    if (next !== 'set' && next !== 'delete') keyArg = '';
  }

  beforeNavigate(() => {
    if (mode) open(null);
    sidebarOpen = false;
    index = 0;
    checked = [];
    filtering = false;
    localSearch = '';
  });

  function palette(initial = '') {
    command = initial;
    open('palette');
  }

  function inspect(key: string, remove = false, preview = false) {
    if (busy || !lookup) return;
    previewValue = preview;
    lookup.querySelector<HTMLInputElement>('[name=key]')!.value = literal(key);
    lookup.querySelector<HTMLInputElement>('[name=intent]')!.value = remove ? 'delete' : 'view';
    lookup.requestSubmit();
  }

  async function run(word: string, arg = '') {
    const user = data.user;
    if (!user || busy) return;
    const ns = data.namespace;
    open(null);
    if (['get','set','delete','watch'].includes(word) && !ns) {
      if (word === 'set') { open('namespace'); keyArg = arg; }
      else palette('use ');
      return;
    }
    switch (word) {
      case 'use': return goto(link(arg));
      case 'get': return inspect(arg);
      case 'set': keyArg = arg; return open('set');
      case 'delete':
        if (user.read) return inspect(arg, true);
        keyArg = arg;
        return open('delete');
      case 'batch': case 'bulk': return open(word);
      case 'head': return goto(link(ns, 'cluster'));
      case 'watch':
        watch = { namespace: ns, key: arg };
        running = true;
        return goto(link(ns, 'watch'));
      case 'stop': running = false; return;
      case 'keys': return goto(link(ns, 'access'));
      case 'create-key': case 'revoke-key': {
        const name = arg || data.keys[index]?.name;
        if (!data.access) await goto(link(ns, 'access'));
        if (word === 'create-key') open('createAccess');
        else if (name || data.keys?.length) {
          accessName = name || data.keys![0].name;
          open('revoke');
        }
        return;
      }
      case 'refresh':
        if (data.watch) window.scrollTo(0, 0);
        else await invalidateAll();
        return;
      case 'quit': document.querySelector<HTMLFormElement>('#sign-out')?.requestSubmit();
    }
  }

  async function copySecret() {
    try { await navigator.clipboard.writeText(secret); copyLabel = 'Copied'; }
    catch { document.querySelector<HTMLInputElement>('#secret')?.select(); copyLabel = 'Press Ctrl+C'; }
  }

  async function shortcuts(event: KeyboardEvent) {
    if (!data.user || busy || event.isComposing || event.altKey || event.defaultPrevented) return;
    const key = event.key.toLowerCase();
    const editing = event.target instanceof HTMLElement && event.target.matches('input, textarea, select, [contenteditable]');
    if (event.ctrlKey || event.metaKey) {
      if (key === 'k' && !mode) { event.preventDefault(); palette(); }
      if (key === 's' && ['edit','set','new','namespace','batch','createAccess'].includes(mode ?? '')) {
        event.preventDefault();
        if (mode !== 'edit' || data.user.write) document.querySelector<HTMLFormElement>('dialog form')?.requestSubmit();
      }
      return;
    }
    if (mode) {
      if (mode === 'secret' && key === 'c') copySecret();
      if (mode === 'secret' && key === 'enter') open(null);
      if (mode === 'edit' && key === 'v' && !editing) fields?.cycle();
      return;
    }
    if (editing) {
      if (key === 'escape' && filtering) { filtering = false; localSearch = ''; }
      return;
    }
    if (event.target instanceof HTMLElement && event.target.closest('button,a') && key === 'enter') return;
    const { user, namespace: ns } = data;
    if ([':', '?'].includes(key)) { event.preventDefault(); return palette(); }
    if (key === 'q') return run('quit');
    if (key === 'r') return run('refresh');
    if (key === '1' && (user.read || user.write)) return goto(link(ns));
    if (key === '2' && user.read) return watch ? goto(link(watch.namespace, 'watch')) : run('watch');
    if (key === '3') return run('head');
    if (key === '4' && user.manage) return run('keys');
    if (key === 'tab' && pickedUsingKeyboard && event.target === document.body) {
      event.preventDefault();
      const tabs = [user.read || user.write ? '' : null, user.read && ns ? 'watch' : null,
        'cluster', user.manage ? 'access' : null].filter((tab): tab is string => tab !== null);
      const current = data.cluster ? 'cluster' : data.access ? 'access' : data.watch ? 'watch' : '';
      const view = tabs[(tabs.indexOf(current) + (event.shiftKey ? -1 : 1) + tabs.length) % tabs.length];
      return goto(link(view === 'watch' && watch ? watch.namespace : ns, view));
    }
    if (key === 'n' && (user.read || user.write)) return palette('use ');
    if (data.cluster) return;
    if (data.watch) {
      if (key === 'w') return palette('watch ');
      if (key === 'escape' || key === 'x') return run('stop');
      if (key === 'end') { event.preventDefault(); window.scrollTo(0, 0); }
      if (key === 'j' || key === 'k') window.scrollBy(0, key === 'j' ? 100 : -100);
      return;
    }
    if (['j','k','arrowdown','arrowup','home','end'].includes(key)) {
      event.preventDefault();
      pickedUsingKeyboard = true;
      const step = key === 'j' || key === 'arrowdown' ? 1 : -1;
      index = Math.max(0, Math.min(itemCount - 1, key === 'home' ? 0 : key === 'end' ? itemCount - 1 : index + step));
      await tick();
      document.querySelector('tr.picked')?.scrollIntoView({ block: 'nearest' });
      return;
    }
    if (data.access) {
      if (key === 'c') return run('create-key');
      if (['d','delete'].includes(key) && itemCount) return run('revoke-key');
      return;
    }
    if (key === 's' && user.write) return run('set');
    if (key === 'b' && user.write) return run('batch');
    if (key === 'w' && user.read) return run('watch');
    if (key === 'g' && user.read) return palette('get ');
    if (key === '/' && user.read) {
      event.preventDefault();
      filtering = true;
      await tick();
      document.getElementById('filter-loaded')?.focus();
    }
    if (key === 'escape') { filtering = false; localSearch = ''; checked = []; pickedUsingKeyboard = false; }
    if (key === 'm') (document.getElementById('load-more') ?? document.getElementById('next-page'))?.click();
    const row = rows[index];
    if (!row) return;
    if (['enter','e','v'].includes(key)) inspect(row.key, false, key === 'v');
    if (user.write && ['d','delete'].includes(key)) open('delete', row);
  }

  const save: SubmitFunction = ({ cancel, formData, action }) => {
    if (busy) return cancel();
    const source = data;
    const version = dialogVersion;
    const previewing = action.searchParams.has('/previewBatch');
    committing = action.searchParams.has('/confirm');
    if (data.formId) formData.set('formId', data.formId);
    busy = true;
    message = '';
    return async ({ result, update }) => {
      try {
        if (previewing && version !== dialogVersion && result.type !== 'redirect') return;
        if (result.type !== 'success') {
          if (result.type === 'redirect') open(null);
          await update({ reset: false, navigate: false });
          return;
        }
        const reply = result.data as ActionData;
        if (source !== data && action.searchParams.has('/inspect')) return;
        if (reply?.review) {
          form = null;
          review = reply.review;
          return;
        }
        if (reply?.report) {
          review = undefined;
          report = reply.report;
          checked = [];
          message = reply.message ?? '';
          await invalidateAll();
          return;
        }
        if (reply?.record) {
          open(formData.get('intent') === 'delete' ? 'delete' : 'edit', reply.record);
          return;
        }
        const deletingNamespaces = formData.get('scope') === 'selectedNamespaces';
        const removedCurrent = deletingNamespaces && data.namespace && pickedNamespaces.has(data.namespace);
        if (deletingNamespaces) pickedNamespaces.clear();
        if (reply?.secret) {
          open('secret');
          secret = reply.secret;
        } else {
          open(null);
          checked = [];
          warning = !!reply?.warning;
          message = reply?.warning ?? reply?.message ?? '';
        }
        if (removedCurrent && !data.access && !data.cluster && !data.watch) {
          await goto('/', { invalidateAll: true });
        } else if (reply?.namespace && (reply.namespace !== data.namespace || data.access || data.cluster)) {
          await goto(link(reply.namespace), { invalidateAll: true });
        } else {
          await invalidateAll();
        }
      } finally {
        busy = false;
        committing = false;
      }
    };
  };
</script>

<svelte:window onkeydown={shortcuts} onpointerdown={() => pickedUsingKeyboard = false} />

<svelte:head>
  <title>{data.cluster ? 'Cluster · ' : data.access ? 'Access keys · ' : data.namespace ? data.namespace + ' · ' : ''}KVStore Dashboard</title>
  <meta name="description" content="Browse namespaces, edit records and watch live changes in KVStore." />
</svelte:head>

{#snippet alert(text: string)}
  <div class="notice error" role="alert"><CircleAlert size={16} />{text}</div>
{/snippet}

{#snippet actions(label: string, danger = false)}
  {#if issue}{@render alert(issue)}{/if}
  <div class="dialog-actions">
    <button class="button" type="button" onclick={() => open(null)}>Cancel</button>
    <button class="button" class:primary={!danger} class:danger disabled={busy}>{label}</button>
  </div>
{/snippet}

{#if !data.user}
  <Login connection={form?.connection} issue={issue || data.issue} {busy} {save} />
{:else}
  {@const user = data.user}
  {@const ns = data.namespace}
  {@const canDeleteNamespaces = user.read && user.write}
  <form hidden bind:this={lookup} method="POST" action="?/inspect" use:enhance={save}>
    <input type="hidden" name="namespace" value={literal(ns)} /><input type="hidden" name="key" /><input type="hidden" name="intent" />
  </form>
  <div class="workspace">
    <aside class="sidebar" class:sidebar-open={sidebarOpen}>
      <a class="brand" href="/"><span class="brand-icon"><Layers size={20} /></span><span>KVStore<small>Management console</small></span></a>
      <div class="sidebar-body">
        {#if user.read || user.write}
          <div class="sidebar-label">
            <span class="namespace-title">
              {#if canDeleteNamespaces && data.namespaces.length}
                <input class="pick" type="checkbox" aria-label="Select visible namespaces" title="Select visible namespaces"
                  disabled={busy || !visible.length} checked={visible.length > 0 && visibleCount === visible.length}
                  indeterminate={visibleCount > 0 && visibleCount < visible.length}
                  onchange={event => visible.forEach(name => selectNamespace(name, event.currentTarget.checked))} />
              {/if}
              Namespaces
            </span>
            {#if user.write && !user.namespaces.length}
              <button class="button quiet icon-button" aria-label="New namespace" title="New namespace" onclick={() => open('namespace')}><Plus size={16} /></button>
            {/if}
          </div>
          <label class="ns-search"><Search size={16} /><input type="search" bind:value={filter} placeholder="Find a namespace…" aria-label="Find a namespace" /></label>
          {#if canDeleteNamespaces && pickedNamespaces.size}
            <div class="namespace-actions">
              <button class="button danger-outline" disabled={busy} onclick={() => open('deleteNamespaces')} aria-label={'Delete selected namespaces (' + pickedNamespaces.size + ')'}>
                <Trash2 size={15} /> Delete ({pickedNamespaces.size})
              </button>
              <button class="button quiet icon-button" type="button" disabled={busy} aria-label="Clear namespace selection"
                title="Clear namespace selection" onclick={() => pickedNamespaces.clear()}><X size={16} /></button>
            </div>
          {/if}
          <nav class="ns-nav" aria-label="Namespaces">
            {#each visible as name (name)}
              <div class="namespace-row">
                {#if canDeleteNamespaces}
                  <input class="pick" type="checkbox" aria-label={'Select namespace ' + literal(name)}
                    disabled={busy} checked={pickedNamespaces.has(name)}
                    onchange={event => selectNamespace(name, event.currentTarget.checked)} />
                {/if}
                <a class:current={!data.cluster && !data.access && ns === name} href={link(name)} onclick={() => message = ''}><Folder size={16} /><span title={literal(name)}>{literal(name)}</span></a>
              </div>
            {:else}
              <p class="muted">{filter ? 'No matching namespaces' : 'No namespaces yet'}</p>
            {/each}
          </nav>
        {/if}
        <nav class="ns-nav admin">
          {#if user.read && user.write}
            <button class="button quiet" onclick={() => open('bulk')}><Trash2 size={16} />Bulk delete</button>
          {/if}
          <a href={link(ns, 'cluster')} class:current={data.cluster} onclick={() => message = ''}><Server size={16} />Cluster</a>
          {#if user.manage}
            <a href={link(ns, 'access')} class:current={data.access} onclick={() => message = ''}><KeyRound size={16} />Access keys</a>
          {/if}
          {#if watch && running && !data.watch}
            <a href={link(watch.namespace, 'watch')}><Activity size={16} /><span>Watching {watch.namespace}</span></a>
          {/if}
        </nav>
      </div>
      <div class="sidebar-footer">
        <span class="server-icon"><Database size={16} /></span>
        <span><strong>Dashboard {version} · {data.tls ? 'TLS' : 'No TLS'}</strong><small>{data.server}</small></span>
      </div>
    </aside>
    <div class="workspace-main">
      <header class="topbar">
        <div class="breadcrumbs">
          <button class="button quiet mobile-menu icon-button" aria-label="Toggle sidebar" aria-expanded={sidebarOpen} onclick={() => sidebarOpen = !sidebarOpen}><PanelLeft size={18} /></button>
          {#if data.cluster}Cluster{:else if data.access}Access keys{:else}<a href="/">Namespaces</a>{#if ns}<ChevronRight size={14} /><span>{ns}</span>{/if}{/if}
        </div>
        <div class="account">
          <button class="button command-button" aria-label="Commands" title="Commands (Ctrl+K)" onclick={() => palette()}><Terminal size={16} /><span>Commands</span><kbd>Ctrl K</kbd></button>
          <span class="badge access"><ShieldCheck size={14} />{grants(user)}</span>
          <span class="account-name" title={user.name}>{user.name}</span>
          <ThemeToggle />
          <form id="sign-out" method="POST" action="?/logout"><button class="button quiet icon-button" title="Sign out" aria-label="Sign out"><LogOut size={17} /></button></form>
        </div>
      </header>
      <main class="content">
        {#if message && !report}
          {#if warning}{@render alert(message)}
          {:else}<div class="notice" role="status"><CircleCheck size={17} />{message}</div>{/if}
        {/if}
        {#if data.issue}{@render alert(data.issue)}{/if}
        {#if !mode && issue}{@render alert(issue)}{/if}
        <div class="ns-heading">
          <div class="title-group">
            <span class="ns-icon">{#if data.cluster}<Server size={23} />{:else if data.access}<KeyRound size={23} />{:else}<Layers size={23} />{/if}</span>
            <div>
              <h1>{data.cluster ? 'Cluster status' : data.access ? 'Access keys' : literal(ns) || 'Namespaces'}</h1>
              <p class="muted">{data.cluster ? data.server : data.access ? 'API keys and permissions for this server.' : ns ? 'Namespace' : 'No visible namespaces yet.'}</p>
            </div>
          </div>
          <div class="heading-actions">
            {#if !data.watch}
              <button class="button" onclick={() => { message = ''; invalidateAll(); }}><RefreshCw size={15} /> Refresh</button>
            {/if}
            {#if data.access}
              <button class="button primary" onclick={() => open('createAccess')}><Plus size={17} />Create API key</button>
            {:else if !data.cluster && user.write}
              <button class="button" onclick={() => open('batch')}><ListChecks size={16} />Batch write</button>
              <button class="button primary" onclick={() => open(ns ? 'new' : 'namespace')}><Plus size={17} />{user.read ? 'Add record' : 'Set record'}</button>
            {/if}
          </div>
        </div>

        {#if data.cluster}
          <section class="panel">
            <div class="panel-heading"><h2>Cluster head</h2><span class="badge">{data.tls ? 'TLS' : 'No TLS'}</span></div>
            {#if data.head}
              <table class="head"><tbody>
                {#if data.head.cursor}
                  <tr><th>Multi-shard cursor</th><td class="mono">{data.head.cursor}</td></tr>
                {:else}
                  <tr><th>Head revision</th><td class="mono">{data.head.revision}</td></tr>
                  <tr><th>Oldest revision</th><td class="mono">{data.head.oldestAvailableRevision}</td></tr>
                {/if}
                <tr><th>Expiration</th><td>{data.head.supportsExpiration ? 'Supported' : 'Unavailable'}</td></tr>
                <tr><th>Dashboard version</th><td>{version}</td></tr>
              </tbody></table>
            {:else if !user.read}<p class="notice">Read permission is required for cluster status.</p>{/if}
          </section>
        {:else if data.access}
          <section class="panel table-scroll">
            <table>
              <thead><tr><th>Name</th><th>Permissions</th><th>Data namespaces</th><th class="right">Actions</th></tr></thead>
              <tbody>
                {#each data.keys as key, i (key.name)}
                  <tr class:picked={index === i} onpointerdown={() => index = i}>
                    <td>{key.name} {#if key.name === user.name}<span class="badge">Current</span>{/if}</td>
                    <td>{grants(key)}</td>
                    <td class="mono">{key.read || key.write ? key.namespaces.join(', ') || 'All' : '—'}</td>
                    <td class="right"><button class="button danger-outline" onclick={() => { accessName = key.name; open('revoke'); }}>Revoke</button></td>
                  </tr>
                {/each}
              </tbody>
            </table>
          </section>
        {:else if !ns || !user.read}
          <section class="panel empty-state large"><Database size={26} />
            <h3>{user.read ? 'No records yet' : 'Write-only access'}</h3>
            <p class="muted">{!user.read ? 'You can set records without viewing existing values.' : user.write ? 'Add a record to create your first namespace.' : 'Records will appear here after they are written.'}</p>
            {#if !user.read && ns}<button class="button danger-outline" onclick={() => palette('delete ')}>Delete exact key</button>{/if}
            <button class="button" onclick={() => palette('use ')}>Open namespace</button>
          </section>
        {:else}
          <nav class="tabs" aria-label="Namespace views">
            <a class:active={!data.watch} href={link(ns)}><Table2 size={16} />Records</a>
            <a class:active={data.watch} href={link(ns, 'watch')} onclick={() => {
              if (!watch || watch.namespace !== ns) { watch = { namespace: ns, key: '' }; running = true; }
            }}><Activity size={16} />Watch</a>
          </nav>
          {#if !data.watch}
            <section class="panel">
              <div class="panel-heading"><h2>Records</h2>
                {#if user.write}
                  <button class="button danger-outline" onclick={() => open(selection.length || data.search ? 'deleteMatches' : 'bulk')}><Trash2 size={15} />
                    {selection.length ? 'Delete selected (' + selection.length + ')' : data.search ? 'Delete matching' : 'Delete by pattern'}
                  </button>
                {:else}<span class="muted">Select a key to view its value.</span>{/if}
              </div>
              {#key ns + ':' + data.search + ':' + data.exact}
                <form action="/" method="GET" class="filters">
                  <input type="hidden" name="namespace" value={ns} />
                  <input type="search" aria-label="Search keys" name="search" placeholder="Search keys…" value={data.search} />
                  <label class="check"><input type="checkbox" name="exact" checked={data.exact} />Exact key</label>
                  <button class="button"><Search size={15} />Search</button>
                  {#if data.search}<a href={link(ns)} class="button quiet">Clear</a>{/if}
                </form>
              {/key}
              {#if filtering}
                <div class="filters">
                  <input id="filter-loaded" aria-label="Filter loaded keys" placeholder="Filter loaded keys…" bind:value={localSearch} oninput={() => index = 0} />
                  <button class="button quiet" onclick={() => { filtering = false; localSearch = ''; }}>Clear filter</button>
                </div>
              {/if}
              {#if rows.length}
                <div class="table-scroll">
                  <table class="records">
                    <thead><tr><th>
                      <span>
                        {#if user.write}
                          <input class="pick" type="checkbox" aria-label="Select visible records" checked={rows.every(row => checked.includes(row.key))}
                            onchange={event => checked = event.currentTarget.checked ? rows.map(row => row.key) : []} />
                        {/if}Key
                      </span>
                    </th><th>Value preview</th><th>Size</th><th>Revision</th><th>Expires (UTC)</th>{#if user.write}<th class="right">Actions</th>{/if}</tr></thead>
                    <tbody>
                      {#each rows as row, i}
                        <tr class:picked={index === i} onpointerdown={() => index = i}>
                          <td><div class="record-name">
                            {#if user.write}<input class="pick" type="checkbox" aria-label={'Select ' + row.key} bind:group={checked} value={row.key} />{/if}
                            <button class="record-link clip mono" title={literal(row.key)} disabled={busy} onclick={() => inspect(row.key)}>{literal(row.key)}</button>
                          </div>
                          </td>
                          <td class="clip mono muted">{#if row.encoding === 'base64'}<span class="badge">Base64</span> {/if}{row.preview || '∅'}</td>
                          <td class="value">{bytes(row.size)}</td><td class="mono">{row.revision}</td>
                          <td class="timestamp">{row.expires.replace('T', ' ').replace(/\.000$/, '') || 'Never'}</td>
                          {#if user.write}
                            <td class="right"><button class="button quiet row-danger icon-button" title="Delete record" aria-label={'Delete ' + row.key} onclick={() => open('delete', row)}><Trash2 size={15} /></button></td>
                          {/if}
                        </tr>
                      {/each}
                    </tbody>
                  </table>
                </div>
              {:else}
                <div class="empty-state"><Search size={24} /><h3>No matching records</h3><p class="muted">Try another key or refresh the namespace.</p></div>
              {/if}
            </section>
            {#if data.page > 1 || data.more}
              <nav class="pagination" aria-label="Records pages">
                <span class="muted">Page {data.page}</span>
                {#if data.page > 1}<a class="button" href={pageLink(data.page - 1)}><ArrowLeft size={15} />Previous</a>{/if}
                {#if data.more}
                  {#if data.limit < 1000}
                    <a class="button" id="load-more" href={pageLink(data.page) + '&pages=' + (data.limit / 25 + 1)}>Load more</a>
                  {/if}
                  <a class="button" id="next-page" href={pageLink(data.page + data.limit / 25)}>Next<ArrowRight size={15} /></a>
                {/if}
              </nav>
            {/if}
          {/if}
        {/if}
        {#if watch && user.read}
          <div hidden={!data.watch}>
            {#key watch}<Watch namespace={watch.namespace} initial={watch.key} bind:running />{/key}
          </div>
        {/if}
      </main>
    </div>
  </div>

  {#if mode === 'palette'}
    <Palette {user} initial={command} namespaces={data.namespaces} {rows} keys={data.keys} onclose={() => open(null)} {run} />
  {:else if mode === 'batch'}
    <Operations namespace={ns} {review} {report} {message} {issue} {busy} {committing} {save} onclose={() => open(null)} />
  {:else if mode === 'bulk' || mode === 'deleteMatches' || mode === 'deleteNamespaces'}
    <BulkDelete namespace={ns} selected={selection} search={data.search} exact={data.exact} direct={mode !== 'bulk'}
      picked={mode === 'deleteNamespaces' ? [...pickedNamespaces] : undefined}
      {issue} {busy} {save} onclose={() => open(null)} />
  {:else if mode === 'new' || mode === 'namespace' || mode === 'edit' || mode === 'set'}
    <Dialog title={selected ? user.write ? 'Edit record' : 'View record' : user.read && mode !== 'set' ? 'Add record' : 'Set record'}
      wide={!!selected}
      description={selected ? 'Revision ' + selected.revision + ' · ' + bytes(selected.size) : !user.read || mode === 'set' ? 'Setting this key will overwrite any existing value.' : 'A new namespace is created with its first record.'}
      onclose={() => open(null)}>
      <form class="dialog-form" method="POST" action="?/save" enctype="multipart/form-data" use:enhance={save}>
        <input type="hidden" name="revision" value={selected?.revision ?? '0'} />
        {#if mode === 'set'}<input type="hidden" name="overwrite" value="yes" />{/if}
        <label>Namespace<input name="namespace" required readonly={mode !== 'namespace'} value={mode === 'namespace' ? '' : literal(ns)} placeholder="players" /></label>
        <label>Key<input name="key" required readonly={!!selected} value={literal(selected?.key ?? keyArg)} placeholder="alex" /></label>
        <ValueFields bind:this={fields} record={selected} writable={user.write} showPreview={previewValue} />
        {#if user.write}{@render actions('Save record')}{/if}
      </form>
    </Dialog>
  {:else if mode === 'delete' && (selected || keyArg)}
    {@const target = selected?.key ?? keyArg}
    <Dialog title="Delete record?" onclose={() => open(null)}>
      <form class="dialog-form" method="POST" action="?/delete" use:enhance={save}>
        <p>Remove <strong>{literal(target)}</strong> from <strong>{literal(ns)}</strong>? This cannot be undone.</p>
        <input type="hidden" name="namespace" value={literal(ns)} /><input type="hidden" name="key" value={literal(target)} />
        <input type="hidden" name="revision" value={selected?.revision ?? ''} />
        {@render actions('Delete record', true)}
      </form>
    </Dialog>
  {:else if mode === 'createAccess'}
    <Dialog title="Create API key" onclose={() => open(null)}>
      <form class="dialog-form" method="POST" action="?/createAccess" use:enhance={save}>
        <label>Name<input name="name" required maxlength="80" placeholder="player-service" /></label>
        <div class="grants">
          <label class="check"><input type="checkbox" name="read" checked />Read</label>
          <label class="check"><input type="checkbox" name="write" />Write</label>
          <label class="check"><input type="checkbox" name="manage" />Manage</label>
        </div>
        <label>Data namespaces<textarea name="namespaces" rows="3" placeholder="One namespace per line"></textarea>
          <small class="muted">One per line or a JSON array. Leave empty for all namespaces. Manage grants access to the entire API key registry.</small>
        </label>
        {@render actions('Create API key')}
      </form>
    </Dialog>
  {:else if mode === 'secret'}
    <Dialog title="API key created" description="Copy the secret now. You cannot retrieve it later." onclose={() => open(null)}>
      <div class="dialog-form">
        <label>API key<input id="secret" class="mono" readonly value={secret} onclick={event => event.currentTarget.select()} /></label>
        <div class="dialog-actions"><button class="button" onclick={copySecret}>{copyLabel}</button><button class="button primary" onclick={() => open(null)}>Done</button></div>
      </div>
    </Dialog>
  {:else if mode === 'revoke'}
    <Dialog title="Revoke API key?" onclose={() => open(null)}>
      <form class="dialog-form" method="POST" action="?/revoke" use:enhance={save}>
        <p>Clients using <strong>{accessName}</strong> will lose access.</p>
        {#if accessName === user.name}
          <p class="notice error">This will sign you out. If this is the last manager, recovery requires filesystem access.</p>
          <label>Type {accessName} to revoke your current key<input name="confirmation" required autocomplete="off" /></label>
        {/if}
        <input type="hidden" name="name" value={accessName} />
        {@render actions('Revoke key', true)}
      </form>
    </Dialog>
  {/if}
{/if}
