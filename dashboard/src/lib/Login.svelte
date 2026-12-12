<script lang="ts">
  import { enhance, type SubmitFunction } from '$app/forms';
  import { ArrowRight, CircleAlert, Database, KeyRound, Layers, ShieldCheck } from '@lucide/svelte';
  import ThemeToggle from './ThemeToggle.svelte';

  let { connection, issue, busy, save }: {
    connection?: { host: string; port: string; tls: string };
    issue?: string;
    busy: boolean;
    save: SubmitFunction;
  } = $props();
  let encryption = $state('');
</script>

  <div class="login-layout">
    <section class="login-aside">
      <a class="brand" href="/"><span class="brand-icon"><Layers size={20} /></span><span>KVStore<small>Management console</small></span></a>
      <div class="login-intro">
        <div class="login-art" aria-hidden="true">
          <div class="art-panel art-panel-back"></div>
          <div class="art-panel art-panel-front">
            <div class="art-title"><Database size={16} /> players</div>
            <div class="art-row"><KeyRound size={14} /> alex <span>24 B</span></div><div class="art-row"><KeyRound size={14} /> steve <span>36 B</span></div>
          </div>
        </div>
        <h1>KVStore console</h1>
        <p>Explore namespaces, edit records and watch keys change in real time.</p>
      </div>
    </section>
    <main class="login-main">
      <div class="login-theme"><ThemeToggle /></div>
      <form class="login-form" method="POST" enctype="multipart/form-data" action="?/login" autocomplete="off" use:enhance={save}>
        <span class="login-key"><KeyRound size={22} strokeWidth={1.7} /></span>
        <h2>Connect to KVStore</h2>
        <p class="muted">Enter the connection details and API key for your KVStore server.</p>
        <div class="login-endpoint">
          <label>Server address
            <input name="host" value={connection?.host ?? ''} maxlength="253" placeholder="e.g. 127.0.0.1" autocapitalize="off" spellcheck="false" required />
          </label>
          <label>gRPC port
            <input name="port" value={connection?.port ?? ''} inputmode="numeric" pattern={'[0-9]{1,5}'} maxlength="5" placeholder="e.g. 50051" required />
          </label>
        </div>
        <label class="login-transport">Encryption
          <select name="tls" bind:value={encryption} required>
            <option value="" disabled>Select encryption</option>
            <option value="on">TLS</option>
            <option value="off">No TLS</option>
          </select>
        </label>
        {#if encryption === 'on'}
          <details class="certificates">
            <summary>Custom CA and mutual TLS</summary>
            <p class="muted">Optional PEM files for this session. Use HTTPS or loopback when submitting a private key.</p>
            <label>Server CA<input type="file" name="ca" /></label>
            <label>Client certificate<input type="file" name="cert" /></label>
            <label>Client private key<input type="file" name="key" /></label>
          </details>
        {/if}
        <label for="api-key">API key</label>
        <input id="api-key" name="apiKey" type="password" maxlength="4000" placeholder="Enter your API key" required />
        {#if issue}<div class="notice error" role="alert"><CircleAlert size={16} />{issue}</div>{/if}
        <button class="button primary connect" disabled={busy}>{busy ? 'Connecting…' : 'Connect'} <ArrowRight size={17} /></button>
        <p class="login-note"><ShieldCheck size={16} /> Your API key determines your access.</p>
      </form>
    </main>
  </div>
