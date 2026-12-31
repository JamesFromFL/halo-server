<script lang="ts">
  import { api, ApiError, errorMessage, operationId } from '../lib/api.ts';
  import type { Operation } from '../lib/types.ts';
  import OperationStatus from './OperationStatus.svelte';

  type Smoothing =
    | {
        available: true;
        applied: boolean;
        saved: boolean;
        revision: number;
        restart_required: boolean;
      }
    | { available: false; code: 'unreadable'; applied: boolean }
    | { available: false; code: 'unsupported' };

  let {
    fresh,
    unsettled,
    bootId,
    restarted,
    busy = $bindable(),
    draft = $bindable(),
  }: {
    fresh: boolean;
    unsettled: boolean;
    bootId?: string;
    restarted: boolean;
    busy: boolean;
    draft: boolean | null;
  } = $props();

  let view = $state<Smoothing | null>(null);
  let operation = $state<Operation | null>(null);
  let loading = $state(false);
  let error = $state('');
  let draftRevision = $state(0);
  let conflict = $state(false);
  let serial = 0;
  const blocked = $derived(
    busy ||
      loading ||
      unsettled ||
      conflict ||
      !fresh ||
      operation?.status === 'pending' ||
      operation?.status === 'unknown',
  );

  // A daemon restart can happen outside this tab. Do not carry an old running value
  // into the new boot or silently advance the revision behind an unsaved draft.
  $effect(() => {
    void bootId;
    void restarted;
    void load();
    return () => {
      serial++;
    };
  });

  async function load(discard = false) {
    const request = ++serial;
    loading = true;
    error = '';
    try {
      const next = await api.get<Smoothing>('live-smoothing');
      if (request !== serial) return;
      if (discard) {
        operation = null;
        draft = null;
        conflict = false;
      } else if (draft !== null && next.available && draftRevision !== next.revision) {
        conflict = true;
      }
      view = next;
    } catch (e) {
      if (request !== serial) return;
      view =
        e instanceof ApiError && e.status === 404
          ? { available: false, code: 'unsupported' }
          : null;
      if (!view) error = errorMessage(e);
    } finally {
      if (request === serial) loading = false;
    }
  }

  function receipt(result: Operation) {
    operation = result;
    if (result.status === 'completed') {
      draft = null;
      conflict = false;
      void load();
    } else if (result.status === 'rejected') {
      conflict = result.code === 'configuration_conflict';
      error = conflict
        ? ''
        : 'Halo could not save live smoothing. Reload the setting and try again.';
    }
  }

  async function save(event: SubmitEvent) {
    event.preventDefault();
    if (!view?.available || draft === null || blocked) return;
    busy = true;
    error = '';
    const id = operationId();
    try {
      receipt(
        await api.post<Operation>('live-smoothing', {
          enabled: draft,
          expected_revision: draftRevision,
          operation_id: id,
        }),
      );
    } catch (e) {
      conflict = e instanceof ApiError && e.code === 'configuration_conflict';
      error = conflict ? '' : errorMessage(e);
      if (e instanceof ApiError && e.possiblySent)
        operation = { operation_id: id, status: 'unknown', possibly_sent: true };
    } finally {
      busy = false;
    }
  }
</script>

<section aria-labelledby="live-video-heading">
  <h3 id="live-video-heading">Live video</h3>
  <form onsubmit={save}>
    {#if view?.available}
      <div class="group">
        <label class="preference-row">
          <span class="row-label">
            <span id="smoothing-label">Smooth live video</span>
            <small id="smoothing-help"
              >Hide short pauses from Ring by showing live video up to half a second later. Changes
              take effect after Halo restarts.</small
            >
          </span>
          <input
            type="checkbox"
            role="switch"
            aria-labelledby="smoothing-label"
            aria-describedby="smoothing-help"
            checked={draft ?? view.saved}
            disabled={blocked}
            onchange={(event) => {
              if (!view?.available) return;
              draftRevision = view.revision;
              draft =
                event.currentTarget.checked === view.saved ? null : event.currentTarget.checked;
            }}
          />
        </label>
      </div>
      {#if view.restart_required && fresh && !loading}
        <div class="notice" role="status">
          {view.applied
            ? 'Smoothing is on. Restart Halo to turn it off.'
            : 'Smoothing is off. Restart Halo to turn it on.'}
        </div>
      {/if}
    {:else if view?.code === 'unreadable'}
      <div class="notice error" role="alert">
        Halo could not read the saved smoothing setting. Smoothing is currently {view.applied
          ? 'on'
          : 'off'}.
      </div>
    {:else if view?.code === 'unsupported'}
      <p class="inline-note">This version of Halo does not support live smoothing.</p>
    {/if}
    {#if conflict}
      <div class="notice error" role="alert">
        Live smoothing changed in another session. Reload smoothing before saving again.
      </div>
    {:else if error}<div class="notice error" role="alert">{error}</div>{/if}
    <div class="actions">
      {#if view?.available}
        <button class="primary" disabled={draft === null || blocked}>Save smoothing</button>
      {/if}
      <button
        type="button"
        disabled={busy || loading || operation?.status === 'pending'}
        onclick={() => {
          if (draft === null || window.confirm('Discard your unsaved live smoothing change?'))
            void load(true);
        }}>Reload smoothing</button
      >
      {#if draft !== null}<span class="status warning">Unsaved smoothing change</span>{/if}
    </div>
  </form>
  {#if operation?.status === 'pending' || operation?.status === 'unknown'}
    <OperationStatus {operation} configuration onupdate={receipt} />
  {/if}
</section>
