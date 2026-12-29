<script lang="ts">
  import type { StateEnvelope } from '../lib/types.ts';
  import { pretty, when } from '../lib/model.ts';
  let { snapshot }: { snapshot: StateEnvelope | null } = $props();
  let category = $state('');
  let device = $state('');
  const available = $derived(!!snapshot?.state);
  const labels = $derived(
    new Map([
      ...(snapshot?.state?.devices ?? []).map((d) => ['camera:' + d.camera_id, d.name] as const),
      ...(snapshot?.state?.noncamera?.devices ?? []).map(
        (d) => ['device:' + d.id, d.name] as const,
      ),
    ]),
  );
  function key(item: { camera_id: string | null; device_id?: string }) {
    return item.device_id
      ? 'device:' + item.device_id
      : item.camera_id
        ? 'camera:' + item.camera_id
        : '';
  }
  const entries = $derived(
    (snapshot?.state?.activity.entries ?? [])
      .filter((v) => (!category || v.category === category) && (!device || key(v) === device))
      .reverse(),
  );
  const categories = $derived([
    ...new Set(snapshot?.state?.activity.entries.map((v) => v.category) ?? []),
  ]);
</script>

<div class="page-intro">
  <h2>Activity</h2>
  <p>Recent events and owner actions in the current server session.</p>
</div>
{#if !available}<p class="notice" role="status">
    Activity is unavailable while Halo reconnects. This does not mean the activity history is empty.
  </p>{/if}
<div class="searchbar">
  <select aria-label="Filter activity type" bind:value={category} disabled={!available}
    ><option value="">All activity</option>{#each categories as value}<option {value}
        >{pretty(value)}</option
      >{/each}</select
  ><select aria-label="Filter activity device" bind:value={device} disabled={!available}
    ><option value="">All devices</option>{#each labels as [id, name]}<option value={id}
        >{name}</option
      >{/each}</select
  >
</div>
{#if category || device}<div class="actions">
    <button
      onclick={() => {
        category = '';
        device = '';
      }}>Clear activity filters</button
    >
  </div>{/if}
{#if snapshot?.state?.activity.truncated}<div class="notice">
    Older entries have left the bounded activity history. This is not a complete archive.
  </div>{/if}
<div class="group">
  <div class="table-scroll">
    <table>
      <thead><tr><th>When</th><th>Activity</th><th>Device</th><th>Outcome</th></tr></thead><tbody
        >{#each entries as item (item.sequence)}<tr
            ><td>{when(item.at)}</td><td
              >{item.category === 'owner'
                ? 'Requested · '
                : item.category === 'event'
                  ? 'Observed · '
                  : ''}{pretty(item.action)}</td
            ><td
              >{labels.get(key(item)) ?? (key(item) ? 'Device no longer available' : 'Server')}</td
            ><td>{pretty(item.outcome)}</td></tr
          >{:else}<tr
            ><td colspan="4" class="empty"
              >{!available
                ? 'Waiting for current activity.'
                : category || device
                  ? 'No activity matches these filters.'
                  : 'No activity has been recorded in this server session.'}</td
            ></tr
          >{/each}</tbody
      >
    </table>
  </div>
</div>
<p class="inline-note">
  Activity is bounded and cleared when its account scope changes. It is not a recording library or
  durable security audit.
</p>
