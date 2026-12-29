<script lang="ts">
  import { when } from '../lib/model.ts';
  import type { recordingActivity } from '../lib/recording.ts';
  import Row from './Row.svelte';

  let { activity, empty }: { activity: ReturnType<typeof recordingActivity>; empty: boolean } =
    $props();
</script>

{#if activity}
  <details>
    <summary>
      Recording activity
      {#if activity.cleanupFailed}
        <small class="negative">Cleanup failed · Release is unconfirmed</small>
      {:else}
        <small
          >{activity.latest.title} · {activity.latest.result} · {when(activity.latest.at)}</small
        >
      {/if}
    </summary>
    {#if activity.cleanupFailed}
      <Row
        title="Recording source"
        subtitle="Refresh camera details to check whether Halo released the source."
      >
        <span class="negative">Cleanup failed</span>
      </Row>
    {:else if activity.active}
      <Row title="Active at last refresh" subtitle={activity.owner ?? ''}>
        {#if activity.remaining}<span>{activity.remaining} remaining</span>{/if}
      </Row>
    {:else if activity.ending}
      <Row title="Reason for stopping"><span>{activity.ending}</span></Row>
    {/if}
    {#if activity.failure}<Row title="Recording failure"
        ><span class="negative">{activity.failure}</span></Row
      >{/if}
    {#if activity.traceId}<Row title="Session reference"><span>{activity.traceId}</span></Row>{/if}
    {#if activity.prebuffer}<Row title="Available video history"
        ><span>{activity.prebuffer}</span></Row
      >{/if}
    {#if activity.timings.length}
      <h4>Timing relative to the Ring event</h4>
      <ol aria-label="Recording stage timings">
        {#each activity.timings as point (point.title)}
          <li><span>{point.title}</span><span>{point.time}</span></li>
        {/each}
      </ol>
    {/if}
    {#if activity.elapsed}
      <Row title="Elapsed time"><span>{activity.elapsed}</span></Row>
    {/if}
    {#if activity.video || activity.audio}
      <Row
        title="First media after the Ring event"
        subtitle="Time until Halo received usable media"
      >
        {#if activity.video}<span>Video {activity.video}</span>{/if}
        {#if activity.audio}<span>Audio {activity.audio}</span>{/if}
      </Row>
    {/if}
    <ol aria-label="Latest observation for each recording stage">
      {#each activity.entries as entry (entry.title)}
        <li>
          <span>{entry.title}</span>
          <span>{entry.result}</span>
          <small>{when(entry.at)}{entry.count > 1 ? ` · Latest of ${entry.count}` : ''}</small>
        </li>
      {/each}
    </ol>
    <p class="inline-note">
      These observations reflect the last camera details refresh. A home hub acknowledgment confirms
      transfer only. Check playback in the Apple Home timeline.
    </p>
  </details>
{:else if empty}
  <Row title="Recording activity" subtitle="No activity reported for this camera this session." />
{/if}

<style>
  details {
    border-top: 1px solid var(--line);
  }
  summary {
    cursor: pointer;
    padding: var(--row) 16px;
    overflow-wrap: anywhere;
    outline-offset: -3px;
  }
  summary::marker {
    color: var(--accent);
  }
  summary small {
    margin-top: 3px;
  }
  ol {
    list-style: none;
    margin: 0;
    padding: 0;
  }
  li {
    display: grid;
    grid-template-columns: 1fr auto;
    align-items: center;
    gap: 2px 10px;
    border-top: 1px solid var(--line);
    padding: 10px 16px;
    overflow-wrap: anywhere;
  }
  li small {
    grid-column: 1 / -1;
  }
  .inline-note {
    margin: 0;
    padding: 10px 16px;
    border-top: 1px solid var(--line);
  }
</style>
