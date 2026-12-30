<script lang="ts">
  import { onDestroy, untrack } from 'svelte';
  import { api, ApiError, errorMessage, operationId } from '../lib/api.ts';
  import {
    canResumeReset,
    liveFailureMessage,
    needsAttention,
    pairingIdentity,
    samePairingScope,
    selectionBody,
    tri,
  } from '../lib/model.ts';
  import { cameraDetailTarget, noncameraDevice } from '../lib/noncamera.ts';
  import {
    recordingActivity,
    recordingCamera,
    recordingEligibility,
    deliveryLabel,
    recordingReadiness,
  } from '../lib/recording.ts';
  import { cameraControl } from '../lib/camera-light.ts';
  import {
    cameraPrivacy,
    privacyAccess,
    privacyBody,
    privacyReason,
    validPrivacyPage,
  } from '../lib/privacy.ts';
  import type {
    StateEnvelope,
    CameraPage,
    PairingCamera,
    PairingSecret,
    Operation,
    CameraPrivacyMode,
    CameraPrivacyPage,
    CameraControlPage,
  } from '../lib/types.ts';
  import Row from '../components/Row.svelte';
  import Status from '../components/Status.svelte';
  import Icon from '../components/Icon.svelte';
  import Confirm from '../components/Confirm.svelte';
  import PairingCode from '../components/PairingCode.svelte';
  import OperationStatus from '../components/OperationStatus.svelte';
  import NoncameraDevices from '../components/NoncameraDevices.svelte';
  import CameraLighting from '../components/CameraLighting.svelte';
  import RecordingActivity from '../components/RecordingActivity.svelte';
  let {
    snapshot,
    fresh,
    deviceId,
    generation,
    reauthenticate,
    notify,
    refresh,
  }: {
    snapshot: StateEnvelope | null;
    fresh: boolean;
    deviceId: string;
    generation: string;
    reauthenticate: () => Promise<boolean>;
    notify: (s: string) => void;
    refresh: () => Promise<void>;
  } = $props();
  let search = $state('');
  let filter = $state('');
  let selection = $state<CameraPage | null>(null);
  let pairing = $state<CameraPage<PairingCamera> | null>(null);
  let recording = $state<CameraPage | null>(null);
  let controls = $state<CameraControlPage | null>(null);
  let privacy = $state<CameraPrivacyPage | null>(null);
  let secret = $state<PairingSecret | null>(null);
  let error = $state('');
  let loading = $state(false);
  let busy = $state(false);
  let confirmation = $state<'reset' | 'siren' | 'recording' | 'privacy' | null>(null);
  let operation = $state<Operation | null>(null);
  let controlOperation = $state('');
  let stopOperation = $state<Operation | null>(null);
  let stopping = $state('');
  let stopError = $state('');
  let serial = 0;
  let destroyed = false;
  let operationScope = '';
  const device = $derived(cameraDetailTarget(snapshot, deviceId));
  const cameraKey = $derived(device?.camera_id ?? '');
  const cameraGeneration = $derived(device?.scope.device_generation);
  const noncamera = $derived(snapshot?.state?.noncamera);
  const otherDevice = $derived(noncameraDevice(noncamera, deviceId));
  const matches = $derived(
    (snapshot?.state?.devices ?? []).filter(
      (d) =>
        `${d.name} ${d.model}`.toLocaleLowerCase().includes(search.toLocaleLowerCase()) &&
        (!filter ||
          (filter === 'attention'
            ? needsAttention(d, fresh)
            : filter === 'selected'
              ? d.homekit.selected
              : !d.homekit.selected)),
    ),
  );
  const pair = $derived(pairing?.cameras.find((d) => d.camera_id === device?.camera_id));
  const alreadyPaired = $derived(fresh && pair?.paired_known === true && pair.paired === true);
  const canReveal = $derived(
    pair?.paired_known === true &&
      pair.paired === false &&
      pair.published === true &&
      pair.pairing_revision != null &&
      !pair.pending_reset,
  );
  const permission = $derived(recordingCamera(recording, device));
  const recordingFresh = $derived(fresh && recording?.available === true);
  const activity = $derived(recordingActivity(recordingFresh, permission?.trace));
  const eligibility = $derived(
    recordingEligibility(
      fresh,
      device?.homekit.selected === true,
      recording?.available,
      permission,
    ),
  );
  const batteryCapable = $derived(device?.capabilities.includes('battery') === true);
  const control = $derived(cameraControl(controls, device));
  // The shared state already carries the owner control scope. A slow detail
  // request must not hide Stop, even while waiting for the initial read.
  const hasSiren = $derived(
    controls ? control?.has_siren === true : device?.capabilities.includes('siren') === true,
  );
  const canStop = $derived(
    fresh &&
      snapshot?.web.siren_stop_available !== false &&
      !snapshot?.web.draining &&
      !stopping &&
      hasSiren &&
      device &&
      device.scope.profile_id === snapshot?.state?.scope.profile_id &&
      device.scope.account_generation === snapshot?.state?.scope.account_generation,
  );
  const stopUnsettled = $derived(
    !!stopping || stopOperation?.status === 'unknown' || stopOperation?.status === 'pending',
  );
  const privacyCamera = $derived(cameraPrivacy(privacy, device));
  const privacyFresh = $derived(fresh && privacyCamera?.source_fresh === true);
  const privacyEffectiveFresh = $derived(fresh && privacy?.available === true && !!privacyCamera);
  const unsettled = $derived(operation?.status === 'unknown' || operation?.status === 'pending');
  const writable = $derived(
    fresh && snapshot?.web.accepting_operations !== false && !snapshot?.web.draining,
  );
  const disabled = $derived(!writable || busy || unsettled);
  const evidence = $derived(
    JSON.stringify([
      snapshot?.state?.homekit.recording_revision,
      device?.observed.privacy_revision,
      device?.observed.live_allowed,
      device?.observed.recording_allowed,
      device?.homekit.recording_active,
      device?.homekit.recording_audio_active,
      device?.homekit.latest_delivery,
      device?.homekit.delivery_failure,
    ]),
  );
  let detailRequest: AbortController | undefined;
  const expiry = new Map<string, ReturnType<typeof setTimeout>>();
  function cancelReads() {
    detailRequest?.abort();
    detailRequest = undefined;
    for (const id of expiry.values()) clearTimeout(id);
    expiry.clear();
    serial++;
    loading = false;
  }
  $effect(() => {
    const key = cameraKey;
    const epoch = generation;
    const scope = JSON.stringify([key, epoch, cameraGeneration]);
    if (operationScope !== scope) {
      previousEvidence = untrack(() => evidence);
      disconnected = false;
      operation = null;
      controlOperation = '';
      stopOperation = null;
      stopping = '';
      stopError = '';
      confirmation = null;
      operationScope = scope;
    }
    if (key && epoch) {
      untrack(load);
      const timer = setInterval(() => {
        if (fresh && !document.hidden) readDetails(false);
      }, 10_000);
      return () => {
        clearInterval(timer);
        cancelReads();
      };
    } else {
      cancelReads();
      secret = null;
      pairing = null;
      selection = null;
      recording = null;
      controls = null;
      privacy = null;
      loading = false;
      confirmation = null;
    }
  });
  let previousEvidence = '';
  let disconnected = false;
  $effect(() => {
    const next = evidence;
    if (!fresh) {
      secret = null;
      confirmation = null;
      disconnected = true;
      if (document.hidden) untrack(load);
    } else {
      if (previousEvidence && previousEvidence !== next) untrack(load);
      else if (disconnected) untrack(() => readDetails(false));
      disconnected = false;
    }
    previousEvidence = next;
  });
  $effect(() => {
    if (!canReveal) secret = null;
  });
  onDestroy(() => {
    destroyed = true;
    serial++;
    secret = null;
  });
  function load() {
    cancelReads();
    secret = null;
    pairing = null;
    selection = null;
    recording = null;
    controls = null;
    privacy = null;
    error = '';
    if (device && fresh) readDetails(true);
  }

  function readDetails(manual: boolean) {
    if (destroyed || !device || !fresh) return;
    detailRequest?.abort();
    const request = new AbortController();
    detailRequest = request;
    const token = serial;
    const started = performance.now();
    if (manual) loading = true;
    let pending = 5;
    // End held reads before the next poll, keeping manual refresh available.
    const deadline = setTimeout(() => request.abort(), 9_000);
    request.signal.addEventListener('abort', () => clearTimeout(deadline), { once: true });
    // Each panel owns its evidence and expires independently. A held read
    // cannot keep other controls disabled or extend the previous observation.
    async function panel<T>(path: string, publish: (value: T | null) => void) {
      const current = () => !destroyed && token === serial && request === detailRequest;
      try {
        const value = await api.get<T>(path, request.signal);
        if (!current()) return;
        const remaining = 15_000 - (performance.now() - started);
        if (remaining <= 0) {
          publish(null);
          return;
        }
        publish(value);
        clearTimeout(expiry.get(path));
        expiry.set(
          path,
          setTimeout(() => {
            if (!destroyed && token === serial) publish(null);
          }, remaining),
        );
      } catch (reason) {
        if (current()) {
          publish(null);
          error = errorMessage(reason);
        }
      } finally {
        if (current() && --pending === 0) {
          clearTimeout(deadline);
          loading = false;
        }
      }
    }
    void panel<CameraPage>('selection', (value) => (selection = value));
    void panel<CameraPage<PairingCamera>>('pairing', (value) => (pairing = value));
    void panel<CameraPage>('recording', (value) => (recording = value));
    void panel<CameraControlPage>('controls', (value) => (controls = value));
    void panel<unknown>('privacy', (value) => {
      privacy = validPrivacyPage(value) ? value : null;
      if (value !== null && !privacy)
        error =
          'Halo returned incomplete camera privacy information. Refresh this device before saving privacy changes.';
    });
  }
  async function mutate(path: string, body: Record<string, unknown>, id: string) {
    busy = true;
    error = '';
    secret = null;
    controlOperation = path === 'controls' ? id : '';
    const target = deviceId;
    const expected = generation;
    try {
      const value = await api.post<Operation>(path, { ...body, operation_id: id });
      if (destroyed || target !== deviceId || expected !== generation) return;
      operation = value;
      if (operation.status === 'completed') {
        notify('Halo received the change.');
        await refresh();
        load();
      } else if (path === 'controls') {
        await refresh();
        load();
      } else if (path === 'pairing/reset' && operation.status === 'pending') load();
    } catch (e) {
      if (destroyed || target !== deviceId || expected !== generation) return;
      error = errorMessage(e);
      if (e instanceof ApiError && e.possiblySent) {
        operation = { operation_id: id, status: 'unknown', possibly_sent: true };
        if (path === 'controls') {
          await refresh();
          load();
        }
      }
    } finally {
      busy = false;
      confirmation = null;
    }
  }
  async function select(enabled: boolean) {
    if (!device || !selection || disabled) return;
    const id = operationId();
    await mutate('selection', selectionBody(device, selection.revision, enabled, id), id);
  }
  async function reveal() {
    if (!pairing || !pair || disabled || !canReveal) return;
    const expected = generation;
    const target = deviceId;
    const requestSerial = serial;
    const requestedScope = { generation: expected, deviceId: target, serial: requestSerial };
    if (
      !(await reauthenticate()) ||
      destroyed ||
      !samePairingScope(requestedScope, { generation, deviceId, serial }) ||
      !fresh ||
      !canReveal
    )
      return;
    busy = true;
    error = '';
    try {
      const value = await api.post<PairingSecret>('pairing/reveal', pairingIdentity(pairing, pair));
      if (
        !destroyed &&
        samePairingScope(requestedScope, { generation, deviceId, serial }) &&
        value.camera_id === device?.camera_id &&
        !document.hidden &&
        fresh &&
        canReveal &&
        device?.homekit.selected
      )
        secret = value;
    } catch (e) {
      if (!destroyed && samePairingScope(requestedScope, { generation, deviceId, serial }))
        error = errorMessage(e);
    } finally {
      busy = false;
    }
  }
  async function reset() {
    if (!pairing || !pair) return;
    confirmation = null;
    const expected = generation;
    const target = deviceId;
    const requestSerial = serial;
    const requestedScope = { generation: expected, deviceId: target, serial: requestSerial };
    if (
      !(await reauthenticate()) ||
      destroyed ||
      !samePairingScope(requestedScope, { generation, deviceId, serial }) ||
      !fresh
    )
      return;
    const id =
      pair.pending_reset && pair.reset_operation_id ? pair.reset_operation_id : operationId();
    await mutate('pairing/reset', pairingIdentity(pairing, pair), id);
  }
  async function stopSiren() {
    if (!device || !canStop) return;
    const id = operationId();
    stopping = id;
    stopOperation = null;
    stopError = '';
    confirmation = null;
    try {
      const result = await api.post<Operation>('controls', {
        profile_id: device.scope.profile_id,
        account_generation: device.scope.account_generation,
        camera_id: device.camera_id,
        device_generation: device.scope.device_generation,
        operation_id: id,
        control: 'siren',
        enabled: false,
      });
      if (!destroyed && stopping === id) stopOperation = result;
    } catch (e) {
      if (destroyed || stopping !== id) return;
      stopError = errorMessage(e);
      if (e instanceof ApiError && e.possiblySent)
        stopOperation = { operation_id: id, status: 'unknown', possibly_sent: true };
    } finally {
      if (stopping === id) stopping = '';
    }
  }
  async function command(kind: 'light' | 'siren', enabled: boolean) {
    if (
      !device ||
      !controls ||
      !control ||
      !writable ||
      busy ||
      (kind === 'siren' && (!enabled || !control.has_siren || stopUnsettled)) ||
      (unsettled && (enabled || operation?.status === 'pending'))
    )
      return;
    if (kind === 'siren') {
      if (confirmation !== 'siren') {
        confirmation = 'siren';
        return;
      }
      // Close the modal before awaiting On so Stop is immediately reachable.
      confirmation = null;
      stopOperation = null;
      stopError = '';
    }
    const id = operationId();
    await mutate(
      'controls',
      {
        profile_id: controls.profile_id,
        account_generation: controls.account_generation,
        camera_id: device.camera_id,
        device_generation: control.device_generation,
        control: kind,
        enabled,
      },
      id,
    );
  }
  async function setRecordingPermission(enabled: boolean) {
    if (!device || !recording || !permission || disabled || (enabled && !eligibility.eligible))
      return;
    if (enabled && confirmation !== 'recording') {
      confirmation = 'recording';
      return;
    }
    const id = operationId();
    await mutate(
      enabled ? 'recording/permission' : 'recording/warm',
      {
        profile_id: recording.profile_id,
        account_generation: recording.account_generation,
        camera_id: device.camera_id,
        expected_revision: recording.revision,
        enabled,
      },
      id,
    );
  }
  async function setPrivacy(mode: CameraPrivacyMode, confirmed = false) {
    if (!device || !privacy || !privacyCamera || disabled || !privacy.available) return;
    if (mode === 'homekit' && !confirmed) {
      confirmation = 'privacy';
      return;
    }
    const requestedScope = { generation, deviceId, serial };
    const body = privacyBody(privacy, device, mode);
    confirmation = null;
    busy = true;
    try {
      if (
        !(await reauthenticate()) ||
        destroyed ||
        !samePairingScope(requestedScope, { generation, deviceId, serial }) ||
        !fresh
      )
        return;
      await mutate('privacy', body, operationId());
    } catch (e) {
      if (!destroyed && samePairingScope(requestedScope, { generation, deviceId, serial }))
        error = errorMessage(e);
    } finally {
      busy = false;
    }
  }
</script>

{#if !deviceId}
  <div class="page-intro">
    <h2>Devices</h2>
    <p>Your Ring cameras, other devices, and their current integration state.</p>
  </div>
  <div class="searchbar">
    <input
      type="search"
      aria-label="Search devices"
      placeholder="Search devices"
      bind:value={search}
    /><select aria-label="Filter HomeKit selection" bind:value={filter}
      ><option value="">All cameras</option><option value="selected">Selected for HomeKit</option
      ><option value="unselected">Not selected</option><option value="attention"
        >Needs attention</option
      ></select
    >
  </div>
  <h3>Cameras</h3>
  <div class="group">
    {#each matches as item (item.id)}<a
        class="device-link"
        href={`#/devices/${encodeURIComponent(item.id)}`}
        ><Icon name={item.kind === 'doorbell' ? 'bell' : 'camera'} /><span class="row-label"
          ><span>{item.name}</span><small>{item.model || 'Ring camera'}</small>
          <small
            >Live access {privacyAccess(fresh, item.observed.live_allowed)} · Recording access {privacyAccess(
              fresh,
              item.observed.recording_allowed,
            )}</small
          >
          {#if item.homekit.selected}
            {#if liveFailureMessage(item, fresh)}
              <small>{liveFailureMessage(item, fresh)}</small>
            {/if}
            <small
              >Recording {fresh
                ? tri(item.homekit.recording_eligible, 'eligible', 'ineligible')
                : 'unknown'} · {deliveryLabel(fresh, item)}</small
            >
          {/if}
        </span><span class="device-status"
          ><Status
            value={fresh ? item.observed.source_available : null}
            yes="Source available"
            no="Source unavailable"
          /><span class="badge"
            >{item.homekit.selected
              ? fresh && item.homekit.published != null
                ? tri(item.homekit.published, 'Published', 'Not published')
                : 'Publication unknown'
              : 'Not selected'}</span
          ></span
        ><Icon name="next" size={16} /></a
      >{:else}<div class="empty">
        {!snapshot?.state
          ? 'Camera inventory is unavailable while Halo reconnects. Saved cameras have not been removed.'
          : search || filter
            ? 'No cameras match your search or filters.'
            : 'No cameras are currently discovered. Check the Ring connection in Settings.'}
      </div>{/each}
  </div>
  {#if search || filter}<div class="actions">
      <button
        onclick={() => {
          search = '';
          filter = '';
        }}>Clear camera search and filters</button
      >
    </div>{/if}
  <p class="inline-note">
    Historical HomeKit accessories remain in <a href="#/integrations">Integrations</a> if a source device
    is temporarily missing.
  </p>
  <NoncameraDevices
    monitoring={noncamera}
    inventoryAvailable={!!snapshot?.state}
    {search}
    {fresh}
    {generation}
    {reauthenticate}
    {notify}
    {refresh}
  />
{:else if otherDevice}
  <NoncameraDevices
    monitoring={noncamera}
    device={otherDevice}
    {fresh}
    {generation}
    {reauthenticate}
    {notify}
    {refresh}
  />
{:else if !device}<a href="#/devices">← Devices</a>
  <div class="empty">
    <h2>
      {snapshot?.state ? 'Device is no longer available' : 'Device information is unavailable'}
    </h2>
    <p>
      {snapshot?.state
        ? 'Its account or inventory scope changed. Refresh the device list.'
        : 'Halo is reconnecting. This does not mean the device or its pairing was removed.'}
    </p>
    <button onclick={refresh}>Refresh device list</button>
  </div>
{:else}
  <div class="detail-heading">
    <a href="#/devices" aria-label="Back to devices"><Icon name="back" /></a>
    <div>
      <h2>{device.name}</h2>
      <p class="muted">{device.model || 'Ring camera'}</p>
    </div>
  </div>
  <div class="actions">
    <button onclick={load} disabled={busy || loading}>
      {loading ? 'Refreshing details…' : 'Refresh camera details'}
    </button>
  </div>
  {#if error}<div class="notice error" role="alert">
      {error}
      <div class="actions"><button onclick={load} disabled={busy}>Refresh details</button></div>
    </div>{/if}
  {#if loading}<p role="status" class="inline-note">Loading device administration…</p>{/if}
  {#if operation}<OperationStatus
      {operation}
      onupdate={(value) => {
        if (!operation?.operation_id || value.operation_id !== operation.operation_id) return;
        operation = value;
        if (
          value.status === 'completed' ||
          (value.operation_id === controlOperation && value.status !== 'pending')
        ) {
          void refresh();
          void load();
        }
      }}
    />{/if}
  <h3>Source</h3>
  {#if liveFailureMessage(device, fresh)}
    <p class="notice" role="status">{liveFailureMessage(device, fresh)}</p>
  {/if}
  <div class="group">
    <Row title="Ring availability" subtitle="Latest source observation"
      ><Status value={fresh ? device.observed.source_available : null} /></Row
    ><Row title="HomeKit publication"
      ><span>{fresh ? tri(device.homekit.published, 'Published', 'Not published') : 'Unknown'}</span
      ></Row
    >
    <Row title="Effective privacy"
      ><span
        >Live {privacyAccess(
          fresh,
          device.observed.live_allowed ?? privacyCamera?.effective_live_allowed,
        )} · Recording {privacyAccess(
          fresh,
          device.observed.recording_allowed ?? privacyCamera?.effective_recording_allowed,
        )}</span
      ></Row
    >
    <Row title="Event recording"
      ><span
        >{fresh
          ? tri(device.homekit.recording_eligible, 'Eligible', 'Ineligible')
          : 'Unknown'}</span
      ></Row
    >
    <Row title="Latest delivery"><span>{deliveryLabel(fresh, device, activity)}</span></Row>
    <Row title="Battery"
      ><span
        >{!fresh
          ? 'Unknown'
          : device.observed.battery_percent == null
            ? 'Not reported'
            : `${device.observed.battery_percent}%`}</span
      ></Row
    >
  </div>
  <h3>HomeKit</h3>
  <div class="group">
    <Row title="Expose in Apple Home" subtitle="Changes only this camera’s selection"
      ><input
        aria-label={`Expose ${device.name} in Apple Home`}
        type="checkbox"
        role="switch"
        checked={device.homekit.selected}
        disabled={disabled || !selection}
        onchange={(event) => {
          event.currentTarget.checked = device.homekit.selected;
          void select(!device.homekit.selected);
        }}
      /></Row
    >
    <Row title="Paired" subtitle="Checked separately from publication"
      ><Status
        value={fresh && pair?.paired_known ? pair.paired : null}
        yes="Paired"
        no="Not paired"
      /></Row
    >
    <Row
      title="Pairing code"
      subtitle={alreadyPaired
        ? 'No code is needed for this Home. To move to another Home, remove this camera from its current Apple Home first; reset here only if pairing remains.'
        : !fresh || pair?.paired_known !== true
          ? 'Pairing status is unknown. Refresh this device before requesting a code.'
          : 'Hidden until you confirm your Halo password'}
    >
      {#if alreadyPaired}<span>Already paired</span>
      {:else}<button disabled={disabled || !canReveal} onclick={reveal}>Reveal code</button>
        {#if fresh && pair?.paired_known !== true}<button disabled={busy || loading} onclick={load}
            >Refresh pairing status</button
          >{/if}
      {/if}
    </Row>
    <Row
      title={pair?.pending_reset ? 'Pending pairing reset' : 'Reset pairing'}
      subtitle="Removes this camera’s HomeKit pairing and briefly interrupts the adapter"
      ><button
        class="danger"
        disabled={!writable ||
          busy ||
          !pair?.selected ||
          pair.pairing_revision == null ||
          (unsettled && !canResumeReset(pair, operation?.operation_id))}
        onclick={() => (confirmation = 'reset')}
        >{pair?.pending_reset ? 'Resume reset…' : 'Reset…'}</button
      ></Row
    >
  </div>
  {#if secret}<PairingCode {secret} onhide={() => (secret = null)} />{/if}
  <h3>Privacy</h3>
  <div class="group">
    <Row
      title="Use Apple Home privacy controls"
      subtitle="Default: follow Ring privacy. This per-camera choice controls how Halo applies Ring’s reported privacy settings."
      ><input
        type="checkbox"
        role="switch"
        aria-label="Use Apple Home privacy controls"
        checked={privacyCamera?.mode === 'homekit'}
        disabled={disabled || !privacyCamera || privacy?.available !== true}
        onchange={(event) => {
          event.currentTarget.checked = privacyCamera?.mode === 'homekit';
          void setPrivacy(privacyCamera?.mode === 'homekit' ? 'ring' : 'homekit');
        }}
      /></Row
    >
    <Row title="Saved privacy choice"
      ><span
        >{privacyCamera?.mode === 'homekit'
          ? 'Apple Home'
          : privacyCamera?.mode === 'ring'
            ? 'Follow Ring'
            : 'Unavailable'}</span
      ></Row
    >
    <Row
      title="Live View source access"
      subtitle={`Ring reports Live View: ${privacyAccess(privacyFresh, privacyCamera?.ring_live_allowed)}.`}
      ><span>{privacyAccess(privacyEffectiveFresh, privacyCamera?.effective_live_allowed)}</span
      ></Row
    >
    <Row
      title="Recording source access"
      subtitle={`Ring permits recording source: ${privacyAccess(privacyFresh, privacyCamera?.ring_recording_allowed)}. Apple Home recording preferences still apply.`}
      ><span
        >{privacyAccess(privacyEffectiveFresh, privacyCamera?.effective_recording_allowed)}</span
      ></Row
    >
    <Row
      title="Snapshot source access"
      subtitle={`Ring permits snapshot source: ${privacyAccess(privacyFresh, privacyCamera?.ring_snapshot_allowed)}.`}
      ><span>{privacyAccess(privacyEffectiveFresh, privacyCamera?.effective_snapshot_allowed)}</span
      ></Row
    >
    <Row
      title="Audio capture source access"
      subtitle={`Ring reports audio recording: ${privacyAccess(privacyFresh, privacyCamera?.ring_audio_allowed)}. Apple Home microphone preferences still apply.`}
      ><span>{privacyAccess(privacyEffectiveFresh, privacyCamera?.effective_audio_allowed)}</span
      ></Row
    >
  </div>
  {#if privacyCamera?.reason}<p class="inline-note">{privacyReason(privacyCamera.reason)}</p>{/if}
  <p class="inline-note">
    Following Ring privacy blocks event recording and snapshots when motion recording is off. Manual
    Live View is checked separately. Source access does not mean a stream or recording is active.
    Halo cannot override restrictions enforced by Ring or change Ring cloud recording. Ring mode
    changes take effect after the next source refresh. Following Ring privacy blocks source access
    while that information is stale or unknown. These permissions were reported at the last camera
    details refresh; refresh the details to check for changes.
  </p>
  <h3>Recording</h3>
  <div class="group">
    <Row title="Recording eligibility" subtitle={eligibility.detail}
      ><span>{eligibility.label}</span></Row
    >
    <Row
      title="Allow HomeKit event recording"
      subtitle="Halo opens a recording stream only after a new Ring event and a matching Apple Home request. No idle capture."
      ><input
        type="checkbox"
        role="switch"
        aria-label="Allow HomeKit event recording"
        checked={permission?.owner_warm === true}
        disabled={disabled ||
          !permission ||
          (permission.owner_warm !== true && !eligibility.eligible)}
        onchange={(event) => {
          event.currentTarget.checked = permission?.owner_warm === true;
          void setRecordingPermission(permission?.owner_warm !== true);
        }}
      /></Row
    >
    <Row
      title="Recording status"
      subtitle="As of the last refresh. Check the Apple Home timeline to confirm a clip was saved and plays."
      ><span>{recordingReadiness(recordingFresh, permission?.warm_state, activity)}</span></Row
    >
    <Row
      title="Apple Home recording"
      subtitle="Choose when to record and whether to include audio in Apple Home."
      ><span>{fresh ? tri(device.homekit.recording_active, 'Enabled', 'Disabled') : 'Unknown'}</span
      ></Row
    >
    <Row title="Apple Home recording audio"
      ><span
        >{fresh
          ? tri(device.homekit.recording_audio_active, 'Enabled', 'Disabled')
          : 'Unknown'}</span
      ></Row
    >
    <RecordingActivity {activity} empty={recordingFresh && permission?.trace === null} />
  </div>
  {#if control?.has_light === true}<CameraLighting
      lighting={control.lighting}
      legacyLight={device.observed.light}
      {fresh}
      onDisabled={disabled}
      offDisabled={!writable || busy || operation?.status === 'pending'}
      oncommand={(enabled) => void command('light', enabled)}
    />{/if}
  {#if hasSiren}<h3>Camera controls</h3>
    <div class="group">
      <Row title="Siren" subtitle="Ring command is bounded to 30 seconds" icon="bell">
        <button
          class="danger"
          disabled={disabled || !control || stopUnsettled}
          onclick={() => command('siren', true)}>Sound siren…</button
        >
        <button disabled={!canStop} onclick={stopSiren}>{stopping ? 'Stopping…' : 'Stop'}</button>
      </Row>
    </div>
    {#if stopError}<p class="notice error" role="alert">{stopError}</p>{/if}
    {#if stopOperation}
      <h3>Siren Stop request</h3>
      <OperationStatus
        operation={stopOperation}
        onupdate={(value) => {
          if (stopOperation?.operation_id === value.operation_id) stopOperation = value;
        }}
      />
    {/if}
  {/if}
  <p class="inline-note">
    Accepted commands are not proof of physical state. Stream and audio quality are tested through
    Apple Home.
  </p>
{/if}
{#if confirmation === 'reset' && device}<Confirm
    title={`Reset ${device.name}?`}
    onclose={() => (confirmation = null)}
    ><p>
      This removes only this camera’s HomeKit pairing. You will need to add it to Apple Home again.
      Other camera connections may briefly pause while the adapter resets.
    </p>
    <div class="actions end">
      <button onclick={() => (confirmation = null)}>Cancel</button><button
        class="danger"
        onclick={reset}>Confirm reset</button
      >
    </div></Confirm
  >
{:else if confirmation === 'siren' && device}<Confirm
    title={`Sound ${device.name}’s siren?`}
    onclose={() => (confirmation = null)}
    ><p>The camera siren may be loud. Halo bounds this command to 30 seconds.</p>
    <div class="actions end">
      <button onclick={() => (confirmation = null)}>Cancel</button><button
        class="danger"
        onclick={() => command('siren', true)}>Sound siren</button
      >
    </div></Confirm
  >
{:else if confirmation === 'privacy'}<Confirm
    title="Use Apple Home privacy controls?"
    onclose={() => (confirmation = null)}
    ><p>
      In the Ring app, allow Live View and enable motion detection/recording for this camera in
      every mode you intend to use. Allow Ring audio recording if you want audio in Apple Home. Then
      choose when to stream or record in Apple Home. Halo cannot override restrictions enforced by
      Ring or change Ring cloud recording.
    </p>
    <p>
      This changes only this camera’s saved privacy choice. Your Halo password is required to save.
    </p>
    <div class="actions end">
      <button onclick={() => (confirmation = null)}>Cancel</button><button
        class="primary"
        onclick={() => setPrivacy('homekit', true)}>Continue</button
      >
    </div></Confirm
  >
{:else if confirmation === 'recording'}<Confirm
    title="Allow HomeKit event recording?"
    onclose={() => (confirmation = null)}
    ><p>
      HomeKit Secure Video is experimental. This permission applies only to this camera. Halo waits
      for a new Ring event and a matching Apple Home request before opening a recording stream.
    </p>
    <p>
      Halo keeps no idle stream. Clips may miss the start of an event. Choose recording and audio
      separately in Apple Home.
    </p>
    {#if batteryCapable}
      <p>This camera supports battery power. Frequent events can use more battery.</p>
    {/if}
    <div class="actions end">
      <button onclick={() => (confirmation = null)}>Cancel</button><button
        class="primary"
        onclick={() => setRecordingPermission(true)}>Allow recording</button
      >
    </div></Confirm
  >{/if}
