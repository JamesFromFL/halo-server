# Halo Server development checkpoint

December 2026

The [refresh audit](refresh-audit.md) describes the starting point. The main branch runs the Python server, HomeKit adapter and web console. The separate [one-camera prototype](https://github.com/JamesFromFL/halo-server/tree/one-camera-prototype) contains the TypeScript and supervised FFmpeg experiments. Its public version uses synthetic identifiers and refuses hardware access.

## Current behavior

- Enabling recording gives a camera permission to handle an eligible event. A fresh Ring event and the matching HomeKit request must both arrive before Halo opens a recording source. Startup, account renewal and idle monitoring do not require a recording stream.
- Recording permission defaults to off for a new account profile. Apple Home receives the recording services only after the owner enables **Devices → camera → Recording → Allow HomeKit event recording** in Halo. See the [recording and privacy guide](../server-guide.md#recording-and-privacy).
- Apple Home controls the selected format, audio and recording schedule. Ring privacy can block source access. A notification subscription alone does not prove motion detection is enabled.
- An interactive Ring sign-in creates a new profile. Existing pairing keys and control grants stay with the old profile. Camera accessories pair separately from the bridge.
- A cold start cannot provide footage from before the event. The beginning of an event can be missing. Continuous streaming must stay off.

## Evidence so far

| Area | Result | Limit |
| --- | --- | --- |
| Source ownership | Seven simulated cameras stayed idle for ten simulated hours through policy changes and restarts. | Offline test. |
| Media | The isolated prototype produced steady video and natural audio on two manual openings. Both closes released the source. | A single physical camera. The deployed server uses a different pipeline. |
| Recording | A synthetic HomeKit peer received decodable H.264 and AAC fragments and acknowledged the final data. A physical Home hub separately selected a recording format. | Neither observation establishes an Apple Home timeline clip. |
| Motion | The last controlled walk produced no Ring history entry. A later metadata check found motion detection disabled by the active mode. | The switch was not sampled during the walk. Recording delivery could not be evaluated. |
| Deployment | The managed server restored its Ring event connection and published the camera accessories and bridge. Discovery was verified from a second machine. The idle check showed zero active or retiring sources. | Discovery alone does not verify playback. |

The initial safety pass covered S01–S07 and R01. The second pass covered event admission, push registration and diagnostics, recording delivery and the prototype media checks. A pre-integration offline run passed 4,755 Python tests, 346 adapter tests and 83 web tests. The recovered media changes were checked separately. The last publication check passed 458 focused Python tests, 364 adapter tests and 83 web tests. These counts overlap.

## Next work

1. Confirm that the recording permission and Apple Home settings are visible for one authorized camera. Verify the selected recording format separately from the recording and audio switches.
2. Before any authorized motion run, check Ring detection and effective privacy using read-only metadata. Trace one event from Ring through the HomeKit motion write, recording request, first media, fragment handoff, acknowledgment and source release.
3. Verify an actual playable Apple Home timeline item with sound. Measure lost opening footage and confirm a return to zero media sessions. Treat the recording milestone as open until this succeeds.
4. Continue with the control and device findings in the [audit](refresh-audit.md#recommended-sequence), followed by packaging and interface work. Use synthetic fixtures for controls. No previous hardware authorization transfers to a new session.
