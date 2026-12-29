import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { RTCPeerConnection, RTCRtpCodecParameters, MediaStreamTrack, RtpPacket, RtpHeader } from 'werift';
import { RingMediaPeer, parseRingAnswer } from '../src/ring-peer.ts';

function answer(audio = 'opus/48000/2') { return `v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtpmap:111 ${audio}\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 H264/90000\r\na=fmtp:96 packetization-mode=1;profile-level-id=640029\r\n`; }
test('Ring source format is read from actual answer and unsupported channel/codec layouts are rejected', () => {
  assert.deepEqual(parseRingAnswer(answer()), { video: { payloadType: 96 }, audio: { codec: 'opus', payloadType: 111, channels: 2 } });
  assert.equal(parseRingAnswer(answer('PCMU/8000/1')).audio.codec, 'pcmu');
  const both = answer().replace('SAVPF 111', 'SAVPF 111 0').replace('a=rtpmap:111 opus/48000/2', 'a=rtpmap:111 opus/48000/2\r\na=rtpmap:0 PCMU/8000/1');
  assert.equal(parseRingAnswer(both, { videoPayloadType: 96, audioPayloadType: 0 }).audio.codec, 'pcmu');
  assert.throws(() => parseRingAnswer(both, { videoPayloadType: 96, audioPayloadType: 100 }));
  for (const bad of [answer('opus/16000/1'), answer('opus/48000/6'), answer('AAC/48000/1'), answer().replace('packetization-mode=1', 'packetization-mode=0'), ''])
    assert.throws(() => parseRingAnswer(bad));
});
test('public custom peer receives unmodified RTP and source clock reports over an actual loopback WebRTC connection', { timeout: 15_000 }, async () => {
  const peer = new RingMediaPeer({ authorized: true, offline: true });
  const sender = new RTCPeerConnection({ iceServers: [], iceUseIpv6: false, iceAdditionalHostAddresses: ['127.0.0.1'], bundlePolicy: 'disable',
    codecs: { audio: [new RTCRtpCodecParameters({ mimeType: 'audio/opus', clockRate: 48000, channels: 2 })],
      video: [new RTCRtpCodecParameters({ mimeType: 'video/H264', clockRate: 90000,
        parameters: 'packetization-mode=1;profile-level-id=640029;level-asymmetry-allowed=1' })] } });
  const video = new MediaStreamTrack({ kind: 'video' }), audio = new MediaStreamTrack({ kind: 'audio' });
  sender.addTrack(audio); sender.addTrack(video);
  const received: { video: Buffer[]; audio: Buffer[]; videoClocks: number; audioClocks: number } = { video: [], audio: [], videoClocks: 0, audioClocks: 0 };
  peer.onVideoRtp.subscribe(packet => received.video.push(Buffer.from(packet.payload)));
  peer.onAudioRtp.subscribe(packet => received.audio.push(Buffer.from(packet.payload)));
  peer.onVideoRtcp.subscribe(packet => { if (packet.serialize()[1] === 200) received.videoClocks++; });
  peer.onAudioRtcp.subscribe(packet => { if (packet.serialize()[1] === 200) received.audioClocks++; });
  const subscriptions = [peer.onIceCandidate.subscribe(candidate => { void sender.addIceCandidate(candidate).catch(() => {}); }),
    sender.onIceCandidate.subscribe(candidate => { if (candidate) void peer.addIceCandidate(candidate).catch(() => {}); })] as const;
  try {
    const offer = await peer.createOffer(); await sender.setRemoteDescription(offer);
    const response = await sender.createAnswer(); await sender.setLocalDescription(response);
    await peer.acceptAnswer({ type: 'answer', sdp: response.sdp });
    const until = performance.now() + 7000;
    while (sender.connectionState !== 'connected') { if (performance.now() > until) throw new Error('loopback-peer-did-not-connect'); await delay(10); }
    const videoPayload = Buffer.from([0x65, 0x88, 0x84, 0, 1]), audioPayload = Buffer.from([0xf8, 0xff, 0xfe]);
    for (let n = 1; n <= 100; n++) {
      video.writeRtp(new RtpPacket(new RtpHeader({ sequenceNumber: n, timestamp: n * 3000, ssrc: 101, marker: true }), videoPayload));
      audio.writeRtp(new RtpPacket(new RtpHeader({ sequenceNumber: n, timestamp: n * 960, ssrc: 102 }), audioPayload));
      await delay(20);
      if (received.video.length && received.audio.length && received.videoClocks && received.audioClocks) break;
    }
    assert.ok(received.video.length && received.audio.length);
    assert.deepEqual(received.video[0], videoPayload); assert.deepEqual(received.audio[0], audioPayload);
    assert.ok(received.videoClocks && received.audioClocks, 'both source RTP clocks must be observable independently');
    assert.equal(peer.sourceDescription.audio.channels, 2);
    assert.ok(peer.sourceClocks.video && peer.sourceClocks.audio);
  } finally {
    subscriptions[0].unsubscribe(); subscriptions[1].unSubscribe(); await sender.close(); await peer.closeAndWait();
    assert.equal(peer.proveClosed(), true);
  }
});


test('absent, rejected and non-sending microphones are explicit video-only answers', () => {
  for (const sdp of [answer().replace(/m=audio[^]*?(?=m=video)/, ''), answer().replace('m=audio 9', 'm=audio 0'),
    answer().replace('m=video', 'a=inactive\r\nm=video'), answer().replace('m=video', 'a=recvonly\r\nm=video')]) {
    assert.deepEqual(parseRingAnswer(sdp), {video: {payloadType: 96}, audio: {codec: 'disabled'}});
    assert.throws(() => parseRingAnswer(sdp, {videoPayloadType: 96, audioPayloadType: 111}), /unsupported-ring-audio/);
  }
});
