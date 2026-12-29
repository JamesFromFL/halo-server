#!/usr/bin/env python3
"""Generated-only audio-vs-lowdelay comparison; no camera/account/private-media input."""
from pathlib import Path
import hashlib,json,math,subprocess,tempfile,time
import numpy as np

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'evidence/received-media/opus-application-comparison.json'
FF=['/usr/bin/ffmpeg','-v','error','-nostdin','-y','-threads','1']
RATE=48000
SECONDS=12

def run(args):
    return subprocess.run(args,capture_output=True,check=True,timeout=20).stdout

def packets(path):
    data=path.read_bytes();offset=0;pending=bytearray();result=[];preskip=None
    while offset<len(data):
        assert data[offset:offset+4]==b'OggS'
        count=data[offset+26];lengths=data[offset+27:offset+27+count];pos=offset+27+count
        for length in lengths:
            pending.extend(data[pos:pos+length]);pos+=length
            if length<255:
                if pending.startswith(b'OpusHead'):preskip=int.from_bytes(pending[10:12],'little')
                elif not pending.startswith(b'OpusTags'):result.append(bytes(pending))
                pending.clear()
        offset=pos
    return result,preskip

def describe(path):
    encoded,preskip=packets(path);toc={};modes={};channels={};duration={}
    for p in encoded:
        config=p[0]>>3;toc[str(config)]=toc.get(str(config),0)+1
        mode='SILK' if config<12 else 'HYBRID' if config<16 else 'CELT';modes[mode]=modes.get(mode,0)+1
        ch=2 if p[0]&4 else 1;channels[str(ch)]=channels.get(str(ch),0)+1
        frame=[10,20,40,60][config&3] if config<12 else [10,20][config&1] if config<16 else [2.5,5,10,20][config&3]
        frames=1 if p[0]&3==0 else 2 if p[0]&3 in [1,2] else p[1]&63
        ms=frame*frames;duration[str(ms)]=duration.get(str(ms),0)+1
    return {'packets':len(encoded),'configurations':toc,'modes':modes,'codedChannels':channels,'packetDurationsMs':duration,
      'encodedPayloadBytes':sum(map(len,encoded)),'observedPayloadKbps':sum(map(len,encoded))*8/SECONDS/1000,
      'containerPreSkip48kSamples':preskip,'codecLookaheadMsFromEncoderHeader':preskip/48}

def decode(path,rate):
    return np.frombuffer(run(FF+['-c:a','libopus','-i',str(path),'-ac','1','-ar',str(rate),'-f','f32le','pipe:1']),dtype='<f4').astype(np.float64)

def align(reference,decoded,rate):
    size=1<<(len(reference)+len(decoded)-2).bit_length()
    corr=np.fft.irfft(np.fft.rfft(decoded,size)*np.conj(np.fft.rfft(reference,size)),size)
    lags=np.arange(-rate//20,rate//20+1);lag=int(lags[np.argmax(corr[lags%size])])
    a,b=(reference[:len(decoded)-lag],decoded[lag:]) if lag>=0 else (reference[-lag:],decoded[:len(reference)+lag])
    n=min(len(a),len(b));return a[:n],b[:n],lag

def metrics(a,b):
    power=float(np.mean(a*a));error=float(np.mean((a-b)**2));denom=float(np.dot(a,a));bd=float(np.dot(b,b));cross=float(np.dot(a,b))
    return {'samples':len(a),'referenceRms':math.sqrt(power),'decodedRms':math.sqrt(bd/len(b)),
      'snrDb':10*math.log10(max(power,1e-30)/max(error,1e-30)),'normalizedCorrelation':cross/math.sqrt(max(denom*bd,1e-60)),
      'gain':cross/max(denom,1e-30),'rmsRetention':math.sqrt(bd/max(denom,1e-30)),
      'decodedNearFullScaleSamples':int(np.sum(np.abs(b)>=32767/32768)),
      'decodedExactZeroSamples':int(np.sum(b==0)),'decodedPeak':float(np.max(np.abs(b)))}

def stimulus():
    t=np.arange(RATE*SECONDS)/RATE;rng=np.random.default_rng(20261119)
    noise=rng.normal(0,1,len(t));noise=np.convolve(noise,np.ones(5)/math.sqrt(5),mode='same')
    x=np.zeros_like(t)
    def add(start,end,value):
        region=(t>=start)&(t<end);x[region]+=value[region]
    add(.5,2,.0007*np.sin(2*np.pi*(191*t+39*t*t)))
    add(2,4,.001*noise+.0002*np.sin(2*np.pi*173*t)+.0004*np.sin(2*np.pi*(403*t+11*t*t)))
    envelope=(.0006+.019*(.5+.5*np.sin(2*np.pi*2.7*t))**3)
    voiced=(np.sin(2*np.pi*(137*t+3*t*t))+.35*np.sin(2*np.pi*701*t)+.2*np.sin(2*np.pi*1411*t)+.12*np.sin(2*np.pi*2803*t))
    add(4,7,envelope*voiced+.0004*noise)
    add(7,9,.1*np.sin(2*np.pi*(151*t+17*t*t))+.004*np.sin(2*np.pi*1103*t)+.0005*noise)
    add(9,12,.0006*(.65+.35*np.sin(2*np.pi*.7*t))*noise+.0003*np.sin(2*np.pi*263*t)+.0002*np.sin(2*np.pi*3323*t))
    return x.astype('<f4')

def main():
    interfaces=[line.split(':')[0].strip() for line in Path('/proc/net/dev').read_text().splitlines() if ':' in line]
    assert interfaces==['lo'],'Private offline network namespace required'
    sections=[('quiet_chirp',.6,1.9),('quiet_noise_multitone',2.1,3.9),('speechlike_envelope_not_speech',4.1,6.9),('louder_chirp_with_quiet_tone',7.1,8.9),('quiet_background_noise_tones',9.1,11.9)]
    results=[]
    with tempfile.TemporaryDirectory(prefix='halo-opus-application-') as folder:
        folder=Path(folder);raw=folder/'generated.f32';source=folder/'source.opus';signal=stimulus();raw.write_bytes(signal.tobytes())
        run(FF+['-f','f32le','-ar',str(RATE),'-ac','1','-i',str(raw),'-c:a','libopus','-application','lowdelay','-ar','16000','-ac','1','-b:a','64k','-frame_duration','20',str(source)])
        source_info=describe(source)
        for rate in [16000,24000]:
            reference=decode(source,rate)
            assert len(reference)==rate*SECONDS
            for bitrate_control in ['vbr','cbr']:
                for application in ['audio','lowdelay']:
                    output=folder/f'{rate}-{application}-{bitrate_control}.opus';times=[]
                    command=FF+['-c:a','libopus','-i',str(source),'-c:a','libopus','-application',application,'-ar',str(rate),'-ac','1','-b:a','24k','-vbr','on' if bitrate_control=='vbr' else 'off','-frame_duration','20',str(output)]
                    for repeat in range(3):
                        begin=time.perf_counter();run(command);times.append((time.perf_counter()-begin)*1000)
                    decoded=decode(output,rate);assert len(decoded)==len(reference)
                    a,b,lag=align(reference,decoded,rate)
                    per={}
                    # The Ogg decoder removes encoder pre-skip; aligned segment ranges
                    # are source-time ranges, never synthetic silence/gain correction.
                    for name,start,end in sections:
                        i=int(start*rate)-max(0,-lag);j=int(end*rate)-max(0,-lag)
                        per[name]=metrics(a[max(0,i):min(len(a),j)],b[max(0,i):min(len(b),j)])
                    info=describe(output)
                    results.append({'receiverRateHz':rate,'application':application,'bitrateControl':bitrate_control,'requestedBitrateKbps':24,'requestedPacketTimeMs':20,
                      'referenceSamples':len(reference),'decodedSamples':len(decoded),'contentAlignmentLagSamples':lag,'contentAlignmentLagMs':1000*lag/rate,
                      'whole':metrics(a,b),'segments':per,'opus':info,'encodingWallMs':times,'medianEncodingWallMs':float(np.median(times)),
                      'inputSource':'Generated CELT-WB mono Opus, reference decoded using libopus; same source for both application settings'})
        report={'scope':'Generated deterministic quiet noise, chirps, tones and speechlike amplitude variation only. No private media, camera, account or HomeKit hardware access.',
          'seconds':SECONDS,'generatorSeed':20261119,'stimulusSha256':hashlib.sha256(signal.tobytes()).hexdigest(),'ffmpeg':run(['/usr/bin/ffmpeg','-version']).decode().splitlines()[0],
          'sourceOpus':source_info,'cases':results,
          'limitations':['No actual human speech or intelligibility listening panel.','Objective fidelity metrics do not alone establish preferred perceived quality.',
          'Decoded Ogg pre-skip is known; Ring RTP pre-skip is not. Header lookahead is codec configuration, not measured live startup latency.',
          'Encoding wall time includes process startup and local scheduling; three repetitions do not establish CPU efficiency or real-time latency.',
          'Both applications preserve fixed receiver rate, mono layout, 20 ms packet time and 24 kbit/s encoder target; VBR payload rates can differ. CBR controls compare identical packet budgets but do not propose changing the live bitrate-control setting.',
          'No acoustic filtering, noise suppression, voice gating, AGC, gain fitting or sample repair was added. Receiver-required resampling and lossy encoding remain.']}
        OUT.parent.mkdir(parents=True,exist_ok=True);OUT.write_text(json.dumps(report,indent=2)+'\n')
        print(json.dumps({'sourceOpus':source_info,'cases':[{'rate':r['receiverRateHz'],'application':r['application'],'bitrateControl':r['bitrateControl'],'snrDb':r['whole']['snrDb'],'correlation':r['whole']['normalizedCorrelation'],'gain':r['whole']['gain'],'quietSnrDb':{k:v['snrDb'] for k,v in r['segments'].items() if k.startswith('quiet')},'modes':r['opus']['modes'],'lookaheadMs':r['opus']['codecLookaheadMsFromEncoderHeader']} for r in results]},indent=2))
if __name__=='__main__':main()
