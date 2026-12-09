"""The story's soundtrack: Kan News' broadcast opening, continued without a cut (Ben, 2026-12-09, version "calm12").

Inputs (none of them in git; the audio is Kan's and generated):
  WORK/intro.wav      the opening from Ben's WhatsApp clip, 0-10.43 s (the presenter starts at ~10.2 s)
  WORK/inpaint_in.wav  intro.wav up to 9.0 s, peak-normalised to 0.9, padded with silence to 95 s
                       (`prep` below makes it)
  WORK/news.wav        fal-ai/stable-audio-25/inpaint on inpaint_in (mask 9-95 s, seconds_total 95, guidance 7,
                       steps 8, seed 2026; request 01a25a7b-5b9f-7993-bfa5-778f232e8b41, $0.20). Prompt: "TV news theme
                       continuing seamlessly into a warm, proud, optimistic end-of-year celebration, instrumental,
                       120 BPM, C major, steady four-on-the-floor kick on every beat, staccato strings, synth pulse,
                       bright plucky arpeggio, warm bass, one memorable bell-like hook, no vocals, no speech"
  WORK/stems/htdemucs/news/{drums,bass,other,vocals}.wav
                       python -m demucs -n htdemucs -o WORK/stems WORK/news.wav   (demucs 4.1.0, CPU)

    python mix_kan_open.py prep WORK      # makes inpaint_in.wav
    python mix_kan_open.py mix WORK       # writes audio/kan_open.mp3 (then set loop points in sound.js)
    python mix_kan_open.py ball OPENING.mp4 [START]   # audio/kan_ball.mp4 (2 s vertical ball) + kan_ball.jpg (gate)

What the mix does, and why (each step answers something Ben heard):
  - The continuation is C major / 120 BPM on every layer (beats lock to 0.5 s), like the opening.
  - "Bells shouldn't land on the first one after the join": only drums and bass continue at 9 s, under Kan's own
    bed bar (6.5-8.5 s) repeating on the beat; the rest (bells, synths) enters on its own phrase pickup at 12.0 s
    and Kan's bed hands over to it over one bar.
  - "The tempo jumps to some crazy BPM": the tempo does not change, the feel does. The model's kick hits twice per
    beat (a second hit one sixteenth later), hats sit between the beats and the bass plays off-beat eighths. The
    drums' low band keeps only the on-beat hit, hats -8 dB, bass -4 dB.
  - "A tick at 9 s": the model's drums open with an impact at 8.98 s ringing to ~9.3 s, and its copy of the kept
    opening has a +10 dB burst right at the mask edge. Drums now enter on beat 3 (9.488 s), and the real opening
    (RMS-matched) plays up to 9.04 s with an 80 ms equal-power crossfade into the new music.
  - Loudness matched to the previous track (indie.mp3, RMS -14.4 dB over 10-60 s): +2.7 dB.
Loop (sound.js): 26.5 -> 66.5008 s, 20 bars, chosen by spectral similarity around bar lines and refined to the sample.
"""
import subprocess
import sys
from pathlib import Path

import librosa
import numpy as np
import scipy.signal as ss
import soundfile as sf

SR = 44100
SEAM = 9.0      # where the model takes over
ENTRY = 12.0    # the bells' phrase pickup (beat 4 before the bar at 12.5)
HERE = Path(__file__).parent


def prep(work):
    y, _ = librosa.load(work / 'intro.wav', sr=SR, mono=False)
    if y.ndim == 1:
        y = np.stack([y, y])
    keep = y[:, :int(SEAM * SR)].copy()
    keep *= .9 / np.abs(keep).max()
    keep[:, -int(.01 * SR):] *= np.linspace(1, 0, int(.01 * SR))
    out = np.zeros((2, 95 * SR))
    out[:, :keep.shape[1]] = keep
    sf.write(work / 'inpaint_in.wav', out.T, SR, subtype='PCM_16')


def mix(work):
    stems = work / 'stems' / 'htdemucs' / 'news'
    st = {k: librosa.load(stems / f'{k}.wav', sr=SR, mono=False)[0] for k in ('drums', 'bass', 'other', 'vocals')}
    raw, _ = librosa.load(work / 'news.wav', sr=SR, mono=False)
    bed_src, _ = librosa.load(work / 'inpaint_in.wav', sr=SR, mono=False)
    og0, _ = librosa.load(work / 'intro.wav', sr=SR, mono=False)
    if og0.ndim == 1:
        og0 = np.stack([og0, og0])
    n = raw.shape[1]
    tt = np.arange(n) / SR
    bar = bed_src[:, int(6.5 * SR):int(8.5 * SR)]

    def ramp(a, b, v0=0., v1=1.):
        g = np.full(n, float(v1))
        g[tt < a] = v0
        m = (tt >= a) & (tt < b)
        g[m] = v0 + (v1 - v0) * np.sin((tt[m] - a) / (b - a) * np.pi / 2) ** 2
        return g

    # calmer drums and bass
    ph = (tt - .5) % .5
    gate = np.where(ph < .100, 1., np.where(ph < .115, 1 - (ph - .100) / .015 * .85, .15))
    gate = np.where(ph > .5 - .015, 1., gate)
    lo = ss.sosfiltfilt(ss.butter(4, 160, btype='low', fs=SR, output='sos'), st['drums'], axis=1)
    drums = st['drums'] - lo + lo * gate
    hats = ss.sosfiltfilt(ss.butter(4, 5000, btype='high', fs=SR, output='sos'), drums, axis=1)
    drums = drums - hats * (1 - 10 ** (-8 / 20))
    bass = st['bass'] * 10 ** (-4 / 20)

    out = drums * ramp(9.43, 9.48) * ramp(SEAM, SEAM + 1.5, .85, 1) + bass * ramp(SEAM, SEAM + 1.5, .7, 1) + st['vocals']
    out = out * ramp(SEAM, SEAM + .01) + st['other'] * ramp(ENTRY - .25, ENTRY)
    n0, n1 = int(SEAM * SR), int((ENTRY + 2) * SR)
    idx = (np.arange(n1 - n0) + int((SEAM - 6.5) * SR)) % bar.shape[1]
    out[:, n0:n1] += bar[:, idx] * .4 * (1 - ramp(ENTRY, ENTRY + 2))[n0:n1] * (1 + .9 * (1 - ramp(9.43, 9.5)))[n0:n1]

    # the real opening up to the join
    s = slice(int(6.5 * SR), int(8.9 * SR))
    og = np.zeros_like(raw)
    og[:, :og0.shape[1]] = og0 * np.sqrt(np.mean(raw[:, s] ** 2) / np.mean(og0[:, s] ** 2))
    a0, a1 = int(9.04 * SR), int(9.12 * SR)
    r = np.linspace(0, np.pi / 2, a1 - a0)
    out[:, :a0] = og[:, :a0]
    out[:, a0:a1] = og[:, a0:a1] * np.cos(r) + out[:, a0:a1] * np.sin(r)

    tmp = work / 'kan_open_mix.wav'
    sf.write(tmp, out.T, SR)
    dst = HERE / 'audio' / 'kan_open.mp3'
    subprocess.run(['ffmpeg', '-v', 'error', '-y', '-i', str(tmp), '-t', '68', '-af', 'volume=2.7dB',
                    '-c:a', 'libmp3lame', '-b:a', '192k', str(dst)], check=True)
    print('->', dst)


def ball(src, start='0'):
    """The picture that goes with the sting (Ben, 2026-12-09): Kan's opening ball, 2.0 s of the broadcast opening from
    `start` (seconds into the file where the opening begins), cropped to 9:16 around the centre and below the channel
    bug: x 464-817, y 92-720 of a 1280x720 frame, scaled for other sizes; 720x1280, no sound. It ends as Kan's red panel
    rises; the page then slides it up to reveal the cover (story/desk: introPlay).
    Sources: the WhatsApp clip (1280x720, start 0) and, since 2026-12-09, Ben's SDI recording
    "CH_11 SDI 12-09-2026 08-59-00-000.mp4" (1920x1080, start 1.92: a Kan BOX card comes first)."""
    w, h = map(int, subprocess.run(['ffprobe', '-v', 'error', '-select_streams', 'v:0', '-show_entries', 'stream=width,height',
                                    '-of', 'csv=p=0', str(src)], capture_output=True, text=True, check=True).stdout.split(','))
    k = w / 1280
    cw, ch, cx, cy = round(353 * k), round(628 * k), round(464 * k), round(92 * k)
    subprocess.run(['ffmpeg', '-v', 'error', '-y', '-ss', str(start), '-i', str(src), '-t', '2.0', '-an', '-vf',
                    f'crop={cw}:{ch}:{cx}:{cy},scale=720:1280:flags=lanczos,format=yuv420p', '-c:v', 'libx264',
                    '-profile:v', 'high', '-crf', '20', '-preset', 'slow', '-movflags', '+faststart',
                    str(HERE / 'audio' / 'kan_ball.mp4')], check=True)
    # the tap-to-start gate shows the clip at 0.24 s (full red with the mark; at 0 a white band is still at the top).
    # Keep in step with introFrom in sound.js; with a new source, look for its first fully red frame.
    subprocess.run(['ffmpeg', '-v', 'error', '-y', '-ss', '0.24', '-i', str(HERE / 'audio' / 'kan_ball.mp4'), '-frames:v', '1',
                    '-q:v', '3', str(HERE / 'audio' / 'kan_ball.jpg')], check=True)

if __name__ == '__main__':
    {'prep': prep, 'mix': mix, 'ball': ball}[sys.argv[1]](Path(sys.argv[2]), *sys.argv[3:])
