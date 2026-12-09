"""Soundtrack candidates for the personal Wrapped (person.html), from Google Lyria.

Runs in GitHub Actions (GEMINI_API_KEY is a secret there), never locally.
Writes music_out/<name>.mp3 (+ .json with the prompt) for the artifact.
Cost: lyria-3.5 is $0.08 per song (paid tier, no free tier), so three = $0.24 (each set has three).

    MUSIC_ONLY=disco python analysis/wrapped_2026/mocks/make_music.py
"""
import base64
import json
import os
import sys
from pathlib import Path

import requests

MODEL = os.environ.get("MUSIC_MODEL", "lyria-3.5")
OUT = Path("music_out")

# One shared brief, three different colours. Instrumental, warm and proud, not a
# news jingle; it must sit under text for ~90 s and loop without a bump.
COMMON = (
    "Instrumental only, no vocals, no spoken words. "
    "A warm, proud, end-of-year celebration for a newsroom team: optimistic, "
    "modern, never cheesy, not a news jingle, no dramatic risers or drops. "
    "It plays under on-screen text, so leave room: clear steady groove, "
    "one memorable hook. Keep the same tempo and key all the way through. "
    "Make it 90 seconds long, and make the last bar lead seamlessly back into "
    "the first so it can loop. "
)
TRACKS = {
    "indie": "Indie electronic pop at 116 BPM in A major. Plucky synth arpeggio, "
             "tight live drums, warm bass, a whistled or bell-like lead hook. "
             "[0:00 - 0:08] Intro: arpeggio and kick only. "
             "[0:08 - 0:40] Groove: full drums, bass, hook enters. "
             "[0:40 - 1:10] Lift: brighter, added handclaps and pads. "
             "[1:10 - 1:30] Return: back to the groove, ends on the downbeat.",
    "disco": "Nu-disco at 118 BPM in D major. Four-on-the-floor kick, funky "
             "palm-muted guitar, octave bass line, soft string stabs, shaker. "
             "[0:00 - 0:08] Intro: guitar and hi-hats. "
             "[0:08 - 0:45] Groove: bass and kick in, string stabs answer the guitar. "
             "[0:45 - 1:15] Peak: fuller strings, light piano chords. "
             "[1:15 - 1:30] Return: groove, ends on the downbeat.",
    "marimba": "Lo-fi house at 112 BPM in F major. Marimba and kalimba melody, "
               "soft deep-house kick, brushed snare, round sub bass, gentle "
               "vinyl warmth. "
               "[0:00 - 0:08] Intro: marimba alone. "
               "[0:08 - 0:40] Groove: kick and bass in. "
               "[0:40 - 1:10] Lift: kalimba counter-melody, airy pad. "
               "[1:10 - 1:30] Return: groove, ends on the downbeat.",
}


# Round 2 (Ben 9.12): the story now opens with Kan News' own broadcast opening (a sting, then at 6.5 s a rhythmic
# news bed: a kick on every beat). The opening is in C major at 120 BPM; the indie track above came out in C# major
# at 116, so after the switch the two clash by a semitone. These start where Kan's bed leaves off: same key, same
# tempo, a kick on every beat from the first downbeat, no intro and no fade-in.
#   MUSIC_SET=open python analysis/wrapped_2026/mocks/make_music.py
COMMON_OPEN = (
    "Instrumental only, no vocals, no spoken words. "
    "This music follows straight after a TV news opening sting in C major at 120 BPM, as if it continued it: "
    "it starts on the very first downbeat at full tempo with a kick on every beat, no intro, no fade-in, no silence. "
    "Then it becomes a warm, proud, end-of-year celebration for a newsroom team: optimistic, modern, never cheesy, "
    "no dramatic risers or drops. It plays under on-screen text, so leave room: clear steady groove, one memorable hook. "
    "Exactly 120 BPM and C major all the way through. "
    "Make it 90 seconds long, and make the last bar lead seamlessly back into the first so it can loop. "
)
TRACKS_OPEN = {
    "bed": "Broadcast news bed that warms into indie electronic. "
           "[0:00 - 0:08] Driving news bed: four-on-the-floor kick, ticking sixteenth hi-hats, staccato string "
           "ostinato, low synth pulse, bright and confident. "
           "[0:08 - 0:40] The same pulse opens into a groove: plucky synth arpeggio, warm bass, a bell-like lead hook. "
           "[0:40 - 1:10] Lift: handclaps, airy pads, the string ostinato returns as a counter-line. "
           "[1:10 - 1:30] Return: back to the groove, ends on the downbeat.",
    "indie": "Indie electronic pop. Plucky synth arpeggio, tight drums with a kick on every beat, warm bass, "
             "a whistled or bell-like lead hook. "
             "[0:00 - 0:08] Arpeggio, kick and bass from the first beat. "
             "[0:08 - 0:40] Groove: full drums, the hook enters. "
             "[0:40 - 1:10] Lift: brighter, handclaps and pads. "
             "[1:10 - 1:30] Return: back to the groove, ends on the downbeat.",
    "cinematic": "Proud cinematic electronic in the sound world of a TV news theme: staccato strings, glassy synth "
                 "plucks, a big but tight kick on every beat, soft timpani on the first beat of each bar, "
                 "a restrained brass or synth-brass melody. "
                 "[0:00 - 0:08] Strings and kick in full from the first beat. "
                 "[0:08 - 0:40] Groove: bass and plucks join, the melody enters. "
                 "[0:40 - 1:10] Lift: wider strings, light choir-like pad (no words). "
                 "[1:10 - 1:30] Return: back to the groove, ends on the downbeat.",
}


def audio_blocks(node):
    """Every base64 audio payload anywhere in a JSON response."""
    if isinstance(node, dict):
        kind = str(node.get("type", "")) + str(node.get("mime_type", "")) + str(node.get("mimeType", ""))
        if "audio" in kind and isinstance(node.get("data"), str):
            yield node
        for v in node.values():
            yield from audio_blocks(v)
    elif isinstance(node, list):
        for v in node:
            yield from audio_blocks(v)


def generate(prompt):
    """Return (audio bytes, mime, response skeleton for the log)."""
    key = os.environ["GEMINI_API_KEY"]
    try:  # the SDK path the docs show
        from google import genai
        client = genai.Client(api_key=key)
        if hasattr(client, "interactions"):
            it = client.interactions.create(model=MODEL, input=prompt)
            a = it.output_audio
            if a and a.data:
                return base64.b64decode(a.data), getattr(a, "mime_type", None) or "audio/mpeg", "sdk"
            print("  SDK returned no audio, trying REST", file=sys.stderr)
    except Exception as e:  # older SDK or API shape change: fall back to REST
        print(f"  SDK path failed ({type(e).__name__}: {e}); trying REST", file=sys.stderr)
    r = requests.post(
        "https://generativelanguage.googleapis.com/v1beta/interactions",
        headers={"x-goog-api-key": key, "Content-Type": "application/json"},
        json={"model": MODEL, "input": prompt},
        timeout=600,
    )
    if r.status_code != 200:
        raise RuntimeError(f"REST {r.status_code}: {r.text[:800]}")
    body = r.json()
    blocks = list(audio_blocks(body))
    if not blocks:
        raise RuntimeError("no audio in response; keys: " + json.dumps(list(body))[:400])
    b = blocks[-1]
    return base64.b64decode(b["data"]), b.get("mime_type") or b.get("mimeType") or "audio/mpeg", "rest"


def main():
    OUT.mkdir(exist_ok=True)
    only = [s for s in os.environ.get("MUSIC_ONLY", "").split(",") if s]
    opening = os.environ.get("MUSIC_SET") == "open"
    common, tracks = (COMMON_OPEN, TRACKS_OPEN) if opening else (COMMON, TRACKS)
    names = [n for n in tracks if not only or n in only]
    ok = 0
    for name in names:
        prompt = common + tracks[name]
        print(f"{name}: {MODEL} ...", flush=True)
        try:
            data, mime, path = generate(prompt)
        except Exception as e:
            print(f"  FAILED: {e}", file=sys.stderr)
            continue
        ext = ".wav" if "wav" in mime else ".mp3"
        name = ("open_" if opening else "") + name
        (OUT / f"{name}{ext}").write_bytes(data)
        (OUT / f"{name}.json").write_text(json.dumps(
            {"model": MODEL, "mime": mime, "via": path, "bytes": len(data), "prompt": prompt},
            ensure_ascii=False, indent=1), encoding="utf-8")
        print(f"  ok: {len(data):,} bytes, {mime}, via {path}")
        ok += 1
    print(f"{ok}/{len(names)} tracks")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
