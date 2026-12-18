"""Build the key tag and BPM tag fixtures from waveform_golden.wav. mutagen writes the tags.
macOS afconvert makes the FLAC and ALAC copies.

- golden_tkey_7m_tbpm_124.wav: ID3v2 TKEY "7m" (Open Key, Camelot 2A) and TBPM "124".
- golden_initialkey_10m_key_gm_bpm_122_5.flac: INITIALKEY "10m" (Camelot 5A), Mixed In Key's
  base64 JSON KEY for "Gm" (Camelot 6A) and BPM "122.5". INITIALKEY comes first.
- golden_mik_key_fsharpm_bpm_0.flac: only Mixed In Key's KEY for "F#m" (Camelot 11A), BPM "0".
- golden_initialkey_abm_tmpo_126.m4a: ----:com.apple.iTunes:initialkey "Abm" (Camelot 1A)
  and tmpo 126.

Run once on macOS with the repo's Python environment, then commit the files:
    .venv/bin/python shared/fixtures/tags/make_key_bpm_fixtures.py
"""

import base64
import json
import shutil
import subprocess
from pathlib import Path

from mutagen.flac import FLAC
from mutagen.id3 import TBPM, TKEY
from mutagen.mp4 import MP4, MP4FreeForm
from mutagen.wave import WAVE

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "waveform_golden.wav"


def mixed_in_key(key: str) -> str:
    payload = json.dumps({"key": key, "source": "mixedinkey", "algorithm": 94})
    return base64.b64encode(payload.encode()).decode()


def make_wav() -> Path:
    target = HERE / "golden_tkey_7m_tbpm_124.wav"
    shutil.copyfile(SOURCE, target)
    wav = WAVE(target)
    wav.add_tags()
    wav.tags.add(TKEY(encoding=3, text="7m"))
    wav.tags.add(TBPM(encoding=3, text="124"))
    wav.save()
    return target


def make_flac(name: str, tags: dict[str, str]) -> Path:
    target = HERE / name
    subprocess.run(["afconvert", "-f", "flac", "-d", "flac", str(SOURCE), str(target)], check=True)
    flac = FLAC(target)
    for field, value in tags.items():
        flac[field] = value
    flac.save()
    return target


def make_m4a() -> Path:
    target = HERE / "golden_initialkey_abm_tmpo_126.m4a"
    subprocess.run(["afconvert", "-f", "m4af", "-d", "alac", str(SOURCE), str(target)], check=True)
    m4a = MP4(target)
    m4a["----:com.apple.iTunes:initialkey"] = [MP4FreeForm(b"Abm")]
    m4a["tmpo"] = [126]
    m4a.save()
    return target


def main() -> None:
    written = [
        make_wav(),
        make_flac(
            "golden_initialkey_10m_key_gm_bpm_122_5.flac",
            {"INITIALKEY": "10m", "KEY": mixed_in_key("Gm"), "BPM": "122.5"},
        ),
        make_flac(
            "golden_mik_key_fsharpm_bpm_0.flac",
            {"KEY": mixed_in_key("F#m"), "BPM": "0"},
        ),
        make_m4a(),
    ]
    for path in written:
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
