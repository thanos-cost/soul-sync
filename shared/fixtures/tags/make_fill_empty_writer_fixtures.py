"""Build the fill-empty writer fixtures: one file per format the app writes, each carrying extra
frames, fields or atoms that a fill-empty write must leave byte-identical.

macOS afconvert makes the AIFF, FLAC and ALAC copies of waveform_golden.wav. The MP3s are
hand-built silent MPEG-1 Layer III frames, because macOS has no MP3 encoder. mutagen writes
every tag.

- writer_empty_v23.mp3: ID3v2.3 with TIT2, TPE1, TALB, APIC cover, COMM, Serato GEOB, Traktor
  PRIV and TXXX EnergyLevel. No TKEY and no TBPM.
- writer_unparseable_key.mp3: ID3v2.4 with TKEY "Energy 7", key text the app cannot parse, a
  Mixed In Key GEOB and no TBPM.
- writer_empty.aiff: ID3v2.4 in the ID3 chunk with TIT2, APIC cover, Traktor PRIV and TXXX.
- writer_empty.wav: a RIFF LIST INFO chunk, then ID3v2.4 in the id3 chunk with TIT2, APIC cover
  and Traktor PRIV.
- writer_empty.flac: a cover PICTURE block and Vorbis TITLE, ARTIST, ALBUM ARTIST, TOTALDISCS,
  ENERGY, CUEPOINTS, SERATO_MARKERS_V2 and TRAKTOR4. No INITIALKEY, KEY or BPM.
- writer_empty.m4a: ALAC with the moov atom before mdat, and ilst atoms for title, artist,
  cover and ----:com.apple.iTunes:replaygain_track_gain. No initialkey and no tmpo.

Run once on macOS with the repo's Python environment, then commit the files:
    .venv/bin/python shared/fixtures/tags/make_fill_empty_writer_fixtures.py
"""

import base64
import json
import struct
import subprocess
import zlib
from pathlib import Path

from mutagen.aiff import AIFF
from mutagen.flac import FLAC, Picture
from mutagen.id3 import APIC, COMM, GEOB, ID3, PRIV, TALB, TIT2, TKEY, TPE1, TXXX
from mutagen.mp4 import MP4, MP4Cover, MP4FreeForm
from mutagen.wave import WAVE

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "waveform_golden.wav"


def tiny_png() -> bytes:
    """A valid 1x1 red PNG."""

    def chunk(kind: bytes, data: bytes) -> bytes:
        body = kind + data
        return struct.pack(">I", len(data)) + body + struct.pack(">I", zlib.crc32(body))

    header = struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0)
    pixels = zlib.compress(b"\x00\xff\x00\x00")
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", pixels) + chunk(b"IEND", b"")


COVER = tiny_png()


def silent_mp3_frames(count: int) -> bytes:
    """MPEG-1 Layer III, 128 kbps, 44.1 kHz, mono, no CRC. All-zero side info decodes to
    silence. Each frame is 144 * 128000 / 44100 = 417 bytes."""
    header = bytes([0xFF, 0xFB, 0x90, 0xC0])
    return (header + bytes(417 - len(header))) * count


def mixed_in_key(key: str) -> str:
    payload = json.dumps({"key": key, "source": "mixedinkey", "algorithm": 94})
    return base64.b64encode(payload.encode()).decode()


def make_mp3_v23() -> Path:
    target = HERE / "writer_empty_v23.mp3"
    target.write_bytes(silent_mp3_frames(40))
    tags = ID3()
    tags.add(TIT2(encoding=1, text="Silent Tune"))
    tags.add(TPE1(encoding=1, text="Fixture Artist"))
    tags.add(TALB(encoding=1, text="Fixture Album"))
    tags.add(APIC(encoding=0, mime="image/png", type=3, desc="", data=COVER))
    tags.add(COMM(encoding=1, lang="eng", desc="", text="keep this comment"))
    tags.add(GEOB(encoding=0, mime="application/octet-stream", filename="",
                  desc="Serato Markers_", data=b"\x02\x05" + bytes(range(64))))
    tags.add(PRIV(owner="www.native-instruments.de", data=b"TRAKTOR4" + bytes(range(32))))
    tags.add(TXXX(encoding=1, desc="EnergyLevel", text="7"))
    tags.save(target, v2_version=3)
    return target


def make_mp3_unparseable_key() -> Path:
    target = HERE / "writer_unparseable_key.mp3"
    target.write_bytes(silent_mp3_frames(40))
    tags = ID3()
    tags.add(TIT2(encoding=3, text="Odd Key"))
    tags.add(TKEY(encoding=3, text="Energy 7"))
    tags.add(GEOB(encoding=0, mime="application/octet-stream", filename="",
                  desc="Key", data=b"mixedinkey-key" + bytes(range(16))))
    tags.save(target, v2_version=4)
    return target


def make_aiff() -> Path:
    target = HERE / "writer_empty.aiff"
    subprocess.run(["afconvert", "-f", "AIFF", "-d", "BEI16", str(SOURCE), str(target)], check=True)
    aiff = AIFF(target)
    aiff.add_tags()
    aiff.tags.add(TIT2(encoding=3, text="Golden AIFF"))
    aiff.tags.add(APIC(encoding=3, mime="image/png", type=3, desc="", data=COVER))
    aiff.tags.add(PRIV(owner="www.native-instruments.de", data=b"TRAKTOR4" + bytes(range(32))))
    aiff.tags.add(TXXX(encoding=3, desc="EnergyLevel", text="5"))
    aiff.save()
    return target


def with_list_info(wav: bytes, title: str) -> bytes:
    """Append a RIFF LIST INFO chunk holding INAM and fix the RIFF size."""
    text = title.encode() + b"\x00"
    if len(text) % 2:
        text += b"\x00"
    inam = b"INAM" + struct.pack("<I", len(title) + 1) + text
    chunk = b"LIST" + struct.pack("<I", 4 + len(inam)) + b"INFO" + inam
    body = wav[8:] + chunk
    return b"RIFF" + struct.pack("<I", len(body)) + body


def make_wav() -> Path:
    target = HERE / "writer_empty.wav"
    target.write_bytes(with_list_info(SOURCE.read_bytes(), "Golden WAV"))
    wav = WAVE(target)
    wav.add_tags()
    wav.tags.add(TIT2(encoding=3, text="Golden WAV"))
    wav.tags.add(APIC(encoding=3, mime="image/png", type=3, desc="", data=COVER))
    wav.tags.add(PRIV(owner="www.native-instruments.de", data=b"TRAKTOR4" + bytes(range(32))))
    wav.save()
    return target


def make_flac() -> Path:
    target = HERE / "writer_empty.flac"
    subprocess.run(["afconvert", "-f", "flac", "-d", "flac", str(SOURCE), str(target)], check=True)
    flac = FLAC(target)
    flac["TITLE"] = "Golden FLAC"
    flac["ARTIST"] = "Fixture Artist"
    flac["ALBUM ARTIST"] = "Fixture Album Artist"
    flac["TOTALDISCS"] = "2"
    flac["ENERGY"] = "6"
    flac["CUEPOINTS"] = mixed_in_key("cues")
    flac["SERATO_MARKERS_V2"] = base64.b64encode(b"\x01\x01" + bytes(range(48))).decode()
    flac["TRAKTOR4"] = base64.b64encode(b"TRAKTOR4" + bytes(range(48))).decode()
    picture = Picture()
    picture.type = 3
    picture.mime = "image/png"
    picture.width = 1
    picture.height = 1
    picture.depth = 24
    picture.data = COVER
    flac.add_picture(picture)
    flac.save()
    return target


def make_m4a() -> Path:
    target = HERE / "writer_empty.m4a"
    subprocess.run(["afconvert", "-f", "m4af", "-d", "alac", str(SOURCE), str(target)], check=True)
    m4a = MP4(target)
    m4a["\xa9nam"] = ["Golden ALAC"]
    m4a["\xa9ART"] = ["Fixture Artist"]
    m4a["covr"] = [MP4Cover(COVER, imageformat=MP4Cover.FORMAT_PNG)]
    m4a["----:com.apple.iTunes:replaygain_track_gain"] = [MP4FreeForm(b"-6.20 dB")]
    m4a.save()
    return target


def main() -> None:
    written = [
        make_mp3_v23(),
        make_mp3_unparseable_key(),
        make_aiff(),
        make_wav(),
        make_flac(),
        make_m4a(),
    ]
    for path in written:
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
