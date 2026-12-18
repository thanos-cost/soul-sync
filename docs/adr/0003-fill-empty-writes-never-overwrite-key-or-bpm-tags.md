# Fill-empty writes never overwrite key or BPM tags

The owner asked for key and BPM in file tags as well as in the app database. About 860 files already carry key tags from Mixed In Key, Traktor or Serato, and those tools detect keys more accurately than libKeyFinder. So the app writes a detected key or detected BPM only into an empty field, shows an existing key tag converted to a Camelot key, and records the exact value it wrote, because a write into a user's file cannot be undone and other DJ tools read these fields.

## Rules that follow

- A BPM tag that holds 0 is an empty field, since 0 carries no tempo. 69 fields in the library hold 0.
- Key text the app cannot parse counts as absent for display, and the app shows the detected key. The file keeps that text.
- When the tempo-cnn port passes its accuracy gate, the app may replace a BPM tag only while it still equals the value the app recorded writing.

## Considered options

- Overwrite every key tag and BPM tag with the app's values in Camelot. That would replace better values from other tools, and Mixed In Key's own copies in its private frames and the FLAC `KEY` field would then disagree with the key tag.
- Keep detected values in the app database only. The owner rejected this: other DJ software reads key and BPM from the files.
