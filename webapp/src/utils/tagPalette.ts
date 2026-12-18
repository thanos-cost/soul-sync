/**
 * The fixed palette of custom tag colours, in the order new tags take them. Each reads on the
 * app's dark background. The app database keeps the same list in `TAG_PALETTE` in
 * `src-tauri/src/library_db.rs` and accepts no other colour.
 */
export const TAG_PALETTE = [
  { name: "Red", hex: "#F87171" },
  { name: "Orange", hex: "#FB923C" },
  { name: "Yellow", hex: "#FACC15" },
  { name: "Green", hex: "#4ADE80" },
  { name: "Teal", hex: "#2DD4BF" },
  { name: "Blue", hex: "#60A5FA" },
  { name: "Violet", hex: "#A78BFA" },
  { name: "Pink", hex: "#F472B6" },
] as const;
