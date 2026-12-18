import { TAG_PALETTE } from "../utils/tagPalette";

/**
 * One round swatch per tag colour of the palette, with a ring on the selected one. A menu
 * passes the menu roles; a form field keeps the default radio roles.
 */
export function ColourSwatches({
  selected,
  onSelect,
  label,
  className,
  groupRole = "radiogroup",
  itemRole = "radio",
}: {
  selected: string;
  onSelect: (hex: string) => void;
  label: string;
  className: string;
  groupRole?: "radiogroup" | "group";
  itemRole?: "radio" | "menuitemradio";
}) {
  return (
    <div role={groupRole} aria-label={label} className={className}>
      {TAG_PALETTE.map((colour) => {
        const chosen = colour.hex.toLowerCase() === selected.toLowerCase();
        return (
          <button
            key={colour.hex}
            type="button"
            role={itemRole}
            aria-checked={chosen}
            aria-label={colour.name}
            title={colour.name}
            onClick={() => onSelect(colour.hex)}
            className={`h-4 w-4 rounded-full transition-transform hover:scale-110 ${
              chosen ? "ring-2 ring-[#F4F4F7] ring-offset-2 ring-offset-[#18181E]" : ""
            }`}
            style={{ backgroundColor: colour.hex }}
          />
        );
      })}
    </div>
  );
}
