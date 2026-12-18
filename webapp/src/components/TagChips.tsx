import { useTagStore } from "../stores/tagStore";

/**
 * A track's custom tags in tag bar order, each in its tag colour. "names" shows each name;
 * "dots" shows one dot per tag with the name on hover. Nothing for a track without any.
 */
export function TagChips({
  tagIds,
  variant = "names",
  className = "",
}: {
  tagIds: number[];
  variant?: "names" | "dots";
  className?: string;
}) {
  const tags = useTagStore((s) => s.tags);
  const shown = tagIds.length > 0 ? tags.filter((tag) => tagIds.includes(tag.id)) : [];
  if (shown.length === 0) return null;
  if (variant === "dots") {
    return (
      <div className={`flex flex-wrap items-center gap-1.5 ${className}`}>
        {shown.map((tag) => (
          <span
            key={tag.id}
            role="img"
            aria-label={tag.name}
            title={tag.name}
            className="h-2.5 w-2.5 shrink-0 rounded-full"
            style={{ backgroundColor: tag.colour }}
          />
        ))}
      </div>
    );
  }
  return (
    <div className={`flex flex-wrap items-center gap-1 ${className}`}>
      {shown.map((tag) => (
        <span
          key={tag.id}
          className="rounded-md bg-white/[0.06] px-1.5 py-0.5 font-mono text-[10px] font-medium"
          style={{ color: tag.colour }}
        >
          {tag.name}
        </span>
      ))}
    </div>
  );
}
