import { useId, type ReactNode } from "react";

export const PRIMARY_BUTTON_CLASS =
  "inline-flex items-center gap-1.5 rounded-lg bg-[#FF5500] px-4 py-2 text-xs font-semibold text-white transition-colors hover:bg-[#FF6B1A] disabled:opacity-50 whitespace-nowrap";
export const SECONDARY_BUTTON_CLASS =
  "inline-flex items-center gap-1.5 rounded-lg border border-white/[0.08] bg-[#202028] px-3.5 py-2 text-xs font-medium text-[#A1A1B2] hover:bg-[#282834] hover:text-[#F4F4F7] disabled:opacity-40 whitespace-nowrap";
export const HELP_TEXT_CLASS = "text-[11px] leading-relaxed text-[#66667A]";

/** One onboarding step: a titled region with its content and the buttons that move on. */
export function StepFrame({
  title,
  intro,
  children,
  footer,
}: {
  title: string;
  intro?: ReactNode;
  children?: ReactNode;
  footer: ReactNode;
}) {
  const headingId = useId();
  return (
    <section
      aria-labelledby={headingId}
      className="space-y-5 rounded-xl border border-white/[0.08] bg-[#18181E] p-6"
    >
      <div className="space-y-2">
        <h2 id={headingId} className="text-lg font-semibold tracking-tight text-[#F4F4F7]">
          {title}
        </h2>
        {intro && <div className="space-y-2 text-xs leading-relaxed text-[#A1A1B2]">{intro}</div>}
      </div>
      {children}
      <div className="flex flex-wrap items-center justify-end gap-2 border-t border-white/[0.07] pt-4">
        {footer}
      </div>
    </section>
  );
}

/** An inline error, so a failed save stays on screen without the app shell's toasts. */
export function StepError({ children }: { children: ReactNode }) {
  return (
    <p
      role="alert"
      className="rounded-lg border border-[#F43F5E]/30 bg-[#F43F5E]/10 px-3 py-2 text-xs text-[#FB7185]"
    >
      {children}
    </p>
  );
}
