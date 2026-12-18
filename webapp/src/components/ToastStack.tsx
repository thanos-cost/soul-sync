import { AlertCircle, CheckCircle2, Info, X, AlertTriangle } from "lucide-react";
import { useToastStore, type ToastTone } from "../stores/toastStore";

const TONE_META: Record<
  ToastTone,
  { border: string; iconColor: string; Icon: typeof Info }
> = {
  success: {
    border: "border-l-[#2DD4BF]",
    iconColor: "text-[#2DD4BF]",
    Icon: CheckCircle2,
  },
  warning: {
    border: "border-l-[#F59E0B]",
    iconColor: "text-[#F59E0B]",
    Icon: AlertTriangle,
  },
  error: {
    border: "border-l-[#F43F5E]",
    iconColor: "text-[#FB7185]",
    Icon: AlertCircle,
  },
  info: {
    border: "border-l-[#FF5500]",
    iconColor: "text-[#FF6B1A]",
    Icon: Info,
  },
};

export function ToastStack() {
  const toasts = useToastStore((s) => s.toasts);
  const dismiss = useToastStore((s) => s.dismiss);

  if (toasts.length === 0) return null;

  return (
    <div
      aria-live="polite"
      className="pointer-events-none fixed right-5 bottom-24 z-50 flex w-full max-w-sm flex-col gap-2"
    >
      {toasts.map((toast) => {
        const meta = TONE_META[toast.tone];
        const Icon = meta.Icon;
        return (
          <div
            key={toast.id}
            className={`pointer-events-auto flex items-start gap-2.5 rounded-lg border border-white/[0.08] border-l-2 bg-[#18181E]/95 px-3.5 py-2.5 text-xs text-[#F4F4F7] shadow-2xl backdrop-blur-md ${meta.border}`}
          >
            <Icon className={`mt-0.5 h-4 w-4 flex-shrink-0 ${meta.iconColor}`} />
            <span className="flex-1 leading-relaxed">{toast.message}</span>
            <button
              type="button"
              onClick={() => dismiss(toast.id)}
              className="rounded p-0.5 text-[#66667A] transition-colors hover:text-[#F4F4F7]"
              aria-label="Dismiss notification"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          </div>
        );
      })}
    </div>
  );
}
