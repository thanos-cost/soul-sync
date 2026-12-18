import { useEffect, useRef, useState, type RefObject } from "react";

export function useInView(rootMargin = "300px"): {
  ref: RefObject<HTMLDivElement | null>;
  hasBeenVisible: boolean;
} {
  const ref = useRef<HTMLDivElement | null>(null);
  const [hasBeenVisible, setHasBeenVisible] = useState(false);

  useEffect(() => {
    if (hasBeenVisible) return;
    const node = ref.current;
    if (!node) return;
    if (typeof IntersectionObserver === "undefined") {
      setHasBeenVisible(true);
      return;
    }

    const observer = new IntersectionObserver(
      (entries) => {
        for (const entry of entries) {
          if (entry.isIntersecting) {
            setHasBeenVisible(true);
            observer.disconnect();
            break;
          }
        }
      },
      { rootMargin }
    );

    observer.observe(node);
    return () => observer.disconnect();
  }, [hasBeenVisible, rootMargin]);

  return { ref, hasBeenVisible };
}
