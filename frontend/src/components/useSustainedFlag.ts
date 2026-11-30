import { useEffect, useState } from "react";

/** Becomes true only after `active` has stayed true for more than `delayMs`. */
export function useSustainedFlag(active: boolean, delayMs = 3000): boolean {
  const [sustained, setSustained] = useState(false);
  const [tracking, setTracking] = useState(active);
  if (active !== tracking) {
    setTracking(active);
    if (!active) setSustained(false);
  }
  useEffect(() => {
    if (!active) return undefined;
    const timer = window.setTimeout(() => setSustained(true), delayMs + 1);
    return () => window.clearTimeout(timer);
  }, [active, delayMs]);
  return active && sustained;
}
