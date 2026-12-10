import { useEffect, useState } from "react";

const NARROW_QUERY = "(max-width: 1023px)";

// The workspace layout needs a laptop-width screen. On smaller screens the demo
// explains that first and lets the visitor continue anyway.
export function DesktopNotice() {
  const [narrow, setNarrow] = useState(() => window.matchMedia?.(NARROW_QUERY).matches ?? false);
  const [dismissed, setDismissed] = useState(false);

  useEffect(() => {
    const media = window.matchMedia?.(NARROW_QUERY);
    if (!media) return;
    const update = () => setNarrow(media.matches);
    media.addEventListener("change", update);
    return () => media.removeEventListener("change", update);
  }, []);

  if (!narrow || dismissed) return null;
  return (
    <div className="desktop-notice" role="dialog" aria-modal="true" aria-labelledby="desktop-notice-title">
      <div className="desktop-notice-card">
        <div className="brand-mark">WR</div>
        <h2 id="desktop-notice-title">Best viewed on a desktop</h2>
        <p>
          Weather-Ready is a planning workspace for a restaurant manager's laptop. This demo uses the full desktop
          layout, so open it on a larger screen to see it as intended.
        </p>
        <div className="desktop-notice-actions">
          <a className="desktop-notice-link" href="/work/weather-ready/">
            Read the story
          </a>
          <button type="button" onClick={() => setDismissed(true)}>
            View anyway
          </button>
        </div>
      </div>
    </div>
  );
}
