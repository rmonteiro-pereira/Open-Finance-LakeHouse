import { BRAND_GREEN, MARK_LINES, MARK_STARS } from "./icons";

/** The brand mark on white, as the generated browser and home-screen icons draw it. */
export function BrandIcon({ markSize }: { markSize: number }) {
  return (
    <div style={{ width: "100%", height: "100%", display: "flex", alignItems: "center", justifyContent: "center", background: "#ffffff" }}>
      <svg width={markSize} height={markSize} viewBox="0 0 32 32">
        <path d={MARK_LINES} fill="none" stroke={BRAND_GREEN} strokeWidth="0.9" strokeLinecap="round" opacity="0.6" />
        <path fill={BRAND_GREEN} d={MARK_STARS} />
      </svg>
    </div>
  );
}
