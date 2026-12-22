import { ImageResponse } from "next/og";
import { MARK_LINES, MARK_STARS } from "../components/icons";

export const size = { width: 180, height: 180 };
export const contentType = "image/png";

const BRAND_GREEN = "#006a61";

/** The home-screen icon a phone shows when the site is saved: the brand mark on white, drawn once at build time. */
export default function AppleIcon() {
  return new ImageResponse(
    (
      <div style={{ width: "100%", height: "100%", display: "flex", alignItems: "center", justifyContent: "center", background: "#ffffff" }}>
        <svg width="128" height="128" viewBox="0 0 32 32">
          <path d={MARK_LINES} fill="none" stroke={BRAND_GREEN} strokeWidth="0.9" strokeLinecap="round" opacity="0.6" />
          <path fill={BRAND_GREEN} d={MARK_STARS} />
        </svg>
      </div>
    ),
    size,
  );
}
