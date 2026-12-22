import { ImageResponse } from "next/og";
import { BrandIcon } from "../components/brand-icon";

export const size = { width: 180, height: 180 };
export const contentType = "image/png";

/** The home-screen icon a phone shows when the site is saved, drawn once at build time. */
export default function AppleIcon() {
  return new ImageResponse(<BrandIcon markSize={128} />, size);
}
