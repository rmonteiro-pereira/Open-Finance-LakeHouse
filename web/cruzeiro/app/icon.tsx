import { ImageResponse } from "next/og";
import { BrandIcon } from "../components/brand-icon";

export const size = { width: 32, height: 32 };
export const contentType = "image/png";

/** The browser tab icon, drawn once at build time. */
export default function Icon() {
  return new ImageResponse(<BrandIcon markSize={28} />, size);
}
