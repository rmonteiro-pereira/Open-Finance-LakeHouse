import type { Metadata } from "next";
import localFont from "next/font/local";
import "./globals.css";
import { APPLY_SAVED_THEME_SCRIPT } from "./theme-script";

const manrope = localFont({
  src: "./fonts/Manrope.ttf",
  variable: "--font-manrope",
  weight: "400 800",
  display: "swap",
});

const geistMono = localFont({
  src: "./fonts/GeistMono.ttf",
  variable: "--font-geist-mono",
  weight: "400 600",
  display: "swap",
});

/** Page metadata for the Cruzeiro site. */
export const metadata: Metadata = {
  title: "Cruzeiro",
  description: "Séries do mercado e da economia brasileira, coletadas e verificadas todo dia.",
};

/** Apply the shared fonts and saved theme to every Cruzeiro page. */
export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="pt-BR" className={`${manrope.variable} ${geistMono.variable}`} suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: APPLY_SAVED_THEME_SCRIPT }} />
      </head>
      <body>{children}</body>
    </html>
  );
}
