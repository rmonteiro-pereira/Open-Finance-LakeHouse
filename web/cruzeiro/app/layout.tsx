import type { Metadata } from "next";
import "./globals.css";
import { APPLY_SAVED_THEME_SCRIPT } from "./theme-script";

export const metadata: Metadata = {
  title: "Cruzeiro",
  description: "Séries do mercado e da economia brasileira, coletadas e verificadas todo dia.",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="pt-BR" suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: APPLY_SAVED_THEME_SCRIPT }} />
      </head>
      <body>{children}</body>
    </html>
  );
}
