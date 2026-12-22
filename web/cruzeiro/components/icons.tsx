/** Consistent outline navigation icons. */
export function Icon({ name }: { name: string }) {
  const paths: Record<string, string> = {
    source: "M3 10l9-6 9 6M5 10v8M9.5 10v8M14.5 10v8M19 10v8M3 20h18",
    download: "M12 4v11M7 11l5 5 5-5M4 20h16",
    home: "M4 11l8-7 8 7v9H4zM10 20v-6h4v6",
    panel: "M4 4h7v9H4zM13 4h7v5h-7zM13 11h7v9h-7zM4 15h7v5H4z",
    list: "M8 6h12M8 12h12M8 18h12M4 6h.01M4 12h.01M4 18h.01",
    stocks: "M5 3v18M3 7h4M3 16h4M12 3v18M10 10h4M10 18h4M19 3v18M17 5h4M17 13h4",
    compare: "M4 7h12M4 7l3-3M4 7l3 3M20 17H8M20 17l-3-3M20 17l-3 3",
    plug: "M9 3v5M15 3v5M6 8h12v3a6 6 0 0 1-12 0zM12 17v4",
    person: "M16 7a4 4 0 1 1-8 0 4 4 0 0 1 8 0 M4 22v-3a8 8 0 0 1 16 0v3",
    sun: "M12 1v2 M12 21v2 M1 12h2 M21 12h2 M4.2 4.2l1.4 1.4 M18.4 18.4l1.4 1.4 M4.2 19.8l1.4-1.4 M18.4 5.6l1.4-1.4 M17 12a5 5 0 1 1-10 0 5 5 0 0 1 10 0",
    moon: "M20 14a8 8 0 0 1-10-10 8 8 0 1 0 10 10Z",
    menu: "M4 7h16M4 12h16M4 17h16",
  };
  return (
    <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      {name === "sun" ? (
        <>
          <circle cx="12" cy="12" r="4" />
          <path d="M12 2v2M12 20v2M2 12h2M20 12h2M5 5l1.5 1.5M17.5 17.5 19 19M5 19l1.5-1.5M17.5 6.5 19 5" />
        </>
      ) : name === "person" ? (
        <>
          <circle cx="12" cy="8" r="4" />
          <path d="M5 21v-2a7 7 0 0 1 14 0v2" />
        </>
      ) : (
        <path d={paths[name] ?? paths.list} />
      )}
    </svg>
  );
}
/** The light theme's accent (`--d-accent` in app/reference-themes.css), for the generated icons that cannot read CSS variables. */
export const BRAND_GREEN = "#006a61";

/** The brand mark's drawing, shared with the generated browser and home-screen icons. */
export const MARK_LINES = "M16.5 5.2L15.2 27M5.6 14.6L26.2 12.4";
export const MARK_STARS =
  "M16.50 0.90L17.53 4.17L20.80 5.20L17.53 6.23L16.50 9.50L15.47 6.23L12.20 5.20L15.47 4.17ZM15.20 21.80L16.45 25.75L20.40 27.00L16.45 28.25L15.20 32.20L13.95 28.25L10.00 27.00L13.95 25.75ZM5.60 9.90L6.73 13.47L10.30 14.60L6.73 15.73L5.60 19.30L4.47 15.73L0.90 14.60L4.47 13.47ZM26.20 8.50L27.14 11.46L30.10 12.40L27.14 13.34L26.20 16.30L25.26 13.34L22.30 12.40L25.26 11.46ZM20.80 17.50L21.30 19.10L22.90 19.60L21.30 20.10L20.80 21.70L20.30 20.10L18.70 19.60L20.30 19.10Z";

/** Cruzeiro's approved constellation mark. */
export function Mark({ size = 28 }: { size?: number }) {
  return (
    <svg width={size} height={size} viewBox="0 0 32 32" role="img" aria-label="Símbolo do OFL" style={{ flex: "none", color: "var(--d-accent)" }}>
      <path d={MARK_LINES} fill="none" stroke="currentColor" strokeWidth="0.9" strokeLinecap="round" opacity="0.6" />
      <path
        fill="currentColor"
        d={MARK_STARS}
      />
    </svg>
  );
}
