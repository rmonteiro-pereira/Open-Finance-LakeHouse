import type { CandlestickSeriesPartialOptions, ChartOptions, DeepPartial, Time, TickMarkType } from "lightweight-charts";
import { number } from "../domain/numbers";
import type { Candle } from "../domain/stock-types";

/** The chart library. It draws in the browser only; the server just renders the empty plot. */
export type ChartLibrary = typeof import("lightweight-charts");

/** Chart colours read from the design tokens, as rgb text the canvas library can parse. */
export type ChartPalette = {
  up: string;
  down: string;
  upVolume: string;
  downVolume: string;
  text: string;
  grid: string;
  border: string;
  crosshair: string;
  line: string;
  average: string;
};

/** The design tokens live on the themed shell, not on the document root. */
export function tokenHost(): HTMLElement {
  return document.querySelector<HTMLElement>(".ofl[data-look][data-t]") ?? document.documentElement;
}

/** Call the listener whenever the shell changes its theme, so the chart colours can be read again. Returns the way to stop. */
export function watchTheme(listener: () => void): () => void {
  const observer = new MutationObserver(listener);
  observer.observe(tokenHost(), { attributes: true, attributeFilter: ["data-t"] });
  return () => observer.disconnect();
}

/** The canvas library cannot parse every CSS colour syntax, so a one-pixel canvas converts the token to rgb. */
function tokenColor(probe: CanvasRenderingContext2D, host: HTMLElement, variableName: string, alpha = 1): string {
  probe.fillStyle = getComputedStyle(host).getPropertyValue(variableName).trim();
  probe.fillRect(0, 0, 1, 1);
  const [red, green, blue] = probe.getImageData(0, 0, 1, 1).data;
  return `rgba(${red}, ${green}, ${blue}, ${alpha})`;
}

/** Read the palette from the bar tokens the other charts already use, so a theme change only needs to call this again. */
export function readPalette(): ChartPalette {
  const host = tokenHost();
  const probe = document.createElement("canvas").getContext("2d", { willReadFrequently: true });
  if (!probe) throw new Error("A canvas is needed to read the chart colours");
  probe.canvas.width = 1;
  probe.canvas.height = 1;
  const color = (variableName: string, alpha = 1) => tokenColor(probe, host, variableName, alpha);
  return {
    up: color("--d-bar-up"),
    down: color("--d-bar-down"),
    upVolume: color("--d-bar-up", 0.4),
    downVolume: color("--d-bar-down", 0.4),
    text: color("--d-muted"),
    grid: color("--d-border", 0.7),
    border: color("--d-border"),
    crosshair: color("--d-muted"),
    line: color("--d-c1"),
    average: color("--d-neutral"),
  };
}

export function candleOptions(palette: ChartPalette): CandlestickSeriesPartialOptions {
  return {
    upColor: palette.up,
    downColor: palette.down,
    wickUpColor: palette.up,
    wickDownColor: palette.down,
    borderVisible: false,
    priceFormat: { type: "price", minMove: 0.01 },
  };
}

export function volumeData(candles: readonly Candle[], palette: ChartPalette) {
  return candles.map((candle) => ({ time: candle.start, value: candle.volume, color: candle.close >= candle.open ? palette.upVolume : palette.downVolume }));
}

const CALENDAR_DAYS_PER_BAR = { day: 1.45, week: 7, month: 30.4 };
const SHORT_RANGE_DAYS = 62;

/** Calendar days one candle spans on average, used to estimate how long the visible range is. */
export function calendarDaysPerBar(grouping: keyof typeof CALENDAR_DAYS_PER_BAR): number {
  return CALENDAR_DAYS_PER_BAR[grouping];
}

function dateParts(time: Time): { year: number; month: number; day: number } {
  if (typeof time === "string") {
    const [year, month, day] = time.split("-").map(Number);
    return { year, month, day };
  }
  if (typeof time === "object") return time;
  const date = new Date(time * 1000);
  return { year: date.getUTCFullYear(), month: date.getUTCMonth() + 1, day: date.getUTCDate() };
}

/** Month starts name the month (the year on January). Day numbers appear only when the visible range is short. */
// One formatter for every axis tick; building it per tick is slow.
const monthTickFormat = new Intl.DateTimeFormat("pt-BR", { month: "short", timeZone: "UTC" });

function tickMarkFormatter(library: ChartLibrary, visibleCalendarDays: () => number) {
  const { TickMarkType: Kind } = library;
  return (time: Time, kind: TickMarkType): string => {
    const { year, month, day } = dateParts(time);
    if (kind === Kind.Year || (kind === Kind.Month && month === 1)) return String(year);
    if (kind === Kind.Month) return monthTickFormat.format(new Date(Date.UTC(year, month - 1, 1)));
    if (kind === Kind.DayOfMonth && visibleCalendarDays() < SHORT_RANGE_DAYS) return String(day);
    return "";
  };
}

/** Options for the large chart: scales, grid, crosshair, pt-BR prices and month ticks. The logo is off because the credits page carries the notice. */
export function mainChartOptions(library: ChartLibrary, palette: ChartPalette, compact: boolean, visibleCalendarDays: () => number): DeepPartial<ChartOptions> {
  const lines = { color: palette.grid, style: library.LineStyle.Dotted };
  return {
    autoSize: true,
    layout: {
      background: { type: library.ColorType.Solid, color: "rgba(0, 0, 0, 0)" },
      textColor: palette.text,
      fontFamily: getComputedStyle(tokenHost()).fontFamily,
      fontSize: 12,
      attributionLogo: false,
    },
    grid: { horzLines: lines, vertLines: lines },
    rightPriceScale: { borderColor: palette.border, entireTextOnly: true, scaleMargins: { top: compact ? 0.3 : 0.12, bottom: 0.25 } },
    timeScale: { borderColor: palette.border, rightOffset: 3, minBarSpacing: 0.5, timeVisible: false, tickMarkFormatter: tickMarkFormatter(library, visibleCalendarDays) },
    crosshair: {
      mode: library.CrosshairMode.Normal,
      vertLine: { color: palette.crosshair, style: library.LineStyle.Dashed },
      horzLine: { color: palette.crosshair, style: library.LineStyle.Dashed },
    },
    localization: { locale: "pt-BR", dateFormat: "dd/MM/yyyy", priceFormatter: (price: number) => number(price) },
  };
}

/** Options for the small list chart: every scale, grid line, crosshair and interaction is off. */
export function miniChartOptions(library: ChartLibrary, palette: ChartPalette): DeepPartial<ChartOptions> {
  const hidden = { visible: false };
  return {
    autoSize: true,
    layout: { background: { type: library.ColorType.Solid, color: "rgba(0, 0, 0, 0)" }, textColor: palette.text, attributionLogo: false },
    grid: { horzLines: hidden, vertLines: hidden },
    rightPriceScale: { visible: false, borderVisible: false, scaleMargins: { top: 0.1, bottom: 0.1 } },
    leftPriceScale: hidden,
    timeScale: { visible: false, borderVisible: false, rightOffset: 0, fixLeftEdge: true, fixRightEdge: true },
    crosshair: { mode: library.CrosshairMode.Hidden },
    handleScroll: false,
    handleScale: false,
  };
}
