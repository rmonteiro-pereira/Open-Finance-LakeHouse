import { boxesTouch, labelShape, shape, textWidth, type Box, type Shape } from "./chart-shapes";
import { lineEnd, lineSegments, ownStroke, type PlacedDot, type Segment } from "./chart-marks";
import type { ChartAnnotations, EndLabelPlacement, EndLabelSettings } from "./chart-settings";
import type { Geometry, RenderLine } from "./chart-rendering";

type Position = { x: number; y: number };
/** The text of one label, its size, and the observation it belongs to. */
export type EndLabel = { line: RenderLine; dot?: string; date: string; value: number; rows: string[]; width: number; height: number };
type AnchoredLabel = EndLabel & { end: Position };
type Obstacles = { texts: Box[]; segments: Segment[]; points: Position[] };
/** The free space a label keeps to other texts, to lines and to dots. */
type Clearance = { text: number; line: number; point: number };
type Frame = Geometry & { width: number; height: number };

const LABEL_SIZE = 11;
/** How far the text reaches below its baseline, as a share of the font size. */
const TEXT_DESCENT = 0.3;
/** Browsers round the reach of a font to whole pixels, so a label of 11 px reaches 3 px below its baseline. */
const LABEL_DESCENT = Math.round(LABEL_SIZE * 0.295);
/** Names over and under the lines are kept apart with this much room around them, and the drawing ends the same distance after it. */
const ROOM_AROUND_NAME = 2;
/** A name moved away from the value axis takes this much for each character, a little more than the font does. */
const ROOM_PER_CHARACTER = 6.7;
const COLUMN_SPACE = 8;
const BOTTOM_SPACE = 6;
/** In a column above and below, how far the first row of a label is from the height of its line end, and the least distances. */
const ABOVE_END = 28;
const BELOW_END = 18;
const HIGHEST_BASELINE = 44;
const LEAST_BASELINE_DISTANCE = 36;
/** The distance from the plot to a name beside it, and the least one from the name to the edge of the drawing. */
const NAME_OFFSET = 12;
const EDGE_SPACE = 2;
const NAMES_GUTTER = 112;
const PLAIN_GUTTER = 18;

const CLEARANCES: Record<"atEnds" | "aboveBelow" | "chosenDot", Clearance> = {
  atEnds: { text: 6, line: 5, point: 5 },
  // Counted from a box that already has its own room around it.
  aboveBelow: { text: 2, line: 2, point: 8 },
  chosenDot: { text: 3, line: 2, point: 9 },
};

function rowHeight(placement: EndLabelPlacement): number {
  return placement === "aboveBelow" || placement === "columnAboveBelow" ? 15 : 14;
}

/** Split a name between words. A word wider than the limit keeps its own row and is never cut. */
function wrappedName(name: string, limit: number): string[] {
  const rows: string[] = [];
  name.split(" ").forEach((word) => {
    const joined = rows.length ? `${rows.at(-1)} ${word}` : word;
    if (rows.length && textWidth(joined, LABEL_SIZE) <= limit) rows[rows.length - 1] = joined;
    else rows.push(word);
  });
  return rows;
}

function besidePlot(placement: EndLabelPlacement): boolean {
  return placement === "column" || placement === "columnAboveBelow" || placement === "atEnds";
}

function nameLimit(placement: EndLabelPlacement, gutter: number, plotWidth: number): number {
  if (besidePlot(placement)) return gutter - 16;
  if (placement === "chosenDot") return Math.min(plotWidth - 12, 135);
  return plotWidth - 24;
}

/** The labels a chart shows and the space they need right of the plot. `plotWidth` is the width right of the value axis, and `rightMargin` replaces the gutter. */
export function endLabelTexts(lines: RenderLine[], annotations: ChartAnnotations, plotWidth: number, rightMargin?: number): { labels: EndLabel[]; gutter: number } {
  const { placement, gutter: wantedGutter } = annotations.endLabels!;
  const gutter = rightMargin ?? wantedGutter ?? (besidePlot(placement) ? NAMES_GUTTER : PLAIN_GUTTER);
  if (placement === "none") return { labels: [], gutter };
  const limit = nameLimit(placement, gutter, plotWidth);
  const labels = labelledObservations(lines, annotations).map((observation) => {
    const rows = [...wrappedName(observation.name, limit), observation.line.format(observation.value)];
    const width = Math.max(...rows.map((text) => textWidth(text, LABEL_SIZE)));
    return { ...observation, rows, width, height: rows.length * rowHeight(placement) };
  });
  const widest = Math.max(0, ...labels.map((label) => label.width));
  return { labels, gutter: besidePlot(placement) ? Math.max(gutter, NAME_OFFSET + widest + EDGE_SPACE) : gutter };
}

function labelledObservations(lines: RenderLine[], { endLabels, chosenDot }: ChartAnnotations) {
  if (endLabels!.placement === "chosenDot") {
    return lines.flatMap((line) => (line.dots ?? []).filter((dot) => dot.key === chosenDot).map((dot) => ({ line, dot: dot.key, name: dot.name, date: dot.date, value: dot.value })));
  }
  return lines.map((line) => {
    const [date, value] = lineEnd(line);
    return { line, name: line.endLabel ?? line.name, date, value };
  });
}

/** The plot height that lets every label stand in one column, so that they always fit without touching. */
export function endLabelRoom(labels: EndLabel[]): number {
  return labels.reduce((total, label) => total + label.height + COLUMN_SPACE, BOTTOM_SPACE);
}

/** One under the other in the order given, each as near as possible to the end of its line. */
function stackedTops(labels: AnchoredLabel[], { top, bottom }: Frame): number[] {
  let free = top;
  const tops = labels.map(({ end, height }) => {
    const labelTop = Math.max(free, end.y - (height + COLUMN_SPACE) / 2);
    free = labelTop + height + COLUMN_SPACE;
    return labelTop;
  });
  let limit = bottom - BOTTOM_SPACE;
  for (let index = labels.length - 1; index >= 0; index--) {
    tops[index] = Math.min(tops[index], limit - labels[index].height - COLUMN_SPACE);
    limit = tops[index];
  }
  return tops.map((labelTop) => labelTop + COLUMN_SPACE / 2);
}

/** The distance from the first row of a label to that of the next one. Wrapped names need more than the least distance. */
function baselineDistance({ height }: AnchoredLabel): number {
  return Math.max(LEAST_BASELINE_DISTANCE, height + BOTTOM_SPACE);
}

/** One under the other in the order given, each above the height of its line end and the last one under it. They move up only when the last ones would leave the drawing. */
function topsAboveAndBelow(labels: AnchoredLabel[], frame: Frame): number[] {
  let free = HIGHEST_BASELINE;
  const baselines = labels.map((label, index) => {
    const isLowest = index === labels.length - 1;
    const baseline = Math.max(free, label.end.y + (isLowest ? BELOW_END : -ABOVE_END));
    free = baseline + baselineDistance(label);
    return baseline;
  });
  const textEnd = frame.height - LABEL_SIZE * TEXT_DESCENT;
  for (let index = labels.length - 1; index >= 0; index--) {
    const rowsBelowFirst = labels[index].height - rowHeight("columnAboveBelow");
    const limit = index === labels.length - 1 ? textEnd - rowsBelowFirst : baselines[index + 1] - baselineDistance(labels[index]);
    baselines[index] = Math.min(baselines[index], limit);
  }
  return baselines.map((baseline) => baseline - LABEL_SIZE);
}

function distanceToPoint(box: Box, point: Position): number {
  return Math.hypot(Math.max(box.x - point.x, 0, point.x - box.x - box.width), Math.max(box.y - point.y, 0, point.y - box.y - box.height));
}

/** The part of a stroke above or below the box decides, so a steep line beside the label does not count. */
function segmentTouches(box: Box, { x1, y1, x2, y2 }: Segment, space: number): boolean {
  const from = Math.max(Math.min(x1, x2), box.x - space);
  const to = Math.min(Math.max(x1, x2), box.x + box.width + space);
  if (from > to) return false;
  const heightAt = (x: number) => y1 + ((x - x1) / (x2 - x1)) * (y2 - y1);
  const heights = x1 === x2 ? [y1, y2] : [heightAt(from), heightAt(to)];
  return Math.min(...heights) < box.y + box.height + space && Math.max(...heights) > box.y - space;
}

function textBox({ attributes, text = "" }: Shape): Box {
  const size = Number(attributes["font-size"]);
  const width = textWidth(text, size);
  const x = Number(attributes.x);
  const starts: Record<string, number> = { start: x, middle: x - width / 2, end: x - width };
  return { x: starts[attributes["text-anchor"]], y: Number(attributes.y) - size, width, height: size * (1 + TEXT_DESCENT) };
}

/** The box of a name over or under the lines, with its room. It ends where the letters of the last row do, and not where the next row would start. */
function roomAround({ rows, width }: AnchoredLabel, { x, y }: Position): Box {
  const textHeight = LABEL_SIZE + (rows.length - 1) * rowHeight("aboveBelow") + LABEL_DESCENT;
  return { x: x - ROOM_AROUND_NAME, y: y - ROOM_AROUND_NAME, width: width + 2 * ROOM_AROUND_NAME, height: textHeight + 2 * ROOM_AROUND_NAME };
}

/** The space of each row of a name over or under the lines. A short value leaves the place beside it free. */
function rowBoxes({ rows, width }: AnchoredLabel, { x, y }: Position): Box[] {
  return rows.map((text, index) => {
    const rowWidth = textWidth(text, LABEL_SIZE);
    return { x: x + width - rowWidth, y: y + index * rowHeight("aboveBelow"), width: rowWidth, height: LABEL_SIZE + LABEL_DESCENT };
  });
}

/** Every place to try for one label, nearest first, already inside the drawing. */
function placesToTry(placement: keyof typeof CLEARANCES, label: AnchoredLabel, lowest: boolean, frame: Frame): Position[] {
  if (placement === "atEnds") return placesBesideEnd(label, frame);
  if (placement === "aboveBelow") return placesAboveBelow(label, lowest, frame);
  return placesAroundDot(label, frame);
}

function placesBesideEnd({ end, width, height }: AnchoredLabel, frame: Frame): Position[] {
  const x = Math.min(frame.width - width - 4, end.x + 12);
  const places: Position[] = [];
  for (let distance = 0; distance < frame.bottom - frame.top; distance += 4) {
    places.push({ x, y: end.y - height / 2 - distance }, { x, y: end.y - height / 2 + distance });
  }
  return places.filter(({ y }) => y >= frame.top && y + height <= frame.bottom - BOTTOM_SPACE);
}

function placesAboveBelow(label: AnchoredLabel, lowest: boolean, frame: Frame): Position[] {
  const { end, width, rows } = label;
  // A short line ends near the value axis, so its label must not run over the axis numbers.
  const roomForName = Math.max(...rows.map((text) => text.length)) * ROOM_PER_CHARACTER;
  const x = Math.min(frame.width - 12, Math.max(frame.left + roomForName + 4, end.x - 4)) - width;
  const direction = lowest ? 1 : -1;
  const start = end.y + (lowest ? 18 : -28) - LABEL_SIZE;
  const preferred: Position[] = [];
  const opposite: Position[] = [];
  for (let distance = 0; distance <= 300; distance += 3) {
    preferred.push({ x, y: start + direction * distance });
    if (distance) opposite.push({ x, y: start - direction * distance });
  }
  return [...preferred, ...opposite].filter((place) => {
    const { y, height } = roomAround(label, place);
    return y >= ROOM_AROUND_NAME && y + height <= frame.height - ROOM_AROUND_NAME;
  });
}

function placesAroundDot({ end, width, height }: AnchoredLabel, frame: Frame): Position[] {
  const inside = (x: number) => Math.max(frame.left + 4, Math.min(frame.width - width - 4, x));
  const places: Position[] = [];
  for (let distance = 0; distance <= 150; distance += 6) {
    for (const offset of [distance, -distance]) {
      for (let shift = 0; shift <= 120; shift += 24) {
        const y = end.y - height / 2 + offset;
        places.push({ x: inside(end.x + 12 + shift), y }, { x: inside(end.x - width - 12 - shift), y });
      }
    }
  }
  return places.filter(({ y }) => y >= 6 && y + height < frame.bottom - 5);
}

function isClear(box: Box, { texts, segments, points }: Obstacles, clearance: Clearance): boolean {
  if (texts.some((other) => boxesTouch(box, other, clearance.text))) return false;
  if (points.some((point) => distanceToPoint(box, point) < clearance.point)) return false;
  return !segments.some((segment) => segmentTouches(box, segment, clearance.line));
}

/** A name nearer to another dot than to its own would be read as the other dot's name. */
function isNearestTo(end: Position, box: Box, points: Position[]): boolean {
  const own = distanceToPoint(box, end);
  return points.every((point) => (point.x === end.x && point.y === end.y) || distanceToPoint(box, point) > own);
}

/** Labels in the free space of the drawing. When one finds none, they all stand one under the other, which always fits. */
function freePlaces(placement: keyof typeof CLEARANCES, labels: AnchoredLabel[], obstacles: Obstacles, frame: Frame): Position[] {
  const clearance = CLEARANCES[placement];
  const texts = [...obstacles.texts];
  const chosen: Position[] = [];
  for (const [index, label] of labels.entries()) {
    const places = placesToTry(placement, label, index === labels.length - 1, frame);
    const hasOwnRoom = placement === "aboveBelow";
    const boxAt = (place: Position): Box => (hasOwnRoom ? roomAround(label, place) : { ...place, width: label.width, height: label.height });
    const free = places.find((place) => isClear(boxAt(place), { ...obstacles, texts }, clearance) && (placement !== "chosenDot" || isNearestTo(label.end, boxAt(place), obstacles.points)));
    // A label may cross a line when nothing else is left, because its outline keeps it readable. It never covers another text.
    const place = free ?? places.find((candidate) => !texts.some((other) => boxesTouch(boxAt(candidate), other, clearance.text)));
    if (!place) return stackedPlaces(labels, frame);
    chosen.push(place);
    texts.push(...(hasOwnRoom ? rowBoxes(label, place) : [boxAt(place)]));
  }
  return placement === "atEnds" ? orderedAtSharedEnds(labels, chosen, clearance) : chosen;
}

function stackedPlaces(labels: AnchoredLabel[], frame: Frame): Position[] {
  return stackedTops(labels, frame).map((y, index) => ({ x: Math.min(frame.width - labels[index].width - 4, labels[index].end.x + 12), y }));
}

/** Near the bottom the first label can take the only free place. Lines that end on the same date share their places again, from the highest value down. */
function orderedAtSharedEnds(labels: AnchoredLabel[], places: Position[], clearance: Clearance): Position[] {
  const ordered = places.map((place, index) => {
    const together = labels.flatMap((label, other) => (label.date === labels[index].date ? [other] : []));
    const tops = together.map((other) => places[other].y).sort((first, second) => first - second);
    return { x: place.x, y: tops[together.indexOf(index)] };
  });
  const boxes = ordered.map((place, index) => ({ ...place, width: labels[index].width, height: labels[index].height }));
  // Names with more rows are taller, so an exchange of places can make two of them touch.
  const touch = boxes.some((box, index) => boxes.slice(index + 1).some((other) => boxesTouch(box, other, clearance.text)));
  return touch ? places : ordered;
}

/** Tie a label to its line: a sample of the line, or a thin connector from its end to `tie`. */
function drawColumnLink(svg: Shape, { line, end }: AnchoredLabel, { x, y }: Position, { tie, keys = false }: { tie: Position; keys?: boolean }) {
  if (keys) {
    svg.children.push(shape("path", { d: `M${x - 11} ${y + 4}L${x - 3} ${y + 4}`, fill: "none", stroke: line.color, ...ownStroke(line) }));
    return;
  }
  svg.children.push(shape("path", { d: `M${end.x} ${end.y}L${tie.x} ${tie.y}`, fill: "none", stroke: "var(--d-neutral)", "stroke-width": 1, "pointer-events": "none" }));
}

function drawLabelText(svg: Shape, { rows, width }: EndLabel, { x, y }: Position, placement: EndLabelPlacement) {
  const alignsRight = placement === "aboveBelow";
  // The approved pages move the names of these placements to their place, and write the position of the others on the text.
  const isMoved = placement !== "aboveBelow" && placement !== "columnAboveBelow";
  rows.forEach((text, index) => {
    const baseline = y + LABEL_SIZE + index * rowHeight(placement);
    const label = labelShape(alignsRight ? x + width : x, baseline, text, { anchor: alignsRight ? "end" : "start", size: LABEL_SIZE, strong: true, halo: true });
    svg.children.push({ ...label, isMoved });
  });
}

type PlacedEndLabels = { settings: EndLabelSettings; labels: EndLabel[]; lines: RenderLine[]; dots: PlacedDot[] };

/** Draw the names and last values of the lines where the chart asks for them. No two labels touch and none leaves the drawing. */
export function drawPlacedEndLabels(svg: Shape, frame: Frame, { settings, labels, lines, dots }: PlacedEndLabels) {
  const { placement, keys } = settings;
  if (placement === "none") return;
  const anchored = labels
    .map((label) => {
      const dot = dots.find((placed) => placed.dot.key === label.dot);
      return { ...label, end: { x: dot?.x ?? frame.xDate(label.date), y: frame.y(label.value) } };
    })
    .sort((first, second) => first.end.y - second.end.y);
  if (placement === "column" || placement === "columnAboveBelow") {
    const x = frame.right + 12;
    const isCentred = placement === "column";
    const tops = isCentred ? stackedTops(anchored, frame) : topsAboveAndBelow(anchored, frame);
    tops.forEach((y, index) => {
      const tie = isCentred ? { x: x - 4, y: y + 8 } : { x: x - 5, y: y + LABEL_SIZE + 4 };
      drawColumnLink(svg, anchored[index], { x, y }, { tie, keys });
      drawLabelText(svg, anchored[index], { x, y }, placement);
    });
    return;
  }
  const obstacles = {
    texts: [...svg.children.filter((item) => item.tag === "text").map(textBox), ...stemBoxes(dots, frame)],
    segments: lines.filter((line) => !line.hideStroke).flatMap((line) => lineSegments(line, frame)),
    points: [...dots, ...anchored.map((label) => label.end)],
  };
  freePlaces(placement, anchored, obstacles, frame).forEach((place, index) => drawLabelText(svg, anchored[index], place, placement));
}

/** The space of each stem and its tick. */
function stemBoxes(dots: PlacedDot[], { y }: Frame): Box[] {
  return dots.flatMap(({ dot, x, y: dotY }) => {
    if (dot.earlier === undefined) return [];
    const earlierY = y(dot.earlier);
    return [{ x: x - 4, y: Math.min(dotY, earlierY), width: 8, height: Math.abs(dotY - earlierY) }];
  });
}
