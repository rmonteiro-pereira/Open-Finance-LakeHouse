/** Render a formatted movement with the approved direction attributes. */
export function ChangeLabel({ value, text }: { value: number | null; text: string }) {
  let direction = "flat";
  if (value !== null && value > 0) direction = "up";
  if (value !== null && value < 0) direction = "down";
  return (
    <span className="dir" data-d={direction}>
      {text.replace(/^([▲▼]) /, "$1\u00a0")}
    </span>
  );
}
