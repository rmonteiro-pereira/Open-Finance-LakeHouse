type NativeChoiceProps = {
  id?: string;
  /** Names the select for a screen reader. */
  label: string;
  value: string;
  options: [value: string, text: string][];
  onChange: (value: string) => void;
  disabled?: boolean;
};

/**
 * The select of the browser, for a page whose approved design has it. It is as wide as its longest option, and the browser draws its list.
 * Without `autoComplete="off"` a browser may put an earlier choice back after a reload, while the page shows another one.
 */
export function NativeChoice({ id, label, value, options, onChange, disabled }: NativeChoiceProps) {
  return (
    <select id={id} aria-label={label} autoComplete="off" value={value} disabled={disabled} onChange={(event) => onChange(event.target.value)}>
      {options.map(([key, text]) => (
        <option key={key} value={key}>
          {text}
        </option>
      ))}
    </select>
  );
}
