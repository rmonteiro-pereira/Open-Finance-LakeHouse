/** Reads a setting that must be a whole number above zero. Empty or malformed text stops startup instead of silently becoming NaN. */
export function positiveInteger(name, fallback, environment = process.env) {
  const text = environment[name];
  if (text === undefined) return fallback;
  if (!/^[1-9][0-9]*$/.test(text)) throw new Error(`${name} must be a whole number above zero, got "${text}".`);
  return Number(text);
}
