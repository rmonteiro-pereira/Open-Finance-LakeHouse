/** Address of a stock page. Codes are lower case in addresses and upper case on screen. */
export function stockPath(code: string): string {
  return `/acoes/${code.toLowerCase()}`;
}
