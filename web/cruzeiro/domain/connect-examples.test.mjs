import { expect, test } from "bun:test";
import { claudeCodeCommand, claudeDesktopConfig, EXAMPLE_BOND, excelQuery, sheetsFormulas, sheetsScript } from "./connect-examples";

const ORIGIN = "https://cruzeiro.example.org";

test("every example points at the configured API and MCP addresses", () => {
  expect(sheetsScript(ORIGIN)).toContain(`"${ORIGIN}/api/v1/series/"`);
  expect(excelQuery(ORIGIN)).toContain(`"${ORIGIN}/api/v1/series/ipca/observations"`);
  expect(claudeCodeCommand(ORIGIN)).toContain(`${ORIGIN}/mcp`);
  expect(JSON.parse(claudeDesktopConfig(ORIGIN)).mcpServers.cruzeiro.args).toContain(`${ORIGIN}/mcp`);
});

test("without an origin the examples say so instead of showing a broken address", () => {
  expect(sheetsScript("")).toContain("endereço ainda não configurado/api/v1");
  expect(claudeCodeCommand("")).toContain("endereço ainda não configurado/mcp");
});

test("the key travels in the Authorization header, never in the address", () => {
  for (const text of [sheetsScript(ORIGIN), excelQuery(ORIGIN), claudeCodeCommand(ORIGIN), claudeDesktopConfig(ORIGIN)]) {
    expect(text).toContain("Authorization");
    expect(text).not.toMatch(/[?&](key|chave|token)=/i);
  }
});

test("the sheet and Excel examples keep the source's credit next to the values", () => {
  expect(sheetsScript(ORIGIN)).toContain("dados.attribution.name");
  expect(excelQuery(ORIGIN)).toContain("Resposta[attribution][name]");
});

test("the formulas cover interest, inflation and a Tesouro bond", () => {
  const formulas = sheetsFormulas();
  expect(formulas).toContain('"selic"');
  expect(formulas).toContain('"ipca"');
  expect(formulas).toContain(`"tesouro_direto"; "2026-01-01"; "${EXAMPLE_BOND}"`);
});

test("the desktop config is valid JSON with the key only in its environment", () => {
  const server = JSON.parse(claudeDesktopConfig(ORIGIN)).mcpServers.cruzeiro;
  expect(server.env.CRUZEIRO_AUTH).toBe("Bearer SUA_CHAVE");
  expect(server.args.join(" ")).not.toContain("SUA_CHAVE");
});
