// Ready-to-paste examples for /conectar. They are plain text built from the public origin, so the
// page and its test read the same strings.

/** A long-dated Tesouro IPCA+ bond, so the example keeps working for years. */
export const EXAMPLE_BOND = "NTN-B:2035-05-15";

const MISSING_ORIGIN = "endereço ainda não configurado";

function apiBase(origin: string): string {
  return `${origin || MISSING_ORIGIN}/api/v1`;
}

/**
 * Google Sheets custom function. The key lives in the script's properties, not in a cell, so
 * sharing the sheet does not share the key. The last row repeats the source's credit.
 */
export function sheetsScript(origin: string): string {
  return [
    "// Extensões > Apps Script. Cole este código e salve.",
    "// Em Configurações do projeto > Propriedades do script, crie CRUZEIRO_CHAVE com a sua chave.",
    "function CRUZEIRO(serie, de, titulo) {",
    '  var chave = PropertiesService.getScriptProperties().getProperty("CRUZEIRO_CHAVE");',
    `  var url = "${apiBase(origin)}/series/" + encodeURIComponent(serie) +`,
    '    "/observations?limit=10000&from=" + encodeURIComponent(de);',
    '  if (titulo) url += "&bond=" + encodeURIComponent(titulo);',
    '  var resposta = UrlFetchApp.fetch(url, { headers: { Authorization: "Bearer " + chave } });',
    "  var dados = JSON.parse(resposta.getContentText());",
    "  var linhas = dados.observations.map(function (o) { return [o.date, o.value]; });",
    '  linhas.push(["Fonte", dados.attribution.name + ". " + dados.attribution.condition]);',
    '  return [["data", "valor"]].concat(linhas);',
    "}",
  ].join("\n");
}

/** The three formulas the pilot asked for: interest, inflation and one Tesouro bond. */
export function sheetsFormulas(): string {
  return [
    '=CRUZEIRO("selic"; "2026-01-01")',
    '=CRUZEIRO("ipca"; "2025-01-01")',
    `=CRUZEIRO("tesouro_direto"; "2026-01-01"; "${EXAMPLE_BOND}")`,
  ].join("\n");
}

/** Excel Power Query: Web.Contents can send the key header, which a plain web query cannot. */
export function excelQuery(origin: string): string {
  return [
    "let",
    '    Chave = "SUA_CHAVE",',
    "    Resposta = Json.Document(Web.Contents(",
    `        "${apiBase(origin)}/series/ipca/observations",`,
    '        [Query = [from = "2025-01-01", limit = "10000"], Headers = [Authorization = "Bearer " & Chave]]',
    "    )),",
    '    Valores = Table.FromRecords(Resposta[observations]),',
    '    Fonte = Resposta[attribution][name] & ". " & Resposta[attribution][condition]',
    "in",
    "    Table.AddColumn(Valores, \"fonte\", each Fonte)",
  ].join("\n");
}

function mcpAddress(origin: string): string {
  return `${origin || MISSING_ORIGIN}/mcp`;
}

/** Claude Code connects over HTTP and sends the key header itself. */
export function claudeCodeCommand(origin: string): string {
  return `claude mcp add --transport http cruzeiro ${mcpAddress(origin)} \\\n  --header "Authorization: Bearer SUA_CHAVE"`;
}

/**
 * Claude Desktop reaches remote servers through mcp-remote. The header has no space after the
 * colon because some systems split arguments on spaces; the space sits inside the variable.
 */
export function claudeDesktopConfig(origin: string): string {
  const config = {
    mcpServers: {
      cruzeiro: {
        command: "npx",
        args: ["-y", "mcp-remote", mcpAddress(origin), "--header", "Authorization:${CRUZEIRO_AUTH}"],
        env: { CRUZEIRO_AUTH: "Bearer SUA_CHAVE" },
      },
    },
  };
  return JSON.stringify(config, null, 2);
}
