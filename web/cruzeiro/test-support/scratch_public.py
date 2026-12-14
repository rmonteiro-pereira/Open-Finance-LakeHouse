"""Build the public-screen comparison reference with documented content changes.

Usage: python scratch_public.py MOCK_SOURCE SAVED_COMPARISON_SOURCE DESTINATION CATALOG_JSON
The destination must be new and outside the repository. Requires the original builder.
"""

import hashlib
import json
import subprocess
import sys
from pathlib import Path

from scratch_reference import build


def connection_content(file: Path) -> None:
    """Replace connection examples with the configured origin and fixture release."""
    text = file.read_text()
    marker = 'embedded = {"metadata"'
    addition = """
for identifier in ["api", "mcp"]:
    body = account_sections[identifier]["body"]
    body = body.replace("cruzeiro.polarisfinance.com.br", "ofl.vanir.dev.br")
    body = re.sub(r"cz_live_[A-Za-z0-9_]+", "SUA_CHAVE", body)
    body = body.replace("A chave acima é fictícia.", "Substitua SUA_CHAVE pela sua chave.")
    if identifier == "api":
        latest = observations["selic"][-1]
        body = body.replace("2026-12-10", latest[0])
        body = body.replace("20261212T032915Z", "local-mock-comparison")
    else:
        tools = [
            ("Listar séries", "list_series — Listar séries"),
            ("Ver uma série", "get_series — Ver uma série"),
            ("Ler valores", "get_observations — Ler valores"),
            ("Listar tabelas", "list_tables — Listar tabelas"),
            ("Ver a situação dos dados", "get_status — Ver a situação dos dados"),
        ]
        for old, new in tools:
            body = body.replace("<li>" + old + "</li>", "<li>" + new + "</li>")
    if identifier == "mcp":
        body = body.replace(
            "A conexão só lê os dados.",
            "get_observations lê até 500 valores por página. A conexão só lê os dados.",
        )
    account_sections[identifier]["body"] = body
"""
    file.write_text(text.replace(marker, addition + marker))


def prepare(source: Path, saved: Path, destination: Path, catalog: Path) -> None:
    """Retain original geometry while removing unavailable and repeated series."""
    build(source, destination, catalog)
    comparison = (saved / "comparison.js").read_text()
    comparison = comparison.replace("!excludedSavedKeys.has(key)", "SERIES[key]")
    (destination / "comparison.js").write_text(comparison)
    data_file = destination / "data.js"
    data = data_file.read_text()
    data = data.replace('compared: ["selic",', 'compared: ["selic_meta",')
    data = data.replace(
        "const fixed = {", 'const fixed = { selic_meta: "var(--d-neutral)", inpc: "var(--d-c4)",'
    )
    data_file.write_text(data)
    overview_file = destination / "overview.js"
    overview = overview_file.read_text()
    overview = overview.replace('["selic_meta", "over", "over",', '["selic_meta", "over",')
    overview = overview.replace(
        '["ipca", "ipca_12m", "inpc", "igp_m", "ipca_15", "ipc_fipe"]',
        '["ipca", "ipca_12m", "inpc", "ipca_15"]',
    )
    overview = overview.replace(
        "'<div class=\"kpis\">'",
        "'<div class=\"kpis\" style=\"--indicator-count:' + sets[state.set].length + '\">'",
    )
    overview_file.write_text(overview)
    product = destination / "product.css"
    product.write_text(
        product.read_text()
        + "\n.desk .kpis { grid-template-columns: repeat(var(--indicator-count, 6), minmax(0, 1fr)); }\n"
    )
    connection_content(destination / "build.py")
    subprocess.run([sys.executable, str(destination / "build.py")], check=True)
    hashes = {
        str(file.relative_to(destination)): hashlib.sha256(file.read_bytes()).hexdigest()
        for file in destination.rglob("*")
        if file.is_file()
    }
    (destination / "scratch-sha256.json").write_text(json.dumps(hashes, indent=2) + "\n")


if __name__ == "__main__":
    prepare(*(Path(value) for value in sys.argv[1:]))
