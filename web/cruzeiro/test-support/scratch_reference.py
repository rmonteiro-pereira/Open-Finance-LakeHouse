"""Build a data-adjusted reference without changing its layout.

Usage: python scratch_reference.py MOCK_SOURCE SCRATCH_DIRECTORY PUBLIC_CATALOG_JSON
The destination must be outside the repository and must not exist.
"""

import csv
import json
import shutil
import subprocess
import sys
from pathlib import Path

REMOVED = {"cdi", "cdi_anual", "igp_m", "igp_di", "igp_10", "ipc_fipe", "igpm_12m"}


def build(source: Path, destination: Path, catalog_file: Path) -> None:
    """Copy build inputs and adjust only series availability and licence content."""
    destination.mkdir(parents=True)
    for name in ["ref", "data-src"]:
        shutil.copytree(source / name, destination / name)
    for pattern in ["*.js", "build.py", "product.css"]:
        for file in source.glob(pattern):
            shutil.copy2(file, destination / file.name)
    metadata_file = destination / "data-src/series.json"
    metadata = json.loads(metadata_file.read_text())
    public = {
        item["key"]: item["attribution"] for item in json.loads(catalog_file.read_text())["series"]
    }
    for item in metadata["series"]:
        item["attribution"] = public.get(item["key"])
    for field in ["series", "calculated"]:
        metadata[field] = [item for item in metadata[field] if item["key"] not in REMOVED]
    metadata_file.write_text(json.dumps(metadata, ensure_ascii=False))
    observations_file = destination / "data-src/observations.csv"
    with observations_file.open() as stream:
        reader = csv.DictReader(stream)
        fields = reader.fieldnames
        rows = [row for row in reader if row["series_id"] not in REMOVED]
    with observations_file.open("w") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    for file in destination.glob("*.js"):
        text = (
            file.read_text()
            .replace("cdi_anual", "over")
            .replace("CDI anualizado", "Selic — taxa anualizada")
        )
        text = text.replace('"cdi"', '"selic"').replace("CDI", "Selic")
        file.write_text(text)
    add_licence(destination / "series-view.js")
    subprocess.run([sys.executable, str(destination / "build.py")], check=True)


def add_licence(file: Path) -> None:
    """Insert the public Portuguese attribution in the quality card's content slot."""
    text = file.read_text()
    attribution_function = """
function attributionTerms(series) {
  const terms = series.attribution;
  if (!terms) return "";
  const condition = terms.license === "ODbL-1.0"
    ? "Dê crédito à fonte. Se você usar publicamente uma base de dados feita com estes dados, " +
      "ofereça essa base sob a mesma licença (ODbL)."
    : "Dê crédito à fonte. Não foi confirmada uma licença aberta para esta série: " +
      "consulte os termos da fonte antes de republicar os dados.";
  const licence = terms.license_url
    ? '<a href="' + terms.license_url + '">' + terms.license + '</a>'
    : "Licença aberta não confirmada";
  return '<div class="attribution"><a href="' + terms.url + '">' + terms.name +
    '</a><span> Licença: ' + licence + '</span><p lang="pt-BR">' + condition + '</p></div>';
}
"""
    text = attribution_function + text
    text = text.replace(
        "'</ul><span class=\"meta\">Publicação: '",
        "'</ul>' + attributionTerms(series) + '<span class=\"meta\">Publicação: '",
    )
    file.write_text(text)


if __name__ == "__main__":
    build(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]))
