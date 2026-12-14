"""Compare raw RGB pixels, padding height differences as changed pixels.

Usage: python pixels.py CAPTURE_DIRECTORY [FROZEN_CAPTURE_DIRECTORY]
Requires Pillow. Antialiasing differences count as defects.
"""

import json
import sys
from pathlib import Path

from PIL import Image, ImageChops

PIXEL_LIMIT_PERCENT = 0.5
OVERFLOW_ONLY_WIDTH = 768


def compare(
    directory: Path,
    screen: str = "selic_meta-historico",
    width: int = 1440,
    theme: str = "dark",
    reference_file: Path | None = None,
) -> dict:
    """Measure every pixel of the first mandatory desktop dark series pair."""
    reference = Image.open(reference_file or directory / "reference.png").convert("RGB")
    candidate = Image.open(directory / "candidate.png").convert("RGB")
    size = (max(reference.width, candidate.width), max(reference.height, candidate.height))
    first = Image.new("RGB", size)
    second = Image.new("RGB", size)
    first.paste(reference)
    second.paste(candidate)
    difference = ImageChops.difference(first, second)
    red, green, blue = difference.split()
    maximum_difference = ImageChops.lighter(ImageChops.lighter(red, green), blue)
    changed = size[0] * size[1] - maximum_difference.histogram()[0]
    total = size[0] * size[1]
    result = {
        "screen": screen,
        "width": width,
        "theme": theme,
        "total": total,
        "changed": changed,
        "percentage": changed / total * 100,
        "reason": "Diferenças residuais de estrutura, SVG e texto; não aceitas.",
    }
    if result["percentage"] > PIXEL_LIMIT_PERCENT:
        difference.save(directory / "diff.png")
    else:
        (directory / "diff.png").unlink(missing_ok=True)
        result["reason"] = "Abaixo de 0,5%; pixels diferentes incluem textos e séries substituídos."
    return result


def matrix(directory: Path, frozen: Path | None = None) -> list[dict]:
    """Compare every captured pair without masking permitted differences."""
    captures = directory / "captures.json"
    if not captures.exists():
        return [compare(directory)]
    records = json.loads(captures.read_text())
    results = []
    for item in records:
        if item["width"] == OVERFLOW_ONLY_WIDTH:
            continue
        arguments = (directory / item["directory"], item["screen"], item["width"], item["theme"])
        frozen_percentage = None
        frozen_file = directory / item["directory"] / "frozen.png"
        if frozen:
            frozen_percentage = compare(
                *arguments, reference_file=frozen / item["directory"] / "reference.png"
            )["percentage"]
        elif frozen_file.exists():
            frozen_percentage = compare(*arguments, reference_file=frozen_file)["percentage"]
        result = compare(*arguments)
        result["against_frozen"] = frozen_percentage
        result["against_scratch"] = result.pop("percentage")
        result.pop("reason")
        results.append(result)
    return results


if __name__ == "__main__":
    directory = Path(sys.argv[1])
    frozen_arguments = sys.argv[2:]
    frozen_directory = Path(frozen_arguments[0]) if frozen_arguments else None
    results = matrix(directory, frozen_directory)
    (directory / "pixels.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    print(
        json.dumps(
            {
                "compared": len(results),
                "under_0_5": sum(item["against_scratch"] < PIXEL_LIMIT_PERCENT for item in results),
            }
        )
    )
    for item in results:
        print(item["screen"], item["width"], item["theme"], round(item["against_scratch"], 4))
