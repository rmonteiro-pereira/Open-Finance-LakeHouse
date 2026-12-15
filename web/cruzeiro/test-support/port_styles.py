"""Extract the approved shell, catalog and series styles without changing declarations.

Usage: python port_styles.py MOCK_DIRECTORY [--public-only]
Requires tinycss2. Run only when deliberately updating the frozen presentation.
"""

import json
import re
import sys
from pathlib import Path

import tinycss2

SELECTORS = Path(__file__).parent / "approved-style-selectors.json"
ALLOWED = set(json.loads(SELECTORS.read_text()))


def select_rules(content: str) -> str:
    """Keep rule order and exact declarations while excluding unrelated screens."""
    selected = []
    for rule in tinycss2.parse_stylesheet(content, skip_comments=True, skip_whitespace=True):
        if rule.type == "qualified-rule":
            selector = tinycss2.serialize(rule.prelude)
            if re.sub(r"\s", "", selector) not in ALLOWED:
                continue
        if (
            rule.type == "at-rule"
            and rule.content is not None
            and rule.lower_at_keyword in {"media", "supports"}
        ):
            nested = select_rules(tinycss2.serialize(rule.content))
            if nested:
                selected.append(
                    "@"
                    + rule.at_keyword
                    + tinycss2.serialize(rule.prelude)
                    + "{\n"
                    + nested
                    + "\n}"
                )
            continue
        selected.append(tinycss2.serialize([rule]))
    return "\n".join(selected) + "\n"


def port_styles(source: Path) -> None:
    """Copy the template substitutions and product cascade in source order."""
    directory = Path(__file__).resolve().parents[1] / "app"
    template = (source / "ref/template-v5.html").read_text()
    css = re.search(r"<style>(.*?)</style>", template, re.DOTALL)[1]
    css = re.sub(r"/\*.*?\*/", "", css, flags=re.DOTALL)
    css = re.sub(r"--d-line-glow:\s*[^;]+;", "--d-line-glow: none;", css)
    css = re.sub(r"--d-mark-glow:\s*[^;]+;", "--d-mark-glow: none;", css)
    css = re.sub(r"animation:\s*[^;]+;", "animation: none;", css)
    frame = css.index(".ofl { background:")
    theme = css.index('.ofl[data-look="v5"][data-t="dark"]')
    hero = css.index(".big {")
    legend = css.index(".legend {")
    chips = css.index(".chips {")
    sections = {
        "reference-foundation.css": css[:frame],
        "reference-components.css": css[frame:hero],
        "reference-series.css": css[hero:legend],
        "reference-chart-table.css": css[legend:chips],
        "reference-catalog-layout.css": css[chips:theme],
        "reference-themes.css": css[theme:],
    }
    for name, content in sections.items():
        (directory / name).write_text(select_rules(content))
    product = select_rules((source / "product.css").read_text())
    rules = tinycss2.parse_stylesheet(product, skip_whitespace=True)
    groups = [[], [], []]
    for index, rule in enumerate(rules):
        groups[min(2, index * 3 // len(rules))].append(tinycss2.serialize([rule]))
    for name, group in zip(
        ["reference-controls.css", "reference-catalog.css", "reference-responsive.css"],
        groups,
        strict=True,
    ):
        (directory / name).write_text("\n".join(group) + "\n")


def public_screen_styles(source: Path) -> None:
    """Extract overview and connection selectors in the original cascade order."""
    template = (source / "ref/template-v5.html").read_text()
    css = re.search(r"<style>(.*?)</style>", template, re.DOTALL)[1]
    product = (source / "product.css").read_text()
    panel_pattern = r"\.(?:kpis?|heat|rank|scale|s7|s5|now)\b"
    public_pattern = (
        r"\.(?:entry|hero-line|hero-sub|starts|start|stats|picked|pick|seg|series-name|bar|cor|same|windows|"
        r"formula-inline|focus-note|account|account-tabs|connection-screen|code|api-address|cell-label|whole-word|table-card)\b"
    )
    directory = Path(__file__).resolve().parents[1] / "app"
    panel = matching_rules(css, panel_pattern) + matching_rules(product, panel_pattern)
    panel += "\n.kpi { color: var(--d-text); }\n"
    panel += ".desk .kpis { grid-template-columns: repeat(var(--indicator-count, 6), minmax(0, 1fr)); }\n"
    panel += "@media (max-width:1100px) { .desk .kpis { grid-template-columns: repeat(3, minmax(0,1fr)); } }\n"
    (directory / "reference-panel.css").write_text(panel)
    public = matching_rules(css, public_pattern) + matching_rules(product, public_pattern)
    public += "\n.comparison-search { border-radius: 8px; }\n"
    rules = tinycss2.parse_stylesheet(public, skip_whitespace=True)
    groups = [[], []]
    for index, rule in enumerate(rules):
        groups[min(1, index * 2 // len(rules))].append(tinycss2.serialize([rule]))
    for name, group in zip(
        ["reference-public.css", "reference-connection.css"], groups, strict=True
    ):
        (directory / name).write_text("\n".join(group) + "\n")


def matching_rules(content: str, pattern: str) -> str:
    """Preserve selector declarations and nested media rules for named screens."""
    selected = []
    for rule in tinycss2.parse_stylesheet(content, skip_comments=True, skip_whitespace=True):
        if rule.type == "qualified-rule" and re.search(pattern, tinycss2.serialize(rule.prelude)):
            selected.append(tinycss2.serialize([rule]))
        elif (
            rule.type == "at-rule" and rule.content is not None and rule.lower_at_keyword == "media"
        ):
            nested = matching_rules(tinycss2.serialize(rule.content), pattern)
            if nested.strip():
                selected.append("@media" + tinycss2.serialize(rule.prelude) + "{" + nested + "}")
    return "\n".join(selected) + "\n"


if __name__ == "__main__":
    if "--public-only" in sys.argv:
        public_screen_styles(Path(sys.argv[1]))
    else:
        port_styles(Path(sys.argv[1]))
