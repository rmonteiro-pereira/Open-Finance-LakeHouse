"""Extract the approved shell, catalog and series styles without changing declarations.

Usage: python port_styles.py MOCK_DIRECTORY [--public-only]
       python port_styles.py APPROVED_RATE_CURVE_HTML --rate-pages
       python port_styles.py APPROVED_BONDS_HTML --rate-pages bonds
       python port_styles.py APPROVED_RATE_CURVE_HTML --rate-pages curve
       python port_styles.py APPROVED_COPOM_HTML --rate-pages copom
Requires tinycss2. Run only when deliberately updating the frozen presentation.
"""

import json
import re
import sys
from collections.abc import Callable
from pathlib import Path

import tinycss2

SELECTORS = Path(__file__).parent / "approved-style-selectors.json"
ALLOWED = set(json.loads(SELECTORS.read_text()))
RATE_PAGE_SELECTORS = Path(__file__).parent / "rate-page-style-selectors.json"
RATE_PAGE_SCOPE = ".curve-screen"
BONDS_PAGE_SELECTORS = Path(__file__).parent / "bonds-page-style-selectors.json"
BONDS_PAGE_SCOPE = ".titles-screen"
# The page has the site's own select, which is a button, where the approved file has the browser's.
BONDS_PAGE_RENAMED = {
    ".titles-screen select": ".titles-screen button.select",
    ".titles-screen #add-bond": ".titles-screen #history-comparison button.select",
}
COPOM_PAGE_SELECTORS = Path(__file__).parent / "copom-page-style-selectors.json"
COPOM_PAGE_SCOPE = ".copom-screen"
COPOM_PAGE_RENAMED = {".copom-screen select": ".copom-screen button.select"}
CURVE_PAGE_SELECTORS = Path(__file__).parent / "curve-page-style-selectors.json"
CURVE_PAGE_SCOPE = ".curve-page"
# The approved page moves this row with a script on narrow screens. The site has it in both places, so it is a class.
CURVE_PAGE_RENAMED = {"#comparison-controls": ".comparison-controls"}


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


def scoped_selectors(prelude: str, allowed: set[str]) -> list[str]:
    """Keep the shared selectors of one rule and limit each to the rate pages.

    `:where()` adds no specificity, so the approved cascade keeps its result.
    """
    selectors = [" ".join(selector.split()) for selector in prelude.split(",")]
    kept = [selector for selector in selectors if selector in allowed]
    return [
        selector
        if selector.startswith(RATE_PAGE_SCOPE)
        else f":where({RATE_PAGE_SCOPE}) {selector}"
        for selector in kept
    ]


def own_page_selectors(
    prelude: str, common: set[str], scope: str, renamed: dict[str, str]
) -> list[str]:
    """Keep the selectors with the class of a page, and limit the common ones it needs to that page.

    One class takes the place of another, so the approved cascade keeps its result.
    """
    kept = []
    for selector in (" ".join(part.split()) for part in prelude.split(",")):
        if scope in selector:
            kept.append(renamed.get(selector, selector))
        elif selector in common and selector.startswith(RATE_PAGE_SCOPE):
            kept.append(selector.replace(RATE_PAGE_SCOPE, scope, 1))
        elif selector in common:
            kept.append(f":where({scope}) {selector}")
    return kept


def bonds_page_selectors(prelude: str, common: set[str]) -> list[str]:
    """The selectors that the bonds page needs, with the site's own select in the place of the browser's."""
    return own_page_selectors(prelude, common, BONDS_PAGE_SCOPE, BONDS_PAGE_RENAMED)


def copom_page_selectors(prelude: str, common: set[str]) -> list[str]:
    """The selectors that the Copom page needs, with the site's own select in the place of the browser's."""
    return own_page_selectors(prelude, common, COPOM_PAGE_SCOPE, COPOM_PAGE_RENAMED)


def curve_page_selectors(prelude: str, allowed: set[str]) -> list[str]:
    """Limit the selectors that only the curve page uses to that page.

    One class takes the place of another and `:where()` adds no specificity, so the approved cascade keeps its result.
    """
    kept = []
    for selector in (" ".join(part.split()) for part in prelude.split(",")):
        if selector not in allowed:
            continue
        renamed = selector
        for approved, name in CURVE_PAGE_RENAMED.items():
            renamed = renamed.replace(approved, name)
        if renamed.startswith(RATE_PAGE_SCOPE):
            kept.append(renamed.replace(RATE_PAGE_SCOPE, CURVE_PAGE_SCOPE, 1))
        else:
            kept.append(f":where({CURVE_PAGE_SCOPE}) {renamed}")
    return kept


def rate_rules(
    content: str, choose_selectors: Callable[[str], list[str]], *, keep_animations: bool
) -> str:
    """Select the rules with a chosen selector, in their approved order."""
    selected = []
    for rule in tinycss2.parse_stylesheet(content, skip_comments=True, skip_whitespace=True):
        if rule.type == "qualified-rule":
            selectors = choose_selectors(tinycss2.serialize(rule.prelude))
            if selectors:
                body = tinycss2.serialize(rule.content)
                selected.append(",\n".join(selectors) + " {" + body + "}")
        elif rule.type == "at-rule" and rule.lower_at_keyword == "keyframes" and keep_animations:
            selected.append(tinycss2.serialize([rule]))
        elif rule.type == "at-rule" and rule.lower_at_keyword == "media":
            nested = rate_rules(
                tinycss2.serialize(rule.content), choose_selectors, keep_animations=keep_animations
            )
            if nested.strip():
                selected.append("@media" + tinycss2.serialize(rule.prelude) + "{\n" + nested + "}")
    return "\n".join(selected) + "\n"


def approved_rate_rules(approved_page: Path) -> str:
    """The rules of an approved rate page, without the cascade of the whole site that comes before them."""
    css = re.search(r"<style>(.*?)</style>", approved_page.read_text(), re.DOTALL)[1]
    return css[css.index(f"{RATE_PAGE_SCOPE} {{") :]


def rate_page_styles(approved_page: Path) -> None:
    """Extract the styles of the shared rate page parts from the approved curve page."""
    allowed = set(json.loads(RATE_PAGE_SELECTORS.read_text()))
    styles = rate_rules(
        approved_rate_rules(approved_page),
        lambda prelude: scoped_selectors(prelude, allowed),
        keep_animations=True,
    )
    directory = Path(__file__).resolve().parents[1] / "app"
    (directory / "reference-rate-pages.css").write_text(styles)


def bonds_page_styles(approved_page: Path) -> None:
    """Extract the styles that only the bonds page uses from its approved page."""
    common = set(json.loads(BONDS_PAGE_SELECTORS.read_text()))
    # The animation of the loading bars is already in the shared file.
    styles = rate_rules(
        approved_rate_rules(approved_page),
        lambda prelude: bonds_page_selectors(prelude, common),
        keep_animations=False,
    )
    directory = Path(__file__).resolve().parents[1] / "app"
    (directory / "reference-bonds-page.css").write_text(styles)


def curve_page_styles(approved_page: Path) -> None:
    """Extract the styles that only the curve page uses from its approved page."""
    allowed = set(json.loads(CURVE_PAGE_SELECTORS.read_text()))
    # The animation of the loading bars is already in the shared file.
    styles = rate_rules(
        approved_rate_rules(approved_page),
        lambda prelude: curve_page_selectors(prelude, allowed),
        keep_animations=False,
    )
    directory = Path(__file__).resolve().parents[1] / "app"
    (directory / "reference-curve-page.css").write_text(styles)


def without_repeated_rules(css: str) -> str:
    """The approved Copom page carries the common rules twice. The second copy wins, so the first is left out."""
    first_rule = css[: css.index("}") + 1]
    return css[css.rindex(first_rule) :]


def copom_page_styles(approved_page: Path) -> None:
    """Extract the styles that only the Copom page uses from its approved page."""
    common = set(json.loads(COPOM_PAGE_SELECTORS.read_text()))
    # The animation of the loading bars is already in the shared file.
    styles = rate_rules(
        without_repeated_rules(approved_rate_rules(approved_page)),
        lambda prelude: copom_page_selectors(prelude, common),
        keep_animations=False,
    )
    # A text that may not wrap would be cut on a narrow screen. The page keeps short texts together with a space that does not break.
    styles = re.sub(r"\s*white-space: nowrap;", "", styles)
    styles = re.sub(r"^[^\n{}]*\{\s*\}\n", "", styles, flags=re.MULTILINE)
    directory = Path(__file__).resolve().parents[1] / "app"
    (directory / "reference-copom-page.css").write_text(styles)


if __name__ == "__main__":
    if "--rate-pages" in sys.argv:
        page_styles = {
            "bonds": bonds_page_styles,
            "curve": curve_page_styles,
            "copom": copom_page_styles,
        }
        extract_styles = page_styles.get(sys.argv[-1], rate_page_styles)
        extract_styles(Path(sys.argv[1]))
    elif "--public-only" in sys.argv:
        public_screen_styles(Path(sys.argv[1]))
    else:
        port_styles(Path(sys.argv[1]))
