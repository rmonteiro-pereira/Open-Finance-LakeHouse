"""One key for a federal bond, whichever source names it.

The Tesouro Direto files name a bond by its retail product ("Tesouro Prefixado") and the central bank's
secondary-market file by its Selic acronym ("LTN"). Both describe the same security, so each product is
mapped to its acronym and the key is the acronym plus the maturity date. A product with no acronym
(RendA+, Educa+, Reserva) keeps its own name, so it never matches a secondary-market row by accident.
"""

from __future__ import annotations

import polars as pl

# Tesouro Direto product name -> Selic acronym of the security behind it.
FAMILY_BY_TESOURO_PRODUCT: dict[str, str] = {
    "Tesouro Prefixado": "LTN",
    "Tesouro Prefixado com Juros Semestrais": "NTN-F",
    "Tesouro IPCA+ com Juros Semestrais": "NTN-B",
    "Tesouro IPCA+": "NTN-B Principal",
    "Tesouro Selic": "LFT",
    "Tesouro IGPM+ com Juros Semestrais": "NTN-C",
}


def bond_key(family: pl.Expr, maturity: pl.Expr) -> pl.Expr:
    """Build ``<family>:<maturity as YYYY-MM-DD>``, null when either part is missing."""
    return pl.concat_str([family, pl.lit(":"), maturity.dt.strftime("%Y-%m-%d")])


def family_of_tesouro_product(product: pl.Expr) -> pl.Expr:
    """Map a Tesouro Direto product name to its Selic acronym, or keep the name when there is none."""
    return product.replace_strict(
        FAMILY_BY_TESOURO_PRODUCT, default=product, return_dtype=pl.String
    )


def bond_family_table() -> pl.DataFrame:
    """The product-to-acronym mapping as a table, for SQL marts that join Tesouro Direto quotes."""
    return pl.DataFrame(
        {
            "tesouro_product": list(FAMILY_BY_TESOURO_PRODUCT),
            "bond_family": list(FAMILY_BY_TESOURO_PRODUCT.values()),
        }
    )
