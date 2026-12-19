"""One key for a federal bond, whichever source names it.

The Tesouro Direto files name a bond by its retail product ("Tesouro Prefixado") and the central bank's
secondary-market file by its Selic acronym ("LTN"). Both describe the same security, so each product is
mapped to its acronym and the key is the acronym plus the maturity date. A product with no acronym
(RendA+, Educa+, Reserva) keeps a retail family name, so it never matches a secondary-market row by accident.
The longer RendA+ quote name maps to the family name already used by retail flows.

In the central bank's file one acronym covers several products, told apart by the Selic code: NTN-B and
NTN-F each have the bond itself, its principal strip and its coupon strip. The codes are read from the
real files: the coupon strips fall on every payment date (February, May, August, November for NTN-B) and
trade at a small fraction of par, and the principal strips trade well below the bond with the same maturity.
Without the code they would collide with the bond on the same maturity date.
"""

from __future__ import annotations

import polars as pl

# Tesouro Direto product name -> canonical family, using a Selic acronym where one exists.
FAMILY_BY_TESOURO_PRODUCT: dict[str, str] = {
    "Tesouro Prefixado": "LTN",
    "Tesouro Prefixado com Juros Semestrais": "NTN-F",
    "Tesouro IPCA+ com Juros Semestrais": "NTN-B",
    "Tesouro IPCA+": "NTN-B Principal",
    "Tesouro Selic": "LFT",
    "Tesouro IGPM+ com Juros Semestrais": "NTN-C",
    "Tesouro Renda+ Aposentadoria Extra": "Tesouro RendA+",
}


# Selic code -> product, where one acronym covers more than one. Other codes keep the acronym.
FAMILY_BY_SELIC_CODE: dict[str, str] = {
    "760199": "NTN-B",
    "760198": "NTN-B Principal",
    "760197": "NTN-B Cupom",
    "950199": "NTN-F",
    "950198": "NTN-F Principal",
    "950197": "NTN-F Cupom",
}


def bond_key(family: pl.Expr, maturity: pl.Expr) -> pl.Expr:
    """Build ``<family>:<maturity as YYYY-MM-DD>``, null when either part is missing."""
    return pl.concat_str([family, pl.lit(":"), maturity.dt.strftime("%Y-%m-%d")])


def family_of_tesouro_product(product: pl.Expr) -> pl.Expr:
    """Map a Tesouro Direto product to its canonical family, keeping unknown names."""
    return product.replace_strict(
        FAMILY_BY_TESOURO_PRODUCT, default=product, return_dtype=pl.String
    )


def family_of_selic_code(acronym: pl.Expr, selic_code: pl.Expr) -> pl.Expr:
    """Give the product behind a Selic code, or the acronym when the code is not one of the known strips."""
    return selic_code.replace_strict(FAMILY_BY_SELIC_CODE, default=acronym, return_dtype=pl.String)


def bond_family_table() -> pl.DataFrame:
    """The product-to-family mapping as a table, for SQL marts that join Tesouro Direto quotes."""
    return pl.DataFrame(
        {
            "tesouro_product": list(FAMILY_BY_TESOURO_PRODUCT),
            "bond_family": list(FAMILY_BY_TESOURO_PRODUCT.values()),
        }
    )
