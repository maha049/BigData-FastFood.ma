#!/usr/bin/env python3
"""
Exporte docs/INTERFACES_SPARK.md en PDF (docs/INTERFACES_SPARK.pdf).

Réutilise la feuille de style et la conversion de scripts/export_report.py.

Usage :
    python scripts/export_interfaces.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import markdown
from xhtml2pdf import pisa

sys.path.insert(0, str(Path(__file__).resolve().parent))
from export_report import CSS, HTML_TEMPLATE, to_pdf_safe  # noqa: E402

DOC_CSS = CSS.replace(
    "Projet Écosystème Big Data 2 — FastFood.ma — page",
    "Interfaces et services du projet — page",
) + """
h2, h3, h4 { page-break-after: avoid; }
table { page-break-inside: auto; }
"""

DOC_TITLE = "Interfaces et services du projet - FastFood.ma"


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    src = root / "docs" / "INTERFACES_SPARK.md"
    out = root / "docs" / "INTERFACES_SPARK.pdf"

    text = to_pdf_safe(src.read_text(encoding="utf-8"))
    body = markdown.markdown(
        text,
        extensions=["tables", "fenced_code", "sane_lists"],
        output_format="html5",
    )
    html = HTML_TEMPLATE.format(css=DOC_CSS, body=body)
    html = html.replace(
        "<title>Rapport - Projet Ecosysteme Big Data 2</title>",
        f"<title>{DOC_TITLE}</title>",
    )

    with out.open("wb") as fh:
        status = pisa.CreatePDF(src=html, dest=fh, encoding="utf-8")
    if status.err:
        raise RuntimeError(f"{status.err} erreur(s) lors de la génération du PDF")
    print(f"PDF généré : {out}  ({out.stat().st_size} octets)")


if __name__ == "__main__":
    main()
