#!/usr/bin/env python3
"""
Exporte docs/EXPLICATION.md en PDF couleur (docs/EXPLICATION.pdf).

Le rendu est volontairement plus soigné que le rapport : page de garde,
sommaire, titres en bandeau, tableaux zébrés et encadrés colorés.

Dépendances (hôte) :
    pip install markdown xhtml2pdf lxml

Usage :
    python scripts/export_explication.py
    python scripts/export_explication.py --input docs/EXPLICATION.md --output docs/EXPLICATION.pdf
"""
from __future__ import annotations

import argparse
from pathlib import Path

import markdown
from lxml import etree
from lxml import html as lxml_html
from xhtml2pdf import pisa

CSS = """
@page {
    size: A4;
    margin: 1.7cm 1.5cm 1.8cm 1.5cm;
    @bottom-left {
        content: "FastFood.ma - Explication du projet (Jalons 1 et 2)";
        font-size: 7pt;
        color: #8A9BAC;
    }
    @bottom-right {
        content: "Page " counter(page);
        font-size: 7pt;
        color: #8A9BAC;
    }
}
body {
    font-family: Helvetica, Arial, sans-serif;
    font-size: 9.2pt;
    line-height: 1.38;
    color: #1B2A38;
}
h1 {
    font-size: 16pt;
    color: #FFFFFF;
    background-color: #0F3D63;
    padding: 7px 11px;
    margin: 0 0 12px 0;
    page-break-before: always;
    page-break-after: avoid;
}
h2 {
    font-size: 12pt;
    color: #0F3D63;
    background-color: #F1F6FA;
    border-left: 4px solid #C9741B;
    padding: 4px 8px;
    margin: 12px 0 6px 0;
    page-break-after: avoid;
}
h3 {
    font-size: 10.4pt;
    color: #1F5C99;
    margin: 10px 0 3px 0;
    page-break-after: avoid;
}
p { text-align: justify; margin: 3px 0; }
p.keepwithnext { page-break-after: avoid; }
ul, ol { margin: 3px 0 4px 18px; }
li { margin: 1px 0; }
code {
    font-family: "Courier New", monospace;
    font-size: 8.2pt;
    background-color: #F2F5F9;
    color: #9B2C2C;
}
pre {
    font-family: "Courier New", monospace;
    font-size: 7.4pt;
    background-color: #F7F9FC;
    border: 1px solid #DCE4EC;
    border-left: 3px solid #1F5C99;
    padding: 6px 8px;
    margin: 6px 0;
    line-height: 1.2;
    white-space: pre-wrap;
    page-break-inside: avoid;
}
pre code {
    background-color: transparent;
    color: #22313F;
    font-size: 7.4pt;
}
table {
    width: 100%;
    border-collapse: collapse;
    margin: 6px 0 8px 0;
    font-size: 8.4pt;
    page-break-inside: avoid;
}
th {
    background-color: #0F3D63;
    color: #FFFFFF;
    border: 1px solid #0F3D63;
    padding: 4px 6px;
    text-align: left;
    font-weight: bold;
}
td {
    border: 1px solid #C9D5E2;
    padding: 3.5px 6px;
    vertical-align: top;
}
tr { page-break-inside: avoid; }
th code { background-color: transparent; color: #FFFFFF; }
td.c-odd { background-color: #F4F8FC; }
td.c-even { background-color: #FFFFFF; }
table.toc td.num {
    text-align: center;
    color: #C9741B;
    font-weight: bold;
    width: 6%;
}
table.toc td:nth-child(2) { width: 34%; }
.callout {
    margin: 8px 0;
    padding: 8px 11px;
    font-size: 9pt;
    line-height: 1.42;
    page-break-inside: avoid;
}
.callout.info { background-color: #EAF2FB; border-left: 4px solid #1F5C99; color: #14395C; }
.callout.ok { background-color: #E8F4EE; border-left: 4px solid #2E7D5B; color: #1C4E3A; }
.callout.warn { background-color: #FCF2E4; border-left: 4px solid #C9741B; color: #6A4514; }
.callout.ko { background-color: #FAE9E7; border-left: 4px solid #A93B2F; color: #6B241C; }
td.yes { background-color: #E8F4EE; color: #1C5E45; }
td.no { background-color: #FAE9E7; color: #8E2F26; }
td.warncell { background-color: #FCF2E4; color: #6A4514; }
.cover-band {
    background-color: #0F3D63;
    color: #FFFFFF;
    font-size: 8.5pt;
    padding: 9px 12px;
}
.cover-kicker {
    color: #C9741B;
    font-size: 9.5pt;
    margin: 95px 0 0 0;
}
.cover-title {
    font-size: 40pt;
    color: #0F3D63;
    background-color: transparent;
    border: none;
    padding: 0;
    margin: 4px 0 2px 0;
    page-break-before: avoid;
}
.cover-sub {
    font-size: 14.5pt;
    color: #1F5C99;
    line-height: 1.35;
    margin-bottom: 26px;
}
table.cover-meta {
    width: 100%;
    border-collapse: collapse;
    font-size: 9.3pt;
    margin-top: 8px;
}
table.cover-meta td {
    border: none;
    border-bottom: 1px solid #DCE4EC;
    padding: 7px 4px;
}
table.cover-meta td.k { color: #7C8B9A; width: 27%; }
.cover-note {
    margin-top: 24px;
    background-color: #EDF3F9;
    border-left: 4px solid #C9741B;
    padding: 9px 11px;
    font-size: 8.8pt;
    color: #2E4358;
}
"""

HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8">
<title>FastFood.ma - Explication du projet</title>
<style>{css}</style>
</head>
<body>
{body}
</body>
</html>
"""

# xhtml2pdf n'embarque que les polices PDF standard. On conserve les caractères
# typographiques présents dans l'encodage WinAnsi de Helvetica et on translittère
# le reste (flèches, coches, cadres ASCII) pour éviter les carrés blancs.
ASCII_REPLACEMENTS = {
    "ᵉ": "e",
    "─": "-", "│": "|", "┌": "+", "┐": "+", "└": "+", "┘": "+",
    "├": "+", "┤": "+", "┬": "+", "┴": "+", "┼": "+", "╔": "+",
    "╗": "+", "╚": "+", "╝": "+", "═": "=", "║": "|",
    "▶": ">", "►": ">", "◀": "<", "→": "->", "←": "<-", "↔": "<->",
    "↑": "^", "↓": "v", "⇒": "=>", "⇔": "<=>",
    "−": "-", "≤": "<=", "≥": ">=", "≠": "!=", "≈": "~",
    "×": "x", "÷": "/", "Σ": "somme", "∑": "somme", "∞": "infini",
    "√": "racine", "✅": "[OK]", "❌": "[X]", "⚠": "!", "★": "*",
    "\u00a0": " ", "\u2009": " ", "\u202f": " ", "\u200b": "",
}
# Caractères hors Latin-1 mais pris en charge par Helvetica (WinAnsi).
KEEP = {
    "\u2013", "\u2014", "\u2018", "\u2019", "\u201c", "\u201d", "\u2026", "\u20ac", "\u2022",
    "\u0153", "\u0152",
}


def to_pdf_safe(text: str) -> str:
    out = []
    for ch in text:
        if ord(ch) < 256 or ch in KEEP:
            out.append(ASCII_REPLACEMENTS.get(ch, ch))
        else:
            out.append(ASCII_REPLACEMENTS.get(ch, "?"))
    return "".join(out)


def shade_tables(html_body: str) -> str:
    """Zebre les tableaux et evite qu'une legende reste seule en bas de page."""
    wrapper = lxml_html.fragment_fromstring(html_body, create_parent="div")
    for table in wrapper.iter("table"):
        previous = table.getprevious()
        if previous is not None and previous.tag == "p":
            previous.set("class", "keepwithnext")
        classes = table.get("class", "")
        if "cover-meta" in classes:
            continue
        rows = [tr for tr in table.iter("tr") if tr.getparent().tag != "thead"]
        for index, row in enumerate(rows):
            cells = row.findall("td")
            # Les tableaux de statut portent deja une classe sur leurs cellules.
            if any(cell.get("class") for cell in cells):
                continue
            for cell in cells:
                cell.set("class", "c-odd" if index % 2 else "c-even")
    return "".join(etree.tostring(child, encoding="unicode") for child in wrapper)


def convert(input_path: Path, output_path: Path) -> None:
    text = to_pdf_safe(input_path.read_text(encoding="utf-8"))
    html_body = markdown.markdown(
        text,
        extensions=["tables", "fenced_code", "sane_lists", "toc"],
        output_format="html5",
    )
    html_body = shade_tables(html_body)
    html = HTML_TEMPLATE.format(css=CSS, body=html_body)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("wb") as fh:
        status = pisa.CreatePDF(src=html, dest=fh, encoding="utf-8")
    if status.err:
        raise RuntimeError(f"{status.err} erreur(s) lors de la generation du PDF")
    print(f"PDF genere : {output_path}  ({output_path.stat().st_size} octets)")


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description="Convertit l'explication Markdown en PDF couleur")
    parser.add_argument("--input", default=str(root / "docs" / "EXPLICATION.md"))
    parser.add_argument("--output", default=str(root / "docs" / "EXPLICATION.pdf"))
    args = parser.parse_args()
    convert(Path(args.input), Path(args.output))


if __name__ == "__main__":
    main()
