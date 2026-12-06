#!/usr/bin/env python3
"""
Exporte docs/RAPPORT.md en PDF (docs/RAPPORT.pdf) sans dépendre de LaTeX.

Dépendances (hôte) :
    pip install markdown xhtml2pdf

Usage :
    python scripts/export_report.py
    python scripts/export_report.py --input docs/RAPPORT.md --output docs/RAPPORT.pdf
"""
from __future__ import annotations

import argparse
import datetime as dt
from pathlib import Path

import markdown
from xhtml2pdf import pisa

CSS = """
@page {
    size: A4;
    margin: 1.8cm 1.6cm 1.8cm 1.6cm;
    @bottom-center {
        content: "Projet Écosystème Big Data 2 — FastFood.ma — page " counter(page);
        font-size: 8pt;
        color: #777;
    }
}
body {
    font-family: Helvetica, Arial, sans-serif;
    font-size: 9.5pt;
    line-height: 1.38;
    color: #1a1a1a;
}
h1 { font-size: 20pt; color: #0b3d6b; border-bottom: 2px solid #0b3d6b; padding-bottom: 4px; }
h2 { font-size: 15pt; color: #0b3d6b; margin-top: 18px; border-bottom: 1px solid #c9d6e3; }
h3 { font-size: 12pt; color: #14507f; margin-top: 14px; }
h4 { font-size: 10.5pt; color: #14507f; }
p { text-align: justify; margin: 5px 0; }
code {
    font-family: "Courier New", monospace;
    font-size: 8.3pt;
    background: #f2f4f7;
    color: #8a1c1c;
}
pre {
    font-family: "Courier New", monospace;
    font-size: 7.8pt;
    background: #f5f7fa;
    border: 1px solid #d7dee6;
    border-left: 3px solid #0b3d6b;
    padding: 6px 8px;
    white-space: pre-wrap;
    word-wrap: break-word;
    line-height: 1.25;
}
table {
    border-collapse: collapse;
    width: 100%;
    margin: 8px 0;
    font-size: 8.6pt;
}
th, td {
    border: 1px solid #b9c6d3;
    padding: 4px 6px;
    text-align: left;
    vertical-align: top;
}
th { background: #e4edf6; color: #0b3d6b; }
blockquote {
    border-left: 3px solid #e0a800;
    background: #fff9e6;
    margin: 8px 0;
    padding: 5px 10px;
    color: #5a4a00;
}
ul, ol { margin: 4px 0 4px 18px; }
hr { border: none; border-top: 1px solid #c9d6e3; margin: 12px 0; }
a { color: #0b5aa3; text-decoration: none; }
"""

HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="utf-8">
<title>Rapport - Projet Ecosysteme Big Data 2</title>
<style>{css}</style>
</head>
<body>
{body}
</body>
</html>
"""

# xhtml2pdf n'embarque que les polices PDF standard (Helvetica/Courier), qui ne
# couvrent pas les diagrammes Unicode ni les flèches. On translittère les
# symboles en ASCII avant conversion pour éviter les carrés blancs.
ASCII_REPLACEMENTS = {
    "ᵉ": "e",
    "─": "-", "│": "|", "┌": "+", "┐": "+", "└": "+", "┘": "+",
    "├": "+", "┤": "+", "┬": "+", "┴": "+", "┼": "+", "╔": "+",
    "╗": "+", "╚": "+", "╝": "+", "═": "=", "║": "|",
    "▶": ">", "►": ">", "◀": "<", "→": "->", "←": "<-", "↔": "<->",
    "↑": "^", "↓": "v", "⇒": "=>", "⇔": "<=>",
    "−": "-", "–": "-", "—": "-", "…": "...", "•": "-", "·": ".",
    "≤": "<=", "≥": ">=", "≠": "!=", "≈": "~", "×": "x", "÷": "/",
    "Σ": "sum", "∑": "sum", "∞": "infini", "√": "sqrt",
    "’": "'", "‘": "'", "“": '"', "”": '"', "«": '"', "»": '"',
    " ": " ", " ": " ", " ": " ", "​": "",
    "€": "EUR", "✅": "[OK]", "❌": "[X]", "⚠": "!", "★": "*",
}

# Caractères hors Latin-1 mais pris en charge par Helvetica (WinAnsi) :
# on les conserve pour ne pas afficher « N?ud » à la place de « Nœud ».
KEEP_CHARS = {"\u0153", "\u0152", "\u2013", "\u2014", "\u2018", "\u2019",
              "\u201c", "\u201d", "\u2026", "\u20ac", "\u2022"}


def to_pdf_safe(text: str) -> str:
    """Remplace les symboles non couverts par les polices PDF standard."""
    out = []
    for ch in text:
        if ord(ch) < 256 or ch in KEEP_CHARS:
            out.append(ASCII_REPLACEMENTS.get(ch, ch))
        else:
            out.append(ASCII_REPLACEMENTS.get(ch, "?"))
    return "".join(out)


def convert(input_path: Path, output_path: Path) -> None:
    text = to_pdf_safe(input_path.read_text(encoding="utf-8"))
    html_body = markdown.markdown(
        text,
        extensions=["tables", "fenced_code", "sane_lists", "toc"],
        output_format="html5",
    )
    html = HTML_TEMPLATE.format(css=CSS, body=html_body)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("wb") as fh:
        status = pisa.CreatePDF(src=html, dest=fh, encoding="utf-8")
    if status.err:
        raise RuntimeError(f"{status.err} erreur(s) lors de la génération du PDF")
    print(f"PDF généré : {output_path}  ({output_path.stat().st_size} octets)")


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description="Convertit le rapport Markdown en PDF")
    parser.add_argument("--input", default=str(root / "docs" / "RAPPORT.md"))
    parser.add_argument("--output", default=str(root / "docs" / "RAPPORT.pdf"))
    args = parser.parse_args()
    convert(Path(args.input), Path(args.output))


if __name__ == "__main__":
    main()
