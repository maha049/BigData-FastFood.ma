#!/usr/bin/env python3
"""
Construit docs/RAPPORT.pdf à partir de docs/RAPPORT.md.

Chaîne :
  1. retire le bloc titre + sommaire Markdown (la page de garde est ajoutée
     ensuite) ;
  2. convertit le corps en PDF avec xhtml2pdf ;
  3. ajoute la page de garde avec les logos EMSI / Honoris et un sommaire
     compact à 9 entrées (numéros = pagination du corps) ;
  4. met à jour les signets et les métadonnées.

Usage :
    python scripts/build_report_pdf.py
"""
from __future__ import annotations

import os
import shutil
import tempfile
from pathlib import Path

import markdown
import pymupdf
from PIL import Image
from xhtml2pdf import pisa

ROOT = Path(__file__).resolve().parent.parent
MD = ROOT / "docs" / "RAPPORT.md"
OUT = ROOT / "docs" / "RAPPORT.pdf"
BACKUP = ROOT / "docs" / "RAPPORT - avant build.pdf"
EMSI = Path(r"C:\Users\pc\Pictures\Saved Pictures\emsi.webp")
HONORIS = Path(r"C:\Users\pc\Pictures\Saved Pictures\Honoris.jpg")

CSS = """
@page {
    size: A4;
    margin: 1.35cm 1.4cm 1.35cm 1.4cm;
    @bottom-center {
        content: "Projet Écosystème Big Data 2 — FastFood.ma — page " counter(page);
        font-size: 7.5pt;
        color: #777;
    }
}
body {
    font-family: Helvetica, Arial, sans-serif;
    font-size: 8.75pt;
    line-height: 1.17;
    color: #1a1a1a;
}
h1 { font-size: 17pt; color: #0b3d6b; border-bottom: 2px solid #0b3d6b; padding-bottom: 3px; }
h2 { font-size: 13pt; color: #0b3d6b; margin-top: 12px; margin-bottom: 4px;
     border-bottom: 1px solid #c9d6e3; page-break-after: avoid; }
h3 { font-size: 10.6pt; color: #14507f; margin-top: 9px; margin-bottom: 2px; page-break-after: avoid; }
h4 { font-size: 10.3pt; color: #14507f; }
p { text-align: justify; margin: 4px 0; }
code {
    font-family: "Courier New", monospace;
    font-size: 8.1pt;
    background: #f2f4f7;
    color: #8a1c1c;
}
pre {
    font-family: "Courier New", monospace;
    font-size: 7.4pt;
    background: #f5f7fa;
    border: 1px solid #d7dee6;
    border-left: 3px solid #0b3d6b;
    padding: 5px 7px;
    white-space: pre-wrap;
    word-wrap: break-word;
    line-height: 1.18;
    margin: 5px 0;
}
table {
    border-collapse: collapse;
    width: 100%;
    margin: 6px 0;
    font-size: 8.3pt;
    page-break-inside: avoid;
}
th, td {
    border: 1px solid #b9c6d3;
    padding: 3px 5px;
    text-align: left;
    vertical-align: top;
}
th { background: #e4edf6; color: #0b3d6b; }
blockquote {
    border-left: 3px solid #e0a800;
    background: #fff9e6;
    margin: 6px 0;
    padding: 4px 9px;
    color: #5a4a00;
}
ul, ol { margin: 3px 0 3px 17px; }
hr { border: none; border-top: 1px solid #c9d6e3; margin: 9px 0; }
a { color: #0b5aa3; text-decoration: none; }
"""

HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8">
<title>Rapport - Projet Ecosysteme Big Data 2</title>
<style>{css}</style></head><body>{body}</body></html>"""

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
KEEP_CHARS = {"\u0153", "\u0152", "\u2013", "\u2014", "\u2018", "\u2019",
              "\u201c", "\u201d", "\u2026", "\u20ac", "\u2022"}


def to_pdf_safe(text: str) -> str:
    out = []
    for ch in text:
        if ord(ch) < 256 or ch in KEEP_CHARS:
            out.append(ASCII_REPLACEMENTS.get(ch, ch))
        else:
            out.append(ASCII_REPLACEMENTS.get(ch, "?"))
    return "".join(out)


def body_markdown() -> str:
    text = MD.read_text(encoding="utf-8")
    marker = "## 1. Introduction et architecture"
    if marker not in text:
        raise SystemExit(f"Marqueur introuvable dans {MD}: {marker}")
    body = text[text.index(marker):]
    return to_pdf_safe(body)


def build_body(target: Path) -> None:
    html = HTML_TEMPLATE.format(
        css=CSS,
        body=markdown.markdown(
            body_markdown(),
            extensions=["tables", "fenced_code", "sane_lists", "toc"],
            output_format="html5",
        ),
    )
    with target.open("wb") as fh:
        status = pisa.CreatePDF(src=html, dest=fh, encoding="utf-8")
    if status.err:
        raise SystemExit(f"{status.err} erreur(s) pendant la conversion")


def prepare_logos(tmp: Path) -> tuple[Path | None, Path | None]:
    emsi_png = honoris_png = None
    if EMSI.exists():
        emsi_png = tmp / "emsi.png"
        Image.open(EMSI).convert("RGBA").save(emsi_png)
    if HONORIS.exists():
        honoris_png = tmp / "honoris.png"
        Image.open(HONORIS).convert("RGB").crop((383, 344, 1537, 801)).save(
            honoris_png, "PNG"
        )
    return emsi_png, honoris_png


def draw_cover_toc(page: pymupdf.Page, entries: list[list], W: float) -> None:
    """Dessine un sommaire compact sur la couverture (chapitres de niveau 1)."""
    entries = [e for e in entries if e[0] == 1]
    margin = 98.0
    right = W - 70.0
    heading_y = 626.0
    first_y = 648.0
    step = 18.5
    size = 8.9
    blue = (0.078, 0.314, 0.498)
    ink = (0.10, 0.10, 0.10)

    page.insert_text((margin, heading_y), "Sommaire",
                     fontname="tibo", fontsize=12, color=blue)
    page.draw_line((margin, heading_y + 5), (right, heading_y + 5),
                   color=(0.78, 0.84, 0.89), width=0.8)

    for i, (_level, title, pno) in enumerate(entries):
        y = first_y + i * step
        max_w = right - margin - 34
        while (pymupdf.get_text_length(title, fontname="tiro", fontsize=size)
               > max_w and len(title) > 8):
            title = title[:-2].rstrip() + "..."
        page.insert_text((margin, y), title, fontname="tiro",
                         fontsize=size, color=ink)

        num = str(pno)
        num_w = pymupdf.get_text_length(num, fontname="tiro", fontsize=size)
        num_x = right - num_w
        page.insert_text((num_x, y), num, fontname="tiro",
                         fontsize=size, color=ink)

        tw = pymupdf.get_text_length(title, fontname="tiro", fontsize=size)
        dot_w = pymupdf.get_text_length(".", fontname="tiro", fontsize=size)
        start = margin + tw + 4
        end = num_x - 4
        if end > start and dot_w > 0:
            page.insert_text((start, y), "." * int((end - start) / dot_w),
                             fontname="tiro", fontsize=size, color=ink)


def add_cover(doc: pymupdf.Document, tmp: Path, entries: list[list]) -> None:
    W, H = doc[0].rect.width, doc[0].rect.height
    page = doc.new_page(pno=0, width=W, height=H)
    green = (0.0, 0.690196, 0.313725)
    ink = (0.10, 0.10, 0.10)
    grey = (0.33, 0.33, 0.33)
    blue = (0.078, 0.314, 0.498)

    page.draw_rect(pymupdf.Rect(70, 172, 83, 738), color=None, fill=green, width=0)

    emsi_png, honoris_png = prepare_logos(tmp)
    if emsi_png:
        page.insert_image(pymupdf.Rect(70, 86, 208, 147.9),
                          filename=str(emsi_png), keep_proportion=False)
    if honoris_png:
        page.insert_image(pymupdf.Rect(394, 91, 520, 140.9),
                          filename=str(honoris_png), keep_proportion=False)

    def center(text: str, y: float, size: float,
               font: str = "helv", color=ink) -> None:
        width = pymupdf.get_text_length(text, fontname=font, fontsize=size)
        page.insert_text((W / 2 - width / 2, y), text,
                         fontname=font, fontsize=size, color=color)

    center("RAPPORT DE PROJET", 247, 20, "hebo", blue)
    center("Écosystème Big Data 2", 284, 14, "hebo", blue)
    center("Sous le thème :", 350, 12.5, "helv", grey)
    center("Pipeline temps réel avec Spark et Kafka :", 388, 17.5, "hebo", ink)
    center("analyse des commandes FastFood.ma", 413, 17.5, "hebo", ink)
    center("5ème année Ingénierie Informatique et Réseaux", 470, 12.5, "helv", ink)
    center("Option: Développement Digital & Systèmes d'Information",
           495, 12.5, "helv", ink)
    center("Réalisé par : Maha Helali & Ziad Soulami", 565, 13.5, "helv", ink)
    center("Année universitaire : 2026-2027", 597, 13.5, "helv", ink)

    draw_cover_toc(page, entries, W)


def main() -> None:
    if not MD.exists():
        raise SystemExit(f"Source introuvable : {MD}")
    if OUT.exists() and not BACKUP.exists():
        shutil.copy2(OUT, BACKUP)

    with tempfile.TemporaryDirectory(dir=ROOT / "docs") as tmpdir:
        tmp = Path(tmpdir)
        body_pdf = tmp / "body.pdf"
        build_body(body_pdf)

        doc = pymupdf.open(body_pdf)
        old_toc = doc.get_toc(simple=True)
        add_cover(doc, tmp, old_toc)

        new_toc = [[1, "Couverture et sommaire", 1]]
        for level, title, pno in old_toc:
            new_toc.append([level, title, pno + 1])
        doc.set_toc(new_toc)
        doc.set_metadata({
            **doc.metadata,
            "title": "Rapport - Projet Écosystème Big Data 2",
            "author": "Maha Helali & Ziad Soulami",
        })

        tmp_out = OUT.with_suffix(".pdf.tmp")
        doc.save(tmp_out, garbage=4, deflate=True)
        doc.close()
        os.replace(tmp_out, OUT)

    check = pymupdf.open(OUT)
    print(f"OK {OUT} ({OUT.stat().st_size} octets)")
    print(f"pages : {check.page_count} (couverture + {check.page_count - 1} corps)")
    print(f"entrées TOC : {len(check.get_toc(simple=True))}")
    check.close()


if __name__ == "__main__":
    main()
