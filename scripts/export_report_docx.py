#!/usr/bin/env python3
"""
Exporte docs/RAPPORT.md en Word (docs/RAPPORT.docx) avec Pandoc.

Le contenu est identique au rapport PDF : memes titres, tableaux, listes
et blocs de code.

Dependance (hote) :
    pip install pypandoc_binary

Usage :
    python scripts/export_report_docx.py
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pypandoc


def convert(input_path: Path, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    pypandoc.convert_file(
        str(input_path),
        "docx",
        outputfile=str(output_path),
        format="markdown+pipe_tables+fenced_code_blocks",
        extra_args=[
            "--metadata",
            "author=Maha Helali & Ziad Soulami",
            "--metadata",
            "subject=FastFood.ma - Jalon 1 (Parties 1 a 4)",
        ],
    )
    print(f"DOCX genere : {output_path}  ({output_path.stat().st_size} octets)")


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description="Convertit le rapport Markdown en Word")
    parser.add_argument("--input", default=str(root / "docs" / "RAPPORT.md"))
    parser.add_argument("--output", default=str(root / "docs" / "RAPPORT.docx"))
    args = parser.parse_args()
    convert(Path(args.input), Path(args.output))


if __name__ == "__main__":
    main()
