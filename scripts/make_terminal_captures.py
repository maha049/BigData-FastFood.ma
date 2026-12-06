#!/usr/bin/env python3
"""Rend une sortie console (texte réel) en image PNG style terminal.

Usage :
    python scripts/make_terminal_captures.py
"""
from __future__ import annotations

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parent.parent
SHOTS = ROOT / "docs" / "screenshots"
RAW = SHOTS / "raw"

BG = (30, 32, 36)
BAR = (46, 49, 54)
FG = (222, 226, 230)
GREEN = (126, 214, 160)
BLUE = (130, 180, 255)
GREY = (150, 156, 164)

FONT_CANDIDATES = [
    r"C:\Windows\Fonts\consola.ttf",
    r"C:\Windows\Fonts\cour.ttf",
]


def load_font(size: int) -> ImageFont.FreeTypeFont:
    for candidate in FONT_CANDIDATES:
        if Path(candidate).exists():
            return ImageFont.truetype(candidate, size)
    return ImageFont.load_default()


def render(name: str, title: str, subtitle: str, lines: list[str],
           font_size: int = 15, width: int | None = None) -> Path:
    font = load_font(font_size)
    title_font = load_font(font_size + 3)
    small = load_font(max(11, font_size - 4))
    line_h = int(font_size * 1.34)
    pad = 26
    header_h = 74
    if width is None:
        text_w = max((font.getlength(line) for line in lines), default=0)
        need = max(
            text_w + 2 * pad,
            title_font.getlength(title) + 140,
            small.getlength(subtitle) + 140,
        )
        width = int(min(1500, need))
    height = header_h + pad + len(lines) * line_h + pad

    img = Image.new("RGB", (width, height), BG)
    draw = ImageDraw.Draw(img)
    draw.rectangle([0, 0, width, header_h], fill=BAR)
    for i, color in enumerate([(255, 95, 86), (255, 189, 46), (39, 201, 63)]):
        cx = 24 + i * 24
        draw.ellipse([cx - 7, 20 - 7, cx + 7, 20 + 7], fill=color)
    draw.text((110, 13), title, font=title_font, fill=FG)
    draw.text((110, 40), subtitle, font=small, fill=GREY)

    y = header_h + pad
    for line in lines:
        color = FG
        stripped = line.strip()
        if stripped.startswith("Batch:"):
            color = BLUE
        elif stripped.startswith("+") or stripped.startswith("|"):
            color = GREEN
        draw.text((pad, y), line, font=font, fill=color)
        y += line_h

    out = SHOTS / name
    img.save(out, "PNG")
    print(f"OK {out} ({img.width}x{img.height})")
    return out


SPECS = [
    ("05_explain_partie3.png",
     "Partie 3 - sortie de explain(True) : plans et BroadcastHashJoin",
     "spark-submit partie3_sql.py - jointure commandes x restaurants",
     "05_explain_partie3.txt", 13),
    ("07_mc_ls_lake.png",
     "Partie 6 - couches du lac dans MinIO (mc ls --recursive local/lake/)",
     "minio-client - extrait de 1 927 entrees : bronze, silver, gold",
     "07_mc_ls_lake.txt", 13),
    ("08_sink_console_partie5.png",
     "Partie 5 - sink console (complete) : micro-batches successifs",
     "spark-submit partie5_streaming.py - agregation complete (3 batches)",
     "08_sink_console_partie5.txt", 14),
    ("09_describe_history_gold.png",
     "Partie 6 - DESCRIBE HISTORY de la table Delta Gold",
     "spark-sql -e \"DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_city_10min`\"",
     "09_describe_history_gold.txt", 14),
    ("10_kafka_consumer_groups.png",
     "Partie 6 - kafka-consumer-groups.sh --describe",
     "groupe classique 'verif' : offsets commits et LAG cote Kafka",
     "10_kafka_consumer_groups.txt", 15),
    ("11_checkpoints_offsets.png",
     "Partie 6 - reprise : checkpoints/offsets et comptage avant / apres",
     "offsets 14->15 + verify_reprise.py (15 674 + 11 924 = 27 598)",
     "11_checkpoints_offsets.txt", 13),
]


def main() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    for name, title, subtitle, raw_name, size in SPECS:
        raw = RAW / raw_name
        if not raw.exists():
            print(f"SKIP {name} : {raw} absent")
            continue
        data = raw.read_bytes()
        if data.startswith(b"\xff\xfe") or data.startswith(b"\xfe\xff"):
            text = data.decode("utf-16")
        else:
            text = data.decode("utf-8", errors="replace")
        lines = text.splitlines()
        render(name, title, subtitle, lines, font_size=size)


if __name__ == "__main__":
    main()
