#!/usr/bin/env python3
"""
Remplace les blocs dessinés (images vectorielles / zones de texte) du fichier
Word `docs/RAPPORT (1).docx` par du texte réel, en conservant la structure et
les couleurs du document.

- Les blocs de code sont reconstruits à partir des blocs ``` de docs/RAPPORT.md
  (même contenu, texte propre) et reprennent le style du document :
  fond F4F6F9, barre gauche 0A3D6B, texte Courier New 8 pt couleur 891C1C.
- Les encadrés « Résultat / Capture / Mesures » sont extraits de leurs zones de
  texte et conservés à l'identique : fond FFF9E6, barre gauche DFA800, couleurs
  et mises en forme des runs d'origine.
- Les paragraphes vides qui réservaient la place des zones de texte flottantes
  sont supprimés pour éviter de grands blancs.
- Les traits décoratifs (sans texte) sont laissés en place.

Le fichier d'origine est sauvegardé dans
`docs/RAPPORT (1) - avant extraction.docx` avant modification.

Usage :
    python scripts/extract_images_text_docx.py
    python scripts/extract_images_text_docx.py --input "docs/RAPPORT (1).docx"
"""

from __future__ import annotations

import argparse
import copy
import shutil
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from lxml import etree

W = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
A = "http://schemas.openxmlformats.org/drawingml/2006/main"
WPS = "http://schemas.microsoft.com/office/word/2010/wordprocessingShape"
XML = "http://www.w3.org/XML/1998/namespace"
NS = {"w": W, "a": A, "wps": WPS}


def qn(tag: str) -> str:
    return f"{{{W}}}{tag}"


def direct_text(p: etree._Element) -> str:
    """Texte des runs du paragraphe, hors contenu des zones de texte."""
    parts: list[str] = []
    for t in p.iter(qn("t")):
        if any(a.tag == qn("txbxContent") for a in t.iterancestors()):
            continue
        parts.append(t.text or "")
    return "".join(parts)


def nearest_para(el: etree._Element) -> etree._Element | None:
    anc = el.getparent()
    while anc is not None:
        if anc.tag == qn("p"):
            return anc
        anc = anc.getparent()
    return None


def text_drawings(p: etree._Element) -> list[etree._Element]:
    """Objets dessinés contenant du texte, rattachés directement à ce paragraphe."""
    found: list[etree._Element] = []
    for tag in ("drawing", "pict"):
        for el in p.iter(qn(tag)):
            if nearest_para(el) is not p:
                continue
            txbx = el.find(".//" + qn("txbxContent"))
            if txbx is None:
                continue
            txt = "".join(t.text or "" for t in txbx.iter(qn("t")))
            if txt.strip():
                found.append(el)
    # Le dessin DrawingML et son fallback VML sont dans le même run : on garde
    # le dessin (plus riche) et on ignore le pict redondant.
    drawings = [el for el in found if el.tag == qn("drawing")]
    if drawings:
        return drawings
    return [el for el in found if el.tag == qn("pict")]


def shape_colors(el: etree._Element) -> tuple[list[str], list[str]]:
    fills: list[str] = []
    lines: list[str] = []
    for wsp in el.iter(f"{{{WPS}}}wsp"):
        sf = wsp.find("wps:spPr/a:solidFill/a:srgbClr", NS)
        if sf is not None and sf.get("val"):
            fills.append(sf.get("val", ""))
        ln = wsp.find("wps:spPr/a:ln/a:solidFill/a:srgbClr", NS)
        if ln is not None and ln.get("val"):
            lines.append(ln.get("val", ""))
    return fills, lines


def extract_txbx_paragraphs(el: etree._Element) -> list[etree._Element]:
    paras: list[etree._Element] = []
    for txbx in el.iter(qn("txbxContent")):
        for p in txbx.findall(qn("p")):
            cp = copy.deepcopy(p)
            # Les paragraphes copiés ne doivent plus contenir d'objets dessinés.
            for tag in ("drawing", "pict"):
                for d in list(cp.iter(qn(tag))):
                    parent = d.getparent()
                    if parent is not None:
                        parent.remove(d)
            paras.append(cp)
    return paras


def set_pPr_child(pPr: etree._Element, tag: str) -> etree._Element:
    child = pPr.find(qn(tag))
    if child is None:
        child = etree.SubElement(pPr, qn(tag))
    else:
        # On le remet à la fin pour respecter l'ordre attendu par Word.
        pPr.remove(child)
        pPr.append(child)
    return child


def prepare_pPr(p: etree._Element) -> etree._Element:
    pPr = p.find(qn("pPr"))
    if pPr is None:
        pPr = etree.Element(qn("pPr"))
        p.insert(0, pPr)
    for tag in ("numPr", "tabs", "ind", "jc", "spacing", "shd", "pBdr", "contextualSpacing"):
        for child in pPr.findall(qn(tag)):
            pPr.remove(child)
    return pPr


def add_block_borders(pPr: etree._Element, fill: str, border: str) -> None:
    shd = etree.SubElement(pPr, qn("shd"))
    shd.set(qn("val"), "clear")
    shd.set(qn("color"), "auto")
    shd.set(qn("fill"), fill)

    pBdr = etree.SubElement(pPr, qn("pBdr"))
    left = etree.SubElement(pBdr, qn("left"))
    left.set(qn("val"), "single")
    left.set(qn("sz"), "24")
    left.set(qn("space"), "8")
    left.set(qn("color"), border)


def add_spacing(
    pPr: etree._Element,
    before: int,
    after: int,
    line: int = 240,
    line_rule: str = "auto",
) -> None:
    sp = etree.SubElement(pPr, qn("spacing"))
    sp.set(qn("before"), str(before))
    sp.set(qn("after"), str(after))
    sp.set(qn("line"), str(line))
    sp.set(qn("lineRule"), line_rule)


def add_indent(pPr: etree._Element) -> None:
    ind = etree.SubElement(pPr, qn("ind"))
    ind.set(qn("left"), "170")
    ind.set(qn("right"), "170")
    ind.set(qn("firstLine"), "0")


def set_preserve(t: etree._Element) -> None:
    t.set(f"{{{XML}}}space", "preserve")


def clean_runs(p: etree._Element) -> None:
    """Nettoie les artefacts de conversion (tabs, échelles de caractères)."""
    for tab in list(p.iter(qn("tab"))):
        parent = tab.getparent()
        if parent is None:
            continue
        t = etree.Element(qn("t"))
        t.text = " "
        set_preserve(t)
        parent.replace(tab, t)

    for r in p.iter(qn("r")):
        rPr = r.find(qn("rPr"))
        if rPr is None:
            continue
        for tag in ("w", "spacing", "position"):
            for child in rPr.findall(qn(tag)):
                rPr.remove(child)
        for t in r.iter(qn("t")):
            if (t.text or "").startswith(" ") or (t.text or "").endswith(" "):
                set_preserve(t)


def ensure_text(p: etree._Element) -> None:
    if not any((t.text or "").strip() for t in p.iter(qn("t"))):
        r = etree.SubElement(p, qn("r"))
        t = etree.SubElement(r, qn("t"))
        t.text = " "
        set_preserve(t)


def make_code_paragraph(
    line: str, fill: str, border: str, first: bool, last: bool
) -> etree._Element:
    p = etree.Element(qn("p"))
    pPr = etree.SubElement(p, qn("pPr"))
    add_block_borders(pPr, fill, border)
    add_spacing(
        pPr,
        40 if first else 0,
        40 if last else 0,
        line=170,
        line_rule="exact",
    )
    add_indent(pPr)
    jc = etree.SubElement(pPr, qn("jc"))
    jc.set(qn("val"), "left")
    keep = etree.SubElement(pPr, qn("keepLines"))

    r = etree.SubElement(p, qn("r"))
    rPr = etree.SubElement(r, qn("rPr"))
    fonts = etree.SubElement(rPr, qn("rFonts"))
    fonts.set(qn("ascii"), "Courier New")
    fonts.set(qn("hAnsi"), "Courier New")
    fonts.set(qn("cs"), "Courier New")
    color = etree.SubElement(rPr, qn("color"))
    color.set(qn("val"), "891C1C")
    sz = etree.SubElement(rPr, qn("sz"))
    sz.set(qn("val"), "16")
    szCs = etree.SubElement(rPr, qn("szCs"))
    szCs.set(qn("val"), "16")

    t = etree.SubElement(r, qn("t"))
    t.text = line if line else " "
    set_preserve(t)
    return p


def make_note_paragraph(
    source: etree._Element, fill: str, border: str, first: bool, last: bool
) -> etree._Element:
    p = copy.deepcopy(source)
    pPr = prepare_pPr(p)
    add_block_borders(pPr, fill, border)
    add_spacing(pPr, 40 if first else 0, 40 if last else 0)
    add_indent(pPr)
    jc = etree.SubElement(pPr, qn("jc"))
    jc.set(qn("val"), "left")
    keep = etree.SubElement(pPr, qn("keepLines"))

    for sect in list(p.iter(qn("sectPr"))):
        parent = sect.getparent()
        if parent is not None:
            parent.remove(sect)

    clean_runs(p)
    ensure_text(p)
    return p


def load_markdown_code_blocks(path: Path) -> list[str]:
    text = path.read_text(encoding="utf-8")
    blocks: list[str] = []
    buf: list[str] = []
    in_block = False
    for line in text.splitlines():
        if line.strip().startswith("```"):
            if in_block:
                blocks.append("\n".join(buf))
                buf = []
                in_block = False
            else:
                in_block = True
            continue
        if in_block:
            buf.append(line)
    if in_block:
        blocks.append("\n".join(buf))
    return blocks


def take_sectpr(p: etree._Element) -> etree._Element | None:
    """Détache et renvoie le saut de section porté par un paragraphe."""
    pPr = p.find(qn("pPr"))
    if pPr is None:
        return None
    sect = pPr.find(qn("sectPr"))
    if sect is not None:
        pPr.remove(sect)
    return sect


def rewrite(input_path: Path, output_path: Path, md_path: Path) -> dict[str, int]:
    md_blocks = load_markdown_code_blocks(md_path)
    code_index = 0
    stats = {"code": 0, "notes": 0, "decor": 0, "spacers": 0, "paragraphs_added": 0}

    with zipfile.ZipFile(input_path) as zf:
        parts = {name: zf.read(name) for name in zf.namelist()}

    doc = etree.fromstring(parts["word/document.xml"])
    body = doc.find(qn("body"))
    if body is None:
        raise RuntimeError("Corps du document introuvable")

    children = list(body)
    edits: list[dict[str, object]] = []

    def is_blank_spacer(el: etree._Element) -> bool:
        """Paragraphe vide, sans contenu ni saut, utilisé comme réserve de place."""
        if el.tag != qn("p"):
            return False
        if direct_text(el).strip():
            return False
        for tag in ("drawing", "pict", "sectPr", "br", "bookmarkStart", "bookmarkEnd"):
            if el.find(".//" + qn(tag)) is not None:
                return False
        return True

    for idx, child in enumerate(children):
        if child.tag != qn("p"):
            continue
        draws = text_drawings(child)
        if not draws:
            continue

        fills: list[str] = []
        lines: list[str] = []
        sources: list[etree._Element] = []
        for d in draws:
            f, l = shape_colors(d)
            fills.extend(f)
            lines.extend(l)
            sources.extend(extract_txbx_paragraphs(d))

        is_note = "FFF9E6" in fills or "DFA800" in lines
        fill, border = ("FFF9E6", "DFA800") if is_note else ("F4F6F9", "0A3D6B")

        new_paras: list[etree._Element] = []
        if is_note:
            if not sources:
                continue
            for i, src in enumerate(sources):
                new_paras.append(
                    make_note_paragraph(
                        src, fill, border, first=(i == 0), last=(i == len(sources) - 1)
                    )
                )
            stats["notes"] += 1
        else:
            if code_index >= len(md_blocks):
                raise RuntimeError(
                    f"Bloc de code {code_index + 1} présent dans le DOCX mais absent de {md_path}"
                )
            lines_md = md_blocks[code_index].splitlines() or [""]
            code_index += 1
            for i, line in enumerate(lines_md):
                new_paras.append(
                    make_code_paragraph(
                        line, fill, border, first=(i == 0), last=(i == len(lines_md) - 1)
                    )
                )
            stats["code"] += 1

        stats["paragraphs_added"] += len(new_paras)

        # Un éventuel saut de section porté par le paragraphe d'origine doit
        # rester à la fin du contenu inséré.
        sect = take_sectpr(child)
        if sect is not None:
            if new_paras:
                last_pPr = new_paras[-1].find(qn("pPr"))
                if last_pPr is not None:
                    last_pPr.append(sect)
            else:
                child.find(qn("pPr")).append(sect)

        # Les zones de texte flottantes étaient réservées par une suite de
        # paragraphes vides : ils deviennent inutiles une fois le texte remis
        # dans le flux normal et créeraient de grands blancs.
        start = idx
        while start > 0 and is_blank_spacer(children[start - 1]):
            start -= 1
        spacers = list(range(start, idx))
        stats["spacers"] += len(spacers)

        # Faut-il conserver le paragraphe d'origine (phrase réelle) ou le remplacer ?
        dt = direct_text(child).strip()
        keep_child = False
        if dt:
            next_text = ""
            for nxt in children[idx + 1 :]:
                if nxt.tag == qn("p"):
                    next_text = direct_text(nxt).strip()
                    if next_text:
                        break
            # « Résultats » isolé avant « Résultats observés… » : artefact.
            if next_text.startswith(dt) and len(dt) < 40:
                keep_child = False
            else:
                keep_child = True

        if keep_child:
            # Retire uniquement les runs qui portent les objets dessinés texte.
            for r in list(child.findall(qn("r"))):
                if r.find(".//" + qn("drawing")) is not None or r.find(".//" + qn("pict")) is not None:
                    child.remove(r)
            # La phrase d'introduction reste avant le bloc extrait.
            edits.append(
                {
                    "insert_at": idx + 1,
                    "remove": set(spacers),
                    "paras": new_paras,
                }
            )
        else:
            edits.append(
                {
                    "insert_at": idx,
                    "remove": set(spacers) | {idx},
                    "paras": new_paras,
                }
            )

    insertions: dict[int, list[etree._Element]] = {}
    removals: set[int] = set()
    for edit in edits:
        insertions.setdefault(int(edit["insert_at"]), []).extend(edit["paras"])  # type: ignore[arg-type]
        removals.update(edit["remove"])  # type: ignore[arg-type]

    new_children: list[etree._Element] = []
    for i, ch in enumerate(children):
        if i in insertions:
            new_children.extend(insertions[i])
        if i in removals:
            continue
        new_children.append(ch)
    new_children.extend(insertions.get(len(children), []))

    for ch in list(body):
        body.remove(ch)
    for ch in new_children:
        body.append(ch)

    # Comptage des dessins décoratifs restants (sans texte).
    for d in body.iter(qn("drawing")):
        txbx = d.find(".//" + qn("txbxContent"))
        if txbx is None:
            stats["decor"] += 1
        else:
            txt = "".join(t.text or "" for t in txbx.iter(qn("t")))
            if not txt.strip():
                stats["decor"] += 1

    if code_index != len(md_blocks):
        raise RuntimeError(
            f"Nombre de blocs de code incohérent : {code_index} dans le DOCX, "
            f"{len(md_blocks)} dans {md_path}"
        )

    parts["word/document.xml"] = etree.tostring(
        doc, xml_declaration=True, encoding="UTF-8", standalone=True
    )

    # Met à jour les métadonnées de modification.
    if "docProps/core.xml" in parts:
        core = etree.fromstring(parts["docProps/core.xml"])
        ns = {
            "dcterms": "http://purl.org/dc/terms/",
            "cp": "http://schemas.openxmlformats.org/package/2006/metadata/core-properties",
        }
        modified = core.find("dcterms:modified", ns)
        if modified is not None:
            modified.text = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        parts["docProps/core.xml"] = etree.tostring(
            core, xml_declaration=True, encoding="UTF-8", standalone=True
        )

    with zipfile.ZipFile(output_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in parts.items():
            zf.writestr(name, data)

    return stats


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=str(root / "docs" / "RAPPORT (1).docx"))
    parser.add_argument("--output", default=None)
    parser.add_argument("--markdown", default=str(root / "docs" / "RAPPORT.md"))
    parser.add_argument("--no-backup", action="store_true")
    args = parser.parse_args()

    input_path = Path(args.input)
    output_path = Path(args.output) if args.output else input_path
    md_path = Path(args.markdown)

    if not input_path.exists():
        raise SystemExit(f"Fichier introuvable : {input_path}")
    if not md_path.exists():
        raise SystemExit(f"Markdown introuvable : {md_path}")

    if not args.no_backup and output_path == input_path:
        backup = input_path.with_name(input_path.stem + " - avant extraction" + input_path.suffix)
        if not backup.exists():
            shutil.copy2(input_path, backup)
            print(f"Sauvegarde : {backup}")

    stats = rewrite(input_path, output_path, md_path)
    print(f"DOCX réécrit : {output_path} ({output_path.stat().st_size} octets)")
    print(
        "Blocs de code : {code} | encadrés : {notes} | traits décoratifs conservés : {decor} "
        "| paragraphes vides supprimés : {spacers} | paragraphes insérés : {paragraphs_added}".format(
            **stats
        )
    )


if __name__ == "__main__":
    main()
