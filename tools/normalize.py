#!/usr/bin/env python3
"""Turn the books fetched by tools/fetch.py into one clean, consistent format, score each book's
text quality, and mark which books are ready for reading and for narration.

Usage:
    python tools/normalize.py --in dist --out clean [--source ID] [--shard-name NAME]
    python tools/normalize.py --file some-book.txt --source archive-org-pd     # score one file, print the report

Input is a folder laid out the way fetch.py writes it (<in>/<source-id>/...). Book sources only:
Project Gutenberg, Internet Archive, Library of Congress, the Text Creation Partnership, Wikisource,
Standard Ebooks and DOAB. Bibles, lexicons, Sefaria and the other datasets are already structured
and are left as they are.

Output, for each source:
    <out>/<source-id>/<book>.md            one file per book: YAML front matter + clean Markdown text
    <out>/<source-id>/CATALOG<suffix>.jsonl  one line per book: the same metadata, without the text

The Markdown text has one paragraph per block (blank line between), "#" headings where the source
marks them, verse and hymn lines kept on their own lines, Unicode NFC, long s (ſ) written as s,
old German umlauts (aͤ) as ä, words split across line ends rejoined, and OCR page numbers,
running heads and repeated pages removed. Spelling is otherwise left as printed.

Quality score (0-100). A book's text is measured, not its source:
    known words    share of words found in the English word list (tools/data/wordlist-en.txt.gz, made by tools/make_wordlist.py);
                   English only, the main signal for OCR errors
    clean tokens   share of tokens that look like words, numbers or references (not "tbe", "l1ke",
                   "w^h", "iNto", "nnmm" or one-letter debris)
    stray symbols  share of characters that are OCR noise (| ^ ~ { } < > = _ # @ ■ • and the like)
    function words how many of the text's words are the language's commonest short words
                   ("the", "and", "of" ...), which garbled OCR loses
    gaps           illegible-passage markers in hand-keyed texts (〈…〉), per 1,000 words
Grades: excellent >= 90, good >= 75, fair >= 55, poor < 55.
ready_for_reading:   grade good or better, and at least 200 words.
ready_for_narration: ready for reading, score >= 90, English, modern spelling (early modern
                     spellings such as "vnto", "haue", "euery" are read badly by text-to-speech),
                     and at least 500 words.
Every rule that kept a book back is listed under "held_back".
"""

import argparse
import functools
import gzip
import os
import html
import html.parser as html_parser
import json
import re
import subprocess
import sys
import tempfile
import unicodedata
import zipfile
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
WORDLIST = ROOT / "tools" / "data" / "wordlist-en.txt.gz"

# How each book source's text was made. "ocr" text is machine-read from scans; the others were
# typed or proofread by people, or (publisher) produced digitally.
BOOK_SOURCES = {
    "gutenberg-christian": "proofread",
    "standard-ebooks-religion": "proofread",
    "wikisource-christian": "proofread",
    "tcp-religious": "hand-keyed",
    "tcp-eebo-phase2": "hand-keyed",
    "archive-org-pd": "ocr",
    "archive-org-pd-extended": "ocr",
    "loc-digitized-books": "ocr",
    "doab-christianity": "publisher",
}

# The commonest short words of each language: a language guess, and a check that the text still
# reads as running prose (garbled OCR loses them).
FUNCTION_WORDS = {
    "en": "the of and to a in that is it he for was be his with as not by but this which they you "
          "unto shall him i are all from or have their them we my thy thou hath be were so our there "
          "what when then upon if one an no his an at on me who will had ye its may into".split(),
    "la": "et in est non ad cum quod qui ut sed de quae enim per ex a se esse autem quam etiam nec "
          "sicut eius ab vel atque nos deus hoc sunt quia eo id ac ita".split(),
    "de": "der die und in den von zu das mit sich des auf für ist im dem nicht ein eine als auch es an "
          "er so daß dass wie aus bei sie wir ich nach hat durch gott".split(),
    "fr": "de la le et les des en un du une que est pour qui dans par il au sur pas ne se plus nous "
          "vous a ce qu sont elle ont mais avec dieu".split(),
    "nl": "de het een en van in is dat op te zijn niet met voor die hij als aan er ook door maar bij "
          "god wordt".split(),
    "es": "de la que el en y a los del se las por un para con no una su al lo como más pero sus le "
          "dios es".split(),
    "it": "di e il la che in a per un del non le si con una da dei è al gli della lo come dio".split(),
}
FUNCTION_SETS = {k: set(v) for k, v in FUNCTION_WORDS.items()}
# Share of a clean text's words that are function words, roughly, per language.
FUNCTION_EXPECTED = {"en": 0.42, "la": 0.22, "de": 0.33, "fr": 0.38, "nl": 0.36, "es": 0.40, "it": 0.36}
LANG_CODES = {"eng": "en", "english": "en", "lat": "la", "latin": "la", "ger": "de", "deu": "de",
              "german": "de", "fre": "fr", "fra": "fr", "french": "fr", "dut": "nl", "nld": "nl",
              "dutch": "nl", "spa": "es", "spanish": "es", "ita": "it", "italian": "it",
              "grc": "grc", "gre": "el", "ell": "el", "greek": "el", "heb": "he", "hebrew": "he"}

# Early modern English spellings that text-to-speech reads wrongly.
EARLY_MODERN = set("vnto vpon haue doe hee shee wee bee euery euer neuer giue liue loue ouer vs vse "
                   "selfe thinges iudgement iust iesus ioy vnder vntill doth onely beene owne heere "
                   "bloud vertue seruant seruice deuill gouernment deliuer receiue beleeue mercie "
                   "therfore yt wt ye".split())
# "ye" alone is still used in the KJV ("ye shall"), so it needs company to count.
EARLY_MODERN_STRONG = EARLY_MODERN - {"ye", "doth", "onely", "beene", "owne", "heere"}

JUNK_CHARS = set("|^~{}<>=_@\\■□▪•●◆♦¬¤¦¨¯±²³µ·¸¹º¼½¾×÷‡※")
WORD_RE = re.compile(r"\S+")
EDGE_PUNCT = "\"'“”‘’()[]{}<>.,;:!?*—–-_«»„‚"
ROMAN_RE = re.compile(r"^(?=[ivxlcdm]+$)m{0,4}(cm|cd|d?c{0,3})(xc|xl|l?x{0,3})(ix|iv|v?i{0,3})j?$", re.I)
NUMBERISH_RE = re.compile(r"^(\d+([.,:\-–]\d+)*|\d+(st|nd|rd|th|d)|\d+[a-z]?|[ivxlc]+\.)$", re.I)
VOWELS = set("aeiouyàáâäãåæèéêëìíîïòóôöõøœùúûüýÿAEIOUYÀÁÂÄÃÅÆÈÉÊËÌÍÎÏÒÓÔÖÕØŒÙÚÛÜÝ")
# One-letter words: any capital (initials, "I", "O") and these lower-case ones (a, Italian e/è,
# Spanish y/o/u, French à, Greek ο/η/ή ...). A lone lower-case consonant is OCR debris.
ONE_LETTER_OK = set("aeiouyàèéìòóùáíú&οηήαόωάέ")

_wordlist = None


def wordlist():
    global _wordlist
    if _wordlist is None:
        _wordlist = set(gzip.open(WORDLIST, "rt", encoding="utf-8").read().split()) if WORDLIST.exists() else set()
    return _wordlist


# ---------------------------------------------------------------- reading each source

def read_header(text):
    """Split fetch.py's "Key: value" header lines (up to the first blank line) from the body."""
    head, _, body = text.partition("\n\n")
    meta = {}
    for line in head.splitlines():
        m = re.match(r"^([A-Z][A-Za-z ]{1,30}): ?(.*)$", line)
        if not m:
            return {}, text  # not a fetch.py header
        meta[m.group(1).strip().lower()] = m.group(2).strip()
    return meta, body


class _XHTMLText(html_parser.HTMLParser):
    """Markdown-ish text from an EPUB XHTML file: headings, paragraphs and verse lines."""
    BLOCK = {"p", "div", "li", "blockquote", "tr", "dd", "dt", "section", "article", "header", "footer",
             "table", "ol", "ul", "figure", "hgroup"}
    HEAD = {"h1": "#", "h2": "##", "h3": "###", "h4": "####", "h5": "#####", "h6": "######"}
    SKIP = {"style", "script", "head", "title", "nav"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.out, self.cur, self.skip, self.heading = [], [], 0, None
        self.skipping_a = []

    def flush(self):
        s = "".join(self.cur)
        s = re.sub(r"[ \t\r\f\v]+", " ", s)
        s = "\n".join(x.strip() for x in s.split("\n")).strip()
        if s:
            self.out.append((self.heading + " " + s.replace("\n", " ")) if self.heading else s)
        self.cur = []

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag in self.SKIP or (tag == "a" and re.search(r"noteref|backlink", (a.get("epub:type") or "") + " " + (a.get("class") or ""))):
            self.skip += 1  # note numbers ("blow,12") and "↩" back-links are dropped
            self.skipping_a = self.skipping_a + [tag == "a"]
        elif tag == "br":
            self.cur.append("\n")
        elif tag in self.HEAD:
            self.flush()
            self.heading = self.HEAD[tag]
        elif tag in self.BLOCK:
            self.flush()
        elif tag == "span" and "i1" in (a.get("class") or ""):
            self.cur.append("  ")

    def handle_startendtag(self, tag, attrs):
        if tag == "br":
            self.cur.append("\n")

    def handle_endtag(self, tag):
        if tag in self.SKIP or (tag == "a" and self.skipping_a and self.skipping_a[-1]):
            self.skip = max(0, self.skip - 1)
            if self.skipping_a:
                self.skipping_a.pop()
        elif tag in self.HEAD:
            self.flush()
            self.heading = None
        elif tag in self.BLOCK:
            self.flush()

    def handle_data(self, data):
        if not self.skip:
            self.cur.append(data.replace("\n", " "))

    def blocks(self):
        self.flush()
        return self.out


SE_SKIP_PARTS = re.compile(r"(titlepage|imprint|colophon|uncopyright|halftitlepage|toc|loi|cover)\.x?html$")


def read_epub(path):
    """(metadata, blocks) from an EPUB: Dublin Core metadata and the spine's text in reading order."""
    z = zipfile.ZipFile(path)
    container = z.read("META-INF/container.xml").decode("utf-8", "replace")
    opf_path = re.search(r'full-path="([^"]+)"', container).group(1)
    opf = z.read(opf_path).decode("utf-8", "replace")
    base = opf_path.rsplit("/", 1)[0] + "/" if "/" in opf_path else ""

    def dc(tag):
        return [html.unescape(re.sub(r"<[^>]+>", "", v)).strip()
                for v in re.findall(rf"<dc:{tag}\b[^>]*>(.*?)</dc:{tag}>", opf, re.S)]

    meta = {"title": (dc("title") or [""])[0], "author": "; ".join(dc("creator")),
            "language": (dc("language") or [""])[0], "published": "",
            "rights": " ".join(dc("rights"))[:600]}
    src = dc("source")
    if src:
        meta["original"] = src[0]
    items = {m.group(1): m.group(2) for m in re.finditer(r'<item\b[^>]*\bid="([^"]+)"[^>]*\bhref="([^"]+)"', opf)}
    items.update({m.group(2): m.group(1) for m in re.finditer(r'<item\b[^>]*\bhref="([^"]+)"[^>]*\bid="([^"]+)"', opf)})
    spine = re.findall(r'<itemref\b[^>]*\bidref="([^"]+)"', opf)
    blocks = []
    for idref in spine:
        href = items.get(idref)
        if not href or SE_SKIP_PARTS.search(href):
            continue
        p = _XHTMLText()
        p.feed(z.read(base + href).decode("utf-8", "replace"))
        blocks += p.blocks()
    return meta, blocks


def read_pdf(path):
    """Plain text from a PDF with poppler's pdftotext (installed on the build runner)."""
    with tempfile.NamedTemporaryFile(suffix=".txt") as t:
        subprocess.run(["pdftotext", "-enc", "UTF-8", str(path), t.name], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=600)
        return Path(t.name).read_text(encoding="utf-8", errors="replace")


# ---------------------------------------------------------------- cleaning

def fix_chars(s):
    s = s.replace("\r\n", "\n").replace("\r", "\n").replace("\f", "\n\n")
    s = s.replace("\u00ad", "")  # soft hyphen
    s = s.replace("ſ", "s").replace("\ufb05", "st").replace("\ufb06", "st")
    # Old German umlaut: a small e written above the vowel (U+0364).
    s = re.sub(r"([aouAOU])\u0364", lambda m: {"a": "ä", "o": "ö", "u": "ü", "A": "Ä", "O": "Ö", "U": "Ü"}[m.group(1)], s)
    s = s.replace("\u2e17", "-").replace("⸗", "-")  # Fraktur double hyphen
    for a, b in (("\ufb00", "ff"), ("\ufb01", "fi"), ("\ufb02", "fl"), ("\ufb03", "ffi"), ("\ufb04", "ffl")):
        s = s.replace(a, b)
    s = re.sub(r"[\u200b\u200c\u200d\u200e\u200f\ufeff]", "", s)
    return unicodedata.normalize("NFC", s)


PAGE_NO = re.compile(r"^[\s\[\(]*([0-9]{1,3}|[ivxlcdm]{1,7})[\]\)\.\s*]*$", re.I)


def ocr_blocks(text, pages=True):
    """Paragraphs from line-wrapped text (OCR, PDF or Gutenberg): rejoin words split at line ends,
    keep short-line blocks (verse) line by line, and, for scanned or PDF pages (pages=True), drop
    page numbers and running heads."""
    lines = [ln.rstrip() for ln in text.split("\n")]
    # Running heads: short lines that recur on many pages. Arabic page numbers are ignored when
    # comparing them; roman numerals are kept, so "CHAPTER IV." and "CHAPTER V." stay apart.
    key = lambda ln: re.sub(r"[\d\W_]+", "", ln).lower()  # noqa: E731
    counts = Counter(key(ln) for ln in lines if 0 < len(ln.strip()) <= 60) if pages else Counter()
    heads = {k for k, n in counts.items() if k and n >= 4 and len(k) >= 3
             and not re.fullmatch(r"(chapter|book|part|sermon|lecture|psalm|hymn|section|article)[ivxlcdm]*", k)
             and n * 40 >= sum(1 for ln in lines if ln.strip()) / 50}
    paras, cur = [], []

    def flush():
        if cur:
            paras.append(cur[:])
            cur.clear()

    for ln in lines:
        s = ln.strip()
        if not s:
            flush()
            continue
        if pages and (PAGE_NO.match(s) or (len(s) <= 60 and key(s) in heads)):
            continue
        cur.append(s)
    flush()

    widths = sorted(len(x) for p in paras for x in p)
    typical = widths[int(len(widths) * 0.9)] if widths else 70
    out = []
    for p in paras:
        if len(p) >= 2 and max(len(x) for x in p) < typical * 0.75 and typical >= 40:
            out.append("\n".join(p))  # verse, hymn, list: keep the lines
            continue
        s = p[0]
        for nxt in p[1:]:
            if re.search(r"\w[-¬]$", s) and re.match(r"[a-zäöüßà-ÿ]", nxt):
                s = s[:-1] + nxt  # word split at the line end
            else:
                s += " " + nxt
        out.append(re.sub(r"[ \t]+", " ", s))
    # Scanned pages are sometimes in the OCR twice in a row.
    dedup = []
    for b in out:
        if dedup and len(b) > 150 and b == dedup[-1]:
            continue
        dedup.append(b)
    return dedup


def line_blocks(text):
    """Text already written one paragraph per line (TCP, Wikisource): one block per line."""
    out = []
    for ln in text.split("\n"):
        s = re.sub(r"[ \t]+", " ", ln).strip()
        if not s:
            continue
        m = re.match(r"^==+ (.+?) ==+$", s)
        out.append(f"## {m.group(1)}" if m else s)
    return out


GUTENBERG_CREDIT = re.compile(r"^(Produced by|E-?text prepared by|This e-?(book|text) (was )?(produced|prepared)|"
                              r"Transcribed (from|by)|Transcriber'?s? [Nn]ote)", re.I)


def gutenberg_blocks(text):
    blocks = ocr_blocks(text, pages=False)
    # Volunteers' credit line at the top ("Produced by ... and the Online Distributed Proofreading Team").
    while blocks and GUTENBERG_CREDIT.match(blocks[0]):
        blocks.pop(0)
    return [re.sub(r"^(?:CHAPTER|BOOK|PART|SERMON|LECTURE)\s+[IVXLC\d]+\.?.*$",
                   lambda m: "## " + m.group(0), b) if len(b) < 80 else b
            for b in blocks]


# ---------------------------------------------------------------- safe OCR fixes (English)

# Misreadings so common in 19th-century OCR that the right word is never in doubt.
OCR_FIXES = {"tbe": "the", "tlie": "the", "tho": None, "tbat": "that", "tliat": "that", "wbich": "which",
             "wliich": "which", "aud": "and", "aiid": "and", "bnt": "but", "tbis": "this", "tliis": "this",
             "tben": "then", "tbey": "they", "tliey": "they", "tbem": "them", "tbere": "there",
             "tliere": "there", "tbou": "thou", "witb": "with", "witli": "with", "tbeir": "their",
             "tlieir": "their", "wben": "when", "wlien": "when", "wbat": "what", "wliat": "what",
             "wbo": "who", "wlio": "who", "liis": "his", "liim": "him", "liave": "have", "tliem": "them",
             "tliou": "thou", "tbings": "things", "tliings": "things", "bave": "have"}
OCR_FIXES = {k: v for k, v in OCR_FIXES.items() if v}
WORD_ONLY = re.compile(r"[A-Za-z]+")


def fix_ocr_english(body):
    """Fix two kinds of OCR misreading that can be corrected safely, and count the fixes:
    a long s read as f ("fuch", "thefe" -> "such", "these"), changed only when the word with f is not
    in the word list and the word with s is; and the common misreadings in OCR_FIXES."""
    wl = wordlist()
    cache = {}

    def fix(m):
        w = m.group(0)
        if w in cache:
            return cache[w]
        low = w.lower()
        new = w
        if low in OCR_FIXES:
            new = OCR_FIXES[low]
        elif "f" in low and low not in wl and low.count("f") <= 3:
            idx = [i for i, ch in enumerate(low) if ch == "f"]
            for mask in range(1, 1 << len(idx)):
                cand = list(low)
                for b, i in enumerate(idx):
                    if mask >> b & 1:
                        cand[i] = "s"
                cand = "".join(cand)
                if cand in wl:
                    new = cand
                    break
        if new != w and new == new.lower():
            new = new.capitalize() if w[0].isupper() and (len(w) == 1 or w[1:].islower()) else \
                new.upper() if w.isupper() else new
        cache[w] = new
        return new

    count = 0

    def sub(m):
        nonlocal count
        r = fix(m)
        if r != m.group(0):
            count += 1
        return r

    return WORD_ONLY.sub(sub, body), count


# ---------------------------------------------------------------- quality

def script_of(words):
    """'el', 'he', 'cjk', 'cyrl', 'arab' or '' (Latin) for the text's main script."""
    letters = [c for c in "".join(words) if c.isalpha()]
    if not letters:
        return ""
    counts = Counter()
    for c in letters:
        o = ord(c)
        if 0x370 <= o <= 0x3FF or 0x1F00 <= o <= 0x1FFF:
            counts["el"] += 1
        elif 0x590 <= o <= 0x5FF:
            counts["he"] += 1
        elif 0x400 <= o <= 0x4FF:
            counts["cyrl"] += 1
        elif 0x600 <= o <= 0x6FF:
            counts["arab"] += 1
        elif 0x3040 <= o <= 0x30FF or 0x4E00 <= o <= 0x9FFF or 0xAC00 <= o <= 0xD7AF:
            counts["cjk"] += 1
    if counts:
        k, n = counts.most_common(1)[0]
        if n > len(letters) * 0.4:
            return k
    return ""


def norm_hint(hint):
    h = (hint or "").strip().lower()
    return LANG_CODES.get(h, LANG_CODES.get(h[:3], h[:2] if len(h) in (2, 5) or "-" in h else ""))


def detect_language(tokens, hint=""):
    """Best guess at the text's language: the catalog's language if the text agrees, else the
    language whose function words it uses most, else the script, else 'und' (undetermined)."""
    hint = norm_hint(hint)
    words = [t.lower() for t in tokens[:30000]]
    script = script_of(words)
    if script:
        return hint if hint and hint in ("el", "grc", "he") and script in ("el", "he") else (hint or script)
    cov = {k: sum(1 for w in words if w in s) / max(1, len(words)) / FUNCTION_EXPECTED[k]
           for k, s in FUNCTION_SETS.items()}
    best = max(cov, key=cov.get)
    if hint in FUNCTION_SETS and cov[hint] >= cov[best] * 0.6:
        return hint
    if hint and hint not in FUNCTION_SETS and cov[best] < 0.7:
        return hint  # a language with no function-word list (Tagalog, Welsh, Finnish ...)
    return best if cov[best] > 0.25 else (hint or "und")


def core(tok):
    return tok.strip(EDGE_PUNCT)


@functools.lru_cache(maxsize=500_000)
def token_ok(c):
    """Does a token (punctuation stripped) look like a word, number or reference?"""
    c = "".join(ch for ch in c if not unicodedata.combining(ch))  # Hebrew points, Greek accents
    if not c:
        return True
    if NUMBERISH_RE.match(c) or ROMAN_RE.match(c):
        return True
    if any(ch in JUNK_CHARS for ch in c):
        return False
    letters = [ch for ch in c if ch.isalpha()]
    if len(c) == 1:
        return c in ONE_LETTER_OK or c.isupper() or not c.isalpha() or c.upper() == c.lower()
    if len(letters) < len(c.replace("'", "").replace("’", "").replace("-", "").replace(".", "")):
        return False  # letters mixed with digits or symbols
    if len(c) > 30:
        return False
    w = c.replace("’", "'").replace("-", "").replace("'", "").replace(".", "")
    if not w.isalpha():
        return False
    for part in re.split(r"['’]", c.replace("-", "").replace(".", "")):
        if part and part.upper() != part.lower() and not (
                part.islower() or part.isupper() or (part[0].isupper() and part[1:].islower())):
            return False  # "tHe", "iNto" (but "l'Apostolo", "ch'Io" are fine)
    latin = all("a" <= ch.lower() <= "z" or ch in VOWELS or ch.lower() in "ßçñ" for ch in w)
    if latin and len(w) >= 4 and not any(ch in VOWELS for ch in w) and not w.isupper():
        return False
    if re.search(r"(.)\1\1\1", w):
        return False
    return True


def score_text(body, lang_hint="", origin="ocr"):
    """Return a dict of measures, a 0-100 score and the detected language."""
    # Gap markers ("[…]", "[2 words missing]") are counted separately, not as broken words.
    gap_re = re.compile(r"〈[^〉]{0,40}〉|\[…\]|\[\d+ (?:letters?|words?|lines?|pages?|paragraphs?|span)[^\]]{0,20}\]")
    # Only the TCP marks illegible passages; elsewhere "[…]" is an editor's ellipsis in a quotation.
    gaps = len(gap_re.findall(body)) if origin == "hand-keyed" else 0
    tokens = WORD_RE.findall(gap_re.sub("", body))
    n = len(tokens)
    cores = [core(t) for t in tokens]
    alpha = [c for c in cores if c.isalpha()]
    lang = detect_language(alpha, lang_hint)
    # Markdown italics (_word_) and heading marks are not OCR noise.
    chars = re.sub(r"\s", "", re.sub(r"(?m)^#+ ", "", re.sub(r"_(\S[^_\n]{0,200}?)_", r"\1", body)))
    junk = sum(1 for ch in chars if ch in JUNK_CHARS) / max(1, len(chars))
    bad = sum(1 for c in cores if not token_ok(c)) / max(1, n)
    fw = FUNCTION_SETS.get(lang)
    func = (sum(1 for c in alpha if c.lower() in fw) / max(1, len(alpha))) if fw else None
    if lang == "en" and not lang_hint and func is not None and func < FUNCTION_EXPECTED["en"] * 0.5 and bad < 0.03:
        # Clean text that is not modern English after all (Old English, Welsh ...): measure its shape only.
        lang, fw, func = "und", None, None
    known = None
    wl = wordlist()
    if lang == "en" and wl:
        # Latin-script words only: quoted Greek or Hebrew is checked by the other measures.
        lw = [c.lower() for c in alpha if len(c) > 1 and not c.isupper() and c.isascii()]
        known = sum(1 for w in lw if w in wl) / max(1, len(lw))
    gaps_per_k = gaps * 1000 / max(1, n)
    lower = [c.lower() for c in alpha]
    em = sum(1 for w in lower if w in EARLY_MODERN_STRONG) * 1000 / max(1, len(lower))

    def clamp(x):
        return max(0.0, min(1.0, x))

    parts = {"clean_tokens": clamp((1 - bad - 0.93) / 0.06),          # 99% clean -> full marks, 93% -> none
             "stray_symbols": clamp(1 - junk / 0.01)}                   # 1% noise -> none
    if func is not None:
        parts["function_words"] = clamp(func / (FUNCTION_EXPECTED[lang] * 0.80))
    if known is not None:
        parts["known_words"] = clamp((known - 0.90) / 0.09)             # 99% known -> full marks, 90% -> none
    if origin != "ocr" and "known_words" in parts:
        # People typed or proofread this text, so words missing from the list are old or unusual
        # spellings, not misreadings. They are reported (and keep a book from narration), not scored.
        del parts["known_words"]
    weights = {"known_words": 0.5, "clean_tokens": 0.3, "function_words": 0.1, "stray_symbols": 0.1}
    total = sum(weights[k] for k in parts)
    score = 100 * sum(parts[k] * weights[k] for k in parts) / total
    score -= min(30, gaps_per_k * 2)  # illegible passages
    if fw is None and known is None:
        score = min(score, 89)  # only the token shape could be measured
    spelling = None
    if lang == "en":
        spelling = ("early modern" if em >= 4 else "older or unusual" if known is not None and known < 0.93
                    else "modern")
    score = round(max(0, min(100, score)))
    measures = {"words": n, "language": lang,
                "known_words": None if known is None else round(known, 3),
                "clean_tokens": round(1 - bad, 3), "stray_symbols": round(junk, 4),
                "function_words": None if func is None else round(func, 3),
                "measured_by": "+".join(k for k in ("known_words", "clean_tokens", "function_words", "stray_symbols") if k in parts),
                "gaps_per_1000_words": round(gaps_per_k, 2),
                "early_modern_per_1000_words": round(em, 1), "spelling": spelling}
    return score, measures


def grade(score):
    return "excellent" if score >= 90 else "good" if score >= 75 else "fair" if score >= 55 else "poor"


def readiness(score, m, origin):
    held = []
    if score < 75:
        held.append(f"quality {grade(score)} ({score})")
    if m["words"] < 200:
        held.append("under 200 words")
    reading = not held
    nheld = list(held)
    if reading and score < 90:
        nheld.append(f"quality {score} is under 90")
    if m["language"] != "en":
        nheld.append(f"language {m['language']}, narration is English only")
    if m["known_words"] is not None and m["known_words"] < 0.985:
        why = "likely OCR errors" if origin == "ocr" else "old or unusual spelling"
        nheld.append(f"{100 - m['known_words'] * 100:.1f}% of words not in the English word list ({why})")
    if m["gaps_per_1000_words"] >= 1:
        nheld.append("illegible passages marked in the text")
    if m["spelling"] == "older or unusual" and origin != "ocr":
        nheld.append("older or unusual spelling")
    if m["early_modern_per_1000_words"] >= 4:
        nheld.append("early modern spelling (vnto, haue ...); needs modernising for text-to-speech")
    if 200 <= m["words"] < 500:
        nheld.append("under 500 words")
    return reading, not nheld, sorted(set(nheld))


# ---------------------------------------------------------------- one book

def slug(s, n=80):
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode()
    return re.sub(r"[^A-Za-z0-9]+", "-", s).strip("-")[:n].strip("-").lower() or "book"


def first_year(s):
    m = re.search(r"\b(1[4-9]\d\d|20\d\d)\b", s or "")
    return int(m.group(1)) if m else None


def load_book(source, path, rel):
    """(metadata, blocks) for one fetched file, or None if the file is not a book text."""
    name = path.name
    if source == "standard-ebooks-religion":
        if path.suffix != ".epub":
            return None
        meta, blocks = read_epub(path)
        slug_ = path.stem.replace("_", "/")
        meta.update(source_url=f"https://standardebooks.org/ebooks/{slug_}",
                    license="CC0-1.0 (US public domain)")
        return meta, [fix_chars(b) for b in blocks]
    if source == "doab-christianity":
        if name not in ("book.pdf", "book.epub"):
            return None
        info = json.loads((path.parent / "SOURCE.json").read_text(encoding="utf-8"))
        meta = {"title": info.get("title", ""), "author": "; ".join(info.get("authors", [])),
                "published": f"{info.get('publisher', '')} {info.get('year', '')}".strip(),
                "source_url": info.get("doab", ""), "license": ", ".join(info.get("license", [])),
                "language": ""}
        if path.suffix == ".epub":
            m2, blocks = read_epub(path)
            meta["language"] = m2.get("language", "")
            return meta, [fix_chars(b) for b in blocks]
        return meta, ocr_blocks(fix_chars(read_pdf(path)))
    if path.suffix != ".txt" or name.startswith(("MANIFEST", "CATALOG")):
        return None
    raw = path.read_text(encoding="utf-8", errors="replace")
    head, body = read_header(raw)
    body = fix_chars(body)
    meta = {"title": head.get("title", ""), "author": head.get("author", ""),
            "published": head.get("published", ""), "language": head.get("language", ""),
            "source_url": head.get("scan") or head.get("source", ""), "rights": head.get("rights", "")}
    if head.get("subjects"):
        meta["subjects"] = head["subjects"]
    if head.get("tcp id"):
        meta["tcp_id"] = head["tcp id"]
    if head.get("license categories"):
        meta["license"] = head["license categories"]
    if source == "gutenberg-christian":
        n = name.split("_", 1)[0]
        meta["source_url"] = f"https://www.gutenberg.org/ebooks/{n}"
        meta["license"] = "Public domain in the USA"
        return meta, gutenberg_blocks(body)
    if source.startswith("tcp-"):
        meta["license"] = "CC0-1.0 (public domain)"
        return meta, line_blocks(body)
    if source == "wikisource-christian":
        return meta, line_blocks(body)
    meta["license"] = "Public domain" + (" in the USA" if source.startswith("archive-org") else "")
    return meta, ocr_blocks(body)


def normalize_book(source, path, rel):
    got = load_book(source, path, rel)
    if got is None:
        return None
    meta, blocks = got
    blocks = [b for b in blocks if b.strip()]
    body = "\n\n".join(blocks).strip() + "\n"
    # TCP gap markers: 〈…〉 or 〈◊〉 (illegible letters or words) -> […]; 〈1 page〉 -> [1 page missing].
    body = re.sub(r"〈(?:…|◊)〉", "[…]", body)
    body = re.sub(r"〈([^〉]{1,40})〉", r"[\1 missing]", body)
    origin = BOOK_SOURCES[source]
    fixes = 0
    if origin == "ocr" and wordlist():
        probe = WORD_RE.findall(body[:200000])
        if detect_language([core(t) for t in probe if core(t).isalpha()], meta.get("language", "")) == "en":
            body, fixes = fix_ocr_english(body)
    score, m = score_text(body, meta.get("language", ""), origin)
    m["ocr_fixes"] = fixes
    reading, narration, held = readiness(score, m, origin)
    book_id = f"{source}/{rel.with_suffix('').as_posix()}"
    if source == "doab-christianity":
        book_id = f"{source}/{rel.parent.as_posix()}"
    record = {
        "id": book_id,
        "title": re.sub(r"\s+", " ", meta.get("title", "")).strip(),
        "author": re.sub(r"\s+", " ", meta.get("author", "")).strip(),
        "published": meta.get("published", ""),
        "year": first_year(meta.get("published", "")),
        "language": m["language"],
        "spelling": m["spelling"],
        "source": source,
        "source_url": meta.get("source_url", ""),
        "license": meta.get("license", ""),
        "rights": meta.get("rights", ""),
        "text_origin": origin,
        "words": m["words"],
        "quality": {"score": score, "grade": grade(score),
                    **{k: v for k, v in m.items() if k not in ("words", "language", "spelling")}},
        "ready_for_reading": reading,
        "ready_for_narration": narration,
        "held_back": held,
        "original_file": rel.as_posix(),
    }
    for k in ("subjects", "tcp_id", "original"):
        if meta.get(k):
            record[k] = meta[k]
    return record, body


def write_book(record, body, out_dir):
    rel = Path(record["id"].split("/", 1)[1])
    dest = out_dir / rel.parent / (rel.name + ".md")
    dest.parent.mkdir(parents=True, exist_ok=True)
    record = dict(record, file=dest.relative_to(out_dir).as_posix())
    import yaml  # only needed here, so --list-sources works without PyYAML
    front = yaml.safe_dump(record, allow_unicode=True, sort_keys=False, width=1000)
    title = record["title"] or rel.name
    dest.write_text(f"---\n{front}---\n\n# {title}\n\n{body}", encoding="utf-8")
    return record


# ---------------------------------------------------------------- main

def _work(job):
    source, path, rel, dest = job
    try:
        got = normalize_book(source, path, rel)
    except Exception as e:  # noqa: BLE001
        return None, {"file": rel.as_posix(), "error": f"{type(e).__name__}: {e}"[:300]}
    if got is None:
        return None, None
    return write_book(*got, dest), None


def run(in_dir, out_dir, sources, suffix, workers=None):
    summary = {}
    for source in sources:
        src_dir = in_dir / source
        if not src_dir.is_dir():
            continue
        dest = out_dir / source
        dest.mkdir(parents=True, exist_ok=True)
        cat_path = dest / f"CATALOG{suffix}.jsonl"
        grades, ready_r, ready_n, failed = Counter(), 0, 0, []
        jobs = [(source, p, p.relative_to(src_dir), dest)
                for p in sorted(p for p in src_dir.rglob("*") if p.is_file())]
        with cat_path.open("w", encoding="utf-8") as cat, \
                ProcessPoolExecutor(max_workers=workers or os.cpu_count()) as pool:
            for record, err in pool.map(_work, jobs, chunksize=8):
                if err:
                    failed.append(err)
                if not record:
                    continue
                cat.write(json.dumps(record, ensure_ascii=False) + "\n")
                grades[record["quality"]["grade"]] += 1
                ready_r += record["ready_for_reading"]
                ready_n += record["ready_for_narration"]
        total = sum(grades.values())
        summary[source] = {"books": total, "grades": dict(grades), "ready_for_reading": ready_r,
                           "ready_for_narration": ready_n, "failed": failed}
        (dest / f"SUMMARY{suffix}.json").write_text(json.dumps(summary[source], indent=2), encoding="utf-8")
        print(f"  {source}: {total} books; " + ", ".join(f"{g} {grades[g]}" for g in
              ("excellent", "good", "fair", "poor")) +
              f"; ready for reading {ready_r}, for narration {ready_n}; {len(failed)} failed", flush=True)
    return summary


def merge_catalogs(paths, out):
    """One gzipped JSONL catalog for the whole release plus a summary table (Markdown) next to it.
    A .jsonl.gz among the inputs is an earlier merged catalog: its books are kept only for sources
    that none of the new CATALOG*.jsonl files cover (so a one-source rebuild keeps the rest)."""
    def records(p):
        opener = gzip.open if str(p).endswith(".gz") else open
        out = []
        with opener(p, "rt", encoding="utf-8", newline="\n") as f:
            for i, line in enumerate(f, 1):
                if not line.strip():
                    continue
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError as e:
                    sys.exit(f"{p} line {i} is not valid JSON ({e}): {line[:200]!r}")
        return out

    new = [r for p in paths if not str(p).endswith(".gz") for r in records(p)]
    rebuilt = {r["source"] for r in new}
    old = [r for p in paths if str(p).endswith(".gz") for r in records(p) if r["source"] not in rebuilt]
    books = {r["id"]: r for r in old + new}
    rows = sorted(books.values(), key=lambda r: r["id"])
    out.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(out, "wt", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    by = {}
    for r in rows:
        s = by.setdefault(r["source"], Counter())
        s["books"] += 1
        s[r["quality"]["grade"]] += 1
        s["reading"] += r["ready_for_reading"]
        s["narration"] += r["ready_for_narration"]
    lines = ["| Source | Books | Excellent | Good | Fair | Poor | Ready for reading | Ready for narration |",
             "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    tot = Counter()
    for src, s in sorted(by.items()):
        tot.update(s)
        lines.append(f"| {src} | {s['books']:,} | {s['excellent']:,} | {s['good']:,} | {s['fair']:,} | {s['poor']:,} | "
                     f"{s['reading']:,} | {s['narration']:,} |")
    lines.append(f"| **All** | **{tot['books']:,}** | {tot['excellent']:,} | {tot['good']:,} | {tot['fair']:,} | "
                 f"{tot['poor']:,} | **{tot['reading']:,}** | **{tot['narration']:,}** |")
    table = "\n".join(lines) + "\n"
    (out.parent / "clean-summary.md").write_text(
        "# Clean text summary\n\nQuality grades and readiness for every book in this release "
        "(see tools/normalize.py for how they are worked out).\n\n" + table, encoding="utf-8")
    print(table)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="in_dir", help="folder written by tools/fetch.py")
    ap.add_argument("--out", default="clean")
    ap.add_argument("--source", help="only this source id (default: every book source found)")
    ap.add_argument("--suffix", default="", help="added to CATALOG/SUMMARY file names, e.g. -shard3of32")
    ap.add_argument("--file", help="score a single file and print its record")
    ap.add_argument("--workers", type=int, default=0, help="processes to use (default: one per CPU)")
    ap.add_argument("--list-sources", action="store_true", help="print the book source ids and exit")
    ap.add_argument("--merge-catalogs", nargs="+", metavar="JSONL",
                    help="merge CATALOG*.jsonl files into --out (a .jsonl.gz) and print a summary table")
    a = ap.parse_args()
    if a.list_sources:
        print(" ".join(BOOK_SOURCES))
        return
    if a.merge_catalogs:
        merge_catalogs(a.merge_catalogs, Path(a.out))
        return
    if a.file:
        if not a.source:
            sys.exit("--file needs --source")
        p = Path(a.file)
        got = normalize_book(a.source, p, Path(p.name))
        if not got:
            sys.exit("not a book file for that source")
        print(json.dumps(got[0], indent=2, ensure_ascii=False))
        return
    if not a.in_dir:
        sys.exit("give --in DIR or --file FILE")
    sources = [a.source] if a.source else list(BOOK_SOURCES)
    for s in sources:
        if s not in BOOK_SOURCES:
            sys.exit(f"{s} is not a book source; book sources are: {', '.join(BOOK_SOURCES)}")
    run(Path(a.in_dir), Path(a.out), sources, a.suffix, a.workers or None)


if __name__ == "__main__":
    main()
