#!/usr/bin/env python3
"""Fetch the parts of the Open Bible Library that are too large for git
or that live outside GitHub, keeping only what the license allows.

Usage:
    python tools/fetch.py list
    python tools/fetch.py <source-id> [--out DIR] [--limit N] [--shard I/N]

Every downloaded file is recorded in <out>/<source-id>/MANIFEST.json with
its source URL, license and SHA-256. Anything whose license cannot be
confirmed is skipped and listed under "skipped" with the reason.

Output is routed by tier:
    <out>/<source-id>/...                 open (any use, attribution as required)
    <out>/ebible-nd/...                   CC BY-ND: keep verbatim
Non-commercial (NC) material is never fetched: the library also feeds paid products.
"""

import argparse
import csv
import hashlib
import html.parser as html_parser
import io
import json
import os
import re
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
CATALOG = ROOT / "catalog" / "sources.yaml"
EBIBLE_CSV = ROOT / "catalog" / "ebible-licenses.csv"
USER_AGENT = "open-bible-library-fetch/1.0 (+https://github.com/drjeffdanz/open-bible-library)"

EBIBLE_OPEN = {"public-domain", "CC-BY-4.0", "CC-BY-SA-4.0", "CC-BY-SA-3.0"}
EBIBLE_ND = {"CC-BY-ND-4.0"}

SEFARIA_OPEN = "open"


def sefaria_class(value):
    """Classify a Sefaria version's license field. Anything unrecognised is 'unknown' and skipped."""
    v = str(value or "unknown").strip().lower().replace("_", "-").replace(" ", "-")
    if v in ("pd", "public-domain", "cc0", "cc-0", "cc0-1.0"):
        return "open"
    if v.startswith("cc-by"):
        if "-nd" in v:
            return "unknown"  # no-derivatives versions are left out; none are expected
        if "-nc" in v:
            return "noncommercial"
        return "open"
    return "unknown"

GUTENBERG_LOCC = ("BM", "BR", "BS", "BT", "BV", "BX")


def load_catalog():
    with open(CATALOG, encoding="utf-8") as f:
        data = yaml.safe_load(f)
    return {s["id"]: s for s in data["sources"]}


def request_headers(url):
    headers = {"User-Agent": USER_AGENT}
    # In GitHub Actions, send the job token to raw.githubusercontent.com so the thousands of TCP file
    # downloads count against the authenticated limit, not the much lower anonymous one.
    token = os.environ.get("GITHUB_TOKEN")
    if token and urllib.parse.urlparse(url).hostname == "raw.githubusercontent.com":
        headers["Authorization"] = f"token {token}"
    return headers


def http_get(url, retries=4, delay=1.0):
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=request_headers(url))
            with urllib.request.urlopen(req, timeout=120) as r:
                data = r.read()
            time.sleep(delay)
            return data
        except Exception as e:  # noqa: BLE001
            if attempt == retries - 1:
                raise
            print(f"  retry {attempt + 1} for {url}: {e}", file=sys.stderr)
            wait = 2 ** attempt * 2
            if getattr(e, "code", None) == 429:
                # Rate limited: honour Retry-After, and back off far longer than for a network error.
                try:
                    wait = max(int(e.headers.get("Retry-After", "0")), 60 * (attempt + 1))
                except (TypeError, ValueError):
                    wait = 60 * (attempt + 1)
            time.sleep(wait)
    return None


def http_get_resumable(url, attempts=6, chunk=1 << 20):
    """Download a large file, resuming with an HTTP Range request when the connection drops.

    archive.org often cuts long transfers part-way (SSL "unexpected EOF"); restarting from
    zero each time wasted most of a job's run time. Keeps the bytes already received instead.
    """
    buf = bytearray()
    total = None
    for attempt in range(attempts):
        headers = {"User-Agent": USER_AGENT}
        if buf:
            headers["Range"] = f"bytes={len(buf)}-"
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=60) as r:
                if buf and r.status != 206:  # server ignored the range: start over
                    buf.clear()
                if total is None and r.status == 200 and r.headers.get("Content-Length"):
                    total = int(r.headers["Content-Length"])
                while True:
                    block = r.read(chunk)
                    if not block:
                        break
                    buf.extend(block)
            if total is None or len(buf) >= total:
                return bytes(buf)
            raise IOError(f"short read: {len(buf)} of {total} bytes")
        except Exception as e:  # noqa: BLE001
            if attempt == attempts - 1:
                raise
            print(f"  resume {attempt + 1} for {url} at {len(buf)} bytes: {e}", file=sys.stderr)
            time.sleep(2 + attempt * 2)
    return None


SHARD = (0, 1)  # (index, count); set from --shard
DEADLINE = None  # time.monotonic() value after which long fetchers stop; set from --max-minutes


def out_of_time():
    return DEADLINE is not None and time.monotonic() > DEADLINE


def in_shard(i):
    return i % SHARD[1] == SHARD[0]


class Manifest:
    def __init__(self, out_dir, source_id, license_note):
        suffix = f"-shard{SHARD[0]}of{SHARD[1]}" if SHARD[1] > 1 else ""
        self.path = out_dir / f"MANIFEST{suffix}.json"
        self.data = {"source": source_id, "license": license_note,
                     "fetched": time.strftime("%Y-%m-%d"), "files": [], "skipped": []}
        self.lock = threading.Lock()

    def add(self, file_path, url, license_):
        h = hashlib.sha256(Path(file_path).read_bytes()).hexdigest()
        with self.lock:
            self.data["files"].append({"path": str(file_path), "url": url,
                                       "license": license_, "sha256": h})

    def skip(self, item, reason):
        with self.lock:
            self.data["skipped"].append({"item": item, "reason": reason})

    def save(self):
        self.data["files"].sort(key=lambda f: f["path"])
        self.data["skipped"].sort(key=lambda f: str(f["item"]))
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.data, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"  {len(self.data['files'])} files kept, {len(self.data['skipped'])} skipped -> {self.path}")


# ---------------------------------------------------------------- mirrors

def fetch_mirror(src, out):
    dest = out / src["id"]
    if dest.exists():
        print(f"  {dest} exists, skipping clone")
        return
    subprocess.run(["git", "clone", "--depth", "1", src["upstream"], str(dest)], check=True)
    commit = subprocess.run(["git", "-C", str(dest), "rev-parse", "HEAD"],
                            capture_output=True, text=True, check=True).stdout.strip()
    subprocess.run(["rm", "-rf", str(dest / ".git")], check=True)
    (dest / "SOURCE.json").write_text(json.dumps({
        "id": src["id"], "upstream": src["upstream"], "commit": commit,
        "license": src["license"], "evidence": src["evidence"],
        "tier": src["tier"], "fetched": time.strftime("%Y-%m-%d")}, indent=2), encoding="utf-8")


# ---------------------------------------------------------------- eBible

def ebible_live_license(tid):
    """Re-read the translation's copyright page so the license is checked at download time."""
    page = http_get(f"https://ebible.org/{tid}/copyright.htm").decode("utf-8", "replace")
    m = re.search(r"creativecommons\.org/(licenses|publicdomain)/([a-z\-]+)/?([\d.]*)", page)
    if m:
        if m.group(1) == "publicdomain":
            return "public-domain"
        ver = m.group(3).rstrip(".")
        if ver == "4":
            ver = "4.0"
        # No version on the page: report it plainly so it never matches the catalog and is skipped.
        return f"CC-{m.group(2).upper()}-{ver}" if ver else f"CC-{m.group(2).upper()}-unversioned"
    if re.search(r"public domain", page, re.I):
        return "public-domain"
    return "unknown"


def fetch_ebible(src, out, wanted, limit):
    m = Manifest(out / src["id"], src["id"], "per translation")
    with open(EBIBLE_CSV, encoding="utf-8") as f:
        rows = [r for r in csv.DictReader(f) if r["license"] in wanted]
    rows = [r for i, r in enumerate(rows) if in_shard(i)]
    for i, row in enumerate(rows):
        if limit and i >= limit:
            break
        tid = row["translation_id"]
        try:
            live = ebible_live_license(tid)
        except Exception as e:  # noqa: BLE001
            m.skip(tid, f"could not read copyright page: {e}")
            continue
        if live != row["license"]:
            m.skip(tid, f"license changed: catalog says {row['license']}, page now says {live}")
            continue
        url = f"https://ebible.org/Scriptures/{tid}_usfm.zip"
        try:
            blob = http_get(url)
        except Exception as e:  # noqa: BLE001
            m.skip(tid, f"download failed: {e}")
            continue
        dest = out / src["id"] / tid
        dest.mkdir(parents=True, exist_ok=True)
        zip_path = dest / f"{tid}_usfm.zip"
        zip_path.write_bytes(blob)
        (dest / "LICENSE.txt").write_text(
            f"{row['title']} ({row['language']})\nLicense: {row['license']}\n"
            f"Source: https://ebible.org/{tid}/copyright.htm\n", encoding="utf-8")
        m.add(zip_path, url, row["license"])
        print(f"  [{i + 1}/{len(rows)}] {tid} {row['license']}")
    m.save()


# ---------------------------------------------------------------- simple files

def fetch_files(src, out, files):
    m = Manifest(out / src["id"], src["id"], src["license"])
    for url in files:
        name = urllib.parse.urlparse(url).path.rsplit("/", 1)[-1]
        dest = out / src["id"] / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(http_get(url))
        m.add(dest, url, src["license"])
        print(f"  {name}")
    m.save()


BSB_FILES = [
    "https://bereanbible.com/bsb.txt",
    "https://bereanbible.com/bsb_usfm.zip",
    "https://bereanbible.com/bsb_usx.zip",
    "https://bereanbible.com/bsb.xlsx",
    "https://bereanbible.com/bsb_tables.xlsx",
    "https://bereanbible.com/bsb_concordance.xlsx",
    "https://bereanbible.com/bsb_topical_index.xlsx",
    "https://literalbible.com/blb.txt",
    "https://readersbible.com/brb.txt",
]


# ---------------------------------------------------------------- Sefaria

def fetch_sefaria(src, out, wanted, limit):
    m = Manifest(out / src["id"], src["id"], "per text version")
    books = json.loads(http_get(
        "https://raw.githubusercontent.com/Sefaria/Sefaria-Export/master/books.json"))["books"]
    books = [b for b in books if b.get("versionTitle") != "merged"]
    books = [b for i, b in enumerate(books) if in_shard(i)]
    for i, b in enumerate(books):
        if limit and i >= limit:
            break
        url = b["json_url"]
        try:
            raw = http_get(url, delay=0.2)
            doc = json.loads(raw)
        except Exception as e:  # noqa: BLE001
            m.skip(url, f"download failed: {e}")
            continue
        lic = sefaria_class(doc.get("license"))
        if lic != wanted:
            m.skip(url, f"license '{doc.get('license')}' ({lic}) not allowed in {src['id']}")
            continue
        rel = urllib.parse.unquote(url.split("/sefaria-export/json/", 1)[1])
        dest = out / src["id"] / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)
        m.add(dest, url, doc.get("license"))
        if i % 200 == 0:
            print(f"  [{i}/{len(books)}] {rel}")
    m.save()


# ---------------------------------------------------------------- Project Gutenberg

PG_START = re.compile(r"\*\*\* ?START OF (THE|THIS) PROJECT GUTENBERG.*?\*\*\*", re.I)
PG_END = re.compile(r"\*\*\* ?END OF (THE|THIS) PROJECT GUTENBERG", re.I)


# Project Gutenberg asks bulk downloaders to use a mirror rather than www.gutenberg.org.
# gutenberg.pglaf.org is run by PGLAF (Project Gutenberg's parent) and has the same
# /cache/epub layout. www.gutenberg.org is only a fallback.
PG_BASES = ("https://gutenberg.pglaf.org", "https://www.gutenberg.org")


def pg_get(path, delay=1.0):
    """Fetch a Project Gutenberg path, trying each base in PG_BASES. Returns (bytes, url)."""
    err = None
    for base in PG_BASES:
        url = base + path
        try:
            return http_get(url, retries=3, delay=delay), url
        except Exception as e:  # noqa: BLE001
            err = e
            print(f"  {url} failed: {e}", file=sys.stderr)
    raise err


def fetch_gutenberg(src, out, limit):
    m = Manifest(out / src["id"], src["id"], "Public domain in the USA (per book)")
    cat = pg_get("/cache/epub/feeds/pg_catalog.csv")[0].decode("utf-8")
    rows = [r for r in csv.DictReader(io.StringIO(cat))
            if r.get("Type") == "Text" and any(
                c.strip().startswith(GUTENBERG_LOCC) for c in (r.get("LoCC") or "").split(";"))]
    rows = [r for i, r in enumerate(rows) if in_shard(i)]
    for i, r in enumerate(rows):
        if limit and i >= limit:
            break
        if out_of_time():
            for rest in rows[i:]:
                m.skip(rest["Text#"], "time budget reached; not fetched in this run")
            print(f"  time budget reached after {i} of {len(rows)} books")
            break
        n = r["Text#"]
        try:
            rdf = pg_get(f"/cache/epub/{n}/pg{n}.rdf", delay=2)[0].decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            m.skip(n, f"rdf failed: {e}")
            continue
        rights = re.search(r"<dcterms:rights>(.*?)</dcterms:rights>", rdf, re.S)
        rights = rights.group(1).strip() if rights else ""
        if rights != "Public domain in the USA.":
            m.skip(n, f"rights: {rights or 'missing'}")
            continue
        try:
            raw, url = pg_get(f"/cache/epub/{n}/pg{n}.txt", delay=2)
            text = raw.decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            m.skip(n, f"text failed: {e}")
            continue
        s, e_ = PG_START.search(text), PG_END.search(text)
        if not (s and e_):
            m.skip(n, "could not find Project Gutenberg header/footer to strip")
            continue
        body = text[s.end():e_.start()].strip() + "\n"
        title = re.sub(r"[^\w\- ]", "", r["Title"])[:80].strip().replace(" ", "_")
        dest = out / src["id"] / f"{n}_{title}.txt"
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(
            f"Title: {r['Title']}\nAuthor: {r['Authors']}\nLanguage: {r['Language']}\n"
            f"Rights: Public domain in the USA. Source text digitized by Project Gutenberg volunteers.\n\n" + body,
            encoding="utf-8")
        m.add(dest, url, "Public domain in the USA")
        print(f"  [{i + 1}/{len(rows)}] {n} {r['Title'][:60]}")
    m.save()


# ---------------------------------------------------------------- Internet Archive

ARCHIVE_QUERY = (
    'mediatype:texts AND possible-copyright-status:NOT_IN_COPYRIGHT AND year:[1450 TO 1930] '
    'AND subject:(bible OR commentaries OR theology OR sermons OR "church history" '
    'OR "fathers of the church" OR creeds OR "greek language, biblical" OR "hebrew language" '
    'OR concordances OR "christian literature" OR patristic) '
    'AND NOT collection:(inlibrary OR printdisabled OR lendinglibrary) AND NOT sponsor:(Google)'
)
RESTRICTIVE = re.compile(r"all rights reserved|non-?commercial|by-nc|permission|restricted", re.I)
LAST_PD_YEAR = 1930  # US: works published before 1931 are public domain as of 2026


def archive_ids(query=ARCHIVE_QUERY):
    ids, cursor = set(), None
    while True:
        params = {"q": query, "fields": "identifier", "count": "10000"}
        if cursor:
            params["cursor"] = cursor
        page = json.loads(http_get("https://archive.org/services/search/v1/scrape?" + urllib.parse.urlencode(params)))
        before = len(ids)
        ids.update(d["identifier"] for d in page.get("items", []))
        cursor = page.get("cursor")
        # The scrape API can hand back a cursor that repeats earlier pages; stop when a page adds nothing.
        if not cursor or len(ids) == before:
            return sorted(ids)


def archive_check(md):
    """Return None if the item is clearly public domain in the US and unrestricted, else the reason."""
    if md.get("possible-copyright-status") != "NOT_IN_COPYRIGHT":
        return f"copyright status {md.get('possible-copyright-status')!r}"
    year = re.match(r"\d{4}", str(md.get("year") or md.get("date") or ""))
    if not year or int(year.group()) > LAST_PD_YEAR:
        return f"publication year {md.get('year') or md.get('date')!r} not before 1931"
    if "google" in str(md.get("sponsor", "")).lower():
        return "Google-digitized (carries usage restrictions)"
    if str(md.get("access-restricted-item", "")).lower() == "true":
        return "access-restricted item"
    for key in ("rights", "licenseurl", "possible-copyright-status-note"):
        if md.get(key) and RESTRICTIVE.search(str(md.get(key))):
            return f"{key}: {md.get(key)}"
    return None


# Wider Internet Archive set: every pre-1931 text tagged bible, theology, sermons, christianity or
# church history, including items that lack the "NOT_IN_COPYRIGHT" flag (mostly Internet Archive's
# own scans of donated library books and of 19th- and early 20th-century religious periodicals).
# Anything already in archive-org-pd is left out. Because the flag is missing, these items get
# stricter checks (archive_check_extended) and their OCR text is read for modern copyright notices.
ARCHIVE_EXT_QUERY = (
    'mediatype:texts AND year:[1450 TO 1930] '
    'AND subject:(bible OR theology OR sermons OR christianity OR "church history") '
    'AND NOT collection:(inlibrary OR printdisabled OR lendinglibrary) AND NOT sponsor:(Google)'
)
# Statements in possible-copyright-status that are acceptable when an item has no NOT_IN_COPYRIGHT flag.
EXT_STATUS_OK = re.compile(r"^(public domain\.?|[\w .,'&()-]+ is unaware of any copyright restrictions (for|on) this item\.?)$", re.I)
# The only licenseurl values allowed: public domain mark, CC0, the old CC public-domain dedication.
EXT_LICENSE_OK = re.compile(r"^https?://creativecommons\.org/(publicdomain/(mark|zero)/1\.0|licenses/publicdomain)/?$", re.I)
MODERN_YEAR = re.compile(r"\b(19[3-9]\d|20\d\d)\b")
# Notices that show the scanned copy is a later, possibly copyrighted edition (checked in the first pages).
MODERN_NOTICE = re.compile(
    r"(copyright(ed)?|\(c\)|©)\s*(,?\s*(by|in)?\s*[^\n]{0,60}?)?\b(19[3-9]\d|20\d\d)\b|\bISBN\b|"
    r"reprinted\s+(in\s+)?(19[3-9]\d|20\d\d)", re.I)
RIGHTS_RESERVED = re.compile(r"all rights reserved", re.I)
# A copyright notice dated before 1931 has expired in the US ("Copyright, 1928 ... All rights reserved").
OLD_COPYRIGHT = re.compile(r"(copyright(ed)?|\(c\)|©)[^\n]{0,80}?\b(1[5-8]\d\d|19[0-2]\d|1930)\b", re.I)
# Medical, scientific and other serials that the Internet Archive mis-tags with a religion subject.
EXT_OFF_TOPIC = re.compile(r"medic|surg|pharmac|dental|veterin|nurs|engineer|chemi|physic|zoolog|phytolog|"
                           r"botan|scien|health|royal society", re.I)
# Many microfilmed serials share one boilerplate subject list that says nothing about their content
# ("Religions And Theology--Other Denominations And Sects", "General Interest Periodicals--United States",
# "Books"). Those are kept only when the title or publisher is plainly religious.
EXT_RELIGIOUS = re.compile(r"church|christ|mission|bapti|method|presbyt|luther|catholic|episcop|congregation|"
                           r"shaker|quaker|friends|relig|bibl|gospel|theolog|evangel|sabbath|synod|sermon|"
                           r"pulpit|divin|holiness|pietis|mennon|moravian|reformed|unitarian|universalist|"
                           r"adventist|mormon|latter-day|saints|kirche|eglise|église|chiesa|iglesia", re.I)


def archive_check_extended(md):
    """Checks for an item without the NOT_IN_COPYRIGHT flag. Returns None if it is clearly public domain
    in the US (published before 1931, nothing later in its metadata, no restrictive rights), else the reason."""
    status = md.get("possible-copyright-status")
    if status == "NOT_IN_COPYRIGHT":
        return archive_check(md)
    if status and not EXT_STATUS_OK.match(str(status).strip()):
        return f"copyright status {status!r}"
    # Every four-digit year in the year and date fields (e.g. "Spring 1928", "1869-1882") must be before 1931.
    years = [int(y) for k in ("year", "date") for y in re.findall(r"(?<!\d)(1[4-9]\d\d|20\d\d)(?!\d)", str(md.get(k) or ""))]
    if not years or max(years) > LAST_PD_YEAR:
        return f"publication year {md.get('year') or md.get('date')!r} not before 1931"
    if "google" in str(md.get("sponsor", "")).lower() or \
            re.search(r"digiti[sz]ed by google", " ".join(str(md.get(k) or "") for k in ("description", "notes")), re.I):
        return "Google-digitized (carries usage restrictions)"
    contributors = md.get("contributor") or []
    contributors = " ".join(contributors if isinstance(contributors, list) else [contributors])
    if "early-european-books" in (md.get("collection") or []):
        return "ProQuest Early European Books scan (images carry a ProQuest copyright claim)"
    if "universallibrary" in (md.get("collection") or []) or "digital library of india" in contributors.lower():
        return "Digital Library of India item (its dates are unreliable)"
    if str(md.get("access-restricted-item", "")).lower() == "true":
        return "access-restricted item"
    lic = md.get("licenseurl")
    if lic and not EXT_LICENSE_OK.match(str(lic).strip()):
        return f"licenseurl {lic}"
    for key in ("rights", "possible-copyright-status-note"):
        if md.get(key) and RESTRICTIVE.search(str(md.get(key))):
            return f"{key}: {md.get(key)}"
    # A later year in the title, publisher, edition or description suggests a modern reprint or edition.
    for key in ("title", "publisher", "edition", "description", "volume", "notes"):
        vals = md.get(key)
        for v in (vals if isinstance(vals, list) else [vals]):
            if v and re.search(r"reprint|facsimile|new edition|edited by|introduction by", str(v), re.I) \
                    and MODERN_YEAR.search(str(v)):
                return f"{key} suggests a modern edition: {str(v)[:120]!r}"
            if key in ("title", "publisher", "edition") and v and MODERN_YEAR.search(str(v)):
                return f"{key} names a year after 1930: {str(v)[:120]!r}"
    # Items with no scanning centre, contributing library or public-domain licence are personal uploads
    # with nothing but the uploader's date to go on; leave them out.
    if not (md.get("scanningcenter") or md.get("contributor") or lic):
        return "personal upload with no scanning centre, contributing library or public-domain mark"
    collections = md.get("collection") or []
    if "periodicals" in (collections if isinstance(collections, list) else [collections]):
        name = " ".join(str(md.get(k) or "") for k in ("title", "publisher"))
        if EXT_OFF_TOPIC.search(name) and not EXT_RELIGIOUS.search(name):
            return f"off-topic serial mis-tagged as religion: {name[:100]!r}"
        subjects = md.get("subject") or []
        subjects = " | ".join(subjects if isinstance(subjects, list) else [subjects])
        if "General Interest Periodicals--United States" in subjects and "Books" in subjects \
                and not EXT_RELIGIOUS.search(name):
            return f"serial with only boilerplate religion subjects and no religious title: {name[:100]!r}"
    return None


def modern_notice(body):
    """Return the first modern copyright notice in the opening pages of an OCR text, if any."""
    head = body[:30000]
    m = MODERN_NOTICE.search(head)
    if m:
        return m.group(0)[:100]
    for r in RIGHTS_RESERVED.finditer(head):
        if not OLD_COPYRIGHT.search(head[max(0, r.start() - 300):r.start()]):
            return r.group(0)
    return None


ARCHIVE_WORKERS = 4  # parallel downloads per job; archive.org transfers are slow, not CPU-bound


def fetch_archive_item(ident, out, src_id, m, extended=False):
    try:
        meta = json.loads(http_get(f"https://archive.org/metadata/{ident}", delay=0.5))
    except Exception as e:  # noqa: BLE001
        m.skip(ident, f"metadata failed: {e}")
        return
    md = meta.get("metadata", {})
    if meta.get("is_dark") or not md:
        m.skip(ident, "item is dark or has no metadata")
        return
    reason = archive_check_extended(md) if extended else archive_check(md)
    if reason:
        m.skip(ident, reason)
        return
    txt = [f["name"] for f in meta.get("files", []) if f["name"].endswith("_djvu.txt")]
    if not txt:
        m.skip(ident, "no OCR text file")
        return
    url = f"https://archive.org/download/{ident}/{urllib.parse.quote(txt[0])}"
    try:
        body = http_get_resumable(url).decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        m.skip(ident, f"text failed: {e}")
        return
    if extended:
        notice = modern_notice(body)
        if notice:
            m.skip(ident, f"OCR text has a modern notice: {notice!r}")
            return
    dest = out / src_id / f"{ident}.txt"
    dest.parent.mkdir(parents=True, exist_ok=True)
    first = lambda v: (v[0] if isinstance(v, list) else v) or ""  # noqa: E731
    dest.write_text(
        f"Title: {first(md.get('title'))}\nAuthor: {first(md.get('creator'))}\n"
        f"Published: {first(md.get('publisher'))} {first(md.get('year') or md.get('date'))}\n"
        f"Scan: https://archive.org/details/{ident}\n"
        f"Rights: Public domain in the USA (published before 1931). OCR text; may contain recognition errors.\n\n"
        + body, encoding="utf-8")
    m.add(dest, url, "Public domain in the USA")


def fetch_archive(src, out, limit, extended=False):
    m = Manifest(out / src["id"], src["id"], "Public domain in the USA (per item)")
    if extended:
        # Dedupe: items the main archive-org-pd query covers are fetched (and checked) there.
        already = set(archive_ids(ARCHIVE_QUERY))
        all_ids = [x for x in archive_ids(ARCHIVE_EXT_QUERY) if x not in already]
        print(f"  {len(all_ids)} candidates after removing {len(already)} items covered by archive-org-pd")
    else:
        all_ids = archive_ids()
    ids = [x for i, x in enumerate(all_ids) if in_shard(i)]
    if limit:
        ids = ids[:limit]
    done = 0
    lock = threading.Lock()

    def work(ident):
        nonlocal done
        if out_of_time():
            m.skip(ident, "time budget reached; not fetched in this run")
            return
        fetch_archive_item(ident, out, src["id"], m, extended)
        with lock:
            done += 1
            if done % 100 == 0:
                print(f"  [{done}/{len(ids)}] {ident}")

    with ThreadPoolExecutor(max_workers=ARCHIVE_WORKERS) as pool:
        list(pool.map(work, ids))
    if out_of_time():
        print(f"  time budget reached after {done} of {len(ids)} items")
    m.save()


# ---------------------------------------------------------------- Text Creation Partnership (EEBO, Evans, ECCO)

# The TCP's hand-keyed transcriptions of early printed books: EEBO-TCP (English books 1473-1700),
# Evans-TCP (early American imprints to 1800) and ECCO-TCP (18th-century British books). The TCP
# says the texts are public domain and free of all restrictions (textpartnership.net FAQ 11), and
# each file's TEI header dedicates it to the public domain under CC0. The per-text GitHub
# repositories hold EEBO Phase I, Evans and ECCO; EEBO Phase II is fetched from the TCP's Box folder
# by fetch_tcp_phase2 below.
TCP_INDEX = "https://raw.githubusercontent.com/textcreationpartnership/Texts/master/"
TCP_RAW = "https://raw.githubusercontent.com/textcreationpartnership/{id}/master/{id}.xml"
TEI_NS = "{http://www.tei-c.org/ns/1.0}"
# Library of Congress subject headings that mark a work as Bible, theology, preaching, worship or church life.
TCP_SUBJECT = re.compile(
    r"bible|theolog|sermon|church|christian|catechism|creed|confession|prayer|devotion|puritan|bapti|"
    r"presbyter|congregational|anabaptist|quaker|friends|reformation|\bgod\b|jesus|christ|salvation|"
    r"predestination|sabbath|sacrament|lord's supper|psalm|hymn|religio|faith|grace|clergy|bishop|"
    r"episcopacy|liturgy|common prayer|popery|catholic|papacy|antichrist|eschatolog|millennial|"
    r"justification|covenant|apologetic|spiritual life|meditation|repentance|conversion|death|soul|"
    r"holy spirit|trinity|atonement|heaven|hell|\bsin\b|jesuit|protestant|calvin|luther|arminian|"
    r"socinian|antinomian|nonconform|dissenters|fasts and feasts|worship|ministry|pastoral|missions",
    re.I)
# Used only when a record has no subject headings (mostly ECCO-TCP): early modern spellings included.
TCP_TITLE = re.compile(
    r"sermon|scripture|gospel|\bgod|christ|iesus|jesus|diuin|divin|church|faith|prayer|psalm|catechism|"
    r"confession|holy|sacrament|baptism|bapti|sabbath|salvation|soul|grace|repentance|heaven|apostle|"
    r"prophet|bible|testament|spirit|religio|godly|meditation|devotion|deuotion|christian|puritan|"
    r"antichrist|preach|theolog|hymn",
    re.I)
TCP_FREE = re.compile(r"creativecommons\.org/publicdomain/zero/1\.0|public domain", re.I)
TCP_BLOCKS = {"p", "l", "head", "item", "ab", "closer", "opener", "salute", "signed", "dateline",
              "byline", "argument", "epigraph", "trailer", "row", "lg", "sp", "speaker", "bibl", "q"}


def tcp_ids():
    """Every TCP text that has its own GitHub repository, from the TCP's own graball.sh list."""
    script = http_get(TCP_INDEX + "graball.sh").decode("utf-8")
    return re.findall(r"textcreationpartnership/([A-Z]\d+(?:\.\d+)?)/master/", script)


def tcp_catalog():
    """TCP.csv rows by TCP id (EEBO and Evans; ECCO texts are not listed and are judged by their header)."""
    raw = http_get(TCP_INDEX + "TCP.csv").decode("utf-8")
    return {r["TCP"]: r for r in csv.DictReader(io.StringIO(raw))}


def tcp_topic(terms, title):
    """'subject' or 'title' if the work is on a religious topic, else None."""
    if terms.strip():
        return "subject" if TCP_SUBJECT.search(terms) else None
    return "title" if TCP_TITLE.search(title) else None


def tei_text(elem):
    """Plain text from a TEI <text> element: one line per paragraph, verse line or heading.
    End-of-line hyphen markers are dropped and the word rejoined; marginal notes go in [brackets]."""
    out, line = [], []

    def flush():
        s = re.sub(r"\s+", " ", "".join(line)).strip()
        if s:
            out.append(s)
        line.clear()

    def walk(e):
        # Lower-cased so the same walker reads TEI P5 (lower case, namespaced) and TCP P4 (upper case).
        tag = e.tag.replace(TEI_NS, "").lower() if isinstance(e.tag, str) else ""
        if tag in ("pb", "milestone", "figdesc", "idg", ""):
            pass
        elif tag == "g" and "EOLhyphen" in (e.get("ref") or ""):
            pass
        elif tag == "gap":
            line.append("〈…〉")
        elif tag == "note":
            line.append(" [" + re.sub(r"\s+", " ", "".join(e.itertext())).strip() + "] ")
        else:
            block = tag in TCP_BLOCKS
            if block:
                flush()
            if e.text:
                line.append(e.text)
            for c in e:
                walk(c)
            if block:
                flush()
        if e.tail:
            line.append(e.tail)

    walk(elem)
    flush()
    # TCP P4 files mark a word broken across lines with U+2223; rejoin it.
    return re.sub(r"\s*\u2223\s*", "", "\n".join(out)) + "\n"


def fetch_tcp_item(tid, row, out, src_id, m):
    import xml.etree.ElementTree as ET
    url = TCP_RAW.format(id=tid)
    title_hint = (row or {}).get("Title", "")
    terms = (row or {}).get("Terms", "")
    if row is not None:
        if row.get("Status") != "Free":
            m.skip(tid, f"TCP.csv status {row.get('Status')!r}")
            return
        why = tcp_topic(terms, title_hint)
        if not why:
            m.skip(tid, "not on a Bible, theology or church topic")
            return
    try:
        raw = http_get(url, delay=0.2)
        root = ET.fromstring(raw)
    except Exception as e:  # noqa: BLE001
        m.skip(tid, f"download or XML parse failed: {e}")
        return
    header = root.find(f"{TEI_NS}teiHeader")
    if header is None:
        m.skip(tid, "no TEI header")
        return
    avail = header.find(f".//{TEI_NS}availability")
    avail_text = " ".join(avail.itertext()) + " ".join(r.get("target", "") for r in avail.iter(f"{TEI_NS}ref")) if avail is not None else ""
    if not TCP_FREE.search(avail_text) or re.search(r"non-?commercial|by-nc|all rights reserved", avail_text, re.I):
        m.skip(tid, f"availability statement is not CC0/public domain: {avail_text[:120]!r}")
        return
    title = re.sub(r"\s+", " ", " ".join(header.find(f".//{TEI_NS}title").itertext())).strip() \
        if header.find(f".//{TEI_NS}title") is not None else title_hint
    if row is None:
        kw = "; ".join(" ".join(t.itertext()) for t in header.iter(f"{TEI_NS}term"))
        if not tcp_topic(kw, title):
            m.skip(tid, "not on a Bible, theology or church topic")
            return
    first = lambda path: re.sub(r"\s+", " ", " ".join(header.find(path).itertext())).strip() \
        if header.find(path) is not None else ""  # noqa: E731
    author = first(f".//{TEI_NS}sourceDesc//{TEI_NS}author") or (row or {}).get("Author", "")
    date = first(f".//{TEI_NS}sourceDesc//{TEI_NS}date") or (row or {}).get("Date", "")
    body = root.find(f"{TEI_NS}text")
    if body is None:
        m.skip(tid, "no <text> element")
        return
    group = {"A": "eebo", "B": "eebo", "N": "evans", "K": "ecco"}.get(tid[0], "other")
    dest = out / src_id / group / tid[:3]
    dest.mkdir(parents=True, exist_ok=True)
    xml_path = dest / f"{tid}.xml"
    xml_path.write_bytes(raw)
    txt_path = dest / f"{tid}.txt"
    txt_path.write_text(
        f"Title: {title}\nAuthor: {author}\nPublished: {date}\nTCP id: {tid}\n"
        f"Source: {url}\n"
        "Rights: Public domain. Keyed and encoded by the Text Creation Partnership, which dedicates "
        "its transcriptions to the public domain (CC0 1.0). Original spelling is kept.\n\n"
        + tei_text(body), encoding="utf-8")
    m.add(xml_path, url, "CC0-1.0 (public domain)")
    m.add(txt_path, url, "CC0-1.0 (public domain)")


def fetch_tcp(src, out, limit):
    m = Manifest(out / src["id"], src["id"], "CC0 1.0 / public domain (TCP availability statement, checked per text)")
    cat = tcp_catalog()
    ids = [x for i, x in enumerate(tcp_ids()) if in_shard(i)]
    if limit:
        ids = ids[:limit]
    print(f"  {len(ids)} TCP texts in this shard")
    done = 0
    lock = threading.Lock()

    def work(tid):
        nonlocal done
        if out_of_time():
            m.skip(tid, "time budget reached; not fetched in this run")
            return
        fetch_tcp_item(tid, cat.get(tid), out, src["id"], m)
        with lock:
            done += 1
            if done % 500 == 0:
                print(f"  [{done}/{len(ids)}] {tid}")

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(work, ids))
    m.save()


# ---------------------------------------------------------------- EEBO-TCP Phase II (TCP bulk folder on Box)

# EEBO-TCP Phase II: about 28,000 more hand-keyed early English books (1473-1700), released to the
# public on 2020-08-01. "There is no difference between the two phases now" and "we impose no
# restrictions whatever" (textpartnership.net FAQ 8, 10 and 11); each file's AVAILABILITY statement
# waives all rights under CC0 1.0 and is checked per text. Phase II has no per-text GitHub
# repositories, so it comes from the TCP's own bulk folder on Box (linked from FAQ 5): 15 zip files of
# TCP P4 XML (A0..A9, B0..B4), each about 1-180 MB. The Dropbox copy redirects to random download
# hosts, so Box is used. TCP.csv still lists Phase II texts as "Restricted" (it predates the release).
TCP2_BOX_SHARE = "jjzmnrx98dkvanipopz3nxkvymnjccht"  # app.box.com/s/<this>: the TCP's "eebo_all" folder
TCP2_BOX_FOLDER = 142422035597  # eebo_all/eebo_phase2/P4_XML_TCP_Ph2


def box_folder_items(share, folder):
    """Files in a public Box shared folder, read from the page's embedded JSON (no API key needed)."""
    items, page = [], 1
    while True:
        url = f"https://app.box.com/s/{share}/folder/{folder}?page={page}"
        html = http_get(url).decode("utf-8", "replace")
        m = re.search(r"postStreamData = (\{.*?\});\s*</script>", html, re.S)
        if not m:
            raise RuntimeError(f"Box page layout changed: no item list in {url}")
        sf = json.loads(m.group(1)).get("/app-api/enduserapp/shared-folder", {})
        if sf.get("currentFolderID") != folder:
            raise RuntimeError(f"Box returned folder {sf.get('currentFolderID')} instead of {folder}")
        items += sf.get("items", [])
        if page >= int(sf.get("pageCount") or 1):
            return items
        page += 1


def box_file_url(share, file_id):
    return ("https://app.box.com/index.php?rm=box_download_shared_file"
            f"&shared_name={share}&file_id=f_{file_id}")


def fetch_tcp_p4_item(tid, raw, row, out, src_id, m, url):
    """Keep one TCP P4 XML text if it is CC0/public domain and on a religious topic."""
    import xml.etree.ElementTree as ET
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as e:
        m.skip(tid, f"XML parse failed: {e}")
        return
    header = root.find("HEADER")
    if header is None:
        m.skip(tid, "no HEADER")
        return
    avail = header.find(".//AVAILABILITY")
    avail_text = " ".join(avail.itertext()) if avail is not None else ""
    if not TCP_FREE.search(avail_text) or re.search(r"non-?commercial|by-nc|all rights reserved", avail_text, re.I):
        m.skip(tid, f"availability statement is not CC0/public domain: {avail_text[:120]!r}")
        return
    first = lambda path: re.sub(r"\s+", " ", " ".join(header.find(path).itertext())).strip() \
        if header.find(path) is not None else ""  # noqa: E731
    title = first(".//SOURCEDESC//TITLE") or first(".//TITLE") or (row or {}).get("Title", "")
    terms = (row or {}).get("Terms", "") or "; ".join(" ".join(t.itertext()) for t in header.iter("TERM"))
    if not tcp_topic(terms, title):
        m.skip(tid, "not on a Bible, theology or church topic")
        return
    author = first(".//SOURCEDESC//AUTHOR") or (row or {}).get("Author", "")
    date = first(".//SOURCEDESC//DATE") or (row or {}).get("Date", "")
    body = root.find("EEBO")
    if body is None:
        m.skip(tid, "no EEBO text element")
        return
    dest = out / src_id / tid[:3]
    dest.mkdir(parents=True, exist_ok=True)
    xml_path = dest / f"{tid}.P4.xml"
    xml_path.write_bytes(raw)
    txt_path = dest / f"{tid}.txt"
    txt_path.write_text(
        f"Title: {title}\nAuthor: {author}\nPublished: {date}\nTCP id: {tid} (EEBO-TCP Phase II)\n"
        f"Source: {url}\n"
        "Rights: Public domain. Keyed and encoded by the Text Creation Partnership, which dedicates "
        "its transcriptions to the public domain (CC0 1.0). Original spelling is kept.\n\n"
        + tei_text(body), encoding="utf-8")
    m.add(xml_path, url, "CC0-1.0 (public domain)")
    m.add(txt_path, url, "CC0-1.0 (public domain)")


def fetch_tcp_phase2(src, out, limit):
    m = Manifest(out / src["id"], src["id"], "CC0 1.0 / public domain (TCP availability statement, checked per text)")
    cat = tcp_catalog()
    phase1 = set(tcp_ids())  # already collected by tcp-religious
    zips = sorted((i for i in box_folder_items(TCP2_BOX_SHARE, TCP2_BOX_FOLDER)
                   if i.get("type") == "file" and i["name"].endswith(".zip")), key=lambda i: i["name"])
    print(f"  {len(zips)} Phase II zip files in the TCP Box folder: {', '.join(z['name'] for z in zips)}")
    mine = [z for i, z in enumerate(zips) if in_shard(i)]
    kept = 0
    for z in mine:
        if out_of_time():
            m.skip(z["name"], "time budget reached; not fetched in this run")
            continue
        url = box_file_url(TCP2_BOX_SHARE, z["id"])
        print(f"  downloading {z['name']} ({int(z.get('itemSize') or 0) // 1_000_000} MB)")
        data = http_get_resumable(url)
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            for name in sorted(zf.namelist()):
                mt = re.search(r"([AB]\d{5}(?:\.\d+)?)\.P4\.xml$", name)
                if not mt:
                    continue
                tid = mt.group(1)
                if tid in phase1:
                    m.skip(tid, "already collected from the TCP's GitHub repositories (tcp-religious)")
                    continue
                row = cat.get(tid)
                if row is not None and row.get("Status") not in ("Free", "Restricted"):
                    m.skip(tid, f"TCP.csv status {row.get('Status')!r}")
                    continue
                file_url = f"{url}#{name}"
                fetch_tcp_p4_item(tid, zf.read(name), row, out, src["id"], m, file_url)
                kept += 1
                if limit and kept >= limit:
                    break
        if limit and kept >= limit:
            break
    m.save()


# ---------------------------------------------------------------- unfoldingWord (Door43)

# unfoldingWord's English Bible-study resources: translation notes, questions, key-word articles,
# Translation Academy, Open Bible Stories with study notes, Greek/Hebrew/Aramaic grammars and the
# literal (ULT) and simplified (UST) texts. Every resource's manifest.yaml says "rights: CC BY-SA 4.0",
# which is checked per resource. The production catalog on git.door43.org lists the current release
# of each resource; the release zip is unpacked unchanged.
DOOR43 = "https://git.door43.org"
UW_RIGHTS_OK = {"cc by-sa 4.0", "cc by 4.0", "cc0 1.0", "public domain"}


def fetch_unfoldingword(src, out, limit):
    m = Manifest(out / src["id"], src["id"], "CC BY-SA 4.0 (manifest.yaml rights, checked per resource)")
    url = f"{DOOR43}/api/v1/catalog/search?owner=unfoldingWord&lang=en&stage=prod&limit=100"
    entries = json.loads(http_get(url))["data"]
    entries = [e for i, e in enumerate(sorted(entries, key=lambda e: e["name"])) if in_shard(i)]
    if limit:
        entries = entries[:limit]
    print(f"  {len(entries)} unfoldingWord resources")
    for e in entries:
        name, tag, zurl = e["name"], (e.get("release") or {}).get("tag_name") or e.get("branch_or_tag_name"), e["zipball_url"]
        try:
            data = http_get_resumable(zurl)
            zf = zipfile.ZipFile(io.BytesIO(data))
        except Exception as ex:  # noqa: BLE001
            m.skip(name, f"download failed: {ex}")
            continue
        manifest = next((n for n in zf.namelist() if n.count("/") == 1 and n.endswith("/manifest.yaml")), None)
        if not manifest:
            m.skip(name, "no manifest.yaml in the release zip")
            continue
        meta = yaml.safe_load(zf.read(manifest)) or {}
        rights = str((meta.get("dublin_core") or {}).get("rights", "")).strip().strip("'\"")
        if rights.lower() not in UW_RIGHTS_OK:
            m.skip(name, f"rights {rights!r} is not an open license")
            continue
        dest = out / src["id"] / f"{name}_{tag}"
        for n in zf.namelist():
            if n.endswith("/") or "/.git" in n:
                continue
            rel = n.split("/", 1)[1] if "/" in n else n
            p = dest / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(zf.read(n))
            m.add(p, f"{zurl}#{rel}", rights)
        print(f"  {name} {tag}: {rights}")
    m.save()


# ---------------------------------------------------------------- Standard Ebooks

# Standard Ebooks dedicates its own work to the public domain (CC0) and releases only texts it
# believes are US public domain (standardebooks.org/about). Each epub's dc:rights says so and is checked.
SE_BASE = "https://standardebooks.org"
# The books to fetch: a hand-checked list of religious works, one path per line.
SE_LIST = ROOT / "catalog" / "standard-ebooks-religion.txt"
# Standard Ebooks answers bulk downloading with HTTP 429 Too Many Requests, even at one book every
# 10 seconds (runs 46313515198 and 46328018793), and makes bulk downloads a patrons-only feature.
# So each run takes only a few books, slowly, and stops at the first refusal. Books from earlier runs
# are restored into the output folder by the Build archive workflow and kept without downloading again.
SE_DELAY = 90
SE_PER_RUN = 12


def se_slugs():
    return [ln.strip() for ln in SE_LIST.read_text(encoding="utf-8").splitlines()
            if ln.strip() and not ln.startswith("#")]


def fetch_standard_ebooks(src, out, limit):
    dest_dir = out / src["id"]
    m = Manifest(dest_dir, src["id"], "CC0 1.0 / US public domain (dc:rights checked per book)")
    slugs = se_slugs()
    wanted = set(slugs)
    # Keep books already fetched by an earlier run, if they are still on the list.
    held = set()
    if m.path.exists():
        for f in json.loads(m.path.read_text(encoding="utf-8")).get("files", []):
            slug = f["url"].split("/ebooks/", 1)[-1].split("/downloads/", 1)[0]
            path = Path(f["path"])
            if slug in wanted and path.exists():
                m.data["files"].append(f)
                held.add(slug)
            elif path.exists():
                path.unlink()  # dropped from the list
    todo = [s for s in slugs if s not in held]
    per_run = limit or SE_PER_RUN
    print(f"  {len(slugs)} books on the list, {len(held)} kept from earlier runs, {len(todo)} to fetch "
          f"(at most {per_run} this run)")
    got, stopped = 0, None
    for slug in todo:
        if stopped or got >= per_run or out_of_time():
            m.skip(slug, f"not fetched in this run{f' ({stopped})' if stopped else ''}; a later run picks it up")
            continue
        name = slug.replace("/", "_")
        url = f"{SE_BASE}/ebooks/{slug}/downloads/{name}.epub?source=download"
        try:
            blob = http_get(url, retries=2, delay=SE_DELAY)
            z = zipfile.ZipFile(io.BytesIO(blob))
            opf = next(n for n in z.namelist() if n.endswith(".opf"))
            meta = z.read(opf).decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            if getattr(e, "code", None) == 429:
                stopped = "the site asked us to slow down (HTTP 429)"
                print(f"  {stopped}; stopping this run")
                m.skip(slug, f"not fetched in this run ({stopped}); a later run picks it up")
            else:
                m.skip(slug, f"download or epub read failed: {e}")
            continue
        rights = re.search(r"<dc:rights>(.*?)</dc:rights>", meta, re.S)
        rights = rights.group(1) if rights else ""
        if not ("United States public domain" in rights and "creativecommons.org/publicdomain/zero/1.0" in rights):
            m.skip(slug, f"dc:rights is not the US public domain + CC0 statement: {rights[:120]!r}")
            continue
        dest = dest_dir / f"{name}.epub"
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(blob)
        m.add(dest, url.replace("?source=download", ""), "CC0-1.0 (US public domain)")
        got += 1
        print(f"  kept {slug}")
    m.save()


# ---------------------------------------------------------------- Wikisource

# English Wikisource works filed under Christianity, sermons, theology, hymns and Bible categories.
# Wikisource hosts only public-domain or freely licensed works, and its own contributions
# (transcription, proofreading, translations made there) are CC BY-SA 4.0. Each work's license
# category is checked: public-domain (PD-*) or CC BY-SA / CC BY / CC0 only.
WS_API = "https://en.wikisource.org/w/api.php"
WS_ROOTS = ("Christianity", "Sermons", "Theology", "Christian theology", "Hymns", "Bible",
            "Bible commentaries", "Protestantism", "Baptists", "Puritans")
WS_SKIP_CAT = re.compile(r"^(EB\d|EB1|NIE|DNB|CE\d|Catholic Encyclopedia|Encyclop|Author|Portal|Index|"
                         r"Works by|.*\bworks$|.*periodicals?$|Satan|Christmas film|Christmas in art|"
                         r"Royal Christmas Message|Hymn tunes|Branch Davidians)", re.I)
WS_SKIP_TITLE = re.compile(r"\((\d{4} )?(film|poster|advertisement|newspaper)\)$", re.I)
WS_LICENSE_OK = re.compile(r"^(PD-.*|CC-BY-SA-[\d.]+|CC-BY-[\d.]+|CC-Zero|CC0|Wikisource translations)$", re.I)
WS_LICENSE_BAD = re.compile(r"^(CC-BY(-SA)?-NC.*|CC-BY-ND.*|CC-BY-NC.*|Copyright.*|Possible copyright.*|.*fair use.*)$", re.I)
WS_MAX_DEPTH = 3


def ws_api(**params):
    params.update(format="json", formatversion="2")
    return json.loads(http_get(WS_API + "?" + urllib.parse.urlencode(params), delay=0.5))


def ws_works():
    """Root pages (no '/') in the selected category trees, walked to WS_MAX_DEPTH."""
    seen_cats, works = set(), set()
    queue = [(c, 0) for c in WS_ROOTS]
    while queue:
        cat, depth = queue.pop(0)
        if cat in seen_cats:
            continue
        seen_cats.add(cat)
        cont = {}
        while True:
            j = ws_api(action="query", list="categorymembers", cmtitle=f"Category:{cat}",
                       cmtype="page|subcat", cmlimit="500", **cont)
            for p in j["query"]["categorymembers"]:
                if p["ns"] == 14:
                    sub = p["title"].split(":", 1)[1]
                    if depth < WS_MAX_DEPTH and not WS_SKIP_CAT.match(sub):
                        queue.append((sub, depth + 1))
                elif p["ns"] == 0 and not WS_SKIP_TITLE.search(p["title"].split("/")[0]):
                    works.add(p["title"].split("/")[0])
            if "continue" not in j:
                break
            cont = {"cmcontinue": j["continue"]["cmcontinue"]}
    return sorted(works)


class _WSText(html_parser.HTMLParser):
    """Strip a rendered Wikisource page to text, dropping headers, license boxes, navigation and styles."""
    SKIP_CLASSES = re.compile(r"wst-header|licenseContainer|wst-license|ws-noexport|mw-editsection|"
                              r"reference|noprint|navbox|ws-pagenum|pagenum|mw-references", re.I)
    BLOCK = {"p", "div", "br", "li", "h1", "h2", "h3", "h4", "h5", "h6", "tr", "blockquote", "dd", "dt", "poem"}
    VOID = {"br", "img", "hr", "meta", "link", "input", "wbr", "col", "source"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts, self.stack, self.skip = [], [], 0

    def handle_starttag(self, tag, attrs):
        if tag in self.VOID:
            if tag == "br" and not self.skip:
                self.parts.append("\n")
            return
        a = dict(attrs)
        cls = a.get("class") or ""
        hide = (tag in ("style", "script") or bool(self.SKIP_CLASSES.search(cls))
                or (a.get("id") or "") in ("headertemplate", "ws-data"))
        self.stack.append(hide)
        if hide:
            self.skip += 1
        if tag in self.BLOCK and not self.skip:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag in self.VOID or not self.stack:
            return
        if self.stack.pop():
            self.skip -= 1
        if tag in self.BLOCK and not self.skip:
            self.parts.append("\n")

    def handle_data(self, data):
        if not self.skip:
            self.parts.append(data)

    def text(self):
        t = "".join(self.parts)
        t = re.sub(r"[ \t\r\f\v]+", " ", t)
        t = re.sub(r" *\n *", "\n", t)
        return re.sub(r"\n{3,}", "\n\n", t).strip() + "\n"


def ws_page_text(title):
    j = ws_api(action="parse", page=title, prop="text", disablelimitreport="1", disableeditsection="1")
    p = _WSText()
    p.feed(j["parse"]["text"])
    return p.text()


def ws_license(cats):
    """Return (license, None) if the work's license categories are open, else (None, reason)."""
    lic = [c for c in cats if WS_LICENSE_OK.match(c)]
    bad = [c for c in cats if WS_LICENSE_BAD.match(c)]
    if bad:
        return None, f"license category {bad[0]!r}"
    if not lic:
        return None, "no public-domain or open license category"
    return "; ".join(lic), None


def fetch_wikisource(src, out, limit):
    m = Manifest(out / src["id"], src["id"], "Public domain or CC BY-SA 4.0 (per work; Wikisource contributions CC BY-SA 4.0)")
    works = [w for i, w in enumerate(ws_works()) if in_shard(i)]
    if limit:
        works = works[:limit]
    print(f"  {len(works)} works in this shard")
    for i, title in enumerate(works):
        if out_of_time():
            for rest in works[i:]:
                m.skip(rest, "time budget reached; not fetched in this run")
            break
        try:
            info = ws_api(action="query", prop="categories|info", titles=title, cllimit="max", redirects="1")
            page = info["query"]["pages"][0]
            if page.get("missing"):
                m.skip(title, "page missing")
                continue
            cats = [c["title"].split(":", 1)[1] for c in page.get("categories", [])]
            lic, reason = ws_license(cats)
            if reason:
                m.skip(title, reason)
                continue
            years = [int(c[:4]) for c in cats if re.fullmatch(r"\d{4} works", c)]
            if years and min(years) > LAST_PD_YEAR and not any(c.lower().startswith(("cc-", "wikisource translations")) for c in cats) \
                    and not any(c.startswith(("PD-US", "PD-USGov", "PD-1996", "PD-no-notice", "PD-no-renewal")) for c in cats):
                m.skip(title, f"published {min(years)} and no US-specific public-domain category")
                continue
            sub, cont = [], {}
            while True:
                j = ws_api(action="query", list="allpages", apprefix=page["title"] + "/", apnamespace="0",
                           aplimit="500", apfilterredir="nonredirects", **cont)
                sub.extend(p["title"] for p in j["query"]["allpages"])
                if "continue" not in j:
                    break
                cont = {"apcontinue": j["continue"]["apcontinue"]}
            texts = [ws_page_text(page["title"])] + [f"\n\n== {t.split('/', 1)[1]} ==\n\n" + ws_page_text(t)
                                                     for t in sub[:400]]
        except Exception as e:  # noqa: BLE001
            m.skip(title, f"download failed: {e}")
            continue
        url = "https://en.wikisource.org/wiki/" + urllib.parse.quote(page["title"].replace(" ", "_"))
        safe = re.sub(r"[^\w\- ]", "", page["title"])[:100].strip().replace(" ", "_") or f"page{page['pageid']}"
        dest = out / src["id"] / f"{page['pageid']}_{safe}.txt"
        dest.parent.mkdir(parents=True, exist_ok=True)
        share = "CC-BY-SA" in lic.upper() or "translations" in lic.lower()
        dest.write_text(
            f"Title: {page['title']}\nSource: {url}\nLicense categories: {lic}\n"
            f"Rights: The work is {'licensed as shown above' if share else 'in the public domain in the USA'}. "
            "Transcription and proofreading by Wikisource contributors, CC BY-SA 4.0 "
            "(https://creativecommons.org/licenses/by-sa/4.0/). Credit: \"From Wikisource\" with the source link.\n"
            + ("Note: more than 400 subpages; only the first 400 are included.\n" if len(sub) > 400 else "")
            + "\n" + "".join(texts), encoding="utf-8")
        m.add(dest, url, f"{lic}; Wikisource contributions CC-BY-SA-4.0")
        if (i + 1) % 50 == 0:
            print(f"  [{i + 1}/{len(works)}] {title}")
    m.save()


# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("source")
    ap.add_argument("--out", default=str(ROOT / "dist"))
    ap.add_argument("--limit", type=int, default=0, help="stop after N items (for testing)")
    ap.add_argument("--shard", default="0/1", help="process only shard I of N, e.g. 2/4 (eBible, Sefaria, Gutenberg, archive.org, TCP, Wikisource)")
    ap.add_argument("--max-minutes", type=float, default=0,
                    help="stop the Gutenberg, archive.org, TCP and Wikisource fetchers after this many minutes and keep what was "
                         "fetched (the rest is listed as skipped in the manifest); 0 = no limit")
    a = ap.parse_args()
    global SHARD, DEADLINE
    i, n = (int(x) for x in a.shard.split("/"))
    SHARD = (i, n)
    if a.max_minutes:
        DEADLINE = time.monotonic() + a.max_minutes * 60
    cat = load_catalog()
    out = Path(a.out)

    if a.source == "list":
        for s in cat.values():
            if s["method"] in ("mirror", "fetch"):
                print(f"{s['id']:28} {s['tier']:14} {s['method']}")
        return

    src = cat.get(a.source)
    if not src:
        sys.exit(f"unknown source id: {a.source}")
    if src["tier"] == "excluded":
        sys.exit(f"{a.source} is excluded and must not be fetched")
    print(f"Fetching {src['id']} ({src['tier']}) -> {out}")

    if src["method"] == "mirror":
        fetch_mirror(src, out)
    elif src["id"] == "ebible-open":
        fetch_ebible(src, out, EBIBLE_OPEN, a.limit)
    elif src["id"] == "ebible-nd":
        fetch_ebible(src, out, EBIBLE_ND, a.limit)
    elif src["id"] == "bsb":
        fetch_files(src, out, BSB_FILES)
    elif src["id"] == "openbible-cross-references":
        fetch_files(src, out, [src["upstream"]])
    elif src["id"] == "sefaria-open":
        fetch_sefaria(src, out, SEFARIA_OPEN, a.limit)
    elif src["id"] == "gutenberg-christian":
        fetch_gutenberg(src, out, a.limit)
    elif src["id"] == "archive-org-pd":
        fetch_archive(src, out, a.limit)
    elif src["id"] == "archive-org-pd-extended":
        fetch_archive(src, out, a.limit, extended=True)
    elif src["id"] == "tcp-religious":
        fetch_tcp(src, out, a.limit)
    elif src["id"] == "tcp-eebo-phase2":
        fetch_tcp_phase2(src, out, a.limit)
    elif src["id"] == "unfoldingword-en":
        fetch_unfoldingword(src, out, a.limit)
    elif src["id"] == "standard-ebooks-religion":
        fetch_standard_ebooks(src, out, a.limit)
    elif src["id"] == "wikisource-christian":
        fetch_wikisource(src, out, a.limit)
    else:
        sys.exit(f"{a.source} is {src['method']}; nothing to fetch")


if __name__ == "__main__":
    main()
