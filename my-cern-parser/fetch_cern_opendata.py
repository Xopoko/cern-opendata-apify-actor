#!/usr/bin/env python3
"""Download the full CERN OpenData catalog via the public sitemaps.

Outputs JSONL files in `data/`:
- cern_opendata_raw.jsonl  – raw API responses for each record/docs entry.
- cern_opendata_slim.jsonl – trimmed projection with title/description/files/etc.

The sitemap approach avoids the 10k-result API cap and is resilient to paging
limitations. It is idempotent: existing IDs in the slim file are skipped.
"""

from __future__ import annotations

import json
import math
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import urlparse
import xml.etree.ElementTree as ET

import requests


SITEMAP_INDEX = "https://opendata.cern.ch/sitemap.xml"
OUT_DIR = Path("data")
RAW_PATH = OUT_DIR / "cern_opendata_raw.jsonl"
SLIM_PATH = OUT_DIR / "cern_opendata_slim.jsonl"
MAX_WORKERS = 12
RETRIES = 5
SKIP_IDS = {
    "about",
    "about-jade",
    "jade-mc-generation",
    "jade-getting-started",
    "cern-open-data-policy-for-lhc-experiments",
    "cod-search-tips",
    "jade-software",
    "cod-portal-upgrade-2024-01-31",
    "jade-virtual-machine",
    "simulated-dataset-categories",
    "privacy-policy",
    "terms-of-use",
    "welcome",
    "ten-years-of-cern-open-data-portal",
}
BASE_SEARCH = "https://opendata.cern.ch/api/records/"
PAGE_SIZE = 200
RECID_MAX = 120000
RECID_STEP = 500


def main() -> None:
    OUT_DIR.mkdir(exist_ok=True)

    seen = load_seen()
    if seen:
        print(f"Loaded {len(seen)} existing records; will only fetch missing IDs.")

    raw_mode = "a" if RAW_PATH.exists() else "w"
    slim_mode = "a" if SLIM_PATH.exists() else "w"

    with RAW_PATH.open(raw_mode, encoding="utf-8") as raw_f, SLIM_PATH.open(
        slim_mode, encoding="utf-8"
    ) as slim_f:
        seen = fetch_via_sitemap(seen, raw_f, slim_f)
        fetch_by_recid_ranges(seen, raw_f, slim_f)

    print(f"Done. Total unique records: {len(seen)}")


def fetch_via_sitemap(seen: Set[str], raw_f, slim_f) -> Set[str]:
    api_urls = sitemap_api_urls()
    api_urls.sort()

    to_fetch: List[str] = []
    for url in api_urls:
        gid = guess_id(url)
        if gid in seen or gid in SKIP_IDS:
            continue
        to_fetch.append(url)

    print(f"Sitemap entries: {len(api_urls)}; remaining to fetch: {len(to_fetch)}")

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        for data in pool.map(fetch_one, to_fetch):
            if not data:
                continue

            hit_id = data.get("id")
            if not hit_id or hit_id in seen:
                continue

            seen.add(hit_id)
            json.dump(data, raw_f, ensure_ascii=False)
            raw_f.write("\n")

            json.dump(simplify_hit(data), slim_f, ensure_ascii=False)
            slim_f.write("\n")

            if len(seen) % 500 == 0:
                print(f"written {len(seen)} records", flush=True)

    return seen


def sitemap_api_urls() -> List[str]:
    index_xml = requests.get(SITEMAP_INDEX, timeout=60)
    index_xml.raise_for_status()
    sitemap_urls = extract_locs(index_xml.text)
    print(f"Found {len(sitemap_urls)} sitemap files.")

    api_urls: Set[str] = set()
    for i, sm_url in enumerate(sitemap_urls, 1):
        try:
            resp = requests.get(sm_url, timeout=90)
            resp.raise_for_status()
        except requests.RequestException as exc:
            print(f"Failed sitemap {sm_url}: {exc}")
            continue

        for web_url in extract_locs(resp.text):
            api_url = to_api_url(web_url)
            if api_url:
                api_urls.add(api_url)

        if i % 10 == 0:
            print(f"  processed {i}/{len(sitemap_urls)} sitemaps; URLs so far: {len(api_urls)}")

    return list(api_urls)


def extract_locs(xml_text: str) -> List[str]:
    locs: List[str] = []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return locs

    for loc in root.findall(".//{*}loc"):
        if loc.text:
            locs.append(loc.text.strip())
    return locs


def to_api_url(web_url: str) -> Optional[str]:
    parsed = urlparse(web_url)
    parts = [p for p in parsed.path.split("/") if p]
    if not parts:
        return None

    if parts[0] == "record" and len(parts) >= 2:
        recid = parts[1]
        return f"https://opendata.cern.ch/api/records/{recid}"

    if parts[0] == "docs" and len(parts) >= 2:
        slug = "/".join(parts[1:])
        return f"https://opendata.cern.ch/api/docs/{slug}"

    return None


def fetch_by_recid_ranges(seen: Set[str], raw_f, slim_f) -> None:
    session = requests.Session()
    ranges = list(range(0, RECID_MAX + 1, RECID_STEP))
    print(f"Scanning recid ranges across {RECID_MAX} with step {RECID_STEP}.")

    for idx, start in enumerate(ranges, 1):
        end = min(RECID_MAX, start + RECID_STEP - 1)
        params = {
            "q": f"recid:[{start} TO {end}]",
            "size": PAGE_SIZE,
            "page": 1,
            "sort": "recid",
        }

        try:
            resp = get_with_retry(BASE_SEARCH, params)
        except requests.RequestException as exc:
            print(f"Failed range {start}-{end}: {exc}")
            continue

        payload = resp.json()
        hits_obj = payload.get("hits", {})
        total = hits_obj.get("total", 0)
        hits = hits_obj.get("hits", [])

        if total == 0 or not hits:
            continue

        pages = math.ceil(total / PAGE_SIZE)
        write_hits(hits, seen, raw_f, slim_f)

        for page in range(2, pages + 1):
            params["page"] = page
            try:
                resp = get_with_retry(BASE_SEARCH, params)
            except requests.RequestException as exc:
                print(f"Failed range {start}-{end} page {page}: {exc}")
                break
            hits = resp.json().get("hits", {}).get("hits", [])
            if not hits:
                break
            write_hits(hits, seen, raw_f, slim_f)

        if idx % 20 == 0:
            print(f"  processed {idx}/{len(ranges)} ranges; seen={len(seen)}")


def write_hits(hits: List[Dict[str, Any]], seen: Set[str], raw_f, slim_f) -> None:
    for hit in hits:
        hit_id = hit.get("id")
        if not hit_id or hit_id in seen or hit_id in SKIP_IDS:
            continue
        seen.add(hit_id)
        json.dump(hit, raw_f, ensure_ascii=False)
        raw_f.write("\n")

        json.dump(simplify_hit(hit), slim_f, ensure_ascii=False)
        slim_f.write("\n")

        if len(seen) % 500 == 0:
            print(f"written {len(seen)} records", flush=True)


def guess_id(api_url: str) -> Optional[str]:
    parsed = urlparse(api_url)
    parts = [p for p in parsed.path.split("/") if p]
    if not parts:
        return None
    if parts[0] == "docs" and len(parts) >= 2:
        return "/".join(parts[1:])
    return parts[-1]


def fetch_one(url: str) -> Optional[Dict[str, Any]]:
    try:
        resp = get_with_retry(url, params=None)
        return resp.json() if resp is not None else None
    except requests.RequestException as exc:
        print(f"Give up {url}: {exc}")
        return None


def get_with_retry(url: str, params: Optional[Dict[str, Any]]) -> requests.Response:
    for attempt in range(1, RETRIES + 1):
        try:
            resp = requests.get(url, params=params, timeout=120)
            if resp.status_code == 429:
                # back off harder on rate limits
                delay = min(60, attempt * 5)
                time.sleep(delay)
                continue

            if resp.status_code < 500:
                resp.raise_for_status()
                return resp

        except requests.RequestException as exc:
            if attempt == RETRIES:
                raise
        delay = min(30, attempt * 3)
        time.sleep(delay)

    raise requests.RequestException("exhausted retries")


def simplify_hit(hit: Dict[str, Any]) -> Dict[str, Any]:
    metadata = hit.get("metadata", {}) or {}

    files = metadata.get("_files") or metadata.get("files") or []
    slim_files = [
        {
            "key": f.get("key"),
            "uri": f.get("uri"),
            "size": f.get("size"),
            "availability": f.get("availability"),
            "checksum": f.get("checksum"),
            "version_id": f.get("version_id"),
            "tags": f.get("tags"),
        }
        for f in files
    ]

    return {
        "id": hit.get("id"),
        "created": hit.get("created"),
        "updated": hit.get("updated"),
        "title": pick_title(metadata),
        "description": pick_description(metadata),
        "type": metadata.get("type"),
        "accelerator": metadata.get("accelerator"),
        "experiment": metadata.get("experiment"),
        "keywords": metadata.get("keywords"),
        "collections": metadata.get("collections"),
        "links": metadata.get("links"),
        "availability": metadata.get("availability")
        or metadata.get("_availability_details"),
        "files": slim_files,
        "distribution": metadata.get("distribution"),
        "pids": metadata.get("pids"),
        "publisher": metadata.get("publisher"),
        "language": metadata.get("language"),
        "run_period": metadata.get("run_period"),
    }


def pick_title(metadata: Dict[str, Any]) -> Any:
    if metadata.get("title"):
        return metadata["title"]

    titles = metadata.get("titles") or []
    if isinstance(titles, list) and titles:
        candidate = titles[0].get("title")
        if candidate:
            return candidate
    return None


def pick_description(metadata: Dict[str, Any]) -> Any:
    if metadata.get("description"):
        return metadata["description"]

    abstract = metadata.get("abstract")
    if isinstance(abstract, dict):
        return abstract.get("description") or abstract.get("summary")
    return None


def load_seen() -> Set[str]:
    seen: Set[str] = set()
    if not SLIM_PATH.exists():
        return seen

    with SLIM_PATH.open() as f:
        for line in f:
            try:
                obj = json.loads(line)
                if isinstance(obj, dict) and obj.get("id"):
                    seen.add(obj["id"])
            except json.JSONDecodeError:
                continue
    return seen


if __name__ == "__main__":
    main()
