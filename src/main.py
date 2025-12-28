"""Apify Actor that harvests CERN OpenData records via sitemaps and recid ranges."""

from __future__ import annotations

import asyncio
import math
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Iterable, List, Optional, Set
from urllib.parse import urlparse
import xml.etree.ElementTree as ET

import requests
from apify import Actor

SITEMAP_INDEX_DEFAULT = "https://opendata.cern.ch/sitemap.xml"
BASE_SEARCH = "https://opendata.cern.ch/api/records/"
MAX_WORKERS_DEFAULT = 12
RETRIES_DEFAULT = 5
PAGE_SIZE_DEFAULT = 200
RECID_MAX_DEFAULT = 120000
RECID_STEP_DEFAULT = 500
SKIP_IDS_DEFAULT = {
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


async def main() -> None:
    """Main Actor entry point."""
    async with Actor:
        actor_input = await Actor.get_input() or {}
        if actor_input.get("skipIds") is None:
            skip_ids = set(SKIP_IDS_DEFAULT)
        else:
            skip_ids = set(actor_input.get("skipIds") or [])

        config = {
            "sitemap_index": actor_input.get("sitemapIndexUrl", SITEMAP_INDEX_DEFAULT),
            "enable_sitemap": bool(actor_input.get("enableSitemapScan", True)),
            "enable_recid": bool(actor_input.get("enableRecidScan", True)),
            "max_workers": max(1, int(actor_input.get("maxWorkers", MAX_WORKERS_DEFAULT))),
            "retries": max(1, int(actor_input.get("retries", RETRIES_DEFAULT))),
            "recid_max": max(0, int(actor_input.get("recidMax", RECID_MAX_DEFAULT))),
            "recid_step": max(1, int(actor_input.get("recidStep", RECID_STEP_DEFAULT))),
            "page_size": max(1, int(actor_input.get("pageSize", PAGE_SIZE_DEFAULT))),
            "store_raw": bool(actor_input.get("storeRaw", False)),
            "raw_prefix": actor_input.get("rawKeyValuePrefix", "raw-cern-opendata/"),
        }

        Actor.log.info(
            "Starting CERN OpenData harvest",
            extra={
                "sitemap_index": config["sitemap_index"],
                "enable_sitemap": config["enable_sitemap"],
                "enable_recid": config["enable_recid"],
                "recid_max": config["recid_max"],
                "recid_step": config["recid_step"],
                "page_size": config["page_size"],
            },
        )

        seen: Set[str] = set()
        if config["enable_sitemap"]:
            seen = await fetch_via_sitemap(
                sitemap_index=config["sitemap_index"],
                skip_ids=skip_ids,
                max_workers=config["max_workers"],
                retries=config["retries"],
                seen=seen,
                store_raw=config["store_raw"],
                raw_prefix=config["raw_prefix"],
            )

        if config["enable_recid"]:
            await fetch_by_recid_ranges(
                skip_ids=skip_ids,
                retries=config["retries"],
                page_size=config["page_size"],
                recid_max=config["recid_max"],
                recid_step=config["recid_step"],
                seen=seen,
                store_raw=config["store_raw"],
                raw_prefix=config["raw_prefix"],
            )

        Actor.log.info("Finished run", extra={"total_records": len(seen)})


async def fetch_via_sitemap(
    sitemap_index: str,
    skip_ids: Set[str],
    max_workers: int,
    retries: int,
    seen: Set[str],
    store_raw: bool,
    raw_prefix: str,
) -> Set[str]:
    api_urls = await asyncio.to_thread(sitemap_api_urls, sitemap_index, retries)
    api_urls.sort()

    to_fetch: List[str] = []
    for url in api_urls:
        gid = guess_id(url)
        if not gid or gid in skip_ids or gid in seen:
            continue
        to_fetch.append(url)

    Actor.log.info(
        "Sitemap scan",
        extra={"sitemap_urls": len(api_urls), "to_fetch": len(to_fetch), "skip_ids": len(skip_ids)},
    )

    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        tasks = [loop.run_in_executor(pool, fetch_one, url, retries) for url in to_fetch]
        for idx, task in enumerate(asyncio.as_completed(tasks), 1):
            data = await task
            if not data:
                continue

            hit_id = data.get("id")
            if not hit_id or hit_id in skip_ids or hit_id in seen:
                continue

            seen.add(hit_id)
            await handle_hit(
                hit=data,
                source="sitemap",
                store_raw=store_raw,
                raw_prefix=raw_prefix,
            )

            if idx % 200 == 0:
                Actor.log.info(
                    "Progress (sitemap)",
                    extra={"processed": idx, "remaining": len(to_fetch) - idx, "unique": len(seen)},
                )

    return seen


async def fetch_by_recid_ranges(
    skip_ids: Set[str],
    retries: int,
    page_size: int,
    recid_max: int,
    recid_step: int,
    seen: Set[str],
    store_raw: bool,
    raw_prefix: str,
) -> None:
    ranges = list(range(0, recid_max + 1, recid_step))
    Actor.log.info("Scanning recid ranges", extra={"ranges": len(ranges), "step": recid_step})

    session = requests.Session()
    for idx, start in enumerate(ranges, 1):
        end = min(recid_max, start + recid_step - 1)
        params = {
            "q": f"recid:[{start} TO {end}]",
            "size": page_size,
            "page": 1,
            "sort": "recid",
        }

        try:
            resp = await asyncio.to_thread(get_with_retry, BASE_SEARCH, params, retries, session)
        except requests.RequestException as exc:
            Actor.log.warning("Failed recid range", extra={"range": f"{start}-{end}", "error": str(exc)})
            continue

        payload = resp.json()
        hits_obj = payload.get("hits", {}) or {}
        total = hits_obj.get("total", 0)
        hits = hits_obj.get("hits", []) or []

        if total == 0 or not hits:
            continue

        await process_hits(
            hits=hits,
            seen=seen,
            skip_ids=skip_ids,
            store_raw=store_raw,
            raw_prefix=raw_prefix,
            source="recid-range",
        )

        pages = math.ceil(total / page_size)
        for page in range(2, pages + 1):
            params["page"] = page
            try:
                resp = await asyncio.to_thread(get_with_retry, BASE_SEARCH, params, retries, session)
            except requests.RequestException as exc:
                Actor.log.warning(
                    "Failed recid page",
                    extra={"range": f"{start}-{end}", "page": page, "error": str(exc)},
                )
                break
            hits = (resp.json().get("hits", {}) or {}).get("hits", []) or []
            if not hits:
                break

            await process_hits(
                hits=hits,
                seen=seen,
                skip_ids=skip_ids,
                store_raw=store_raw,
                raw_prefix=raw_prefix,
                source="recid-range",
            )

        if idx % 20 == 0:
            Actor.log.info(
                "Progress (recid)",
                extra={"processed_ranges": idx, "total_ranges": len(ranges), "unique": len(seen)},
            )


async def process_hits(
    hits: Iterable[Dict[str, Any]],
    seen: Set[str],
    skip_ids: Set[str],
    store_raw: bool,
    raw_prefix: str,
    source: str,
) -> None:
    for hit in hits:
        hit_id = hit.get("id")
        if not hit_id or hit_id in skip_ids or hit_id in seen:
            continue
        seen.add(hit_id)
        await handle_hit(
            hit=hit,
            source=source,
            store_raw=store_raw,
            raw_prefix=raw_prefix,
        )


async def handle_hit(
    hit: Dict[str, Any],
    source: str,
    store_raw: bool,
    raw_prefix: str,
) -> None:
    normalized = simplify_hit(hit)
    normalized["source"] = source
    normalized["file_count"] = len(normalized.get("files") or [])
    links = hit.get("links") or {}
    normalized.setdefault("api_url", links.get("self"))
    normalized.setdefault("bucket_url", links.get("bucket"))
    normalized.setdefault("portal_url", portal_url_for_id(normalized.get("id")))

    await Actor.push_data(normalized)

    if store_raw:
        kv_key = f"{raw_prefix}{kv_safe_id(normalized.get('id'))}.json"
        await Actor.set_value(kv_key, hit)


def sitemap_api_urls(index_url: str, retries: int) -> List[str]:
    resp = get_with_retry(index_url, params=None, retries=retries)
    sitemap_urls = extract_locs(resp.text)
    Actor.log.info("Discovered sitemap files", extra={"count": len(sitemap_urls)})

    api_urls: Set[str] = set()
    for i, sm_url in enumerate(sitemap_urls, 1):
        try:
            resp = get_with_retry(sm_url, params=None, retries=retries)
        except requests.RequestException as exc:
            Actor.log.warning("Failed sitemap file", extra={"url": sm_url, "error": str(exc)})
            continue

        for web_url in extract_locs(resp.text):
            api_url = to_api_url(web_url)
            if api_url:
                api_urls.add(api_url)

        if i % 10 == 0:
            Actor.log.info(
                "Sitemap fetch progress",
                extra={"processed": i, "total": len(sitemap_urls), "api_urls": len(api_urls)},
            )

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


def guess_id(api_url: str) -> Optional[str]:
    parsed = urlparse(api_url)
    parts = [p for p in parsed.path.split("/") if p]
    if not parts:
        return None
    if parts[0] == "docs" and len(parts) >= 2:
        return "/".join(parts[1:])
    return parts[-1]


def fetch_one(url: str, retries: int) -> Optional[Dict[str, Any]]:
    try:
        resp = get_with_retry(url, params=None, retries=retries)
        return resp.json() if resp is not None else None
    except requests.RequestException as exc:
        Actor.log.warning("Give up on url", extra={"url": url, "error": str(exc)})
        return None


def get_with_retry(
    url: str,
    params: Optional[Dict[str, Any]],
    retries: int,
    session: Optional[requests.Session] = None,
) -> requests.Response:
    for attempt in range(1, retries + 1):
        try:
            client = session or requests
            resp = client.get(url, params=params, timeout=120)
            if resp.status_code == 429:
                delay = min(60, attempt * 5)
                time.sleep(delay)
                continue

            if resp.status_code < 500:
                resp.raise_for_status()
                return resp

        except requests.RequestException:
            if attempt == retries:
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
        "availability": metadata.get("availability") or metadata.get("_availability_details"),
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


def portal_url_for_id(hit_id: Optional[str]) -> Optional[str]:
    if not hit_id:
        return None
    if "/" in hit_id:
        return f"https://opendata.cern.ch/docs/{hit_id}"
    return f"https://opendata.cern.ch/record/{hit_id}"


def kv_safe_id(hit_id: Optional[str]) -> str:
    if not hit_id:
        return "unknown-id"
    return str(hit_id).replace("/", "__")
