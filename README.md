# CERN Open Data Harvester (Apify Actor)

Harvests the CERN Open Data catalog via sitemap discovery and recid range backfill,
producing a normalized dataset and optional raw payloads. Designed to avoid the
10,000-result API cap while staying efficient and resumable.

## Highlights
- Sitemap crawl with concurrency control.
- Recid range backfill to catch missing records.
- Clean, normalized dataset output with file lists and metadata.
- Optional raw payload archival in the default key-value store.

## How it works
1. Fetch the sitemap index and discover record/docs URLs.
2. Convert sitemap URLs to API endpoints and fetch them concurrently.
3. Scan numeric recid ranges to backfill any gaps.
4. Normalize payloads and push dataset items (plus optional raw payloads).

## Quickstart (Apify)
```bash
apify run
```

## Inputs
Defined in `.actor/input_schema.json`.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `sitemapIndexUrl` | string | `https://opendata.cern.ch/sitemap.xml` | Root sitemap index to scan. |
| `enableSitemapScan` | boolean | `true` | Fetch entries discovered in sitemaps. |
| `enableRecidScan` | boolean | `true` | Scan recid ranges to backfill records. |
| `maxWorkers` | integer | `12` | Concurrency for sitemap-discovered fetches. |
| `retries` | integer | `5` | HTTP retry attempts. |
| `recidMax` | integer | `120000` | Upper bound for recid scanning. |
| `recidStep` | integer | `500` | Size of each recid slice. |
| `pageSize` | integer | `200` | Records per search page. |
| `skipIds` | string[] | preset list | IDs to omit (non-data pages). |
| `storeRaw` | boolean | `false` | Store raw API payloads in the key-value store. |
| `rawKeyValuePrefix` | string | `raw-cern-opendata/` | Key prefix for raw payloads. |

## Output
Dataset items include:
- `id`, `title`, `description`, `type`, `experiment`, `availability`
- `portal_url`, `api_url`, `bucket_url`
- `files` (with size/checksum/availability) and `file_count`
- `keywords`, `collections`, `created`, `updated`, and more metadata

The dataset schema is defined in `.actor/dataset_schema.json` and the output
schema is in `.actor/output_schema.json`.

When `storeRaw` is enabled, raw API responses are saved into the default
key-value store under the configured prefix.

## Local JSONL script (optional)
The script in `my-cern-parser/fetch_cern_opendata.py` performs a standalone
sitemap + recid scan and writes JSONL files to `data/` in the repo root.

```bash
python my-cern-parser/fetch_cern_opendata.py
```

## Development
```bash
pip install -r requirements.txt
apify run
```

You can also run the actor directly:
```bash
python -m src
```

## Responsible use
Follow CERN Open Data terms of use and avoid aggressive scraping. The defaults
are tuned for respectful concurrency and retries.

## License
MIT
