#!/usr/bin/env python3
"""
Collect WordPress domains into domains.txt.
 
Pipeline:
  1. Download the Tranco top-1M domain list (free).
  2. Check each domain in batches for WordPress signals.
  3. Append confirmed domains to domains.txt until TARGET is reached.
 
Resumable: already-checked domains are stored in checked.txt.
 
Usage:
    pip install httpx
    python get_wp_domains.py --target 10000 --concurrency 60
"""
import argparse
import asyncio
import csv
import io
import os
import re
import zipfile
 
import httpx
 
TRANCO_URL = "https://tranco-list.eu/top-1m.csv.zip"
UA = "Mozilla/5.0 (compatible; WPSurvey/1.0)"
GENERATOR_RE = re.compile(
    r'<meta[^>]+name=["\']generator["\'][^>]+content=["\']WordPress', re.I
)
MARKERS = ("/wp-content/", "/wp-includes/", "api.w.org")
 
 
def load_set(path):
    if not os.path.exists(path):
        return set()
    with open(path) as f:
        return {line.strip() for line in f if line.strip()}
 
 
def download_tranco(skip):
    print("Downloading Tranco list...")
    r = httpx.get(TRANCO_URL, timeout=120, follow_redirects=True)
    r.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        name = z.namelist()[0]
        with z.open(name) as f:
            rows = csv.reader(io.TextIOWrapper(f, encoding="utf-8"))
            domains = [row[1] for row in rows if len(row) >= 2]
    return domains[skip:]
 
 
async def is_wordpress(client, sem, domain):
    async with sem:
        for scheme in ("https", "http"):
            try:
                r = await client.get(f"{scheme}://{domain}/")
                break
            except httpx.HTTPError:
                r = None
        if r is None:
            return domain, False
        html = r.text[:300_000]
        link_header = r.headers.get("link", "")
        hit = (
            GENERATOR_RE.search(html)
            or any(m in html for m in MARKERS)
            or "api.w.org" in link_header
        )
        return domain, bool(hit)
 
 
async def main(args):
    found = load_set("domains.txt")
    checked = load_set("checked.txt")
    candidates = [d for d in download_tranco(args.skip) if d not in checked]
    print(f"{len(found)} already found, {len(candidates)} candidates left")
 
    sem = asyncio.Semaphore(args.concurrency)
    async with httpx.AsyncClient(
        headers={"User-Agent": UA},
        timeout=args.timeout,
        follow_redirects=True,
        verify=False,
        limits=httpx.Limits(max_connections=args.concurrency),
    ) as client, open("domains.txt", "a") as out_ok, open("checked.txt", "a") as out_chk:
        for i in range(0, len(candidates), args.batch):
            if len(found) >= args.target:
                break
            batch = candidates[i : i + args.batch]
            results = await asyncio.gather(*(is_wordpress(client, sem, d) for d in batch))
            for domain, ok in results:
                out_chk.write(domain + "\n")
                if ok and domain not in found:
                    found.add(domain)
                    out_ok.write(domain + "\n")
            out_ok.flush()
            out_chk.flush()
            print(f"checked {i + len(batch)} | WordPress found: {len(found)}/{args.target}")
 
    print(f"Done. {len(found)} domains saved in domains.txt")
 
 
if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", type=int, default=10000)
    ap.add_argument("--concurrency", type=int, default=60)
    ap.add_argument("--batch", type=int, default=1000)
    ap.add_argument("--timeout", type=float, default=10.0)
    ap.add_argument("--skip", type=int, default=0, help="skip the first N ranks")
    asyncio.run(main(ap.parse_args()))
 