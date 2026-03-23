#!/usr/bin/env python3
"""
Download all NHANES Questionnaire raw files (XPT + docs) and store them
by NHANES questionnaire organization:

<output_dir>/<Years>/<Questionnaire Section>/<file>

Example:
    nhanes_questionnaire_raw/2021-2023/Audiometry/AUQ_L.xpt
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Iterable
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://wwwn.cdc.gov/nchs/nhanes/search/datapage.aspx?Component=Questionnaire"
USER_AGENT = "nhanes-questionnaire-downloader/1.0"


def sanitize_folder_name(name: str) -> str:
    name = re.sub(r"[<>:\"/\\\\|?*]", "_", name.strip())
    name = re.sub(r"\s+", " ", name).strip()
    return name or "Unknown"


def extract_rows(page_html: str) -> list[dict[str, str]]:
    soup = BeautifulSoup(page_html, "html.parser")
    rows: list[dict[str, str]] = []

    for tr in soup.select("table tr"):
        tds = tr.select("td")
        if len(tds) != 5:
            continue

        years = tds[0].get_text(" ", strip=True)
        section = tds[1].get_text(" ", strip=True)

        doc_a = tds[2].select_one("a[href]")
        data_a = tds[3].select_one("a[href]")
        published = tds[4].get_text(" ", strip=True)

        if not years or not section or not data_a:
            continue

        doc_url = urljoin(BASE_URL, doc_a["href"]) if doc_a else ""
        data_url = urljoin(BASE_URL, data_a["href"])
        rows.append(
            {
                "years": years,
                "section": section,
                "doc_url": doc_url,
                "data_url": data_url,
                "published": published,
            }
        )

    return rows


def filename_from_url(url: str) -> str:
    path = urlparse(url).path
    return Path(path).name


def download_one(
    session: requests.Session,
    url: str,
    destination: Path,
    retries: int = 3,
    timeout: int = 60,
) -> tuple[str, str]:
    if destination.exists() and destination.stat().st_size > 0:
        return ("skipped", str(destination))

    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = destination.with_suffix(destination.suffix + ".part")

    for attempt in range(1, retries + 1):
        try:
            with session.get(url, stream=True, timeout=timeout) as response:
                response.raise_for_status()
                with tmp_path.open("wb") as f:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
            tmp_path.replace(destination)
            return ("downloaded", str(destination))
        except Exception as exc:  # noqa: BLE001
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            if attempt == retries:
                return ("failed", f"{destination} ({exc})")
            time.sleep(1.5 * attempt)

    return ("failed", str(destination))


def build_jobs(rows: Iterable[dict[str, str]], output_dir: Path) -> list[tuple[str, Path]]:
    jobs: list[tuple[str, Path]] = []
    for row in rows:
        years = sanitize_folder_name(row["years"])
        section = sanitize_folder_name(row["section"])
        subdir = output_dir / years / section

        data_name = filename_from_url(row["data_url"])
        jobs.append((row["data_url"], subdir / data_name))

        if row["doc_url"]:
            doc_name = filename_from_url(row["doc_url"])
            jobs.append((row["doc_url"], subdir / doc_name))
    return jobs


def write_manifest(rows: list[dict[str, str]], manifest_path: Path) -> None:
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    with manifest_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["years", "section", "published", "doc_url", "data_url"],
        )
        writer.writeheader()
        writer.writerows(rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download full NHANES questionnaire raw dataset in NHANES table organization."
    )
    parser.add_argument(
        "--output-dir",
        default="nhanes_questionnaire_raw",
        help="Destination root folder (default: nhanes_questionnaire_raw)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Parallel download workers (default: 8)",
    )
    parser.add_argument(
        "--metadata-only",
        action="store_true",
        help="Only write manifest.csv; do not download files.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    output_dir = Path(args.output_dir).resolve()
    manifest_path = output_dir / "manifest.csv"

    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})

    print(f"Fetching dataset index: {BASE_URL}")
    response = session.get(BASE_URL, timeout=60)
    response.raise_for_status()

    rows = extract_rows(response.text)
    if not rows:
        print("No questionnaire rows found on source page.", file=sys.stderr)
        return 1

    write_manifest(rows, manifest_path)
    print(f"Wrote manifest with {len(rows)} questionnaire entries: {manifest_path}")

    if args.metadata_only:
        print("Metadata-only mode complete.")
        return 0

    jobs = build_jobs(rows, output_dir)
    print(f"Prepared {len(jobs)} files (data + docs).")

    downloaded = 0
    skipped = 0
    failed = 0

    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futures = {
            pool.submit(download_one, session, url, destination): (url, destination)
            for url, destination in jobs
        }
        for future in as_completed(futures):
            status, detail = future.result()
            if status == "downloaded":
                downloaded += 1
            elif status == "skipped":
                skipped += 1
            else:
                failed += 1
            print(f"[{status}] {detail}")

    print("\nDone.")
    print(f"Downloaded: {downloaded}")
    print(f"Skipped:    {skipped}")
    print(f"Failed:     {failed}")
    print(f"Output:     {output_dir}")
    return 0 if failed == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
