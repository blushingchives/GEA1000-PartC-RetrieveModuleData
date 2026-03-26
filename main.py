"""
NUSmods 8am Class Scraper
=========================
Fetches module timetable data from the NUSmods API for the past 5 academic years
(2020-2021 through 2024-2025) and counts lessons starting at 0800.

Outputs: Module Code, Academic Year, Semester, Number of 8am Classes, Number of Non-8am Classes
Format:  Console + CSV (nusmods_8am_results.csv)

Usage:   python nusmods_8am_scraper.py
"""

import asyncio
import aiohttp
import csv
import time
import sys
from dataclasses import dataclass

# ─── Configuration ────────────────────────────────────────────────────────────

BASE_URL = "https://api.nusmods.com/v2"
ACADEMIC_YEARS = [
    "2020-2021",
    "2021-2022",
    "2022-2023",
    "2023-2024",
    "2024-2025",
    "2025-2026",
]
TARGET_START_TIME = "0800"
MAX_CONCURRENT_REQUESTS = 50  # keep polite; NUSmods is a student project
OUTPUT_CSV = "nusmods_8am_results.csv"

# ─── Data ─────────────────────────────────────────────────────────────────────

@dataclass
class ModuleResult:
    module_code: str
    academic_year: str
    semester: int
    num_8am_classes: int
    num_non_8am_classes: int
    total_classes: int


# ─── API helpers ──────────────────────────────────────────────────────────────

async def fetch_json(session: aiohttp.ClientSession, url: str, semaphore: asyncio.Semaphore):
    """GET a JSON endpoint with concurrency limiting and basic retry."""
    async with semaphore:
        for attempt in range(3):
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    if resp.status == 200:
                        return await resp.json(content_type=None)
                    elif resp.status == 429:
                        wait = 2 ** attempt
                        print(f"  ⏳ Rate-limited on {url}, retrying in {wait}s …")
                        await asyncio.sleep(wait)
                    else:
                        print(f"  ⚠ HTTP {resp.status} for {url}")
                        return None
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                if attempt < 2:
                    await asyncio.sleep(1)
                else:
                    print(f"  ✗ Failed after 3 attempts: {url} ({exc})")
                    return None
    return None


async def get_module_list(session, year, semaphore):
    """Return the list of module codes for a given academic year."""
    url = f"{BASE_URL}/{year}/moduleList.json"
    data = await fetch_json(session, url, semaphore)
    if data is None:
        print(f"  ✗ Could not fetch module list for {year}")
        return []
    return [m["moduleCode"] for m in data]


async def get_module_detail(session, year, module_code, semaphore):
    """Return the full module JSON (with semesterData/timetable)."""
    url = f"{BASE_URL}/{year}/modules/{module_code}.json"
    return await fetch_json(session, url, semaphore)


# ─── Processing ───────────────────────────────────────────────────────────────

def count_8am_lessons(module_json: dict) -> list[ModuleResult]:
    """
    Given a module's JSON, return one ModuleResult per semester,
    counting timetable entries whose startTime == TARGET_START_TIME.
    """
    results = []
    module_code = module_json.get("moduleCode", "???")
    acad_year = module_json.get("acadYear", "???")

    for sem_data in module_json.get("semesterData", []):
        semester = sem_data.get("semester", 0)
        timetable = sem_data.get("timetable", [])
        count_8am = sum(
            1 for lesson in timetable if lesson.get("startTime") == TARGET_START_TIME
        )
        count_non_8am = sum(
            1 for lesson in timetable if lesson.get("startTime") != TARGET_START_TIME
        )
        results.append(ModuleResult(module_code, acad_year, semester, count_8am, count_non_8am, count_8am + count_non_8am))

    return results


async def process_year(session, year, semaphore):
    """Fetch every module for one academic year and return a list of ModuleResults."""
    print(f"\n{'='*60}")
    print(f"  Academic Year: {year}")
    print(f"{'='*60}")

    module_codes = await get_module_list(session, year, semaphore)
    total = len(module_codes)
    print(f"  Found {total} modules. Fetching timetables …")

    results: list[ModuleResult] = []
    done = 0
    batch_size = 200  # progress update interval

    # Process in batches for progress reporting
    for i in range(0, total, batch_size):
        batch = module_codes[i : i + batch_size]
        tasks = [
            get_module_detail(session, year, code, semaphore) for code in batch
        ]
        responses = await asyncio.gather(*tasks)

        for mod_json in responses:
            if mod_json is not None:
                results.extend(count_8am_lessons(mod_json))

        done += len(batch)
        pct = min(done / total * 100, 100)
        print(f"  Progress: {done}/{total} ({pct:.0f}%)")

    return results


# ─── Output ───────────────────────────────────────────────────────────────────

def print_results(all_results: list[ModuleResult]):
    """Print a formatted table to stdout."""
    header = f"{'Module Code':<15} {'Academic Year':<15} {'Semester':<10} {'8am Classes':<15} {'Non-8am Classes':<16}"
    sep = "-" * len(header)
    print(f"\n{sep}")
    print(header)
    print(sep)
    # for r in all_results:
    #     print(f"{r.module_code:<15} {r.academic_year:<15} {r.semester:<10} {r.num_8am_classes:<15} {r.num_non_8am_classes:<16}")
    print(sep)

    # Summary
    total_modules = len(all_results)
    modules_with_8am = sum(1 for r in all_results if r.num_8am_classes > 0)
    total_8am_slots = sum(r.num_8am_classes for r in all_results)
    total_non_8am_slots = sum(r.num_non_8am_classes for r in all_results)
    print(f"\n  Total module-semester rows : {total_modules}")
    print(f"  Rows with ≥1 8am class    : {modules_with_8am}")
    print(f"  Total 8am lesson slots     : {total_8am_slots}")
    print(f"  Total non-8am lesson slots : {total_non_8am_slots}")


def write_csv(all_results: list[ModuleResult], path: str):
    """Write results to a CSV file."""
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["Module Code", "Academic Year", "Semester", "Number of 8am Classes", "Number of Non-8am Classes", "Total Classes"])
        for r in all_results:
            writer.writerow([r.module_code, r.academic_year, r.semester, r.num_8am_classes, r.num_non_8am_classes, r.total_classes])
    print(f"\n  ✓ CSV saved to {path}")


# ─── Main ─────────────────────────────────────────────────────────────────────

async def main():
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)
    all_results: list[ModuleResult] = []

    print("NUSmods 8am Class Scraper")
    print(f"Target start time : {TARGET_START_TIME}")
    print(f"Academic years    : {', '.join(ACADEMIC_YEARS)}")
    print(f"Concurrency limit : {MAX_CONCURRENT_REQUESTS}")
    start = time.time()

    async with aiohttp.ClientSession() as session:
        for year in ACADEMIC_YEARS:
            year_results = await process_year(session, year, semaphore)
            all_results.extend(year_results)

    elapsed = time.time() - start
    print(f"\n  Done in {elapsed:.1f}s")

    # Sort by year → semester → module code
    all_results.sort(key=lambda r: (r.academic_year, r.semester, r.module_code))

    print_results(all_results)
    write_csv(all_results, OUTPUT_CSV)


if __name__ == "__main__":
    asyncio.run(main())
