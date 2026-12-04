"""Sequential pipeline runner with checkpoints for January–December 2025.

Strict constraints:
- Sequential execution: 1 month at a time. Never run in parallel.
- Preflight RAM & disk check before every step.
- Converts raw ZIP to Parquet with bounded chunks, publishes through ProcessingStore.
- Runs independent full-month reconciliation (P1.07).
- Runs typed contract quality validation (P2.05).
- If any check fails, stops immediately without skipping or modifying raw/bronze.
"""

import argparse
import gc
import json
from pathlib import Path
import subprocess
import sys
import time

import psutil
import shutil

ROOT = Path(__file__).resolve().parents[2]
PYTHON_EXE = ROOT / ".venv" / "Scripts" / "python.exe"
GIB = 1024**3
MIN_RAM_BEFORE_RUN_GIB = 3.0
MIN_DISK_FREE_GIB = 10.0


def check_preflight_resources(month: str, max_retries: int = 30, wait_seconds: int = 10) -> None:
    for attempt in range(1, max_retries + 1):
        gc.collect()
        available_ram = psutil.virtual_memory().available / GIB
        free_disk = shutil.disk_usage(ROOT).free / GIB

        if available_ram >= MIN_RAM_BEFORE_RUN_GIB and free_disk >= MIN_DISK_FREE_GIB:
            print(f"[{month}] Preflight PASS: Available RAM = {available_ram:.3f} GiB, Free disk = {free_disk:.2f} GiB", flush=True)
            return

        if free_disk < MIN_DISK_FREE_GIB:
            raise RuntimeError(
                f"[{month}] Aborting: Free disk ({free_disk:.2f} GiB) < required {MIN_DISK_FREE_GIB:.1f} GiB."
            )

        print(
            f"[{month}] Available RAM ({available_ram:.3f} GiB) < {MIN_RAM_BEFORE_RUN_GIB:.1f} GiB. "
            f"Waiting {wait_seconds}s for OS memory reclaim (attempt {attempt}/{max_retries})...",
            flush=True,
        )
        time.sleep(wait_seconds)

    final_ram = psutil.virtual_memory().available / GIB
    raise RuntimeError(
        f"[{month}] Aborting: Available RAM ({final_ram:.3f} GiB) < required {MIN_RAM_BEFORE_RUN_GIB:.1f} GiB after {max_retries * wait_seconds}s. "
        "Please free RAM before continuing."
    )


def run_command_with_retry(args: list[str], description: str, max_step_retries: int = 3, retry_wait: int = 15) -> None:
    for attempt in range(1, max_step_retries + 1):
        print(f"--> Executing: {description} ({' '.join(args)}) [Attempt {attempt}/{max_step_retries}]", flush=True)
        start_time = time.monotonic()
        result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True)
        elapsed = time.monotonic() - start_time

        if result.returncode == 0:
            print(f"<-- Finished {description} in {elapsed:.1f}s", flush=True)
            return

        print(f"WARNING: Error during {description} (exit code {result.returncode}):", file=sys.stderr, flush=True)
        if result.stderr:
            print("STDERR:\n" + result.stderr, file=sys.stderr, flush=True)
        if result.stdout:
            print("STDOUT:\n" + result.stdout, file=sys.stderr, flush=True)

        # If it failed due to a transient memory dip, wait and retry
        if "Low available RAM" in result.stderr or "Low available RAM" in result.stdout:
            if attempt < max_step_retries:
                print(f"Transient low RAM detected. Waiting {retry_wait}s before retrying {description}...", flush=True)
                time.sleep(retry_wait)
                continue

        raise RuntimeError(f"Step failed permanently: {description}")


def process_month(month: str) -> dict:
    catalog_path = ROOT / "data" / "processed" / "bts" / "catalog.json"
    reconcile_report_path = ROOT / "docs" / "quality" / f"{month}.json"
    validation_report_path = ROOT / "docs" / "quality" / f"{month}_typed_contract_validation.json"

    catalog = {}
    if catalog_path.exists():
        try:
            catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
        except Exception:
            pass

    months_catalog = catalog.get("months", {})
    already_published = month in months_catalog

    # 1. Publish to Parquet if not already published
    if not already_published:
        check_preflight_resources(month)
        cmd_publish = [
            str(PYTHON_EXE),
            "src/ingestion/zip_to_parquet.py",
            "--month", month,
            "--publish",
        ]
        run_command_with_retry(cmd_publish, f"Publish {month} Parquet")
    else:
        print(f"[{month}] Already published in catalog (run_id: {months_catalog[month].get('run_id')}).", flush=True)

    # 2. Reconcile if reconciliation report is missing or not PASS
    need_reconcile = True
    if reconcile_report_path.exists():
        try:
            rec_data = json.loads(reconcile_report_path.read_text(encoding="utf-8"))
            if rec_data.get("status") == "PASS":
                need_reconcile = False
                print(f"[{month}] Reconciliation already PASS.", flush=True)
        except Exception:
            pass

    if need_reconcile:
        check_preflight_resources(month)
        cmd_reconcile = [
            str(PYTHON_EXE),
            "src/quality/reconcile_month.py",
            "--month", month,
        ]
        run_command_with_retry(cmd_reconcile, f"Reconcile {month}")

        rec_data = json.loads(reconcile_report_path.read_text(encoding="utf-8"))
        if rec_data.get("status") != "PASS":
            raise RuntimeError(f"[{month}] Reconciliation FAILED! Status: {rec_data.get('status')}")

    # 3. Validate typed contract if missing or not PASS
    need_validation = True
    if validation_report_path.exists():
        try:
            val_data = json.loads(validation_report_path.read_text(encoding="utf-8"))
            if val_data.get("quality_status") == "PASS":
                need_validation = False
                print(f"[{month}] Typed contract validation already PASS.", flush=True)
        except Exception:
            pass

    if need_validation:
        check_preflight_resources(month)
        cmd_validate = [
            str(PYTHON_EXE),
            "src/quality/validate_typed_contract.py",
            "--month", month,
        ]
        run_command_with_retry(cmd_validate, f"Validate typed contract {month}")

        val_data = json.loads(validation_report_path.read_text(encoding="utf-8"))
        if val_data.get("quality_status") != "PASS":
            raise RuntimeError(f"[{month}] Typed contract validation FAILED! Status: {val_data.get('quality_status')}")

    # Reload catalog to get final stats
    catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
    month_info = catalog["months"][month]
    total_rows = sum(part["rows"] for part in month_info.get("parts", []))

    summary = {
        "month": month,
        "run_id": month_info.get("run_id"),
        "parts": len(month_info.get("parts", [])),
        "total_rows": total_rows,
        "reconciliation": "PASS",
        "typed_contract": "PASS",
    }
    print(f"[{month}] Completed successfully: {total_rows:,} rows, {summary['parts']} parts.\n", flush=True)
    # Give the OS a moment to reclaim working memory buffers before the next month
    time.sleep(5)
    return summary


def main():
    parser = argparse.ArgumentParser(description="P2.07 sequential pipeline runner.")
    parser.add_argument("--start", default="2025-01", help="Start month (YYYY-MM)")
    parser.add_argument("--end", default="2025-12", help="End month (YYYY-MM)")
    parser.add_argument("--limit-months", type=int, default=None, help="Process at most N months (for testing)")
    args = parser.parse_args()

    manifest_path = ROOT / "data" / "raw" / "bts" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    all_months = sorted(manifest["files"].keys())

    target_months = [m for m in all_months if args.start <= m <= args.end]
    if args.limit_months:
        target_months = target_months[:args.limit_months]

    print(f"=== P2.07 Pipeline Runner: {len(target_months)} months to process ({args.start} to {args.end}) ===", flush=True)
    
    total_start = time.monotonic()
    results = []

    for idx, month in enumerate(target_months, 1):
        print(f"--- Processing month {idx}/{len(target_months)}: {month} ---", flush=True)
        month_summary = process_month(month)
        results.append(month_summary)

    total_elapsed = time.monotonic() - total_start
    print(f"=== P2.07 Finished {len(results)} months in {total_elapsed / 60:.2f} minutes ===", flush=True)


if __name__ == "__main__":
    main()
