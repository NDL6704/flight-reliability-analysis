from pathlib import Path
import duckdb

from src.ingestion.processing_state import ProcessingStore


ROOT = Path(__file__).resolve().parents[1]
PROCESSED_ROOT = ROOT / "data" / "processed" / "bts"
DATABASE = ROOT / "data" / "warehouse" / "flight_dw.duckdb"
TEMP_DIR = ROOT / ".runtime" / "duckdb_tmp"


def main() -> None:
    store = ProcessingStore(PROCESSED_ROOT)
    catalog = store.load()
    months = sorted(catalog["months"])

    if months != [f"2025-{month:02d}" for month in range(1, 13)]:
        raise RuntimeError(f"Expected January–December 2025, found {months}")

    parquet_files = []
    for month in months:
        files = store.active_files(month)
        if not files:
            raise RuntimeError(f"No active files for {month}")
        parquet_files.extend(files)

    if not parquet_files:
        raise RuntimeError("No active 2025 Parquet parts")

    TEMP_DIR.mkdir(parents=True, exist_ok=True)
    DATABASE.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(
        str(DATABASE),
        config={
            "memory_limit": "1GB",
            "threads": "1",
            "temp_directory": str(TEMP_DIR),
        },
    )

    try:
        con.execute("DROP VIEW IF EXISTS bronze_bts_all")

        relation = con.read_parquet(
            [str(path) for path in parquet_files],
            hive_partitioning=False,
        )
        relation.create_view("bronze_bts_all", replace=True)

        row_count = con.execute(
            "SELECT COUNT(*) FROM bronze_bts_all"
        ).fetchone()[0]

        print(f"active_months={len(months)}")
        print(f"active_parts={len(parquet_files)}")
        print(f"bronze_bts_all_rows={row_count}")
        print("view=main.bronze_bts_all")
    finally:
        con.close()


if __name__ == "__main__":
    main()
