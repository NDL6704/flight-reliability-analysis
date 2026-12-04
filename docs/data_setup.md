# Local data setup

Data files and Power BI imported-data caches are intentionally excluded from Git. Keep the `.pbip`, `.Report` and `.SemanticModel` items together.

## Power BI inputs

The model expects these five exports under `data/powerbi/2025/`:

```text
fct_flight.parquet
dim_date.parquet
dim_airline.parquet
dim_airport.parquet
dim_route.parquet
```

Use all twelve months of the [2025 BTS Reporting Carrier On-Time Performance dataset](https://www.transtats.bts.gov/ONTIME/). The source schema is in `docs/schema/bts_bronze_v1.json`; staging, fact and dimension definitions are under `dbt/flight_dw/models/staging/`. `config/pipeline.toml` defines the preparation scope and paths. Review the utilities' arguments/dependencies before a full rebuild.

If a prepared warehouse already exists at `data/warehouse/flight_dw.duckdb`, export its tables using:

```powershell
python -m pip install -r requirements.txt
python scripts/export_powerbi_2025.py
```

This command requires an existing prepared warehouse. It does not download BTS data or build the warehouse from scratch.

## Update source paths

1. Open `dashboard/Flight_Reliability_final.pbip`.
2. In Power Query, update each source-table query's `File.Contents(...)` path to your corresponding Parquet file.
3. Apply changes and refresh the model.
4. Compare unfiltered KPIs against [the baseline](metrics.md).

The model currently stores the original absolute Windows input paths. They must be updated on another machine. Selector tables are calculated model tables and require no separate input files.

Do not remove `definition.pbir`, `definition.pbism`, TMDL/report definitions or registered resources when packaging PBIP. `.pbi` folders hold local cache/state and are kept locally but excluded from Git; a fresh clone has no imported data until it is refreshed.
