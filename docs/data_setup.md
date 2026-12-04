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

The underlying source is the [2025 BTS Reporting Carrier On-Time Performance dataset](https://www.transtats.bts.gov/ONTIME/), covering all twelve months. This Power BI portfolio repository does not distribute the prepared Parquet files or the data-preparation pipeline. Downloading the raw BTS files alone is not sufficient to refresh the model: the five prepared tables must match the columns and types defined in the committed semantic model.

## Update source paths

1. Open `dashboard/Flight_Reliability_final.pbip`.
2. In Power Query, update each source-table query's `File.Contents(...)` path to your corresponding Parquet file.
3. Apply changes and refresh the model.
4. Compare unfiltered KPIs against [the baseline](metrics.md).

The model currently stores the original absolute Windows input paths. They must be updated on another machine. Selector tables are calculated model tables and require no separate input files.

Do not remove `definition.pbir`, `definition.pbism`, TMDL/report definitions or registered resources when packaging PBIP. `.pbi` folders hold local cache/state and are kept locally but excluded from Git; a fresh clone has no imported data until it is refreshed.
