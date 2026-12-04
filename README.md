# Flight Reliability Review — 2025

A **Power BI** project exploring flight delays, cancellations and diversions in the 2025 BTS Reporting Carrier On-Time Performance dataset.

The main analytical work is implemented directly in Power BI through a semantic model, DAX measures and interactive visuals. Python, DuckDB and dbt files support data preparation and quality checks. A separate Python notebook or SQL analysis is not required to read the report.

## Report pages

| Page | Focus |
|---|---|
| Reliability Overview | Overall delay/disruption rates, trends, scheduled departure hours, weekdays and delay mix |
| Airport & Airline Review | Flight-delay concentration, origin rates against the system benchmark, monthly gaps and severity |
| Route Review | Directed-route contributions, rates, severity and trends |
| Cancellation & Diversion | Separate timelines and a selector for exploring the two disruption types |

Horizontal bars compare delay rates for the ten origins/routes with the highest delayed-flight counts. This is an investigation view, not a ranking of airport or airline quality. Other entities remain available through filters and evidence tables.

## Data and definitions

- Source: [BTS Reporting Carrier On-Time Performance](https://www.transtats.bts.gov/ONTIME/).
- Coverage: January–December 2025; 7,001,619 reported flight records.
- Delay rates use their corresponding eligible departure/arrival denominators.
- Cancellation and diversion rates use all reported flight records as the denominator.
- P90 departure delay is measured among departure-eligible flights delayed by at least 15 minutes.

See [metric definitions](docs/metrics.md). These are descriptive comparisons; they do not establish causes or responsibility, adjust for operational mix, or demonstrate recurring multi-year seasonality.

## Open the report

1. Clone or download this repository.
2. Open `dashboard/Flight_Reliability_final.pbip` in a compatible Power BI Desktop version supporting PBIP, PBIR and TMDL.
3. Provide the five local Parquet inputs and update their source paths using [data setup](docs/data_setup.md).
4. Refresh the model.

**The `.pbip` file is only an entry point. Its sibling `.Report` and `.SemanticModel` folders are required.** Imported data/cache is excluded from Git, so a fresh clone needs source data before it can display populated visuals.

## Repository contents

| Location | Purpose |
|---|---|
| `dashboard/Flight_Reliability_final.pbip` | Power BI project entry point |
| `dashboard/Flight_Reliability_final.Report/` | Report pages, native visuals and bookmarks |
| `dashboard/Flight_Reliability_final.SemanticModel/` | Tables, relationships, Power Query and DAX definitions |
| `docs/metrics.md`, `docs/data_setup.md` | Definitions, limitations and data setup |
| `docs/schema/`, `config/` | Source-field contract and preparation configuration |
| `src/`, `scripts/`, `dbt/flight_dw/`, `tests/` | Data-preparation and quality-check code |
| `requirements.in`, `requirements.txt` | Preparation environment dependencies |

Raw data, generated datasets, warehouse files, Power BI caches, PBIX backups, personal notes and historical exploratory outputs are retained locally and ignored by Git. Historical drafts are not presented as the public report's analysis workflow.

## Single-file distribution

PBIP is the version-controlled source format. To create a single-file copy, open the latest project in Power BI Desktop and choose **File → Save As → Power BI file (.pbix)**. Renaming the extension does not convert the project.

Large PBIX files should be distributed separately, such as through a GitHub Release asset. No published Fabric report or downloadable PBIX release is provided here yet.
