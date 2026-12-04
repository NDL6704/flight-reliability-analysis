"""Export the existing 2025 warehouse to local Parquet files for Power BI Import.

No aggregation or source mutation. Flight lineage stays in the warehouse;
all other existing fact columns and all dimension columns are retained.
"""
from pathlib import Path
import json
from datetime import datetime, timezone
import duckdb

ROOT = Path(__file__).resolve().parents[1]
DATABASE = ROOT / 'data/warehouse/flight_dw.duckdb'
OUTPUT = ROOT / 'data/powerbi/2025'


def signature(con, relation):
    return con.execute(f'''
        select count(*), min(flight_date_local), max(flight_date_local),
               count(*) filter (where is_cancelled = true),
               count(*) filter (where is_diverted = true),
               count(*) filter (where departure_kpi_eligible),
               count(*) filter (where arrival_kpi_eligible),
               count(*) filter (where departure_kpi_eligible and dep_delay_minutes_signed >= 15),
               count(*) filter (where arrival_kpi_eligible and arr_delay_minutes_signed >= 15)
        from {relation}
    ''').fetchone()


def main():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(DATABASE), read_only=True) as con:
        con.execute("set memory_limit='1GB'")
        con.execute('set threads=1')
        bounds = con.execute('select min(flight_year),max(flight_year) from main.fct_flight').fetchone()
        if bounds != (2025, 2025):
            raise RuntimeError(f'Unexpected scope: {bounds}')
        baseline = signature(con, 'main.fct_flight')
        result = {}
        for table in ['fct_flight', 'dim_date', 'dim_airline', 'dim_airport', 'dim_route']:
            columns = [r[0] for r in con.execute(f'describe main.{table}').fetchall()]
            if table == 'fct_flight':
                columns = [c for c in columns if not c.startswith('_')]
            projection = ', '.join('"'+c+'"' for c in columns)
            dest = OUTPUT / (table+'.parquet')
            temp = OUTPUT / (table+'.pending.parquet')
            con.execute(f"copy (select {projection} from main.{table}) to '{temp.as_posix()}' (format parquet, compression snappy)")
            count = con.execute(f"select count(*) from read_parquet('{temp.as_posix()}')").fetchone()[0]
            expected = con.execute(f'select count(*) from main.{table}').fetchone()[0]
            if count != expected:
                raise RuntimeError(f'Row count mismatch: {table}')
            if table == 'fct_flight' and signature(con, f"read_parquet('{temp.as_posix()}')") != baseline:
                raise RuntimeError('Fact baseline mismatch after export')
            temp.replace(dest)
            result[table] = {'file': dest.name, 'rows': count, 'columns': columns, 'bytes': dest.stat().st_size}
            print(f'{table}: {count:,} rows, {dest.stat().st_size / 1024**2:.1f} MiB', flush=True)
        payload = {'exported_at_utc': datetime.now(timezone.utc).isoformat(),
                   'source': str(DATABASE), 'scope': '2025 only', 'tables': result,
                   'fact_baseline_matches': True,
                   'note': 'Transport export, not analytical aggregation. Lineage columns remain in warehouse.'}
        (OUTPUT/'export_manifest.json').write_text(json.dumps(payload,ensure_ascii=False,indent=2),encoding='utf-8')


if __name__ == '__main__':
    main()
