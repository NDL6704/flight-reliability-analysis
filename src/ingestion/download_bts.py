"""Download the fixed BTS snapshot sequentially, with bounded memory and retries."""
import argparse
import csv
import hashlib
import io
import json
import shutil
import subprocess
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'data' / 'raw' / 'bts'
PERIODS = [f'2025-{m:02}' for m in range(1, 13)]


def now():
    return datetime.now(timezone.utc).isoformat()


def save(manifest):
    temporary = OUT / 'manifest.json.tmp'
    temporary.write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    # Windows indexers/antivirus can briefly hold the destination open.
    for attempt in range(10):
        try:
            temporary.replace(OUT / 'manifest.json')
            return
        except PermissionError:
            if attempt == 9:
                raise
            time.sleep(0.2 * (attempt + 1))


def inspect(path):
    with zipfile.ZipFile(path) as archive:
        bad = archive.testzip()  # Streaming decompression; no CSV extracted to disk.
        if bad:
            raise ValueError(f'CRC failed: {bad}')
        members = [x for x in archive.infolist() if x.filename.lower().endswith('.csv')]
        if len(members) != 1:
            raise ValueError('Expected exactly one CSV')
        member = members[0]
        with archive.open(member) as source:
            header = next(csv.reader(io.TextIOWrapper(source, encoding='utf-8-sig')))
        required = {'FlightDate', 'OriginAirportID', 'DestAirportID', 'Cancelled', 'Diverted', 'DepDel15'}
        if not required.issubset(header):
            raise ValueError(f'Missing columns: {required - set(header)}')
    with path.open('rb') as source:
        digest = hashlib.file_digest(source, 'sha256').hexdigest()
    return dict(sha256=digest, archive_bytes=path.stat().st_size,
                csv_member=member.filename, csv_uncompressed_bytes=member.file_size,
                columns=len([x for x in header if x]), crc_valid=True,
                row_count=None, row_count_status='pending profiling', validated_at_utc=now())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--limit', type=int, default=len(PERIODS))
    args = parser.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    target = OUT / 'manifest.json'
    manifest = json.loads(target.read_text(encoding='utf-8')) if target.exists() else {
        'source': 'BTS Reporting Carrier On-Time Performance', 'snapshot_start': '2025-01',
        'snapshot_end': '2025-12', 'expected_archives': 12, 'files': {}}
    for period in PERIODS:
        year, month = map(int, period.split('-'))
        name = f'On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip'
        manifest['files'].setdefault(period, {'filename': name, 'url': 'https://transtats.bts.gov/PREZIP/' + name, 'status': 'pending'})
        if manifest['files'][period]['status'] != 'validated':
            manifest['files'][period]['url'] = 'https://transtats.bts.gov/PREZIP/' + name
    save(manifest)
    failed = []
    for index, period in enumerate(PERIODS[:args.limit], 1):
        entry = manifest['files'][period]
        path = OUT / entry['filename']
        partial = path.with_suffix('.zip.partial')
        for attempt in range(1, 4):
            try:
                if not path.exists():
                    if shutil.disk_usage(OUT).free < 2 * 1024**3:
                        raise OSError('Less than 2 GiB free: stopping downloads')
                    entry.update(status='downloading', attempt=attempt)
                    save(manifest)
                    print(f'[{index}/12] {period}: downloading, attempt {attempt}', flush=True)
                    subprocess.run(['curl.exe', '--fail', '--location', '--silent', '--show-error',
                                    '--connect-timeout', '30', '--max-time', '300',
                                    '--output', str(partial), entry['url']], check=True)
                    details = inspect(partial)
                    partial.replace(path)
                    entry['downloaded_at_utc'] = now()
                else:
                    details = inspect(path)
                    entry.setdefault('downloaded_at_utc', None)
                entry.update(details, status='validated')
                entry.pop('error', None)
                save(manifest)
                print(f'[{index}/12] {period}: validated {entry["archive_bytes"] / 1e6:.1f} MB', flush=True)
                break
            except Exception as error:
                entry.update(status='failed', error=f'{type(error).__name__}: {error}')
                save(manifest)
                print(f'{period}: {entry["error"]}', flush=True)
                if isinstance(error, OSError) and 'Less than' in str(error):
                    raise
                if attempt == 3:
                    failed.append(period)
                else:
                    time.sleep(attempt * 3)
    print(f'Finished: {sum(e["status"] == "validated" for e in manifest["files"].values())}/12 validated; failures: {failed}', flush=True)
    if failed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
