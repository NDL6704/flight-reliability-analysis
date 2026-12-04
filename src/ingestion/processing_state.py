"""P1.06: single-writer locking, durable checkpoints, immutable versions/catalog."""
import hashlib
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq


def now():
    return datetime.now(timezone.utc).isoformat()


def atomic_json(path, value):
    """Readers see the previous or the new JSON, never a partially written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    try:
        with temporary.open('x', encoding='utf-8') as stream:
            json.dump(value, stream, indent=2, ensure_ascii=False)
            stream.flush()
            os.fsync(stream.fileno())
        for attempt in range(10):
            try:
                os.replace(temporary, path)
                return
            except PermissionError:
                if attempt == 9:
                    raise
                time.sleep(0.1 * (attempt + 1))
    finally:
        temporary.unlink(missing_ok=True)


class PipelineLock:
    """OS byte lock: automatically released if the owning process dies."""

    def __init__(self, processed_root):
        self.path = processed_root.parent / f'.{processed_root.name}.pipeline.lock'

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.stream = self.path.open('a+b')
        if self.path.stat().st_size == 0:
            self.stream.write(b'\0')
            self.stream.flush()
        self.stream.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(self.stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            self.stream.close()
            raise RuntimeError(f'Another pipeline writer holds {self.path}; retry after it exits') from error
        return self

    def __exit__(self, *exc):
        try:
            self.stream.seek(0)
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(self.stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.stream.fileno(), fcntl.LOCK_UN)
        finally:
            self.stream.close()
        # Never unlink this file: replacing a lock file could create two lock domains.


def fingerprint(source_sha256, contract, ingestion):
    payload = {'pipeline_version': 'p1.06.v1', 'source_sha256': source_sha256,
               'schema_contract': contract, 'ingestion': ingestion}
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


class ProcessingStore:
    """catalog.json is both the processing ledger and the atomic active-month pointer."""

    def __init__(self, root):
        self.root = root.resolve()
        self.path = self.root / 'catalog.json'

    def load(self):
        if not self.path.exists():
            return {'format_version': 1, 'months': {}, 'runs': {}}
        data = json.loads(self.path.read_text(encoding='utf-8'))
        if data['format_version'] != 1:
            raise ValueError('Unsupported processing catalog format')
        return data

    def save(self, data):
        atomic_json(self.path, data)

    def recover_interrupted(self):
        """Called only after acquiring the writer lock, including idempotent skips."""
        data = self.load()
        changed = False
        for previous in data['runs'].values():
            if previous['status'] in ('RUNNING', 'STAGED'):
                previous.update(status='INTERRUPTED', interrupted_at_utc=now())
                changed = True
        if changed:
            self.save(data)

    def begin(self, month, run_id, signature, source):
        data = self.load()
        # Caller holds the OS lock: no prior RUNNING entry can still own this target.
        for previous in data['runs'].values():
            if previous['status'] in ('RUNNING', 'STAGED'):
                previous.update(status='INTERRUPTED', interrupted_at_utc=now())
        data['runs'][run_id] = {'month': month, 'status': 'RUNNING', 'fingerprint': signature,
                               'source': source, 'started_at_utc': now(), 'checkpoint': None}
        self.save(data)

    def checkpoint(self, run_id, checkpoint):
        data = self.load()
        data['runs'][run_id]['checkpoint'] = checkpoint
        self.save(data)

    def failure(self, run_id, error):
        data = self.load()
        if run_id in data['runs'] and data['runs'][run_id]['status'] != 'COMPLETE':
            data['runs'][run_id].update(status='FAILED', error=error, failed_at_utc=now())
            self.save(data)

    def active_files(self, month):
        """Use these exact paths for analytics; never glob _versions or staging."""
        active = self.load()['months'].get(month)
        if not active:
            return []
        version = (self.root / active['version_dir']).resolve()
        if not version.is_relative_to(self.root / '_versions'):
            raise ValueError('Active version path escapes version storage')
        expected_names = [part['name'] for part in active['parts']]
        if sorted(p.name for p in version.glob('*.parquet')) != sorted(expected_names):
            raise ValueError('Active partition inventory changed')
        result = []
        for entry in active['parts']:
            path = (version / entry['name']).resolve()
            if not path.is_relative_to(version) or path.stat().st_size != entry['bytes']:
                raise ValueError('Active part path or size mismatch')
            with path.open('rb') as stream:
                actual = hashlib.file_digest(stream, 'sha256').hexdigest()
            if actual != entry['sha256'] or pq.ParquetFile(path).metadata.num_rows != entry['rows']:
                raise ValueError('Active part checksum or row count mismatch')
            result.append(path)
        if sum(part['rows'] for part in active['parts']) != active['counts']['written_rows']:
            raise ValueError('Active partition total row count mismatch')
        return result

    def publish(self, month, run_id, stage, staging_root, report, signature, schema, guard):
        if not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])', month) or not re.fullmatch(r'[A-Za-z0-9_-]+', run_id):
            raise ValueError('Invalid month/run ID')
        stage, staging_root = stage.resolve(), staging_root.resolve()
        target = (self.root / '_versions' / month / run_id).resolve()
        # Verify both absolute paths before a directory move on Windows.
        if not stage.is_relative_to(staging_root) or not target.is_relative_to(self.root / '_versions'):
            raise ValueError('Unsafe publication paths')
        if target.exists() or stage == staging_root or (stage / 'FAILED.json').exists():
            raise ValueError('Existing target or failed/invalid staging directory')
        if report['status'] != 'STAGED_NOT_PUBLISHED' or report['run_id'] != run_id or report['month'] != month:
            raise ValueError('Staged report identity mismatch')
        counts = report['counts']
        parts = sorted(stage.glob('*.parquet'))
        if [p.name for p in parts] != [f'part-{i:06}.parquet' for i in range(counts['parts'])] or not parts:
            raise ValueError('Staged inventory is missing or unexpected')
        inventory = []
        for part in parts:
            guard(force=True)
            with pq.ParquetFile(part) as footer:
                if not footer.schema_arrow.equals(schema, check_metadata=True):
                    raise ValueError('Staged Parquet schema mismatch')
                rows = footer.metadata.num_rows
            with part.open('rb') as stream:
                digest = hashlib.file_digest(stream, 'sha256').hexdigest()
            # Flush each completed part before making the catalog pointer visible.
            with part.open('r+b') as stream:
                os.fsync(stream.fileno())
            inventory.append({'name': part.name, 'bytes': part.stat().st_size,
                              'sha256': digest, 'rows': rows})
        if sum(p['rows'] for p in inventory) != counts['written_rows'] or counts['source_records'] != counts['written_rows']:
            raise ValueError('Staged total row count mismatch')
        atomic_json(stage / 'publication_receipt.json', {'run_id': run_id, 'fingerprint': signature,
                    'parts': inventory, 'counts': counts})
        target.parent.mkdir(parents=True, exist_ok=True)
        # Rename must be on the same filesystem; fail safely rather than copying partial data.
        if stage.stat().st_dev != target.parent.stat().st_dev:
            raise ValueError('Staging and version storage must share a filesystem')
        guard(force=True)
        for attempt in range(10):
            try:
                stage.rename(target)
                break
            except PermissionError:
                if attempt == 9:
                    raise
                time.sleep(0.1 * (attempt + 1))
        # Crash before this commit leaves an orphan version, not an active partition.
        data = self.load()
        previous = data['months'].get(month)
        data['months'][month] = {'run_id': run_id, 'fingerprint': signature,
                                'version_dir': target.relative_to(self.root).as_posix(),
                                'parts': inventory, 'counts': counts, 'published_at_utc': now()}
        data['runs'][run_id].update(status='COMPLETE', completed_at_utc=now(),
                                   version_dir=target.relative_to(self.root).as_posix(),
                                   replaces_run_id=previous['run_id'] if previous else None)
        self.save(data)  # One atomic commit for active pointer + run COMPLETE.
        return data['months'][month]
