#!/usr/bin/env python3
"""Stream per-worker RUN scan records into a CSV and an auditable summary.

CSV identity is (node_id, worker_id, scan_id); scan_id may be local to a worker.
Every RUN worker must create its own file (including a header for zero scans).
RDMA counts describe reads posted by that scan, not bytes returned to the user.
No missing or invalid records are substituted with zero-valued measurements.
Schema 3 (42 columns including Value) is mandatory by default; old schemas require explicit opt-in.
Zero SST/layout counts are legitimate when a scan samples a memory-only layout;
layout_samples=seek_child_samples=1 distinguishes measured zero from missing data.
"""
import argparse
import csv
import json
from pathlib import Path
import re
import sqlite3
import tempfile


FIELDS = ['node_id', 'worker_id', 'scan_id', 'requested_entries', 'returned_entries',
          'scan_ok', 'rdma_read_ops', 'rdma_read_bytes', 'rdma_read_min_bytes',
          'rdma_read_max_bytes', 'rdma_read_completed_ops', 'rdma_read_completed_bytes',
          'rdma_read_unpolled_ops', 'rdma_read_errors']
BASE_SUM_FIELDS = ['requested_entries', 'returned_entries', 'rdma_read_ops', 'rdma_read_bytes',
              'rdma_read_completed_ops', 'rdma_read_completed_bytes',
              'rdma_read_unpolled_ops', 'rdma_read_errors']

PHASES_V2 = ('seek', 'next', 'table_open', 'other')
PHASES = ('seek', 'next', 'value', 'table_open', 'other')
PHASE_METRICS = ('ops', 'bytes', 'completed_ops', 'completed_bytes')
PHASE_FIELDS = [phase + '_rdma_read_' + metric for phase in PHASES for metric in PHASE_METRICS]
LAYOUT_FIELDS = ['l0_files', 'logical_runs', 'root_child_count', 'sst_child_count',
                 'effective_child_count', 'effective_sst_child_count']
SAMPLE_FIELDS = ['layout_samples', 'seek_child_samples']
FIELDS_V2 = FIELDS + [p + '_rdma_read_' + m for p in PHASES_V2 for m in PHASE_METRICS] + LAYOUT_FIELDS + SAMPLE_FIELDS
FIELDS_V3 = FIELDS + PHASE_FIELDS + LAYOUT_FIELDS + SAMPLE_FIELDS
LAYOUT_SUM_FIELDS = ['sum_' + key for key in LAYOUT_FIELDS]
SUM_FIELDS = BASE_SUM_FIELDS + PHASE_FIELDS + LAYOUT_SUM_FIELDS + SAMPLE_FIELDS


def phases_for_schema(schema_version):
    if schema_version not in (1, 2, 3):
        raise ValueError('Only explicit schemas 1, 2 and 3 are supported')
    return PHASES if schema_version == 3 else (PHASES_V2 if schema_version == 2 else ())


def phase_fields_for_schema(schema_version):
    return [phase + '_rdma_read_' + metric for phase in phases_for_schema(schema_version) for metric in PHASE_METRICS]


def fields_for_schema(schema_version):
    phases_for_schema(schema_version)
    return {1: FIELDS, 2: FIELDS_V2, 3: FIELDS_V3}[schema_version]


def sums_for_schema(schema_version):
    return BASE_SUM_FIELDS + (phase_fields_for_schema(schema_version) + LAYOUT_SUM_FIELDS + SAMPLE_FIELDS if schema_version >= 2 else [])

COUNT_FIELDS = ['scans', 'successful_scans', 'failed_scans', 'zero_read_scans']
MIN_FIELDS = ['rdma_read_min_bytes', 'scan_read_ops_min', 'scan_read_bytes_min']
MAX_FIELDS = ['rdma_read_max_bytes', 'scan_read_ops_max', 'scan_read_bytes_max']
FILE_PATTERN = re.compile(r'scan-thread-(\d+)\.csv\Z')


def empty_totals(schema_version=3):
    return dict({key: 0 for key in sums_for_schema(schema_version) + COUNT_FIELDS},
                **{key: None for key in MIN_FIELDS + MAX_FIELDS})


def extremum(totals, key, value, function):
    totals[key] = value if totals[key] is None else function(totals[key], value)


def add_record(totals, row, schema_version=3):
    totals['scans'] += 1
    totals['successful_scans' if row['scan_ok'] else 'failed_scans'] += 1
    totals['zero_read_scans'] += row['rdma_read_ops'] == 0
    for key in BASE_SUM_FIELDS:
        totals[key] += row[key]
    if schema_version >= 2:
        for key in phase_fields_for_schema(schema_version) + SAMPLE_FIELDS:
            totals[key] += row[key]
        for key in LAYOUT_FIELDS:
            totals['sum_' + key] += row[key]
    for key, value, function in (
            ('scan_read_ops_min', row['rdma_read_ops'], min),
            ('scan_read_ops_max', row['rdma_read_ops'], max),
            ('scan_read_bytes_min', row['rdma_read_bytes'], min),
            ('scan_read_bytes_max', row['rdma_read_bytes'], max)):
        extremum(totals, key, value, function)
    if row['rdma_read_ops']:
        extremum(totals, 'rdma_read_min_bytes', row['rdma_read_min_bytes'], min)
        extremum(totals, 'rdma_read_max_bytes', row['rdma_read_max_bytes'], max)


def derived(totals):
    scans, reads = totals['scans'], totals['rdma_read_ops']
    result = {
        'rdma_reads_per_scan': totals['rdma_read_ops'] / scans if scans else None,
        'rdma_read_bytes_per_scan': totals['rdma_read_bytes'] / scans if scans else None,
        'rdma_bytes_per_read': totals['rdma_read_bytes'] / reads if reads else None,
        'zero_read_scan_ratio': totals['zero_read_scans'] / scans if scans else None,
    }
    observed_phases = PHASES if 'value_rdma_read_ops' in totals else PHASES_V2
    if all(phase + '_rdma_read_ops' in totals for phase in observed_phases):
        result['phases'] = {phase: {metric + '_per_scan': totals[phase + '_rdma_read_' + metric] / scans if scans else None
                                    for metric in PHASE_METRICS} for phase in observed_phases}
        result['layout_means_per_scan'] = {key: totals['sum_' + key] / scans if scans else None for key in LAYOUT_FIELDS}
    return result


def validate_record(raw, worker_id, node_id, schema_version=3):
    fields = fields_for_schema(schema_version)
    if len(raw) != len(fields):
        raise ValueError('wrong column count')
    if any(not re.fullmatch(r'[0-9]+', value) for value in raw):
        raise ValueError('fields must be nonnegative decimal integers')
    row = dict(zip(fields, map(int, raw)))
    if row['worker_id'] != worker_id:
        raise ValueError('worker_id does not match file name')
    if node_id is not None and row['node_id'] != node_id:
        raise ValueError('node_id does not match launch configuration')
    if row['scan_ok'] not in (0, 1):
        raise ValueError('scan_ok must be 0 or 1')
    if row['returned_entries'] > row['requested_entries']:
        raise ValueError('returned_entries exceeds requested_entries')
    if row['rdma_read_completed_ops'] + row['rdma_read_unpolled_ops'] > row['rdma_read_ops']:
        raise ValueError('completed + unpolled read count exceeds posted read count')
    if row['rdma_read_completed_bytes'] > row['rdma_read_bytes']:
        raise ValueError('completed read bytes exceed posted read bytes')
    if row['rdma_read_ops'] == 0:
        if any(row[key] for key in ('rdma_read_bytes', 'rdma_read_min_bytes', 'rdma_read_max_bytes')):
            raise ValueError('zero reads have nonzero read byte fields')
    elif not (0 < row['rdma_read_min_bytes'] <= row['rdma_read_max_bytes'] <= row['rdma_read_bytes']):
        raise ValueError('invalid individual read size bounds')
    if row['scan_id'] < 1:
        raise ValueError('scan_id must start at 1')
    if schema_version >= 2:
        for metric in PHASE_METRICS:
            if sum(row[phase + '_rdma_read_' + metric] for phase in phases_for_schema(schema_version)) != row['rdma_read_' + metric]:
                raise ValueError('phase sum differs from total: ' + metric)
        for phase in phases_for_schema(schema_version):
            prefix = phase + '_rdma_read_'
            if row[prefix + 'ops'] != row[prefix + 'completed_ops'] or row[prefix + 'bytes'] != row[prefix + 'completed_bytes']:
                raise ValueError('phase posted/completed mismatch: ' + phase)
            if (row[prefix + 'ops'] == 0) != (row[prefix + 'bytes'] == 0):
                raise ValueError('phase zero ops/bytes mismatch: ' + phase)
        if row['layout_samples'] != 1 or row['seek_child_samples'] != 1:
            raise ValueError('exactly one layout and Seek-child sample required per scan')
        root, sst, effective, effective_sst = (row[key] for key in
            ('root_child_count', 'sst_child_count', 'effective_child_count', 'effective_sst_child_count'))
        if not (effective_sst <= sst <= root and effective_sst <= effective <= root):
            raise ValueError('inconsistent child-count bounds')
        if sst < row['logical_runs']:
            raise ValueError('sst_child_count smaller than logical_runs')
    return row


def summarize_scan_files(directory, merged_csv, node_id=None, expected_scans=None,
                         expected_workers=None, process_completed=None, required_schema=3):
    """Read rows incrementally; a disk-backed identity index detects duplicates."""
    directory, merged_csv = Path(directory), Path(merged_csv)
    fields = fields_for_schema(required_schema)
    totals = empty_totals(required_schema)
    problems, files, seen_workers = [], [], set()
    invalid_rows = duplicate_rows = raw_rows = 0
    counts = {}
    def problem(message):
        # Bound diagnostic memory for a badly damaged file; all counts are retained.
        if len(problems) < 50:
            problems.append(message)
    if not directory.is_dir():
        problem('scan record directory missing')
    paths = sorted(directory.glob('scan-thread-*.csv')) if directory.is_dir() else []
    if not paths:
        problem('no scan worker files found')
    merged_csv.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='scan-index-', dir=str(merged_csv.parent)) as temporary:
        database = sqlite3.connect(str(Path(temporary) / 'seen.sqlite'))
        database.execute('PRAGMA journal_mode=OFF')
        database.execute('PRAGMA synchronous=OFF')
        database.execute('CREATE TABLE seen (node TEXT, worker TEXT, scan TEXT, PRIMARY KEY(node, worker, scan)) WITHOUT ROWID')
        with merged_csv.open('w', newline='') as output:
            writer = csv.writer(output)
            writer.writerow(fields)
            for path in paths:
                match = FILE_PATTERN.fullmatch(path.name)
                if not match:
                    problem('invalid worker file name: ' + path.name)
                    continue
                worker_id = int(match.group(1))
                if worker_id in seen_workers:
                    problem('duplicate worker file identity: ' + path.name)
                seen_workers.add(worker_id)
                file_info = {'file': path.name, 'worker_id': worker_id, 'rows': 0, 'valid_rows': 0}
                files.append(file_info)
                previous_scan_id = 0
                try:
                    with path.open(newline='') as source:
                        reader = csv.reader(source, strict=True)
                        if next(reader, None) != fields:
                            problem(path.name + ': invalid/missing header for required schema ' + str(required_schema))
                            file_info['invalid_header'] = True
                            continue
                        for raw in reader:
                            raw_rows += 1
                            file_info['rows'] += 1
                            try:
                                row = validate_record(raw, worker_id, node_id, required_schema)
                            except ValueError as exc:
                                invalid_rows += 1
                                problem('{}:{}: {}'.format(path.name, reader.line_num, exc))
                                continue
                            if row['scan_id'] != previous_scan_id + 1:
                                problem('{}:{}: nonconsecutive scan_id {} after {}'.format(
                                    path.name, reader.line_num, row['scan_id'], previous_scan_id))
                            previous_scan_id = row['scan_id']
                            identity = tuple(str(row[key]) for key in ('node_id', 'worker_id', 'scan_id'))
                            try:
                                database.execute('INSERT INTO seen VALUES (?, ?, ?)', identity)
                            except sqlite3.IntegrityError:
                                duplicate_rows += 1
                                problem('{}:{}: duplicate scan identity {}'.format(path.name, reader.line_num, identity))
                            # Preserve duplicate evidence; mark summary incomplete instead of silently deduplicating.
                            writer.writerow([row[key] for key in fields])
                            add_record(totals, row, required_schema)
                            file_info['valid_rows'] += 1
                            counts[worker_id] = counts.get(worker_id, 0) + 1
                except (OSError, UnicodeError, csv.Error) as exc:
                    problem('{}: {}'.format(path.name, exc))
                    file_info['read_error'] = str(exc)
        database.close()
    if expected_workers is not None:
        missing = sorted(set(range(expected_workers)) - seen_workers)
        unexpected = sorted(seen_workers - set(range(expected_workers)))
        if missing:
            problem('missing worker files: ' + str(missing))
        if unexpected:
            problem('unexpected worker files: ' + str(unexpected))
        if expected_scans is not None:
            for worker_id in sorted(seen_workers & set(range(expected_workers))):
                expected = expected_scans // expected_workers + (worker_id < expected_scans % expected_workers)
                if counts.get(worker_id, 0) != expected:
                    problem('worker {} scan count {} differs from expected {}'.format(
                        worker_id, counts.get(worker_id, 0), expected))
    else:
        missing, unexpected = None, None
    if expected_scans is not None and totals['scans'] != expected_scans:
        problem('scan count {} differs from expected {}'.format(totals['scans'], expected_scans))
    producer_summary = None
    try:
        producer_summary = json.loads((directory / 'run-summary.json').read_text())
        required = ['schema_version', 'node_id', 'workers', 'scans_started', 'scans_completed',
                    'rows_written', 'rdma_read_ops', 'rdma_read_bytes', 'rdma_read_completed_ops',
                    'rdma_read_completed_bytes', 'rdma_read_unpolled_ops', 'rdma_read_errors',
                    'failed_scans', 'zero_read_scans', 'log_errors']
        if required_schema >= 2:
            required += phase_fields_for_schema(required_schema) + LAYOUT_SUM_FIELDS + SAMPLE_FIELDS
        if not isinstance(producer_summary, dict) or any(
                type(producer_summary.get(key)) is not int or producer_summary[key] < 0
                for key in required):
            raise ValueError('required fields must be nonnegative integers')
        if producer_summary['schema_version'] != required_schema:
            problem('unsupported producer summary schema_version')
        if node_id is not None and producer_summary['node_id'] != node_id:
            problem('producer summary node_id differs from launch configuration')
        if producer_summary['workers'] != len(seen_workers):
            problem('producer summary workers differs from observed worker files')
        for key in ('scans_started', 'scans_completed', 'rows_written'):
            if producer_summary[key] != totals['scans']:
                problem('producer summary {}={} differs from CSV scans={}'.format(
                    key, producer_summary[key], totals['scans']))
        for key in ('rdma_read_ops', 'rdma_read_bytes', 'rdma_read_completed_ops',
                    'rdma_read_completed_bytes', 'rdma_read_unpolled_ops', 'rdma_read_errors',
                    'failed_scans', 'zero_read_scans') + tuple(phase_fields_for_schema(required_schema) + LAYOUT_SUM_FIELDS + SAMPLE_FIELDS if required_schema >= 2 else []):
            if producer_summary[key] != totals[key]:
                problem('producer summary {}={} differs from CSV {}'.format(
                    key, producer_summary[key], totals[key]))
        if producer_summary['log_errors']:
            problem('producer reported {} logging errors'.format(producer_summary['log_errors']))
    except (OSError, ValueError) as exc:
        problem('missing or invalid run-summary.json: ' + str(exc))
    if process_completed is False:
        problem('benchmark did not report successful completion')
    status = 'missing' if not paths else ('incomplete' if problems else 'complete')
    # Observed totals are explicitly partial when status is not complete.
    observed = totals if paths else None
    return {'schema_version': required_schema, 'status': status, 'node_id': node_id,
            'scope': 'RUN scans only', 'expected_scans': expected_scans,
            'expected_workers': expected_workers, 'process_completed': process_completed,
            'raw_rows': raw_rows, 'invalid_rows': invalid_rows, 'duplicate_scan_rows': duplicate_rows,
            'missing_workers': missing, 'unexpected_workers': unexpected,
            'worker_scan_counts': {str(key): counts.get(key, 0) for key in sorted(seen_workers)},
            'files': files, 'problems': problems, 'observed_totals': observed,
            'producer_summary': producer_summary,
            'totals': totals if status == 'complete' else None,
            'derived': derived(totals) if observed is not None else None,
            'merged_csv': str(merged_csv)}


def aggregate_scan_stats(nodes, run, case, expected_nodes, required_schema=3):
    available, problems = [], []
    for node in expected_nodes:
        stats = nodes.get(node, {'status': 'missing', 'reason': 'no node response'})
        if stats.get('schema_version') != required_schema:
            problems.append('node{}: required schema {} not present'.format(node, required_schema))
        if stats.get('status') != 'complete':
            problems.append('node{}: {}'.format(node, stats.get('status', 'missing')))
        observed = stats.get('observed_totals')
        required_fields = sums_for_schema(required_schema) + COUNT_FIELDS + MIN_FIELDS + MAX_FIELDS
        if observed is not None:
            if stats.get('schema_version') == required_schema and all(key in observed for key in required_fields):
                available.append(observed)
            else:
                problems.append('node{}: missing or incompatible observed totals'.format(node))
    totals = empty_totals(required_schema)
    for observed in available:
        for key in sums_for_schema(required_schema) + COUNT_FIELDS:
            totals[key] += observed[key]
        for fields, function in ((MIN_FIELDS, min), (MAX_FIELDS, max)):
            for key in fields:
                if observed[key] is not None:
                    extremum(totals, key, observed[key], function)
    status = 'complete' if not problems else ('incomplete' if available else 'missing')
    expected = [nodes.get(node, {}).get('expected_scans') for node in expected_nodes]
    return {'schema_version': required_schema, 'run': run, 'case': case, 'metrics_status': status,
            'scope': 'RUN scans on compute nodes only', 'expected_nodes': expected_nodes,
            'expected_scans': sum(expected) if all(value is not None for value in expected) else None,
            'nodes': {str(node): nodes.get(node, {'status': 'missing'}) for node in expected_nodes},
            'problems': problems, 'totals': totals if status == 'complete' else None,
            'observed_totals': totals if available else None,
            'derived': derived(totals) if available else None,
            'consolidation_metrics': {'status': 'disabled'}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--csv', type=Path, required=True)
    parser.add_argument('--json', type=Path, required=True)
    parser.add_argument('--node-id', type=int)
    parser.add_argument('--expected-scans', type=int)
    parser.add_argument('--expected-workers', type=int)
    parser.add_argument('--required-schema', type=int, choices=(1, 2, 3), default=3)
    args = parser.parse_args()
    stats = summarize_scan_files(args.directory, args.csv, args.node_id,
                                 args.expected_scans, args.expected_workers, required_schema=args.required_schema)
    args.json.write_text(json.dumps(stats, indent=2) + '\n')
    print(json.dumps(stats, indent=2))
    return 0 if stats['status'] == 'complete' else 1


if __name__ == '__main__':
    raise SystemExit(main())
