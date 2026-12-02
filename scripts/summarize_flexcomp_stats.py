#!/usr/bin/env python3
"""Read FlexComp process snapshots and summarize one five-node benchmark case."""
import argparse
import concurrent.futures
import csv
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys

COUNTERS = (
    'metadata_merges_started', 'metadata_merges_completed', 'metadata_merges_failed',
    'consolidation_triggers', 'consolidation_triggered_tables',
    'consolidations_started', 'consolidations_completed', 'consolidations_failed',
    'sgl_tables_prepared', 'kv_entries_prepared', 'sgl_entries_prepared',
    'sgl_tables_acknowledged', 'kv_entries_acknowledged', 'sgl_entries_acknowledged',
    'mn_sgl_tables', 'mn_data_memcpy_calls', 'mn_data_bytes',
    'metadata_merges_inflight', 'consolidations_inflight', 'stats_log_errors',
)
COMPUTE_NODES = [6, 4, 3, 7]
MEMORY_NODE = 2
NODES = [MEMORY_NODE] + COMPUTE_NODES
LOGICAL_IDS = {MEMORY_NODE: 0, 6: 1, 4: 3, 3: 5, 7: 7}
SCOPE = 'process_cumulative_snapshot'
SSH = ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
       '-o', 'StrictHostKeyChecking=yes', '-o', 'UpdateHostKeys=no']


def counter_error(totals):
    if not isinstance(totals, dict):
        return 'totals is not an object'
    missing = [key for key in COUNTERS if key not in totals]
    if missing:
        return 'Missing counters: ' + ', '.join(missing)
    bad = [key for key in COUNTERS if type(totals[key]) is not int or totals[key] < 0]
    return 'Counters must be nonnegative integers: ' + ', '.join(bad) if bad else None


def read_process_stats(event_file):
    """Use the last valid complete totals snapshot; preserve parse failures."""
    path = Path(event_file)
    result = {'schema_version': 1, 'scope': SCOPE, 'source_file': str(path), 'status': 'missing',
              'totals': None, 'valid_events': 0, 'invalid_events': 0}
    last = None
    errors = []
    try:
        with path.open('r', encoding='utf-8', errors='replace') as source:
            for number, line in enumerate(source, 1):
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                    if not isinstance(event, dict):
                        raise ValueError('event is not an object')
                    if event.get('schema_version') != 1 or event.get('scope') != SCOPE:
                        raise ValueError('Unsupported schema_version or scope')
                    error = counter_error(event.get('totals'))
                    if error:
                        raise ValueError(error)
                    if not isinstance(event.get('event'), str):
                        raise ValueError('event name is missing')
                    if type(event.get('node_id')) is not int or type(event.get('pid')) is not int:
                        raise ValueError('node_id and pid must be integers')
                    if type(event.get('event_sequence')) is not int or event['event_sequence'] < 0:
                        raise ValueError('event_sequence must be a nonnegative integer')
                    if last and (event['node_id'], event['pid']) != (last['node_id'], last['pid']):
                        raise ValueError('multiple processes in a per-job event file')
                    last = event
                    result['last_valid_line'] = number
                    result['valid_events'] += 1
                except (ValueError, TypeError) as exc:
                    result['invalid_events'] += 1
                    if len(errors) < 10:
                        errors.append('line {}: {}'.format(number, exc))
    except FileNotFoundError:
        result['reason'] = 'Event file does not exist; program may not emit metrics'
        return result
    except OSError as exc:
        result.update(status='error', reason=str(exc))
        return result
    if last is None:
        result.update(status='error' if result['invalid_events'] else 'missing',
                      reason='No valid complete totals snapshot')
    else:
        result.update(status='partial' if result['invalid_events'] else 'ok',
                      node_id=last['node_id'], pid=last['pid'], last_event=last['event'],
                      event_sequence=last['event_sequence'],
                      totals={key: last['totals'][key] for key in COUNTERS})
        if last['totals']['stats_log_errors']:
            result.update(status='partial', reason='stats_log_errors is nonzero; event data may be missing')
    if errors:
        result['parse_errors'] = errors
    return result


def export_sgl_preprocess_csv(event_file, output_file):
    """Export planned preprocessing rows only; acknowledged work stays separate."""
    columns = ['node_id', 'consolidation_id', 'source_table', 'output_table',
               'kv_entries', 'sgl_entries', 'saved_memcpy_calls',
               'saved_memcpy_ratio', 'data_bytes']
    source_path, destination = Path(event_file), Path(output_file)
    temporary = destination.with_name(destination.name + '.tmp.' + str(os.getpid()))
    report = {'scope': 'planned_sgl_preprocess', 'status': 'ok', 'rows': 0,
              'duplicate_rows_skipped': 0, 'invalid_lines': 0}
    seen = set()
    try:
        with temporary.open('w', newline='', encoding='utf-8') as output:
            writer = csv.DictWriter(output, fieldnames=columns)
            writer.writeheader()
            try:
                source = source_path.open('r', encoding='utf-8', errors='replace')
            except FileNotFoundError:
                source = None
                report['status'] = 'missing'
            if source is not None:
                with source:
                    for line in source:
                        if not line.strip():
                            continue
                        try:
                            event = json.loads(line)
                            if not isinstance(event, dict):
                                raise ValueError('event is not an object')
                            if event.get('event') != 'sgl_preprocess':
                                continue
                            for key in columns:
                                if key == 'saved_memcpy_ratio':
                                    continue
                                if type(event.get(key)) is not int or event[key] < 0:
                                    raise ValueError('Invalid preprocessing field: ' + key)
                            identity = tuple(event[key] for key in
                                             ('node_id', 'consolidation_id', 'source_table', 'output_table')) + (event.get('pid'),)
                            if identity in seen:
                                report['duplicate_rows_skipped'] += 1
                                continue
                            row = {key: event[key] for key in columns if key != 'saved_memcpy_ratio'}
                            row['saved_memcpy_ratio'] = divide(event['saved_memcpy_calls'], event['kv_entries'])
                            writer.writerow(row)
                            seen.add(identity)
                            report['rows'] += 1
                        except (ValueError, TypeError):
                            report['invalid_lines'] += 1
        os.replace(str(temporary), str(destination))
    finally:
        if temporary.exists():
            temporary.unlink()
    if report['invalid_lines']:
        report['status'] = 'partial'
    return report


def normalize_node_stats(stats, node):
    if not isinstance(stats, dict):
        return {'status': 'missing' if stats is None else 'error', 'totals': None,
                'reason': 'No process snapshot returned' if stats is None else 'Process snapshot is not an object'}
    result = dict(stats)
    if result.get('status') not in ('ok', 'partial', 'missing', 'error'):
        result.update(status='error', reason='Missing or unknown snapshot status', totals=None)
    if result.get('totals') is not None:
        error = counter_error(result['totals'])
        if error:
            result.update(status='error', reason=error, totals=None)
        elif result.get('node_id') != LOGICAL_IDS[node]:
            result.update(status='error', reason='Unexpected logical node_id for skv-node' + str(node), totals=None)
        elif result['totals']['stats_log_errors']:
            result.update(status='partial', reason='stats_log_errors is nonzero; event data may be missing')
    elif result.get('status') == 'ok':
        result.update(status='error', reason='Snapshot marked ok without totals')
    result['physical_node'] = 'skv-node' + str(node)
    return result


def sum_counters(snapshots):
    if not snapshots:
        return None
    return {key: sum(snapshot['totals'][key] for snapshot in snapshots) for key in COUNTERS}


def divide(numerator, denominator):
    return numerator / denominator if denominator else None


def inflight(totals):
    if totals is None:
        return None
    return {name: totals[name + '_started'] - totals[name + '_completed'] - totals[name + '_failed']
            for name in ('metadata_merges', 'consolidations')}


def derived_metrics(totals):
    if totals is None:
        return None
    kv = totals['kv_entries_acknowledged']
    sgl = totals['sgl_entries_acknowledged']
    completed = totals['metadata_merges_completed']
    saved = kv - sgl
    return {'saved_memcpy_calls': saved,
            'saved_memcpy_ratio': divide(saved, kv),
            'kv_entries_per_memcpy': divide(kv, sgl),
            'consolidation_triggers_per_metadata_merge': divide(totals['consolidation_triggers'], completed),
            'consolidations_completed_per_metadata_merge': divide(totals['consolidations_completed'], completed)}


def aggregate_cluster_stats(raw_nodes, run=None, case=None):
    nodes = {node: normalize_node_stats(raw_nodes.get(node, raw_nodes.get(str(node))), node) for node in NODES}
    available = [nodes[node] for node in COMPUTE_NODES if nodes[node].get('totals') is not None]
    complete = all(nodes[node]['status'] == 'ok' for node in COMPUTE_NODES)
    available_totals = sum_counters(available)
    compute_totals = available_totals if complete else None
    mn = nodes[MEMORY_NODE]
    issues = []
    for node, snapshot in nodes.items():
        if snapshot['status'] != 'ok':
            issues.append({'node': node, 'status': snapshot['status'],
                           'reason': snapshot.get('reason', 'Some event lines failed validation')})
        for key, value in (inflight(snapshot.get('totals')) or {}).items():
            if value < 0:
                issues.append({'node': node, 'status': 'inconsistent', 'reason': key + ' has negative inflight'})
            if snapshot['totals'][key + '_inflight'] != value:
                issues.append({'node': node, 'status': 'inconsistent', 'reason': key + ' inflight differs from started - completed - failed'})
        totals = snapshot.get('totals')
        if totals and totals['sgl_entries_acknowledged'] > totals['kv_entries_acknowledged']:
            issues.append({'node': node, 'status': 'inconsistent', 'reason': 'Acknowledged SGL count exceeds KV count'})
    return {
        'schema_version': 1, 'scope': SCOPE, 'run': run, 'case': case,
        'metrics_status': 'complete' if not issues else 'incomplete',
        'compute_complete': complete,
        'memory_complete': mn['status'] == 'ok',
        'nodes': {str(node): dict(snapshot, inflight=inflight(snapshot.get('totals'))) for node, snapshot in nodes.items()},
        'compute_totals': compute_totals,
        'available_compute_totals': available_totals,
        'available_compute_nodes': [node for node in COMPUTE_NODES if nodes[node].get('totals') is not None],
        'memory_totals': mn['totals'] if mn['status'] == 'ok' else None,
        'available_memory_totals': mn.get('totals'),
        'compute_inflight': inflight(compute_totals),
        'available_compute_inflight': inflight(available_totals),
        'derived': derived_metrics(compute_totals),
        'issues': issues,
        'notes': [
            'Compute totals sum nodes 6, 4, 3, and 7 once each. Memory-node counters remain separate.',
            'Derived metrics use acknowledged KV/SGL counts. A zero denominator produces null.',
            'Snapshots are cumulative per process, not proof that all queued background work finished.',
            'Missing or malformed metrics do not change benchmark exit status; incomplete compute coverage leaves compute_totals and derived null.',
        ],
    }


def fetch_node_stats(node, root, run, case):
    path = root / 'runtime' / run / case / 'flexcomp-stats.json'
    code = ('import json,sys; from pathlib import Path; p=Path(sys.argv[1]); '
            'print(p.read_text() if p.exists() else json.dumps({"status":"missing","totals":None,'
            '"reason":"flexcomp-stats.json not found"}))')
    args = ['python3', '-c', code, str(path)]
    try:
        result = subprocess.run(SSH + ['skv-node' + str(node), shlex.join(args)],
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                universal_newlines=True, timeout=30)
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or 'SSH command failed')
        return json.loads(result.stdout)
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        return {'status': 'error', 'totals': None, 'reason': str(exc)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', required=True, help='Run ID under FlexComp/runtime')
    parser.add_argument('--case', required=True, help='Case directory name')
    parser.add_argument('--root', type=Path, default=Path('/home/kvgroup/zgh/FlexComp'))
    parser.add_argument('--output', type=Path, help='Also write JSON to this local output path')
    args = parser.parse_args()
    if not all(re.fullmatch(r'[A-Za-z0-9_-]+', value) for value in (args.run, args.case)):
        parser.error('run and case must be simple directory names')
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        results = dict(zip(NODES, executor.map(lambda node: fetch_node_stats(node, args.root, args.run, args.case), NODES)))
    output = aggregate_cluster_stats(results, args.run, args.case)
    text = json.dumps(output, indent=2, ensure_ascii=False) + '\n'
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text)
    sys.stdout.write(text)
    return 0 if output['metrics_status'] == 'complete' else 2


if __name__ == '__main__':
    sys.exit(main())
