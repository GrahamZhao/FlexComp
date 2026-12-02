#!/usr/bin/env python3
"""FlexComp's five-node launcher; Python standard library only.

Run on node7: ./test.sh --check | ./test.sh --smoke | ./test.sh
Stop on node7: ./kill_cluster.sh
Each node must contain this script and independently built binaries at ROOT.
"""
import argparse
import base64
import concurrent.futures
from contextlib import contextmanager
import fcntl
import itertools
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
import uuid

from summarize_flexcomp_stats import aggregate_cluster_stats, read_process_stats

ROOT = Path('/home/kvgroup/zgh/FlexComp')
BUILD = ROOT / 'build'
RUNTIME = ROOT / 'runtime'
SCRIPT = ROOT / 'scripts/flexcomp_stats_validation_cluster.py'
COMPUTES = [(6, 1), (4, 3), (3, 5), (7, 7)]
NODES = [1, 6, 4, 3, 7]
EXPECTED_CONFIG = [['10.0.0.66', '10.0.0.64', '10.0.0.63', '10.0.0.67'], ['10.0.0.61']]
SSH = ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
       '-o', 'StrictHostKeyChecking=yes', '-o', 'UpdateHostKeys=no']
SUCCESS = 'Benchmark Finished Successfully!'
STOP_REQUESTED = False


def write_json(path, value):
    path = Path(path)
    temp = path.with_name(path.name + '.tmp.' + str(os.getpid()))
    temp.write_text(json.dumps(value, indent=2) + '\n')
    os.replace(str(temp), str(path))


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def load_job_stats(job):
    path = job / 'flexcomp-stats.json'
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return {'status': 'missing', 'totals': None, 'reason': 'Process snapshot file not found'}
    except (OSError, ValueError) as exc:
        return {'status': 'error', 'totals': None, 'reason': str(exc)}


@contextmanager
def node_lock():
    """Serialize launch registration, worker startup, and stop tombstones."""
    RUNTIME.mkdir(parents=True, exist_ok=True)
    with (RUNTIME / 'launch-stop.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def identity(pid):
    try:
        proc = Path('/proc') / str(pid)
        fields = (proc / 'stat').read_text().rsplit(')', 1)[1].split()
        if fields[0] == 'Z':
            return None
        return {'pid': int(pid), 'starttime': fields[19],
                'exe': os.readlink(str(proc / 'exe')),
                'cmdline': (proc / 'cmdline').read_bytes().decode(errors='replace').split('\0')[:-1]}
    except (OSError, ValueError, IndexError):
        return None


def matches(record, kind='business'):
    if not record:
        return False
    actual = identity(record['pid'])
    if not actual or any(actual[k] != record[k] for k in ('pid', 'starttime', 'exe')):
        return False
    if kind == 'business':
        return actual['exe'] in [str(BUILD / 'Server'), str(BUILD / 'flexcomp_stats_probe')]
    return str(SCRIPT) in actual['cmdline'] and actual['cmdline'] == record['cmdline']


def terminate(record, kind='business', grace=5):
    if not matches(record, kind):
        return
    try:
        os.kill(record['pid'], signal.SIGTERM)
        deadline = time.monotonic() + grace
        while matches(record, kind) and time.monotonic() < deadline:
            time.sleep(0.1)
        if matches(record, kind):
            os.kill(record['pid'], signal.SIGKILL)
            deadline = time.monotonic() + 3
            while matches(record, kind) and time.monotonic() < deadline:
                time.sleep(0.1)
            if matches(record, kind):
                raise RuntimeError('PID {} did not stop after SIGKILL'.format(record['pid']))
    except ProcessLookupError:
        pass


def safe_run(run):
    if not re.fullmatch(r'[A-Za-z0-9_-]+', run):
        raise ValueError('Invalid run ID')
    path = RUNTIME / run
    if path.is_symlink() or path.parent.resolve() != RUNTIME.resolve():
        raise ValueError('Unsafe runtime directory')
    return path


def safe_job(run, case):
    if not re.fullmatch(r'[A-Za-z0-9_-]+', case):
        raise ValueError('Invalid case ID')
    path = safe_run(run) / case
    if path.is_symlink():
        raise ValueError('Unsafe case directory')
    return path


def listening(port=19843):
    for filename in ('/proc/net/tcp', '/proc/net/tcp6'):
        try:
            for line in Path(filename).read_text().splitlines()[1:]:
                columns = line.split()
                if columns[3] == '0A' and int(columns[1].split(':')[-1], 16) == port:
                    return True
        except FileNotFoundError:
            pass
    return False


def inspect_node(node):
    errors = []
    name = 'Server' if node == 1 else 'flexcomp_stats_probe'
    binary = BUILD / name
    for path in (ROOT, BUILD, SCRIPT, SCRIPT.with_name('summarize_flexcomp_stats.py'),
                 binary, ROOT / 'connection.conf'):
        if not path.exists():
            errors.append('Missing ' + str(path))
    if binary.exists():
        if binary.is_symlink() or binary.resolve().parent != BUILD.resolve():
            errors.append('Executable must belong to FlexComp/build')
        if not os.access(str(binary), os.X_OK):
            errors.append('Not executable: ' + str(binary))
        if shutil.which('ldd'):
            result = subprocess.run(['ldd', str(binary)], stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, universal_newlines=True)
            if 'not found' in result.stdout:
                errors.append('Missing dynamic library: ' + result.stdout.strip())
    if (ROOT / 'connection.conf').exists():
        expected = '\n'.join(' '.join(line) for line in EXPECTED_CONFIG)
        actual = (ROOT / 'connection.conf').read_bytes()
        if actual not in (expected.encode(), (expected + '\n').encode()):
            errors.append('connection.conf must contain CNs 66 64 63 67, then MN 61')
    if not shutil.which('numactl') and node == 1:
        errors.append('numactl is missing')
    if len(list(Path('/sys/class/infiniband').glob('*'))) < 2:
        errors.append('At least two RDMA devices are required by the current source (dev_list[1])')
    if node == 1 and listening():
        errors.append('TCP port 19843 is already listening; existing task was left untouched')
    for proc in Path('/proc').glob('[0-9]*'):
        proc_id = identity(int(proc.name))
        if proc_id and proc_id['exe'] in [str(BUILD / 'Server'), str(BUILD / 'flexcomp_stats_probe')]:
            errors.append('FlexComp business process already running: PID ' + proc.name)
    return {'node': node, 'hostname': socket.gethostname(), 'errors': errors}


def rpc(node, action, payload, timeout=35):
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode()
    args = ['python3', str(SCRIPT), '_node', action, encoded]
    command = args if node == 7 else SSH + ['skv-node' + str(node), shlex.join(args)]
    result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError('node{} {} failed: {}'.format(node, action, result.stderr.strip() or result.stdout.strip()))
    try:
        return json.loads(result.stdout)
    except ValueError as exc:
        raise RuntimeError('Invalid reply from node{}: {}'.format(node, result.stdout[-1000:])) from exc


def all_rpc(action, payload, nodes=NODES):
    output = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = {executor.submit(rpc, node, action, dict(payload, node=node)): node for node in nodes}
        for future in concurrent.futures.as_completed(futures):
            node = futures[future]
            try:
                output[node] = future.result()
            except Exception as exc:
                output[node] = {'error': str(exc)}
    return output


def check():
    results = all_rpc('check', {})
    failed = False
    for node in NODES:
        result = results[node]
        errors = result.get('errors', []) + ([result['error']] if 'error' in result else [])
        print('node{}: {}'.format(node, '; '.join(errors) if errors else 'OK'), flush=True)
        failed = failed or bool(errors)
    if failed:
        raise RuntimeError('Preflight failed; no benchmark was started')


def worker(payload):
    job = safe_job(payload['run'], payload['case'])
    role = payload['role']
    child = None
    lock = None
    result = {'returncode': None, 'success': False, 'role': role}
    stopping = [False]
    def on_signal(signum, frame):
        stopping[0] = True
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    write_json(job / 'worker.json', identity(os.getpid()))
    try:
        with (job / 'program.log').open('wb') as output:
            with node_lock():
                if stopping[0] or (job / 'STOP').exists() or (job.parent / 'STOP').exists():
                    raise InterruptedError('Job was stopped before business startup')
                lock = (RUNTIME / 'business.lock').open('a')
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                binary = BUILD / ('Server' if role == 'server' else 'flexcomp_stats_probe')
                if role == 'client':
                    entry = BUILD / 'entry.data'
                    if entry.is_symlink():
                        raise RuntimeError('Refusing to modify symlinked build/entry.data')
                    if entry.exists():
                        entry.rename(job / 'entry.data.before')
                tmp = job / 'tmp'
                tmp.mkdir()
                environment = dict(os.environ, TEST_TMPDIR=str(tmp),
                                   FLEXCOMP_STATS_FILE=str(job / 'flexcomp-events.jsonl'))
                command = [str(binary)] + [str(arg) for arg in payload['args']]
                if role == 'server':
                    command = ['numactl', '--physcpubind=' + payload['cpus']] + command
                child = subprocess.Popen(command, cwd=str(BUILD), env=environment,
                                         stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT)
                deadline = time.monotonic() + 5
                record = None
                while child.poll() is None and time.monotonic() < deadline:
                    candidate = identity(child.pid)
                    if candidate and candidate['exe'] == str(binary):
                        record = candidate
                        write_json(job / 'process.json', record)
                        break
                    time.sleep(0.02)
                if record is None and child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                    raise RuntimeError('Business executable did not start within five seconds')
            while child.poll() is None:
                if stopping[0]:
                    terminate(record)
                time.sleep(0.1)
            result['returncode'] = child.wait()
        if role == 'client':
            with (job / 'program.log').open('rb') as source:
                source.seek(max(0, source.seek(0, 2) - 1024 * 1024))
                result['success'] = result['returncode'] == 0 and SUCCESS.encode() in source.read()
        result['stopped'] = stopping[0]
    except Exception as exc:
        result['error'] = str(exc)
    finally:
        if child is not None and child.poll() is None:
            terminate(read_json(job / 'process.json'))
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                # This is our own unreaped Popen child, never a name-based lookup.
                child.kill()
                child.wait()
        result['finished_at'] = time.strftime('%Y-%m-%dT%H:%M:%S%z')
        # Metrics failure is reported separately from the benchmark's exit code.
        try:
            stats = read_process_stats(job / 'flexcomp-events.jsonl')
            write_json(job / 'flexcomp-stats.json', stats)
            result['metrics_status'] = stats['status']
        except Exception as exc:
            result['metrics_status'] = 'error'
            result['metrics_error'] = str(exc)
            print('Metrics extraction failed: ' + str(exc), file=sys.stderr, flush=True)
        write_json(job / 'exit.json', result)
        if lock:
            lock.close()


def node_action(action, payload):
    if action == 'check':
        return inspect_node(payload['node'])
    if action == 'launch':
        with node_lock():
            job = safe_job(payload['run'], payload['case'])
            if (job.parent / 'STOP').exists() or (job / 'STOP').exists():
                raise RuntimeError('Run or case has already been stopped')
            job.mkdir(parents=True, exist_ok=False)
            write_json(job / 'launch.json', payload)
            encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode()
            with (job / 'worker.log').open('wb') as output:
                child = subprocess.Popen(['python3', str(SCRIPT), '_worker', encoded],
                                         stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                                         start_new_session=True, cwd=str(ROOT), close_fds=True)
            try:
                deadline = time.monotonic() + 5
                while not (job / 'worker.json').exists() and time.monotonic() < deadline:
                    if child.poll() is not None:
                        raise RuntimeError('Worker failed before recording its identity: ' + (job / 'worker.log').read_text()[-1000:])
                    time.sleep(0.02)
                if not (job / 'worker.json').exists():
                    raise RuntimeError('Worker startup timed out')
            except BaseException:
                (job / 'STOP').touch()
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                raise
        return {'worker_pid': child.pid, 'job': str(job)}
    if action == 'status':
        job = safe_job(payload['run'], payload['case'])
        process = read_json(job / 'process.json')
        return {'exit': read_json(job / 'exit.json'), 'running': matches(process),
                'worker_running': matches(read_json(job / 'worker.json'), 'script'),
                'process': process, 'listening': listening() if payload['node'] == 1 else None}
    if action == 'stats':
        return load_job_stats(safe_job(payload['run'], payload['case']))
    if action == 'stop':
        stopped = []
        with node_lock():
            run = safe_run(payload['run'])
            run.mkdir(parents=True, exist_ok=True)
            if payload.get('case'):
                jobs = [safe_job(payload['run'], payload['case'])]
            else:
                (run / 'STOP').touch()
                jobs = [job for job in sorted(run.iterdir()) if job.is_dir() and not job.is_symlink()]
            records = []
            for job in jobs:
                job.mkdir(exist_ok=True)
                (job / 'STOP').touch()
                records.append((job.name, read_json(job / 'process.json'), read_json(job / 'worker.json')))
        for name, process, worker_record in records:
            terminate(process)
            terminate(worker_record, 'script')
            stopped.append(name)
        return {'stopped': stopped}
    raise ValueError('Unknown node action')


def integer(name, default, minimum=1):
    value = int(os.environ.get(name, str(default)))
    if value < minimum:
        raise ValueError('{} must be >= {}'.format(name, minimum))
    return value


def settings(smoke):
    threads = [int(x) for x in os.environ.get('THREADS', '1' if smoke else '10 20 40 60 80').split()]
    if not threads or min(threads) < 1 or max(threads) > 80:
        raise ValueError('THREADS must contain integers in 1..80 (MAX_THREAD_NUM)')
    workloads = os.environ.get('WORKLOADS', 'insert-only').split()
    distributions = os.environ.get('DISTRIBUTIONS', 'zipfian').split()
    if not workloads or not distributions:
        raise ValueError('WORKLOADS and DISTRIBUTIONS cannot be empty')
    for word in workloads + distributions:
        if not re.fullmatch('[A-Za-z0-9_-]+', word):
            raise ValueError('Invalid workload/distribution')
    cpus = os.environ.get('SERVER_CPUS', '0')
    if not re.fullmatch('[0-9,-]+', cpus):
        raise ValueError('SERVER_CPUS must be a CPU list')
    return {'threads': threads, 'workloads': workloads, 'distributions': distributions,
            'preload': integer('PRELOAD_OPS', 10000 if smoke else 100000000),
            'transactions': integer('TRAN_OPS', 10000 if smoke else 100000000),
            'coros': integer('COROS', 4), 'memory': integer('SERVER_MEMORY_GB', 8),
            'cpus': cpus, 'timeout': integer('TIMEOUT_SECONDS', 600 if smoke else 86400)}


def require_controller():
    if socket.gethostname().split('.')[0] != 'skv-node7':
        raise RuntimeError('Run this controller on skv-node7')
    if ROOT.resolve() != ROOT or SCRIPT.resolve() != SCRIPT:
        raise RuntimeError('FlexComp root and controller must not redirect through symlinks')


def cleanup(run, case=None):
    results = all_rpc('stop', {'run': run, 'case': case})
    errors = [result['error'] for result in results.values() if 'error' in result]
    for error in errors:
        print('Cleanup warning: ' + error, file=sys.stderr, flush=True)
    return not errors


def collect_case_stats(run, case):
    replies = all_rpc('stats', {'run': run, 'case': case})
    nodes = {node: ({'status': 'error', 'totals': None, 'reason': reply['error']}
                    if 'error' in reply and 'status' not in reply else reply)
             for node, reply in replies.items()}
    stats = aggregate_cluster_stats(nodes, run, case)
    write_json(safe_job(run, case) / 'flexcomp-cluster-stats.json', stats)
    print('{}: metrics {}'.format(case, stats['metrics_status']), flush=True)
    return stats


def interrupted():
    if STOP_REQUESTED:
        raise InterruptedError('Stop requested')


def run_case(run, case, config, thread, workload, distribution):
    interrupted()
    deadline = time.monotonic() + config['timeout']
    rpc(1, 'launch', {'run': run, 'case': case, 'role': 'server',
                     'args': [19843, config['memory'], 0], 'cpus': config['cpus']})
    startup_deadline = min(deadline, time.monotonic() + 180)
    while True:
        interrupted()
        status = rpc(1, 'status', {'run': run, 'case': case, 'node': 1})
        if status['exit'] is not None:
            raise RuntimeError('Memory server exited during startup: ' + str(status['exit']))
        if status['running'] and status['listening']:
            break
        if time.monotonic() >= startup_deadline:
            raise TimeoutError('Memory server startup timed out')
        time.sleep(1)
    for node, compute_id in COMPUTES:
        interrupted()
        # argv[8] is retained for compatibility; the current source ignores it.
        rpc(node, 'launch', {'run': run, 'case': case, 'role': 'client',
                            'args': [thread, config['coros'], workload, distribution,
                                     config['preload'], config['transactions'], compute_id, 400]})
    last_report = 0
    while True:
        interrupted()
        statuses = all_rpc('status', {'run': run, 'case': case})
        for node, status in statuses.items():
            if 'error' in status:
                raise RuntimeError(status['error'])
        server = statuses[1]
        if server['exit'] is not None or not server['running']:
            raise RuntimeError('Memory server exited before clients completed: ' + str(server['exit']))
        done = []
        for node, compute_id in COMPUTES:
            status = statuses[node]
            result = status['exit']
            if result is not None:
                if not result['success'] or result['returncode'] != 0:
                    raise RuntimeError('node{} benchmark failed: {}'.format(node, result))
                done.append(node)
            elif not status['worker_running'] and not status['running']:
                raise RuntimeError('node{} worker vanished without exit status'.format(node))
        if len(done) == len(COMPUTES):
            print(case + ': all four clients finished successfully', flush=True)
            return statuses
        if time.monotonic() >= deadline:
            raise TimeoutError(case + ': TIMEOUT_SECONDS reached')
        if time.monotonic() - last_report >= 30:
            print('{}: completed nodes {}; waiting for {}'.format(case, done,
                  [n for n, _ in COMPUTES if n not in done]), flush=True)
            last_report = time.monotonic()
        time.sleep(2)


def run_controller(args):
    global STOP_REQUESTED
    require_controller()
    config = settings(args.smoke)
    if args.check:
        check()
        print('Read-only check passed. Parameters: ' + json.dumps(config), flush=True)
        return 0
    RUNTIME.mkdir(parents=True, exist_ok=True)
    with (RUNTIME / 'controller.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError('A FlexComp controller already holds the lock')
        active = read_json(RUNTIME / 'active.json')
        if active:
            raise RuntimeError('An unfinished run exists; use ./kill_cluster.sh first: ' + active['run'])
        check()
        run = time.strftime('%Y%m%d-%H%M%S') + '-' + uuid.uuid4().hex[:8]
        run_dir = safe_run(run)
        run_dir.mkdir()
        write_json(run_dir / 'parameters.json', config)
        write_json(RUNTIME / 'active.json', {'run': run, 'controller': identity(os.getpid())})
        def on_signal(signum, frame):
            global STOP_REQUESTED
            STOP_REQUESTED = True
        signal.signal(signal.SIGINT, on_signal)
        signal.signal(signal.SIGTERM, on_signal)
        print('Run: {}\nLogs on every node: {}/runtime/{}/<case>/program.log'.format(run, ROOT, run), flush=True)
        summary = {'run': run, 'success': False, 'cases': []}
        try:
            for index, (distribution, workload, thread) in enumerate(itertools.product(
                    config['distributions'], config['workloads'], config['threads']), 1):
                case = '{:02d}-{}-{}-t{}'.format(index, distribution, workload, thread)
                print('Starting ' + case, flush=True)
                case_summary = {'case': case, 'success': False}
                summary['cases'].append(case_summary)
                try:
                    statuses = run_case(run, case, config, thread, workload, distribution)
                    case_summary.update(success=True,
                                        clients={str(n): statuses[n]['exit'] for n, _ in COMPUTES})
                except BaseException as exc:
                    case_summary['error'] = str(exc)
                    raise
                finally:
                    cleaned = cleanup(run, case)
                    case_summary['cleanup_complete'] = cleaned
                    try:
                        case_summary['stats'] = collect_case_stats(run, case)
                    except Exception as exc:
                        case_summary['stats'] = {'metrics_status': 'error', 'reason': str(exc)}
                        print('Metrics collection failed: ' + str(exc), file=sys.stderr, flush=True)
                if not cleaned:
                    raise RuntimeError('Cleanup incomplete; stopping before next case')
            summary['success'] = True
            return 0
        except BaseException as exc:
            summary['error'] = str(exc)
            raise
        finally:
            cleaned = cleanup(run)
            summary['cleanup_complete'] = cleaned
            if not cleaned:
                summary['success'] = False
            write_json(run_dir / 'summary.json', summary)
            if cleaned:
                (RUNTIME / 'active.json').unlink(missing_ok=True)
            print('Run summary: ' + str(run_dir / 'summary.json'), flush=True)
            if not cleaned:
                raise RuntimeError('Cleanup incomplete; retry ./kill_cluster.sh')


def stop_controller():
    require_controller()
    active = read_json(RUNTIME / 'active.json')
    if not active:
        print('No recorded FlexComp run to stop')
        return 0
    record = active['controller']
    if matches(record, 'script'):
        os.kill(record['pid'], signal.SIGTERM)
        deadline = time.monotonic() + 45
        while matches(record, 'script') and time.monotonic() < deadline:
            time.sleep(0.25)
        if matches(record, 'script'):
            terminate(record, 'script', grace=1)
    cleaned = cleanup(active['run'])
    if cleaned:
        current = read_json(RUNTIME / 'active.json')
        if current and current['run'] == active['run']:
            (RUNTIME / 'active.json').unlink(missing_ok=True)
    print('Stopped FlexComp run ' + active['run'] if cleaned else 'Some nodes could not be stopped; retry kill_cluster.sh')
    return 0 if cleaned else 1


def main():
    if len(sys.argv) >= 3 and sys.argv[1] == '_worker':
        worker(json.loads(base64.urlsafe_b64decode(sys.argv[2]).decode()))
        return 0
    if len(sys.argv) >= 4 and sys.argv[1] == '_node':
        payload = json.loads(base64.urlsafe_b64decode(sys.argv[3]).decode())
        print(json.dumps(node_action(sys.argv[2], payload)))
        return 0
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('command', choices=['run', 'stop'])
    parser.add_argument('--check', action='store_true', help='Read-only check of all five nodes')
    parser.add_argument('--smoke', action='store_true', help='Defaults: 1 thread, 10000 operations, 8 GiB server pre-registration batch')
    args = parser.parse_args()
    return run_controller(args) if args.command == 'run' else stop_controller()


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (Exception, KeyboardInterrupt) as exc:
        print('ERROR: ' + str(exc), file=sys.stderr, flush=True)
        sys.exit(130 if isinstance(exc, (InterruptedError, KeyboardInterrupt)) else 1)
