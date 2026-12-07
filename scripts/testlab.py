#!/usr/bin/env python3
"""Run the fixed integration suite in disposable resources, never in the demo.

The Dashboard starts this command with an opaque job ID. No browser input is
used as a shell command, path, port, image, or test selector.
"""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parent.parent
LAB = ROOT / '.testlab'
FILES = {
    'T1': 'T1-chia-tai.txt', 'T2': 'T2-worker-chet.txt',
    'T3': 'T3-sai-hop-dong.txt', 'T4': 'T4-pubsub.txt',
    'T5': 'T5-subscriber-tam-tat.txt', 'T6': 'T6-them-subscriber.txt',
    'T7': 'T7-T8-ben-vung.txt', 'T8': 'T7-T8-ben-vung.txt',
    'T9': 'T9-mo-rong.txt', 'T10': 'T10-theo-dang-ky.txt',
    'T11a': 'T11a-xu-ly-lap-khong-idempotent.txt',
    'T11b': 'T11b-xu-ly-lap-idempotent.txt',
    'T12': 'T12-tu-ket-noi-lai.txt', 'T13': 'T13-outbox.txt',
}


def source_revision(source: Path) -> str:
    """Source ZIPs have no .git; the submission includes a commit marker."""
    if (source / '.git').exists():
        try:
            revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=source,
                                               text=True, stderr=subprocess.DEVNULL, timeout=5).strip()
            if re.fullmatch(r'[a-f0-9]{40,64}', revision):
                return revision
        except (OSError, subprocess.SubprocessError):
            pass
    try:
        revision = (source / 'SOURCE_COMMIT').read_text().strip()
        if re.fullmatch(r'[a-f0-9]{40,64}', revision):
            return revision
    except OSError:
        pass
    return 'source-archive'


def select_case(script: str, selected: str) -> str:
    """Reuse real E2E cases, with only the setup needed by the selected case."""
    if selected == 'all':
        return script
    if selected not in FILES:
        raise ValueError('Unknown test case')
    markers = list(re.finditer(r'^title "([^"\n]+)"', script, re.M))
    blocks = {}
    first = None
    for i, marker in enumerate(markers):
        match = re.match(r'(T\d+[ab]?)\b', marker[1])
        if match:
            first = marker.start() if first is None else first
            blocks[match[1]] = script[marker.start():markers[i+1].start() if i+1 < len(markers) else len(script)]
    if set(blocks) != set(FILES) - {'T8'}:
        raise ValueError('E2E sections changed; review selected-case adapter')
    header = script[:first]
    helper = script[script.index('idem_case() {'):script.index('title "T11a')]
    if selected in ('T11a', 'T11b'):
        body = helper + blocks[selected]
    elif selected in ('T5', 'T6', 'T10'):
        # T6 needs a successful publication BEFORE Audit's queue exists.
        body = blocks['T4'] + '\nprev=$run\n'
        if selected == 'T5':
            body += blocks['T5']
        else:
            body += blocks['T6']
            if selected == 'T10':
                body += blocks['T10']
    elif selected == 'T8':
        body = blocks['T7']  # T7 supplies the five pending messages.
    elif selected == 'T7':
        body = blocks['T7'].split('\nrestart_broker\n')[0]
        body += '\nresult T7 "$( [ "$before" = "5" ] && echo 0 || echo 1 )" "Gửi khi chưa có worker: 5 tin chờ trong queue"\n'
    else:
        body = blocks[selected]
    return header + body + '\nprintf "%s\\n" "${RESULTS[@]}" | tee "$EVID/summary.txt"\n'


def prepare(source: Path, sandbox: Path, job: str, selected: str = 'all'):
    """Copy only test inputs; reject changed harness assumptions before running."""
    for name in ('scripts', 'rabbitmq', 'data'):
        shutil.copytree(source / name, sandbox / name)
    for name in ('go.mod', 'docker-compose.yml'):
        shutil.copy2(source / name, sandbox / name)
    shutil.copytree(source / 'bin', sandbox / 'bin')
    script = (sandbox / 'scripts/e2e.sh').read_text()
    if script.count('if pm2_online; then') != 1 or script.count('RABBIT=nmtht-rabbitmq') != 1:
        raise ValueError('Harness changed; isolation adapter must be reviewed')
    script = script.replace('if pm2_online; then', 'if false; then')
    script = script.replace('RABBIT=nmtht-rabbitmq', 'RABBIT=thht27-testlab-' + job)
    script = script.replace('ACAD=127.0.0.1:18199', 'ACAD=127.0.0.1:28199')
    script = script.replace('command -v go >/dev/null 2>&1 && HAVE_GO=1', '# Use reviewed release binaries; unit tests run in CI')
    # The suite's trap must also run on a job timeout/dashboard shutdown.
    script = script.replace('trap cleanup EXIT', "trap cleanup EXIT\ntrap 'exit 143' TERM INT")
    # Preserve the real addition proof without copying the repository or secrets.
    script = script.replace('audit_commit=$(git log --diff-filter=A --format=%h -1 -- cmd/audit-sub 2>/dev/null)', 'audit_commit=')
    script = script.replace('[ -n "$audit_commit" ] && git show --stat --format=\'%h %s\' "$audit_commit"', 'echo "Publisher SHA256 before: $PUBLISHER_SHA256"; sha256sum bin/academic')
    script = select_case(script, selected)
    (sandbox / 'scripts/e2e.sh').write_text(script)
    compose = (sandbox / 'docker-compose.yml').read_text().replace('nmtht-rabbitmq', 'thht27-testlab-' + job)
    compose = compose.replace('restart: unless-stopped', 'restart: "no"\n    mem_limit: 512m\n    cpus: 1.0\n    pids_limit: 256')
    compose = compose.replace('RABBITMQ_DEFAULT_USER:', 'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS: "+S 2:2 +A 2"\n      RABBITMQ_DEFAULT_USER:')
    (sandbox / 'docker-compose.yml').write_text(compose)
    # Whitelist the child environment: never inherit production DBs/AMQP/.env.
    env = {k: os.environ[k] for k in ('PATH', 'HOME', 'LANG', 'LC_ALL', 'DOCKER_HOST') if k in os.environ}
    env.update(COMPOSE_PROJECT_NAME='thht27-testlab-' + job,
               RABBITMQ_USER='lab', RABBITMQ_PASS='lab', AMQP_PORT='25673', MGMT_PORT='25674',
               AMQP_URL='amqp://lab:lab@127.0.0.1:25673/',
               MGMT_URL='http://127.0.0.1:25674', MGMT_USER='lab', MGMT_PASS='lab',
               LOG_DIR=str(sandbox / 'logs'), FINANCE_DB=str(sandbox / 'state/finance.db'),
               ACADEMIC_DB=str(sandbox / 'state/academic.db'),
               PUBLISHER_SHA256=hashlib.sha256((sandbox / 'bin/academic').read_bytes()).hexdigest())
    return env


def main():
    job = sys.argv[1] if len(sys.argv) in (2, 3) else ''
    selected = sys.argv[2] if len(sys.argv) == 3 else 'all'
    if not re.fullmatch(r'[a-f0-9]{16}', job):
        raise SystemExit('Expected generated job ID')
    if selected != 'all' and selected not in FILES:
        raise SystemExit('Unknown test case')
    requested = list(FILES) if selected == 'all' else [selected]
    LAB.mkdir(exist_ok=True)
    with (LAB / 'lock').open('w') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit('A test job is already running')
        dest = LAB / job
        dest.mkdir(exist_ok=True)
        state = dict(id=job, status='running', phase='Chuẩn bị RabbitMQ riêng', started_at=int(time.time()),
                     finished_at=None, selection=selected, requested_cases=requested, results={}, error=None, source_commit=source_revision(ROOT))

        def save():
            p = LAB / 'status.tmp'
            p.write_text(json.dumps(state, ensure_ascii=False))
            p.replace(LAB / 'status.json')
        save()
        child = None
        sandbox = Path(tempfile.mkdtemp(prefix='thht27-testlab-'))
        env = None
        def stop(signum, frame):
            raise InterruptedError('Test job interrupted')
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        try:
            env = prepare(ROOT, sandbox, job, selected)
            output = dest / 'output.txt'
            with output.open('w') as log:
                child = subprocess.Popen(['bash', 'scripts/e2e.sh'], cwd=sandbox, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                deadline = time.monotonic() + 1200
                while child.poll() is None:
                    if time.monotonic() > deadline:
                        raise TimeoutError('Bộ kiểm thử vượt quá 20 phút')
                    raw = output.read_text(errors='replace')
                    for code, verdict in re.findall(r'→ (T\d+[ab]?): (KHÔNG ĐẠT|ĐẠT)', raw):
                        if code in requested:
                            state['results'][code] = 'pass' if verdict == 'ĐẠT' else 'fail'
                    phases = re.findall(r'== (.+?)\x1b', raw)
                    if phases:
                        state['phase'] = phases[-1].replace(' ==', '')
                    save()
                    time.sleep(1)
            raw = output.read_text(errors='replace')
            for code, verdict in re.findall(r'→ (T\d+[ab]?): (KHÔNG ĐẠT|ĐẠT)', raw):
                if code in requested:
                    state['results'][code] = 'pass' if verdict == 'ĐẠT' else 'fail'
            evidence = sandbox / 'docs/evidence'
            for code, filename in FILES.items():
                f = evidence / filename
                if f.is_file():
                    shutil.copy2(f, dest / (code + '.txt'))
            if evidence.exists():
                shutil.copytree(evidence, dest / 'evidence', dirs_exist_ok=True)
            state['status'] = 'passed' if child.returncode == 0 and len(state['results']) == len(requested) and all(x == 'pass' for x in state['results'].values()) else 'failed'
            if len(state['results']) != len(requested):
                state['error'] = 'Chưa chạy đủ ca đã chọn; xem nhật ký bộ kiểm thử.'
        except Exception as exc:
            state.update(status='failed', error=str(exc))
        finally:
            if child and child.poll() is None:
                os.killpg(child.pid, signal.SIGTERM)
                try:
                    child.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait()
            # Cleanup targets are generated and private to this sandbox.
            if env:
                try:
                    subprocess.run(['docker', 'compose', 'down', '-v', '--remove-orphans'], cwd=sandbox, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=60, check=True)
                except Exception:
                    state.update(status='failed', error='Không dọn được tài nguyên lab; cần kiểm tra máy chủ trước lần chạy tiếp theo.')
            shutil.rmtree(sandbox, ignore_errors=True)
            state.update(finished_at=int(time.time()), phase='Hoàn tất')
            save()


if __name__ == '__main__':
    main()
