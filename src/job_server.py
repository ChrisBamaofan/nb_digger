"""
NB 数据中台（任务调度 + 数据中心）

启动:
  cd D:\\nb_workspace\\nb_digger\\src
  ..\\.venv\\Scripts\\python.exe job_server.py

浏览器: http://127.0.0.1:8765/
配置: mid_platform_config.json （api_base 指向 nb-stock-api）
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urlparse

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
os.chdir(HERE)

# 先初始化 loguru，避免任务 import 时 logger.remove() 清掉中台临时 sink
from utils.logger import log as _app_log  # noqa: E402,F401
from data_query import dashboard_stats, list_catalog, query_dataset  # noqa: E402
from job_due import compute_due  # noqa: E402
from job_registry import get_handler, list_jobs, load_mid_config  # noqa: E402

CFG = load_mid_config()
HOST = os.environ.get('JOB_SERVER_HOST', CFG.get('host', '127.0.0.1'))
PORT = int(os.environ.get('JOB_SERVER_PORT', CFG.get('port', 8765)))
RUNS_PATH = HERE.parent / 'data' / 'job_runs.jsonl'
STATE_PATH = HERE.parent / 'data' / 'job_state.json'
HTML_PATH = HERE / 'static' / 'mid_platform.html'

_lock = threading.Lock()
_state: Dict[str, Any] = {
    'running': False,
    'job_id': None,
    'run_id': None,
    'started_at': None,
    'finished_at': None,
    'ok': None,
    'message': '',
    'log_lines': [],
}
# 本批次队列（服务端持久，刷新页面可恢复「排队中」列表）
_batch: Dict[str, Any] = {
    'active': False,
    'batch_id': None,
    'created_at': None,
    'items': [],  # {job_id, params, status, name?}
}
_last_persist_ts = 0.0
_worker_proc: Optional[subprocess.Popen] = None
_stop_requested = False
_batch_cancel = False


def _append_log(line: str):
    global _last_persist_ts
    with _lock:
        _state['log_lines'].append(line)
        if len(_state['log_lines']) > 3000:
            _state['log_lines'] = _state['log_lines'][-2000:]
        now = time.time()
        # 运行中节流落盘，避免每行写盘拖慢任务
        if now - _last_persist_ts >= 2.0:
            _last_persist_ts = now
            _persist_state_unlocked()


def _batch_public_unlocked() -> dict:
    items = list(_batch.get('items') or [])
    done = sum(1 for x in items if x.get('status') in ('done', 'failed', 'cancelled', 'stopped'))
    pending = [x for x in items if x.get('status') == 'pending']
    running = next((x for x in items if x.get('status') == 'running'), None)
    return {
        'active': bool(_batch.get('active')),
        'batch_id': _batch.get('batch_id'),
        'created_at': _batch.get('created_at'),
        'total': len(items),
        'done': done,
        'pending_count': len(pending),
        'current': (running or {}).get('job_id') or _state.get('job_id'),
        'items': items,
        'queue_job_ids': [x.get('job_id') for x in items if x.get('status') in ('pending', 'running')],
    }


def _persist_state_unlocked():
    """落盘当前运行态，刷新页面可恢复；不含完整日志以免文件过大。"""
    global _last_persist_ts
    try:
        STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        snap = {
            'running': bool(_state.get('running')),
            'job_id': _state.get('job_id'),
            'run_id': _state.get('run_id'),
            'started_at': _state.get('started_at'),
            'finished_at': _state.get('finished_at'),
            'ok': _state.get('ok'),
            'message': _state.get('message'),
            'log_tail': list(_state.get('log_lines') or [])[-120:],
            'batch': _batch_public_unlocked(),
        }
        STATE_PATH.write_text(json.dumps(snap, ensure_ascii=False, indent=2), encoding='utf-8')
        _last_persist_ts = time.time()
    except Exception:
        pass


def _status_snapshot() -> dict:
    with _lock:
        snap = dict(_state)
        snap['log_lines'] = list(_state['log_lines'])
        snap['batch'] = _batch_public_unlocked()
        return snap


def _job_name(job_id: str) -> str:
    try:
        for j in list_jobs():
            if j.get('id') == job_id:
                return str(j.get('name') or job_id)
    except Exception:
        pass
    return job_id


def _clean_params(params: Dict[str, Any]) -> Dict[str, Any]:
    clean: Dict[str, Any] = {}
    for k, v in (params or {}).items():
        if v is None:
            continue
        if isinstance(v, str) and v.strip() == '':
            continue
        clean[k] = v
    return clean


def _save_run(record: dict):
    RUNS_PATH.parent.mkdir(parents=True, exist_ok=True)
    with RUNS_PATH.open('a', encoding='utf-8') as f:
        f.write(json.dumps(record, ensure_ascii=False) + '\n')


def _load_runs(limit: int = 50) -> List[dict]:
    if not RUNS_PATH.exists():
        return []
    # 只读文件尾部，避免 job_runs.jsonl 膨胀后整文件进内存卡死总览
    try:
        with RUNS_PATH.open('rb') as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            chunk = min(size, 2_000_000)
            f.seek(max(0, size - chunk))
            raw = f.read().decode('utf-8', errors='replace')
    except Exception:
        raw = RUNS_PATH.read_text(encoding='utf-8')
    lines = raw.splitlines()
    out = []
    for line in reversed(lines):
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        # 列表接口不需要巨大 log_tail（单条可达数百 KB）
        obj.pop('log_tail', None)
        out.append(obj)
        if len(out) >= limit:
            break
    return out


def _kill_worker(proc: Optional[subprocess.Popen]) -> None:
    if proc is None or proc.poll() is not None:
        return
    pid = proc.pid
    try:
        if os.name == 'nt':
            subprocess.run(
                ['taskkill', '/T', '/F', '/PID', str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        else:
            try:
                os.killpg(os.getpgid(pid), signal.SIGTERM)
            except Exception:
                proc.terminate()
            try:
                proc.wait(timeout=3)
            except Exception:
                proc.kill()
    except Exception as e:
        _append_log(f'停止子进程失败 pid={pid}: {e}')


def stop_running_job() -> dict:
    """停止当前任务并取消本批次剩余排队。"""
    global _worker_proc, _stop_requested, _batch_cancel
    with _lock:
        active = bool(_state.get('running') or _batch.get('active'))
        if not active:
            return {'stopped': False, 'message': '当前没有运行中的任务'}
        _stop_requested = True
        _batch_cancel = True
        proc = _worker_proc
        job_id = _state.get('job_id')
        cancelled = 0
        for it in _batch.get('items') or []:
            if it.get('status') == 'pending':
                it['status'] = 'cancelled'
                cancelled += 1
        _persist_state_unlocked()
    _append_log(f'=== stop requested for {job_id}; cancel queued={cancelled} ===')
    _kill_worker(proc)
    return {
        'stopped': True,
        'job_id': job_id,
        'cancelled_queued': cancelled,
        'message': f'已停止当前任务，并取消排队 {cancelled} 个',
    }


def start_batch(jobs: List[Dict[str, Any]]) -> dict:
    """接受一批任务，服务端按序执行；刷新页面仍可见排队列表。"""
    global _batch, _batch_cancel
    cleaned: List[Dict[str, Any]] = []
    for raw in jobs:
        jid = (raw or {}).get('job_id')
        if not jid or get_handler(jid) is None:
            raise ValueError(f'unknown job_id: {jid}')
        cleaned.append({
            'job_id': jid,
            'name': _job_name(jid),
            'params': _clean_params((raw or {}).get('params') or {}),
            'status': 'pending',
        })
    if not cleaned:
        raise ValueError('jobs 不能为空')

    with _lock:
        if _state.get('running') or _batch.get('active'):
            raise RuntimeError(f"已有任务在运行: {_state.get('job_id') or ((_batch.get('items') or [{}])[0].get('job_id'))}")
        _batch_cancel = False
        _batch = {
            'active': True,
            'batch_id': uuid.uuid4().hex[:10],
            'created_at': datetime.now().isoformat(timespec='seconds'),
            'items': cleaned,
        }
        _persist_state_unlocked()
        batch_id = _batch['batch_id']

    _append_log(
        f"=== batch {batch_id} queued {len(cleaned)} jobs: "
        + ', '.join(x['job_id'] for x in cleaned)
        + ' ==='
    )
    threading.Thread(target=_run_batch_loop, daemon=True, name=f'batch-{batch_id}').start()
    return {'accepted': True, 'batch_id': batch_id, 'jobs': [x['job_id'] for x in cleaned]}


def _run_batch_loop():
    global _batch_cancel
    while True:
        with _lock:
            if _batch_cancel:
                for it in _batch.get('items') or []:
                    if it.get('status') == 'pending':
                        it['status'] = 'cancelled'
                break
            nxt = None
            for it in _batch.get('items') or []:
                if it.get('status') == 'pending':
                    nxt = it
                    break
            if nxt is None:
                break
            nxt['status'] = 'running'
            job_id = nxt['job_id']
            params = dict(nxt.get('params') or {})
            _persist_state_unlocked()

        ok, message = _run_one_job(job_id, params)

        with _lock:
            for it in _batch.get('items') or []:
                if it.get('status') == 'running' and it.get('job_id') == job_id:
                    if message == 'stopped by user':
                        it['status'] = 'stopped'
                    elif ok:
                        it['status'] = 'done'
                    else:
                        it['status'] = 'failed'
                    break
            # 失败或用户停止：取消剩余排队
            if (not ok) or _batch_cancel:
                for it in _batch.get('items') or []:
                    if it.get('status') == 'pending':
                        it['status'] = 'cancelled'
                _persist_state_unlocked()
                break
            _persist_state_unlocked()

    with _lock:
        _batch['active'] = False
        _batch_cancel = False
        _persist_state_unlocked()
        items = list(_batch.get('items') or [])
    done = sum(1 for x in items if x.get('status') == 'done')
    failed = sum(1 for x in items if x.get('status') in ('failed', 'stopped'))
    cancelled = sum(1 for x in items if x.get('status') == 'cancelled')
    _append_log(
        f"=== batch finished done={done} failed={failed} cancelled={cancelled} total={len(items)} ==="
    )


def _run_one_job(job_id: str, params: Dict[str, Any]):
    """在独立子进程中跑单个任务；返回 (ok, message)。"""
    global _worker_proc, _stop_requested

    handler = get_handler(job_id)
    run_id = uuid.uuid4().hex[:10]
    clean = _clean_params(params)
    started = datetime.now().isoformat(timespec='seconds')

    if handler is None:
        with _lock:
            _state.update({
                'running': False, 'ok': False,
                'message': f'未知任务: {job_id}',
                'finished_at': started,
            })
            _persist_state_unlocked()
        return False, f'未知任务: {job_id}'

    with _lock:
        _stop_requested = False
        _state.update({
            'running': True,
            'job_id': job_id,
            'run_id': run_id,
            'started_at': started,
            'finished_at': None,
            'ok': None,
            'message': 'running',
            'log_lines': list(_state.get('log_lines') or [])[-200:] + [
                f'=== start {job_id} params={clean} run_id={run_id} ==='
            ],
        })
        _persist_state_unlocked()

    ok = False
    message = ''
    proc: Optional[subprocess.Popen] = None
    try:
        py = sys.executable
        worker = str(HERE / 'job_worker.py')
        payload = json.dumps({'job_id': job_id, 'params': clean}, ensure_ascii=False)
        creationflags = 0
        if os.name == 'nt':
            creationflags = subprocess.CREATE_NEW_PROCESS_GROUP  # type: ignore[attr-defined]

        proc = subprocess.Popen(
            [py, '-u', worker],
            cwd=str(HERE),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding='utf-8',
            errors='replace',
            bufsize=1,
            creationflags=creationflags,
        )
        with _lock:
            _worker_proc = proc
        _append_log(f'cwd={os.getcwd()}')
        _append_log(f'worker_pid={proc.pid}')

        assert proc.stdin is not None
        proc.stdin.write(payload)
        proc.stdin.close()

        assert proc.stdout is not None
        for line in proc.stdout:
            _append_log(line.rstrip('\n\r'))

        code = proc.wait()
        with _lock:
            stopped = bool(_stop_requested)

        if stopped:
            ok = False
            message = 'stopped by user'
            _append_log(f'=== done {job_id} STOPPED ===')
        elif code == 0:
            ok = True
            message = 'success'
            _append_log(f'=== done {job_id} OK ===')
        else:
            ok = False
            message = f'worker exit code {code}'
            _append_log(f'=== done {job_id} FAIL exit={code} ===')
    except Exception as e:
        ok = False
        message = str(e)
        _append_log(traceback.format_exc())
        _append_log(f'=== done {job_id} FAIL ===')
        _kill_worker(proc)
    finally:
        with _lock:
            _worker_proc = None
            _stop_requested = False
            _state['running'] = False
            _state['ok'] = ok
            _state['message'] = message
            _state['finished_at'] = datetime.now().isoformat(timespec='seconds')
            log_snapshot = list(_state['log_lines'][-80:])
            finished = _state['finished_at']
            _persist_state_unlocked()
        _save_run({
            'run_id': run_id,
            'job_id': job_id,
            'params': clean,
            'ok': ok,
            'message': message,
            'started_at': started,
            'finished_at': finished,
            'log_tail': log_snapshot,
        })
    return ok, message


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _send(self, code: int, body: bytes, content_type: str):
        self.send_response(code)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code: int, obj: Any):
        raw = json.dumps(obj, ensure_ascii=False, default=str).encode('utf-8')
        self._send(code, raw, 'application/json; charset=utf-8')

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)

        if path in ('/', '/index.html'):
            html = HTML_PATH.read_text(encoding='utf-8')
            self._send(200, html.encode('utf-8'), 'text/html; charset=utf-8')
            return
        if path == '/api/jobs':
            self._json(200, list_jobs())
            return
        if path == '/api/status':
            self._json(200, _status_snapshot())
            return
        if path == '/api/runs':
            limit = int((qs.get('limit') or ['50'])[0])
            self._json(200, _load_runs(limit))
            return
        if path == '/api/dashboard':
            try:
                self._json(200, dashboard_stats())
            except Exception as e:
                self._json(500, {'error': str(e)})
            return
        if path == '/api/due':
            try:
                self._json(200, compute_due())
            except Exception as e:
                self._json(500, {'error': str(e)})
            return
        if path == '/api/query/catalog':
            self._json(200, list_catalog())
            return
        if path.startswith('/api/query/'):
            dataset = path[len('/api/query/'):]
            try:
                data = query_dataset(
                    dataset=dataset,
                    stock_id=(qs.get('stock_id') or [None])[0],
                    start=(qs.get('start') or [None])[0],
                    end=(qs.get('end') or [None])[0],
                    limit=int((qs.get('limit') or ['100'])[0]),
                )
                self._json(200, data)
            except Exception as e:
                self._json(400, {'error': str(e)})
            return

        self._json(404, {'error': 'not found'})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        length = int(self.headers.get('Content-Length') or 0)
        raw = self.rfile.read(length).decode('utf-8') if length else '{}'

        if path == '/api/stop':
            self._json(200, stop_running_job())
            return

        if path != '/api/run':
            self._json(404, {'error': 'not found'})
            return
        try:
            body = json.loads(raw or '{}')
        except Exception:
            self._json(400, {'error': 'invalid json'})
            return

        # 支持单任务 {job_id, params} 或批次 {jobs:[{job_id, params}, ...]}
        jobs = body.get('jobs')
        if not jobs:
            job_id = body.get('job_id')
            if job_id:
                jobs = [{'job_id': job_id, 'params': body.get('params') or {}}]
        if not jobs:
            self._json(400, {'error': '请提供 job_id 或 jobs[]'})
            return
        try:
            result = start_batch(list(jobs))
            self._json(200, result)
        except RuntimeError as e:
            self._json(409, {'error': str(e)})
        except ValueError as e:
            self._json(400, {'error': str(e)})
        except Exception as e:
            self._json(500, {'error': str(e)})


def main():
    print(f'NB 数据中台: http://{HOST}:{PORT}/')
    print(f'nb-stock-api: {CFG.get("api_base")}')
    print('Ctrl+C to stop')
    httpd = ThreadingHTTPServer((HOST, PORT), Handler)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print('\nbye')


if __name__ == '__main__':
    main()
