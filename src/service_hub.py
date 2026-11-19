"""
NB 服务门户：一键启停 web / api / 数据中台，并提供互跳入口。

启动（保持常开）:
  cd D:\\nb_workspace\\nb_digger\\src
  ..\\.venv\\Scripts\\python.exe -u service_hub.py

浏览器: http://127.0.0.1:8700/
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

HERE = Path(__file__).resolve().parent
DIGGER = HERE.parent
CONFIG_PATH = HERE / 'service_hub_config.json'
HTML_PATH = HERE / 'static' / 'service_hub.html'
LOG_DIR = DIGGER / 'data' / 'service_hub_logs'
PID_DIR = DIGGER / 'data' / 'service_hub_pids'

_lock = threading.Lock()
_procs: Dict[str, subprocess.Popen] = {}
_meta: Dict[str, Dict[str, Any]] = {}


def _load_cfg() -> dict:
    cfg = {'host': '127.0.0.1', 'port': 8700, 'services': []}
    if CONFIG_PATH.exists():
        with CONFIG_PATH.open(encoding='utf-8') as f:
            cfg.update(json.load(f) or {})
    return cfg


CFG = _load_cfg()
SERVICES: List[dict] = list(CFG.get('services') or [])
HOST = os.environ.get('SERVICE_HUB_HOST', CFG.get('host', '127.0.0.1'))
PORT = int(os.environ.get('SERVICE_HUB_PORT', CFG.get('port', 8700)))


def _svc(sid: str) -> Optional[dict]:
    for s in SERVICES:
        if s['id'] == sid:
            return s
    return None


def _port_open(port: int, host: str = '127.0.0.1', timeout: float = 0.4) -> bool:
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except OSError:
        return False


def _pids_on_port(port: int) -> List[int]:
    """Windows: netstat -ano 找 LISTENING PID。"""
    pids: List[int] = []
    try:
        out = subprocess.check_output(
            ['netstat', '-ano', '-p', 'tcp'],
            text=True,
            encoding='utf-8',
            errors='replace',
            creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
        )
    except Exception:
        return pids
    needle = f':{port}'
    for line in out.splitlines():
        if 'LISTENING' not in line.upper():
            continue
        if needle not in line:
            continue
        # 避免 :8083 误匹配 :80830
        parts = line.split()
        if len(parts) < 5:
            continue
        local = parts[1]
        if not (local.endswith(needle) or local.endswith(f']{needle}')):
            # 更严：本地地址端口精确相等
            try:
                local_port = int(local.rsplit(':', 1)[-1])
            except ValueError:
                continue
            if local_port != int(port):
                continue
        try:
            pid = int(parts[-1])
        except ValueError:
            continue
        if pid > 0 and pid not in pids:
            pids.append(pid)
    return pids


def _kill_pids(pids: List[int]) -> List[str]:
    notes = []
    for pid in pids:
        try:
            subprocess.run(
                ['taskkill', '/F', '/T', '/PID', str(pid)],
                capture_output=True,
                text=True,
                encoding='utf-8',
                errors='replace',
                creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
            )
            notes.append(f'killed pid={pid}')
        except Exception as e:
            notes.append(f'kill pid={pid} fail: {e}')
    return notes


def _read_pid_file(sid: str) -> Optional[int]:
    p = PID_DIR / f'{sid}.pid'
    if not p.exists():
        return None
    try:
        return int(p.read_text(encoding='utf-8').strip())
    except Exception:
        return None


def _write_pid_file(sid: str, pid: int):
    PID_DIR.mkdir(parents=True, exist_ok=True)
    (PID_DIR / f'{sid}.pid').write_text(str(pid), encoding='utf-8')


def _clear_pid_file(sid: str):
    p = PID_DIR / f'{sid}.pid'
    if p.exists():
        try:
            p.unlink()
        except Exception:
            pass


def service_status(s: dict) -> dict:
    sid = s['id']
    port = int(s['port'])
    listening = _port_open(port)
    pids = _pids_on_port(port) if listening else []
    with _lock:
        proc = _procs.get(sid)
        meta = dict(_meta.get(sid) or {})
    managed = False
    if proc is not None and proc.poll() is None:
        managed = True
    return {
        'id': sid,
        'name': s.get('name'),
        'desc': s.get('desc'),
        'port': port,
        'url': s.get('url'),
        'running': listening,
        'pids': pids,
        'managed': managed,
        'started_at': meta.get('started_at'),
        'last_action': meta.get('last_action'),
        'message': meta.get('message', ''),
        'log_file': meta.get('log_file'),
    }


def list_status() -> List[dict]:
    return [service_status(s) for s in SERVICES]


def start_service(sid: str) -> dict:
    s = _svc(sid)
    if not s:
        return {'ok': False, 'error': f'unknown service: {sid}'}
    port = int(s['port'])
    if _port_open(port):
        with _lock:
            _meta[sid] = {
                **(_meta.get(sid) or {}),
                'last_action': 'start',
                'message': f'已在运行 (port {port})',
            }
        return {'ok': True, 'already': True, 'status': service_status(s)}

    cwd = Path(s['cwd'])
    if not cwd.exists():
        return {'ok': False, 'error': f'cwd not found: {cwd}'}

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = LOG_DIR / f'{sid}.log'
    cmd = list(s['command'])

    creationflags = 0
    if sys.platform == 'win32':
        creationflags = subprocess.CREATE_NEW_PROCESS_GROUP  # type: ignore[attr-defined]

    try:
        log_f = open(log_path, 'a', encoding='utf-8', buffering=1)
        log_f.write(f'\n===== start {time.strftime("%Y-%m-%d %H:%M:%S")} cmd={cmd} =====\n')
        log_f.flush()
        proc = subprocess.Popen(
            cmd,
            cwd=str(cwd),
            stdout=log_f,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            creationflags=creationflags,
            shell=False,
        )
    except Exception as e:
        return {'ok': False, 'error': str(e)}

    _write_pid_file(sid, proc.pid)
    with _lock:
        _procs[sid] = proc
        _meta[sid] = {
            'started_at': time.strftime('%Y-%m-%d %H:%M:%S'),
            'last_action': 'start',
            'message': f'已启动 pid={proc.pid}，等待端口 {port}',
            'log_file': str(log_path),
        }

    return {'ok': True, 'pid': proc.pid, 'log_file': str(log_path), 'status': service_status(s)}


def stop_service(sid: str) -> dict:
    s = _svc(sid)
    if not s:
        return {'ok': False, 'error': f'unknown service: {sid}'}
    port = int(s['port'])
    notes: List[str] = []

    with _lock:
        proc = _procs.pop(sid, None)
    if proc is not None and proc.poll() is None:
        try:
            if sys.platform == 'win32':
                subprocess.run(
                    ['taskkill', '/F', '/T', '/PID', str(proc.pid)],
                    capture_output=True,
                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
                )
            else:
                proc.terminate()
            notes.append(f'stopped managed pid={proc.pid}')
        except Exception as e:
            notes.append(f'managed stop fail: {e}')

    file_pid = _read_pid_file(sid)
    if file_pid:
        notes.extend(_kill_pids([file_pid]))
        _clear_pid_file(sid)

    # 端口上残留进程（如 maven 拉起的 java）
    for _ in range(8):
        pids = _pids_on_port(port)
        if not pids:
            break
        notes.extend(_kill_pids(pids))
        time.sleep(0.4)

    still = _port_open(port)
    with _lock:
        _meta[sid] = {
            **(_meta.get(sid) or {}),
            'last_action': 'stop',
            'message': '; '.join(notes) or 'stopped',
            'started_at': None,
        }
    return {
        'ok': not still,
        'notes': notes,
        'status': service_status(s),
        'error': None if not still else f'port {port} still listening',
    }


def start_all() -> dict:
    results = {}
    for s in SERVICES:
        results[s['id']] = start_service(s['id'])
    return {'ok': True, 'results': results}


def stop_all() -> dict:
    results = {}
    # 先停 mid/web，再停 api
    order = ['web', 'mid', 'api']
    seen = set()
    for sid in order + [s['id'] for s in SERVICES]:
        if sid in seen or not _svc(sid):
            continue
        seen.add(sid)
        results[sid] = stop_service(sid)
    return {'ok': True, 'results': results}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write('%s - %s\n' % (self.address_string(), fmt % args))

    def _send(self, code: int, body: bytes, content_type: str):
        self.send_response(code)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Access-Control-Allow-Origin', '*')
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code: int, obj: Any):
        raw = json.dumps(obj, ensure_ascii=False, default=str).encode('utf-8')
        self._send(code, raw, 'application/json; charset=utf-8')

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET,POST,OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()

    def do_GET(self):
        path = urlparse(self.path).path
        if path in ('/', '/index.html'):
            html = HTML_PATH.read_text(encoding='utf-8')
            self._send(200, html.encode('utf-8'), 'text/html; charset=utf-8')
            return
        if path == '/api/services':
            self._json(200, {
                'hub': {'url': f'http://{HOST}:{PORT}/', 'port': PORT},
                'services': list_status(),
            })
            return
        if path.startswith('/api/services/') and path.endswith('/status'):
            sid = path[len('/api/services/'):-len('/status')]
            s = _svc(sid)
            if not s:
                self._json(404, {'error': 'not found'})
                return
            self._json(200, service_status(s))
            return
        self._json(404, {'error': 'not found'})

    def do_POST(self):
        path = urlparse(self.path).path
        length = int(self.headers.get('Content-Length') or 0)
        if length:
            self.rfile.read(length)

        if path == '/api/start-all':
            self._json(200, start_all())
            return
        if path == '/api/stop-all':
            self._json(200, stop_all())
            return
        if path.startswith('/api/services/') and path.endswith('/start'):
            sid = path[len('/api/services/'):-len('/start')]
            self._json(200, start_service(sid))
            return
        if path.startswith('/api/services/') and path.endswith('/stop'):
            sid = path[len('/api/services/'):-len('/stop')]
            self._json(200, stop_service(sid))
            return
        self._json(404, {'error': 'not found'})


def main():
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    PID_DIR.mkdir(parents=True, exist_ok=True)
    print(f'NB 服务门户: http://{HOST}:{PORT}/')
    for s in SERVICES:
        print(f'  - {s["id"]}: port {s["port"]}  {s.get("url")}')
    print('Ctrl+C to stop (不会自动停掉已启动的子服务)')
    httpd = ThreadingHTTPServer((HOST, PORT), Handler)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print('\nbye')


if __name__ == '__main__':
    main()
