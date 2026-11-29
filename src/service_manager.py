"""
本地服务启停：端口探测 + 子进程管理（Windows 优先）。
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
CONFIG_PATH = HERE / 'nb_portal_config.json'
LOG_DIR = ROOT / 'data' / 'portal_logs'
STATE_PATH = ROOT / 'data' / 'portal_pids.json'

_lock = threading.Lock()
# service_id -> {pid, started_at, log_path}
_managed: Dict[str, Dict[str, Any]] = {}


def load_config() -> dict:
    with CONFIG_PATH.open(encoding='utf-8') as f:
        return json.load(f)


def _save_state():
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    with STATE_PATH.open('w', encoding='utf-8') as f:
        json.dump(_managed, f, ensure_ascii=False, indent=2)


def _load_state():
    global _managed
    if not STATE_PATH.exists():
        return
    try:
        with STATE_PATH.open(encoding='utf-8') as f:
            data = json.load(f) or {}
        if isinstance(data, dict):
            _managed = data
    except Exception:
        pass


_load_state()


def port_open(host: str, port: int, timeout: float = 0.4) -> bool:
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except OSError:
        return False


def _pid_alive(pid: Optional[int]) -> bool:
    if not pid:
        return False
    try:
        os.kill(int(pid), 0)
        return True
    except OSError:
        return False
    except Exception:
        return False


def _log_path(service_id: str) -> Path:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    return LOG_DIR / f'{service_id}.log'


def _decode_log_bytes(data: bytes) -> str:
    """门户统一按 UTF-8 展示；兼容 Windows 下 Maven/Java 的 GBK 历史日志。"""
    if not data:
        return ''
    if data.startswith(b'\xef\xbb\xbf'):
        return data.decode('utf-8-sig', errors='replace')
    try:
        return data.decode('utf-8')
    except UnicodeDecodeError:
        pass
    for enc in ('gbk', 'cp936', 'mbcs'):
        try:
            return data.decode(enc)
        except UnicodeDecodeError:
            continue
    utf = data.decode('utf-8', errors='replace')
    if utf.count('\ufffd') * 4 > max(1, len(utf)):
        return data.decode('gbk', errors='replace')
    return utf


def read_log_tail(service_id: str, n: int = 80) -> str:
    path = _log_path(service_id)
    if not path.exists():
        return ''
    try:
        text = _decode_log_bytes(path.read_bytes())
    except Exception as e:
        return f'(read log failed: {e})'
    lines = text.splitlines()
    return '\n'.join(lines[-max(1, min(n, 500)):])


def _child_env() -> dict:
    """尽量让 Java/Maven/Python 子进程按 UTF-8 输出，避免门户日志乱码。"""
    env = os.environ.copy()
    env['PYTHONIOENCODING'] = 'utf-8'
    env['PYTHONUTF8'] = '1'
    java_flags = (
        '-Dfile.encoding=UTF-8 '
        '-Dstdout.encoding=UTF-8 '
        '-Dstderr.encoding=UTF-8 '
        '-Dsun.stdout.encoding=UTF-8 '
        '-Dsun.stderr.encoding=UTF-8'
    )
    for key in ('JAVA_TOOL_OPTIONS', 'MAVEN_OPTS'):
        cur = (env.get(key) or '').strip()
        if 'file.encoding=UTF-8' in cur:
            continue
        env[key] = f'{cur} {java_flags}'.strip()
    if os.name == 'nt':
        env.setdefault('LANG', 'zh_CN.UTF-8')
        # Vite 8 / rolldown 需要 Node 20.19+；本机系统仍可能是 20.18，优先用便携 Node 22
        node22 = Path(r'D:\worksoft\node-v22.12.0-win-x64')
        if node22.is_dir() and (node22 / 'node.exe').exists():
            env['PATH'] = str(node22) + os.pathsep + env.get('PATH', '')
    return env


def _probe_stream_encoding(data: bytes) -> str:
    """探测子进程输出编码：能整段 UTF-8 则用 UTF-8，否则中文 Windows 用 GBK。"""
    if not data:
        return 'utf-8'
    # 去掉可能不完整的尾部多字节再探测
    for cut in range(0, min(4, len(data))):
        piece = data if cut == 0 else data[:-cut]
        if not piece:
            continue
        try:
            piece.decode('utf-8')
            return 'utf-8'
        except UnicodeDecodeError:
            continue
    return 'gbk' if os.name == 'nt' else 'utf-8'


def _split_incomplete(data: bytes, encoding: str) -> Tuple[bytes, bytes]:
    """拆出可完整解码的前缀，保留可能跨 chunk 的尾字节。"""
    if not data:
        return b'', b''
    if encoding == 'utf-8':
        i = len(data)
        # 从尾部回退不完整 UTF-8 序列
        while i > 0 and (data[i - 1] & 0xC0) == 0x80:
            i -= 1
        if i > 0 and (data[i - 1] & 0x80):
            lead = data[i - 1]
            need = 1
            if (lead & 0xE0) == 0xC0:
                need = 2
            elif (lead & 0xF0) == 0xE0:
                need = 3
            elif (lead & 0xF8) == 0xF0:
                need = 4
            have = len(data) - (i - 1)
            if have < need:
                return data[: i - 1], data[i - 1 :]
        return data, b''
    # GBK / mbcs：尾字节若为可能的双字节前导则保留
    if len(data) >= 1 and data[-1] >= 0x81:
        try:
            data.decode(encoding)
            return data, b''
        except UnicodeDecodeError:
            return data[:-1], data[-1:]
    return data, b''


def _pump_child_output(proc: subprocess.Popen, log_path: Path) -> None:
    """后台把子进程 stdout(二进制)解码后以 UTF-8 追加写入日志。"""
    stream = proc.stdout
    if stream is None:
        return
    pending = b''
    encoding: Optional[str] = None
    try:
        with open(log_path, 'ab') as out:
            while True:
                chunk = stream.read(4096)
                if chunk:
                    pending += chunk
                elif not pending:
                    break

                if encoding is None:
                    # 纯 ASCII 先不定编码；遇到非 ASCII 或积累较多后再探测
                    if any(b >= 0x80 for b in pending) or len(pending) >= 256 or not chunk:
                        encoding = _probe_stream_encoding(pending)
                    else:
                        # 先按 latin-1/ascii 写出，等价于原字节
                        out.write(pending)
                        pending = b''
                        if not chunk:
                            break
                        continue

                complete, pending = _split_incomplete(pending, encoding)
                if complete:
                    try:
                        text = complete.decode(encoding)
                    except UnicodeDecodeError:
                        text = _decode_log_bytes(complete)
                    out.write(text.encode('utf-8', errors='replace'))
                    out.flush()
                if not chunk:
                    if pending:
                        text = _decode_log_bytes(pending)
                        out.write(text.encode('utf-8', errors='replace'))
                        out.flush()
                    break
    except Exception:
        pass
    finally:
        try:
            stream.close()
        except Exception:
            pass


def list_service_defs() -> List[dict]:
    cfg = load_config()
    return list((cfg.get('services') or {}).values())


def get_service_def(service_id: str) -> Optional[dict]:
    cfg = load_config()
    return (cfg.get('services') or {}).get(service_id)


def status_one(svc: dict) -> dict:
    sid = svc['id']
    host = '127.0.0.1'
    port = int(svc['port'])
    listening = port_open(host, port)
    with _lock:
        meta = dict(_managed.get(sid) or {})
    pid = meta.get('pid')
    managed_alive = _pid_alive(pid)
    if listening:
        state = 'running'
    elif managed_alive:
        state = 'starting'
    else:
        state = 'stopped'
        if pid and not managed_alive:
            with _lock:
                _managed.pop(sid, None)
                _save_state()
            meta = {}
            pid = None
    return {
        'id': sid,
        'name': svc.get('name') or sid,
        'port': port,
        'url': svc.get('url') or f'http://{host}:{port}/',
        'state': state,
        'listening': listening,
        'pid': pid if managed_alive else None,
        'started_at': meta.get('started_at'),
        'log_path': str(_log_path(sid)),
    }


def status_all() -> List[dict]:
    return [status_one(s) for s in list_service_defs()]


def _resolve_command(cmd: List[str]) -> List[str]:
    """Windows: npm/mvn 常用 .cmd 包装。"""
    if not cmd:
        return cmd
    out = list(cmd)
    if os.name == 'nt':
        base = out[0].lower()
        if base in ('npm', 'npx', 'mvn', 'mvnw'):
            out[0] = out[0] + '.cmd'
    return out


def _wait_listening(svc: dict, timeout_sec: float = 15.0) -> bool:
    host = '127.0.0.1'
    port = int(svc['port'])
    deadline = time.time() + max(1.0, float(timeout_sec))
    while time.time() < deadline:
        if port_open(host, port, timeout=0.3):
            return True
        time.sleep(0.25)
    return port_open(host, port, timeout=0.3)


def start_service(service_id: str, _stack: Optional[List[str]] = None) -> dict:
    svc = get_service_def(service_id)
    if not svc:
        raise ValueError(f'unknown service: {service_id}')

    stack = list(_stack or [])
    if service_id in stack:
        raise RuntimeError(f'circular depends_on: {" -> ".join(stack + [service_id])}')
    stack.append(service_id)

    dep_notes: List[str] = []
    for dep_id in (svc.get('depends_on') or []):
        dep = get_service_def(dep_id)
        if not dep:
            raise ValueError(f'{service_id} depends on unknown service: {dep_id}')
        dep_st = status_one(dep)
        if not dep_st['listening']:
            start_service(dep_id, _stack=stack)
            ready_sec = float(dep.get('ready_timeout_sec') or 15)
            if not _wait_listening(dep, ready_sec):
                raise RuntimeError(
                    f'依赖 {dep_id} 在 {ready_sec:.0f}s 内未监听 :{dep["port"]}，已中止启动 {service_id}'
                )
            dep_notes.append(f'{dep_id}=started')
        else:
            dep_notes.append(f'{dep_id}=already_up')

    st = status_one(svc)
    if st['listening']:
        msg = 'already running (port open)'
        if dep_notes:
            msg += '; deps: ' + ', '.join(dep_notes)
        return {**st, 'message': msg}

    with _lock:
        meta = _managed.get(service_id)
        if meta and _pid_alive(meta.get('pid')):
            return {**status_one(svc), 'message': 'already starting'}

    cwd = Path(svc['cwd'])
    if not cwd.exists():
        raise FileNotFoundError(f'cwd not found: {cwd}')

    cmd = _resolve_command(list(svc.get('command') or []))
    log_file = _log_path(service_id)
    log_file.parent.mkdir(parents=True, exist_ok=True)

    creationflags = 0
    if os.name == 'nt':
        creationflags = subprocess.CREATE_NEW_PROCESS_GROUP  # type: ignore[attr-defined]

    header = f'\n===== start {time.strftime("%Y-%m-%d %H:%M:%S")} cmd={cmd} cwd={cwd} =====\n'
    if dep_notes:
        header += f'deps: {", ".join(dep_notes)}\n'
    with open(log_file, 'ab') as log_fh:
        log_fh.write(header.encode('utf-8'))

    try:
        proc = subprocess.Popen(
            cmd,
            cwd=str(cwd),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            creationflags=creationflags,
            shell=False,
            env=_child_env(),
            bufsize=0,
        )
    except Exception:
        raise

    threading.Thread(
        target=_pump_child_output,
        args=(proc, log_file),
        name=f'portal-log-{service_id}',
        daemon=True,
    ).start()

    with _lock:
        _managed[service_id] = {
            'pid': proc.pid,
            'started_at': time.strftime('%Y-%m-%dT%H:%M:%S'),
            'log_path': str(log_file),
        }
        _save_state()

    msg = 'start requested'
    if dep_notes:
        msg += '; deps: ' + ', '.join(dep_notes)
    return {**status_one(svc), 'message': msg, 'pid': proc.pid}


def _kill_pid_tree(pid: int) -> None:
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
            try:
                os.kill(pid, signal.SIGTERM)
            except Exception:
                pass


def _pids_on_port(port: int) -> List[int]:
    """Best-effort: netstat parse on Windows."""
    pids: List[int] = []
    if os.name != 'nt':
        return pids
    try:
        out = subprocess.check_output(
            ['netstat', '-ano', '-p', 'tcp'],
            text=True,
            errors='replace',
        )
    except Exception:
        return pids
    needle = f':{port} '
    for line in out.splitlines():
        if 'LISTENING' not in line.upper():
            continue
        if needle not in line and not line.rstrip().endswith(f':{port}'):
            # also match "...:5173 ... LISTENING pid"
            parts = line.split()
            local = parts[1] if len(parts) > 1 else ''
            if not local.endswith(f':{port}'):
                continue
        parts = line.split()
        try:
            pid = int(parts[-1])
        except Exception:
            continue
        if pid > 0 and pid not in pids:
            pids.append(pid)
    return pids


def stop_service(service_id: str) -> dict:
    svc = get_service_def(service_id)
    if not svc:
        raise ValueError(f'unknown service: {service_id}')

    port = int(svc['port'])
    with _lock:
        meta = dict(_managed.get(service_id) or {})
        pid = meta.get('pid')

    killed: List[int] = []
    if pid and _pid_alive(pid):
        _kill_pid_tree(int(pid))
        killed.append(int(pid))

    # also clear listeners on the service port (orphan / IDE-started)
    for p in _pids_on_port(port):
        if p not in killed:
            _kill_pid_tree(p)
            killed.append(p)

    with _lock:
        _managed.pop(service_id, None)
        _save_state()

    # wait briefly for port release
    for _ in range(20):
        if not port_open('127.0.0.1', port):
            break
        time.sleep(0.25)

    st = status_one(svc)
    st['message'] = f'stopped; killed={killed}' if killed else 'stop requested (no managed pid)'
    st['killed'] = killed
    return st
