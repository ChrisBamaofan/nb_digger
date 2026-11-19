"""
数据中台任务子进程入口。由 job_server 拉起，便于「停止任务」时杀掉整个子进程树。

用法（一般勿手动）:
  python -u job_worker.py
  stdin: {"job_id":"dig_day_raw","params":{"mode":"incr"}}
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
os.chdir(HERE)


def main():
    raw = sys.stdin.read()
    try:
        body = json.loads(raw or '{}')
    except Exception as e:
        print(f'invalid worker payload: {e}', file=sys.stderr)
        sys.exit(2)

    job_id = body.get('job_id')
    params = body.get('params') or {}
    if not job_id:
        print('job_id required', file=sys.stderr)
        sys.exit(2)

    from job_registry import get_handler

    handler = get_handler(job_id)
    if handler is None:
        print(f'unknown job_id: {job_id}', file=sys.stderr)
        sys.exit(2)

    # 清理空参数
    clean = {}
    for k, v in params.items():
        if v is None:
            continue
        if isinstance(v, str) and v.strip() == '':
            continue
        clean[k] = v

    print(f'=== worker start {job_id} params={clean} pid={os.getpid()} ===', flush=True)
    handler(**clean)
    print(f'=== worker done {job_id} OK ===', flush=True)


if __name__ == '__main__':
    try:
        main()
    except SystemExit:
        raise
    except Exception:
        import traceback
        traceback.print_exc()
        sys.exit(1)
