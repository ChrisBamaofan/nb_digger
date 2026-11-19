"""
NB 服务启停门户（常驻，独立于业务进程）

启动:
  cd D:\\nb_workspace\\nb_digger\\src
  ..\\.venv\\Scripts\\python.exe -u nb_portal.py

浏览器: http://127.0.0.1:8700/
"""
from __future__ import annotations

import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
os.chdir(HERE)

from service_manager import (  # noqa: E402
    get_service_def,
    load_config,
    read_log_tail,
    start_service,
    status_all,
    stop_service,
)

CFG = load_config()
HOST = os.environ.get('NB_PORTAL_HOST', CFG.get('host', '127.0.0.1'))
PORT = int(os.environ.get('NB_PORTAL_PORT', CFG.get('port', 8700)))
HTML_PATH = HERE / 'static' / 'nb_portal.html'


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write('%s - %s\n' % (self.address_string(), fmt % args))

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

        if path == '/api/services':
            try:
                self._json(200, {
                    'portal': {'host': HOST, 'port': PORT},
                    'services': status_all(),
                })
            except Exception as e:
                self._json(500, {'error': str(e)})
            return

        if path.startswith('/api/services/') and path.endswith('/log'):
            sid = path[len('/api/services/'):-len('/log')]
            if not get_service_def(sid):
                self._json(404, {'error': f'unknown service: {sid}'})
                return
            n = int((qs.get('tail') or ['80'])[0])
            self._json(200, {'id': sid, 'log': read_log_tail(sid, n)})
            return

        self._json(404, {'error': 'not found'})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        # /api/services/{id}/start|stop
        parts = [p for p in path.split('/') if p]
        if len(parts) == 4 and parts[0] == 'api' and parts[1] == 'services' and parts[3] in ('start', 'stop'):
            sid, action = parts[2], parts[3]
            if not get_service_def(sid):
                self._json(404, {'error': f'unknown service: {sid}'})
                return
            try:
                if action == 'start':
                    # start can block briefly on spawn; run sync is fine
                    result = start_service(sid)
                else:
                    result = stop_service(sid)
                self._json(200, result)
            except Exception as e:
                self._json(500, {'error': str(e)})
            return

        self._json(404, {'error': 'not found'})


def main():
    print(f'NB 门户: http://{HOST}:{PORT}/')
    print('启停: api / web / mid  |  Ctrl+C 退出门户（不影响已启动业务，除非你点停止）')
    httpd = ThreadingHTTPServer((HOST, PORT), Handler)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print('\nbye')


if __name__ == '__main__':
    main()
