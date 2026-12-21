"""
Vercel and WSGI Entrypoint for AeroCast-TH
Defines explicit top-level app and application WSGI callables for Vercel AST detection.
"""
import json
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

_IMPORT_ERR = None
_wsgi_app = None
run_server = None
try:
    from server import wsgi_app as _wsgi_app, run_server  # noqa: E402
except Exception as _exc:
    _IMPORT_ERR = f"{type(_exc).__name__}: {_exc}"
    print(f"Fatal import error in app.py: {_IMPORT_ERR}", file=sys.stderr)


def app(environ, start_response):
    if _wsgi_app is not None:
        return _wsgi_app(environ, start_response)
    body = json.dumps({"error": "Backend initialization failed", "detail": _IMPORT_ERR}).encode("utf-8")
    start_response(
        "500 Internal Server Error",
        [
            ("Content-Type", "application/json; charset=utf-8"),
            ("Access-Control-Allow-Origin", "*"),
            ("Cache-Control", "no-store"),
            ("Content-Length", str(len(body))),
        ],
    )
    return [body]


application = app
wsgi_app = app

if __name__ == "__main__" and run_server is not None:
    run_server()
