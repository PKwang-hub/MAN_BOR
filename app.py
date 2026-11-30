"""
Vercel and WSGI Entrypoint for AeroCast-TH
Defines explicit top-level app and application WSGI callables for Vercel AST detection.
"""
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

from server import wsgi_app as _wsgi_app, run_server  # noqa: E402


def app(environ, start_response):
    return _wsgi_app(environ, start_response)


application = app
wsgi_app = app

if __name__ == "__main__":
    run_server()
