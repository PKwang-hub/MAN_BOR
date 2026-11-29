"""
Vercel and WSGI Entrypoint for AeroCast-TH
Exports top-level app, application, and wsgi_app callables.
"""
try:
    from server import app, application, wsgi_app
except ImportError:
    from aerocast_web.server import app, application, wsgi_app

if __name__ == "__main__":
    try:
        import server
    except ImportError:
        import aerocast_web.server as server

    server.run_server()
