"""Browser visualizer package (FastAPI app in web.server).

A Python "package" is a folder containing an __init__.py file; its presence
tells Python that `web` can be imported (e.g. `web.server`).  This file is
intentionally empty of code.  The real work is in server.py, a FastAPI web
server that shows the routing simulation live in a browser (the visualizer),
plus the static/ folder with the HTML, JavaScript and CSS of the page.
"""
