# ==============================================================================
# ROMAN URDU OVERVIEW (web/__init__.py):
# Yeh file Python ko batati hai ke `web` folder aik importable package hai
# (taake `python -m web.server` ya `import web.server` chal sake).
# Is file mein koi executable code nahi hota — asal FastAPI + WebSocket server
# `web/server.py` mein hai jo browser ko live DV routing visualizer dikhata hai,
# aur frontend HTML/CSS/JS files `web/static/` folder mein rakhi gayi hain.
# ==============================================================================
"""Browser visualizer package (FastAPI app in web.server).

A Python "package" is a folder containing an __init__.py file; its presence
tells Python that `web` can be imported (e.g. `web.server`).  This file is
intentionally empty of code.  The real work is in server.py, a FastAPI web
server that shows the routing simulation live in a browser (the visualizer),
plus the static/ folder with the HTML, JavaScript and CSS of the page.
"""
