"""WSGI entry point for gunicorn: the extract is loaded once, when the worker imports this module."""

from dashboard.app import create_app, default_root
from dashboard.data import load

server = create_app(load(default_root())).server
