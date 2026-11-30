"""Gunicorn entry point for both dashboard routes."""
from tnr.apps.dashboard import create_app

dashboard = create_app().server
