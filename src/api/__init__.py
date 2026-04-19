"""
API module for Recommendation Training and Serving Platform
FastAPI-based service with sub-100ms latency
"""

from .recommendation_api import app

__all__ = ["app"]
