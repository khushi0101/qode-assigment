"""
Core initialization package mapping for the quode-assignment project source.
Exposes high-throughput scraper modules and quantitative alpha generators.
"""

from .scraper import ConcurrentDataConsumer, XConcurrentProducer
from .analytics import AlphaSignalProcessor

__all__ = [
    "ConcurrentDataConsumer",
    "XConcurrentProducer",
    "AlphaSignalProcessor"
]
