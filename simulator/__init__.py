"""Synthetic traffic generator for the Lome smart traffic platform.

The package only produces plausible, explicitly simulated traffic. Real road
geometry comes from the committed OpenStreetMap snapshot and real weather comes
from Open-Meteo (Kafka topic or fixture); neither is ever invented here.
"""

from __future__ import annotations

__version__ = "0.1.0"

__all__ = ["__version__"]
