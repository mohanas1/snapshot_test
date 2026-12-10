"""
Performance benchmarking framework for the IPFIX traffic generator.

Identifies maximum sustainable real guest-to-guest flow-start rate.
Job submissions are never treated as successful network flows.
"""

from .profiles import PROFILE_A, PROFILE_B, PROFILE_C, build_run_matrix
from .report import write_outputs
from .runner import BenchmarkRunner

__all__ = [
    "PROFILE_A",
    "PROFILE_B",
    "PROFILE_C",
    "BenchmarkRunner",
    "build_run_matrix",
    "write_outputs",
]
