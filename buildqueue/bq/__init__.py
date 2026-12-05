"""Persistent build-validation queue.

A small, dependency-free system that dispatches planning tasks and shard
validation tasks to independent worker processes under a single shared
in-flight budget, with leases, renewal and hand-over after lease expiry.
"""

__version__ = "1.0.0"
