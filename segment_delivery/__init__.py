"""Deterministic multi-stage inference recovery demo.

The package models LLM reasoning as pure CPU operators executed by independent
local worker processes.  A coordinator owns a durable delivery ledger, fences
timed-out attempts, and exposes a small fault-injection web UI/API.
"""

__version__ = "1.0.0"
