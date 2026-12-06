"""Shared run loop with graceful shutdown on Ctrl+C or SIGTERM."""
from __future__ import annotations

import argparse
import logging
import signal
import threading
from collections.abc import Callable


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def stop_on_signals() -> threading.Event:
    """Event that becomes set on SIGINT or SIGTERM so loops can finish cleanly."""
    stopped = threading.Event()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signal_number, lambda *_: stopped.set())
    return stopped


def run_every(interval_seconds: float, step: Callable[[], None], stopped: threading.Event,
              max_iterations: int | None = None) -> int:
    """Call step immediately and then every interval until stopped or max_iterations is reached."""
    iterations = 0
    while not stopped.is_set() and (max_iterations is None or iterations < max_iterations):
        step()
        iterations += 1
        if max_iterations is not None and iterations >= max_iterations:
            break
        stopped.wait(interval_seconds)
    return iterations


def common_arguments(description: str, count_help: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--dry-run", action="store_true", help="validate and print events instead of sending to Kafka")
    parser.add_argument("--count", type=int, default=None, help=count_help)
    return parser
