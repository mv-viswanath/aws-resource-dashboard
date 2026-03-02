"""Entry point for the AWS Health Dashboard collector.

Usage:
    python main.py                        # uses .env + config/accounts.yaml
    POLL_INTERVAL_SECONDS=30 python main.py
"""
import sys
import os

# Ensure src/ is on the Python path when running from the project root
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))

from scheduler.runner import run

if __name__ == "__main__":
    run()
