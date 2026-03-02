"""Databricks Zerobus ingestion wrapper.

Opens one persistent StreamClient stream per Delta table and re-uses it
across collection cycles.  Streams are lazily initialised on first send
and are re-opened automatically on transient errors.
"""
from __future__ import annotations

import logging
import time
from typing import Any

from databricks_zerobus import StreamClient

logger = logging.getLogger(__name__)

_MAX_RETRIES = 3
_RETRY_BACKOFF_BASE = 2  # seconds


class ZerobusIngester:
    def __init__(
        self,
        server_endpoint: str,
        workspace_id: str,
        catalog: str,
        schema: str,
    ) -> None:
        self._catalog = catalog
        self._schema = schema
        self._client = StreamClient(
            server_endpoint=server_endpoint,
            workspace_id=workspace_id,
        )
        # table full-name → open stream object
        self._streams: dict[str, Any] = {}

    # ── internal helpers ────────────────────────────────────────────────────

    def _full_name(self, table: str) -> str:
        return f"{self._catalog}.{self._schema}.{table}"

    def _get_stream(self, table: str) -> Any:
        full = self._full_name(table)
        if full not in self._streams:
            logger.info("Opening Zerobus stream → %s", full)
            self._streams[full] = self._client.open_stream(full)
        return self._streams[full]

    def _close_stream(self, table: str) -> None:
        full = self._full_name(table)
        stream = self._streams.pop(full, None)
        if stream:
            try:
                stream.close()
            except Exception:
                pass

    def _send_with_retry(self, table: str, record: dict[str, Any]) -> None:
        """Send a single record, re-opening the stream on failure."""
        for attempt in range(1, _MAX_RETRIES + 1):
            try:
                stream = self._get_stream(table)
                stream.send(record, wait_for_ack=True)
                return
            except Exception as exc:
                logger.warning(
                    "Zerobus send failed (attempt %d/%d) for %s: %s",
                    attempt, _MAX_RETRIES, self._full_name(table), exc,
                )
                self._close_stream(table)  # force re-open next attempt
                if attempt < _MAX_RETRIES:
                    time.sleep(_RETRY_BACKOFF_BASE ** attempt)
                else:
                    raise

    # ── public API ──────────────────────────────────────────────────────────

    def send_batch(self, table: str, records: list[dict[str, Any]]) -> int:
        """Send a list of records to a Delta table via Zerobus.

        Returns the number of successfully ingested records.
        """
        if not records:
            return 0

        sent = 0
        for record in records:
            try:
                self._send_with_retry(table, record)
                sent += 1
            except Exception:
                logger.error(
                    "Dropping record for %s after %d retries",
                    self._full_name(table), _MAX_RETRIES,
                )

        logger.info(
            "Zerobus → %s: %d/%d records ingested",
            self._full_name(table), sent, len(records),
        )
        return sent

    def close(self) -> None:
        """Close all open streams gracefully."""
        for full, stream in list(self._streams.items()):
            try:
                stream.close()
                logger.debug("Closed Zerobus stream for %s", full)
            except Exception:
                pass
        self._streams.clear()
