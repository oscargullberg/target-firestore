"""Firestore sink implementation for the Singer SDK."""

from __future__ import annotations

import decimal
import json
from typing import Any, Optional

import zstandard as zstd
from google.cloud import firestore
from google.cloud.firestore_v1.bulk_writer import BulkWriter, BulkWriterOptions
from singer_sdk.sinks import BatchSink

# 90% of Firestore's 1MB document size limit to leave room for metadata
MAX_RECORD_SIZE_BYTES = 0.9 * 1024 * 1024

# Estimated overhead for document structure in bytes
DOC_STRUCTURE_OVERHEAD_BYTES = 1000


def to_serializable(obj: object) -> object:
    """Convert non-serializable types to serializable ones.

    Args:
        obj: The object to sanitize

    Returns:
        The sanitized object
    """
    if isinstance(obj, decimal.Decimal):
        return str(obj)
    if isinstance(obj, dict):
        return {k: to_serializable(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_serializable(v) for v in obj]
    return obj


class FirestoreSink(BatchSink):
    """Firestore target sink class.

    This sink writes data to Google Cloud Firestore using the BulkWriter API.
    """

    compressor = zstd.ZstdCompressor(level=3)

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialize the sink.

        Args:
            *args: Variable length argument list.
            **kwargs: Arbitrary keyword arguments.
        """
        super().__init__(*args, **kwargs)
        self._client: firestore.Client | None = None
        self._bulk_writer: BulkWriter | None = None
        self.logger.debug({"event": "init", "config_keys": list(self.config)})

    @property
    def client(self) -> firestore.Client:
        if not self._client:
            try:
                self._client = firestore.Client(
                    project=self.config.get("gcp_project_id"),
                )
                self.logger.info("Initialized Firestore client")
            except Exception:
                self.logger.exception("Failed to initialize Firestore client")
                raise
        return self._client

    @property
    def bulk_writer(self) -> BulkWriter:
        if not self._bulk_writer:
            try:
                opts = BulkWriterOptions(
                    initial_ops_per_second=500,
                    max_ops_per_second=500,
                )
                self._bulk_writer = self.client.bulk_writer(options=opts)
                self.logger.info("Initialized Firestore BulkWriter")
            except Exception:
                self.logger.exception("Failed to initialize Firestore BulkWriter")
                raise
        return self._bulk_writer

    def start_batch(self, context: dict) -> None:
        """Start a new batch.

        Args:
            context: The batch context.
        """
        context["records"] = []

    def process_record(self, record: dict, context: dict) -> None:
        """Process a single record.

        Args:
            record: The record to process.
            context: The batch context.
        """
        context["records"].append(record)

    def _prepare_json_blob_document(
        self, record: dict, id_field: str, *, use_compression: bool
    ) -> Optional[tuple[dict, int]]:
        serializable = to_serializable(record)
        blob_bytes = json.dumps(serializable).encode("utf-8")

        is_compressed = False
        if use_compression:
            try:
                blob_bytes = self.compressor.compress(blob_bytes)
                is_compressed = True
            except (zstd.ZstdError, ValueError, TypeError) as e:
                self.logger.warning(
                    {
                        "event": "compression_failed",
                        "error": str(e),
                        "action": "storing_uncompressed",
                    }
                )

        doc_data = {
            id_field: record.get(id_field),
            "data": blob_bytes,
            "_meta": {
                "format": "json",
                "compressed": is_compressed,
                "compression": "zstd" if is_compressed else None,
            },
        }

        size_bytes = len(blob_bytes) + DOC_STRUCTURE_OVERHEAD_BYTES
        if size_bytes >= MAX_RECORD_SIZE_BYTES:
            self.logger.error(
                {
                    "event": "record_too_large",
                    "size_bytes": size_bytes,
                    "max_size": MAX_RECORD_SIZE_BYTES,
                }
            )
            return None

        return doc_data, size_bytes

    def process_batch(self, context: dict) -> None:
        """Process records and write to Firestore using BulkWriter."""
        records = context.pop("records", [])
        total_records = len(records)
        if not records:
            return

        self.logger.info({"event": "process_batch_start", "count": total_records})

        collection = self.config["firestore_collection"]
        id_field = self.config["document_id_field"]
        store_as_json_blob = self.config.get("store_as_json_blob", False)
        compress_json_blob = self.config.get("compress_json_blob", False)
        writer = self.bulk_writer

        write_count = 0
        for rec in records:
            doc_id = rec.get(id_field)

            if doc_id is None:
                self.logger.error(
                    {
                        "event": "skip",
                        "reason": "no_document_id",
                        "keys": list(rec),
                    }
                )
                continue

            try:
                if store_as_json_blob:
                    result = self._prepare_json_blob_document(
                        rec, id_field, use_compression=compress_json_blob
                    )
                else:
                    serializable = to_serializable(rec)
                    result = (serializable, 0)

                if result is None:
                    self.logger.warning(
                        {
                            "event": "prepare_result_none",
                        }
                    )
                    continue

                doc_data, _ = result
                doc_ref = self.client.collection(collection).document(str(doc_id))
                writer.set(doc_ref, doc_data)
                write_count += 1

            except (
                ValueError,
                TypeError,
                KeyError,
                firestore.exceptions.FirestoreError,
            ) as e:
                self.logger.exception(
                    {
                        "event": "record_preparation_error",
                        "error": str(e),
                    }
                )
                continue

        if write_count > 0:
            self.logger.info(
                {
                    "event": "flush_batch_start",
                    "count": write_count,
                }
            )
            writer.flush()

        self.logger.info(
            {
                "event": "flush_batch_finish",
                "count": write_count,
            }
        )

    def clean_up(self) -> None:
        """Clean up resources.

        Closes the BulkWriter and flushes any remaining writes.
        """
        self.logger.info("Starting sink cleanup...")
        if self._bulk_writer:
            self.logger.info("Closing BulkWriter and flushing remaining writes.")
            self._bulk_writer.close()
        super().clean_up()
