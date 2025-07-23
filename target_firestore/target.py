"""firestore target class."""

from __future__ import annotations

from singer_sdk import typing as th
from singer_sdk.target_base import Target

from target_firestore.sinks import FirestoreSink


class TargetFirestore(Target):
    """Target for writing data to Google Firestore."""

    name = "target-firestore"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "gcp_project_id",
            th.StringType(nullable=False),
            required=True,
            title="GCP Project ID",
            description="Your Google Cloud Project ID where Firestore is located.",
        ),
        th.Property(
            "firestore_collection",
            th.StringType(nullable=False),
            required=True,
            title="Firestore Collection",
            description="The Firestore collection to write records to.",
        ),
        th.Property(
            "document_id_field",
            th.StringType(nullable=False),
            required=True,
            title="Document ID Field",
            description=(
                "The field name in the incoming records to use as the "
                "Firestore document ID. Ensure this field provides unique IDs."
            ),
        ),
        th.Property(
            "store_as_json_blob",
            th.BooleanType(),
            default=False,
            description=(
                "Store each record as a JSON-serialized blob in the 'data' field. "
                "When enabled, each document will contain the document ID field and a 'data' "
                "field containing the entire record as a JSON blob."
            ),
        ),
        th.Property(
            "compress_json_blob",
            th.BooleanType(),
            default=False,
            description=(
                "Compress JSON blobs using zstd compression. "
                "Only applies when store_as_json_blob is enabled."
            ),
        ),
    ).to_dict()

    default_sink_class = FirestoreSink


if __name__ == "__main__":
    TargetFirestore.cli()
