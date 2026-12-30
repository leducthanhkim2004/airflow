"""EMR packaging override for spark_app/metadata.py. Use the stack's Glue and S3 targets."""

import os
from pathlib import Path

from xnl.table_builder import Table
from xnl.table_builder.metadata import MetadataInitializer

MetadataInitializer.set_loader_path(Path(__file__).resolve().parent / "schemas")


def add_target_meta(metadata):
    return {
        "target_table_name": metadata.name,
        "target_db_name": os.environ["DATAMARTS_DB"],
        "target_table_location": f"s3://{os.environ['DATAMARTS_BUCKET']}/{metadata.name}",
    }


def table_metadata_task(result_name="table_metadata"):
    return Table.metadata().from_job_context().add_post_processing(add_target_meta).with_result_name(result_name)
