"""Exercise the packaged Python imports on the local Spark interpreter without starting EMR."""

from pathlib import Path
from tempfile import TemporaryDirectory
import shutil
import sys
import zipfile

source = Path(__file__).resolve().parents[1] / "dist/spark"
with TemporaryDirectory() as temp:
    for name in ("spark_app.zip", "deps.zip", "spark_env.zip"):
        with zipfile.ZipFile(source / name) as archive:
            assert archive.testzip() is None
        sys.path.insert(0, shutil.copyfile(str(source / name), str(Path(temp) / name)))
    from spark_env.loader import load_packaged_env

    load_packaged_env()
    from loguru import logger

    logger.remove()
    from spark_app import jobs
    from xflow.job import JobManager
    from xnl.data_quality import job_comparator

    assert ".zip/" in jobs.__file__ and ".zip/" in sys.modules["xflow.job"].__file__
    assert jobs.AutomatedCicLoanJob.__module__.endswith(".automated_cic_loan")
    print("Spark ZIP imports OK")
    import os
    import yaml
    from unittest.mock import MagicMock
    from xflow.context import JobContext
    from spark_app.extract.config import Config

    with zipfile.ZipFile(source / "spark_app.zip") as archive:
        schema = yaml.safe_load(archive.read("spark_app/schemas/automated_cic_loan.yaml"))
    ctx = JobContext(
        spark=MagicMock(),
        config=Config().set_config({"env": "test", "get_value_fn": lambda *args: "test"}),
        actual_date="2026-09-01",
        job_name="automated_cic_loan",
        src_table_schemas={"automated_cic_loan": schema},
    )
    job = jobs.AutomatedCicLoanJob(ctx)
    flow = job._create_job_flow()
    job._add_task_result_to_context(flow[0](ctx), flow[0].task_function)
    assert ctx["target_db_name"] == os.environ["DATAMARTS_DB"]
    assert ctx["target_table_location"] == f"s3://{os.environ['DATAMARTS_BUCKET']}/{schema['name']}"
    print("Spark metadata and destination OK")
