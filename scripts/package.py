"""Prepare MWAA files and the independent EMR payload without changing ../spark-app."""

import hashlib
from pathlib import Path
import runpy
import shutil
import subprocess
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

import yaml

ROOT = Path(__file__).resolve().parents[1]
SPARK = ROOT.parent / "spark-app"
DIST = ROOT / "dist"
RUNTIME = DIST / "python38.tar.gz"


def archive(folder, target, base, overrides=None):
    with ZipFile(target, "w", ZIP_DEFLATED) as out:
        for path in sorted(folder.rglob("*")):
            if path.is_file() and "__pycache__" not in path.parts and path.name != ".DS_Store":
                if path.suffix not in (".pyc", ".env"):
                    source = (overrides or {}).get(path, path)
                    out.write(source, path.relative_to(base))


def spark_files(destination, outputs, region):
    # Reuse spark-app's whitelist of pure Python distributions and non-secret env fields.
    renderer = runpy.run_path(str(SPARK / "scripts/render_env.py"))
    from spark_env.loader import find_suspicious_entries, parse_env

    if outputs:
        values = renderer["build_values"](outputs, "dev", region)
    else:
        local = parse_env((SPARK / "spark_env/dev.env").read_text())
        values = {k: local[k] for k in ("ENV", "AWS_DEFAULT_REGION", *renderer["OUTPUT_TO_ENV"].values())}
    if find_suspicious_entries(values) or values["ENV"] != "dev" or values["AWS_DEFAULT_REGION"] != region:
        raise ValueError("Check spark_env/dev.env and the region of the Spark stack")
    destination.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as temp:
        deps = Path(temp) / "deps"
        subprocess.run([SPARK / ".venv/bin/python", "-B", SPARK / "scripts/build_deps.py", deps], check=True)
        archive(deps, destination / "deps.zip", deps)
    archive(
        SPARK / "spark_app",
        destination / "spark_app.zip",
        SPARK,
        {SPARK / "spark_app/metadata.py": ROOT / "infra/spark_metadata.py"},
    )
    with ZipFile(destination / "spark_env.zip", "w", ZIP_DEFLATED) as out:
        for name in ("__init__.py", "loader.py"):
            out.write(SPARK / "spark_env" / name, "spark_env/" + name)
        out.writestr("spark_env/dev.env", renderer["render"](values))
    shutil.copyfile(SPARK / "main.py", destination / "main.py")
    shutil.copyfile(ROOT / "infra/bootstrap.sh", destination / "bootstrap.sh")
    result = subprocess.run([SPARK / ".venv/bin/python", "-IB", ROOT / "scripts/check_spark.py"],
                            capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr[-3000:])
    print("Spark ZIP imports, metadata and destination OK")
    return values["INFRA_BUCKET"]


def package(outputs=None, region="ap-southeast-1"):
    config = yaml.safe_load((ROOT / "dags/optima_mwaa.yml").read_text())
    config["region"] = region
    if config["profile"] not in ("cdp", "spark-app"):
        raise ValueError("Unknown Spark profile")
    if config["profile"] == "spark-app":
        if config["env"] != "dev" or region != "ap-southeast-1":
            raise ValueError("The sibling Spark stack and xflow are configured for dev in ap-southeast-1")
        with RUNTIME.open("rb") as handle:
            config["runtime_sha256"] = hashlib.file_digest(handle, "sha256").hexdigest()
        config["infra_bucket"] = spark_files(DIST / "spark", outputs, region)
    if outputs:
        config["infra_bucket"] = outputs["InfraBucketName"]
        config["service_role"] = outputs["EmrServiceRoleName"]
        config["instance_profile"] = outputs["EmrEc2InstanceProfileName"]

    bundle = DIST / "mwaa"
    if bundle.exists():
        shutil.rmtree(bundle)
    for file in (ROOT / "dags").rglob("*"):
        if file.is_file() and (file.suffix in {".py", ".yml"} or file.name == ".airflowignore"):
            target = bundle / file.relative_to(ROOT)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(file, target)
    (bundle / "dags/optima_mwaa.yml").write_text(yaml.safe_dump(config, sort_keys=False))
    shutil.copyfile(ROOT / "requirements.txt", bundle / "requirements.txt")
    print(f"Prepared {config['profile']} in {bundle}")
    return config


if __name__ == "__main__":
    package()
