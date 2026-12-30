"""Deploy the dev environment only when explicitly invoked. Never trigger a DAG."""

import argparse

import yaml
from aws_session import aws as aws_cli, check_account
from package import DIST, ROOT, RUNTIME, package


def aws(*args, output=True):
    return aws_cli(*args, output=output, region=REGION)


def outputs(stack):
    result = aws("cloudformation", "describe-stacks", "--stack-name", stack)
    return {entry["OutputKey"]: entry["OutputValue"] for entry in result["Stacks"][0]["Outputs"]}


def deploy_stack(stack, template, **parameters):
    args = [
        "cloudformation",
        "deploy",
        "--stack-name",
        stack,
        "--template-file",
        ROOT / "infra" / template,
        "--capabilities",
        "CAPABILITY_IAM",
        "--no-fail-on-empty-changeset",
    ]
    if parameters:
        args += ["--parameter-overrides", *(f"{key}={value}" for key, value in parameters.items())]
    aws(*args, output=False)


def upload(path, bucket, key):
    return aws("s3api", "put-object", "--bucket", bucket, "--key", key, "--body", str(path))


def deploy(args):
    check_account(REGION)
    spark = outputs(args.spark_stack)
    if args.check_data:
        missing = []
        for key, tables in [
            ("PreparedDatabaseName", ["ompf", "y1dpf"]),
            ("DatamartsDatabaseName", ["vw_loan_confi_d"]),
        ]:
            database = spark[key]
            names = aws("glue", "get-tables", "--database-name", database, "--query", "TableList[].Name")
            for table in tables:
                full_name = f"{database}.{table}"
                if table in names:
                    print(f"Đã có bảng  {full_name}", flush=True)
                else:
                    missing.append(full_name)
                    print(f"Thiếu bảng  {full_name}", flush=True)
        if missing:
            raise SystemExit(
                f"Thiếu {len(missing)}/3 bảng Glue đầu vào. "
                "Nạp dữ liệu và đăng ký các bảng còn thiếu trước khi chạy DAG CIC Loan."
            )
        print("Đủ 3 bảng Glue. Chưa kiểm tra dữ liệu của từng phân vùng.")
        return
    settings = yaml.safe_load((ROOT / "dags/optima_mwaa.yml").read_text())
    profile = spark["EmrEc2InstanceProfileName"]
    ec2_role = aws("iam", "get-instance-profile", "--instance-profile-name", profile)["InstanceProfile"]["Roles"][
        0
    ]
    if settings["profile"] == "cdp" and not settings["cdp_packages"].startswith("s3://"):
        raise ValueError("Set cdp_packages in optima_mwaa.yml before deploying cdp")
    # Validate the Spark build before incurring any NAT or MWAA charges.
    config = package(spark, region=REGION)
    if not args.dags_only:
        deploy_stack(args.stack + "-network", "foundation.yml")
    network = outputs(args.stack + "-network")
    bucket = network["SourceBucket"]
    config["subnet_id"] = network["PrivateSubnetA"]
    (DIST / "mwaa/dags/optima_mwaa.yml").write_text(yaml.safe_dump(config, sort_keys=False))
    if config["profile"] == "spark-app":
        for file in [
            RUNTIME,
            *(
                DIST / "spark" / key
                for key in ("bootstrap.sh", "spark_app.zip", "spark_env.zip", "deps.zip", "main.py")
            ),
        ]:
            upload(file, config["infra_bucket"], f"dev/{file.name}")
    if not args.dags_only:
        version = upload(DIST / "mwaa/requirements.txt", bucket, "requirements.txt").get("VersionId")
        if not version or version == "null":
            raise RuntimeError("MWAA needs a versioned requirements.txt object. Check S3 versioning.")
        deploy_stack(
            args.stack,
            "mwaa.yml",
            **network,
            ServiceRole=config["service_role"],
            Ec2Role=ec2_role["RoleName"],
            RequirementsVersion=version,
        )

    # Put libraries and settings before the files that register DAGs. Never delete unrelated S3 keys.
    dag_dir = DIST / "mwaa/dags"
    files = [p for p in dag_dir.rglob("*") if p.is_file()]
    for file in sorted(files, key=lambda p: (p.name.endswith("_dag.py"), str(p))):
        upload(file, bucket, "dags/" + file.relative_to(dag_dir).as_posix())
    print("MWAA", outputs(args.stack)["AirflowUrl"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--region", default="ap-southeast-1")
    parser.add_argument("--spark-stack", default="spark-app-dev")
    parser.add_argument("--stack", default="optima-mwaa-dev")
    parser.add_argument("--check-data", action="store_true", help="Read-only check of the three Glue inputs")
    parser.add_argument(
        "--dags-only", action="store_true", help="Refresh Spark and DAG files on an existing stack"
    )
    options = parser.parse_args()
    REGION = options.region
    deploy(options)
