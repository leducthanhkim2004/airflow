"""Shared AWS CLI profile selection and account check for the dev deployment."""
import json
import os
import subprocess

PROFILE = os.getenv("AWS_PROFILE") or os.getenv("AWS_DEFAULT_PROFILE")
REGION = os.getenv("REGION", "ap-southeast-1")


def aws(*args, output=True, region=REGION):
    cmd = ["aws", "--no-cli-pager", "--region", region]
    if PROFILE:
        cmd.extend(["--profile", PROFILE])
    cmd.extend(args)
    if output:
        cmd.extend(["--output", "json"])
    try:
        result = subprocess.run(cmd, stdout=subprocess.PIPE if output else None, text=True, check=True)
    except FileNotFoundError:
        raise SystemExit("Không tìm thấy AWS CLI trong PATH.") from None
    except subprocess.CalledProcessError as exc:
        if args[:2] == ("sts", "get-caller-identity"):
            raise SystemExit(
                f"Không xác thực được AWS profile {PROFILE or 'default'} ({region}). "
                "Kiểm tra AWS_PROFILE. Với profile đăng nhập qua trình duyệt, chạy make aws-login."
            ) from None
        raise SystemExit(f"AWS CLI failed at {' '.join(args[:2])} (exit {exc.returncode}).") from None
    if output:
        return json.loads(result.stdout)


def check_account(region=REGION):
    account = aws("sts", "get-caller-identity", region=region)["Account"]
    expected = os.getenv("EXPECTED_ACCOUNT")
    if expected and account != expected:
        raise SystemExit(f"Sai tài khoản AWS ({account}). Cần {expected}. Dừng trước khi triển khai.")
    print(f"AWS profile {PROFILE or 'default'} | account {account} | {region}", flush=True)


if __name__ == "__main__":
    check_account()
