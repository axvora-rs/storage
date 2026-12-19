"""Exercise ignored provider tests against disposable GitHub Actions services."""

import argparse
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

SECRET_VALUES = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
# Public Azurite emulator credential, https://learn.microsoft.com/azure/storage/common/storage-use-azurite
AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="


def redact(value):
    for secret in sorted(SECRET_VALUES, key=len, reverse=True):
        if secret:
            value = value.replace(secret, "[REDACTED]")
    return value


def port_from_env(name):
    value = int(os.environ[name])
    if not 1024 <= value <= 65535:
        raise RuntimeError(f"{name} must be an unprivileged loopback port")
    return value


def wait_for(check, description, seconds=150):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except (OSError, ValueError):
            pass
        time.sleep(1)
    raise RuntimeError(f"{description} readiness timed out")


def run_test(args, package, feature, target, test, variables):
    command = ["cargo", f"+{args.toolchain}"]
    if args.cargo_config:
        command.extend(["--config", str(args.cargo_config)])
    command.extend(
        [
            "test",
            "--locked",
            "-p",
            package,
            "--features",
            feature,
            "--test",
            target,
            "--",
            "--ignored",
            "--exact",
            test,
            "--test-threads=1",
        ]
    )
    result = subprocess.run(
        command,
        cwd=args.repo,
        env=os.environ | variables,
        text=True,
        capture_output=True,
        timeout=1800,
        check=False,
    )
    output = result.stdout + "\n" + result.stderr
    ran = re.search(rf"^test {re.escape(test)} \.\.\. ok\s*$", output, re.MULTILINE)
    count = re.search(
        r"^test result: ok\. 1 passed; 0 failed; 0 ignored;", output, re.MULTILINE
    )
    if result.returncode or not ran or not count:
        print(redact(output), file=sys.stderr)
        raise RuntimeError(f"{target} failed or did not execute exactly one test")
    print(f"{target} / {test} passed", flush=True)


def azure(args):
    from azure.core.exceptions import AzureError
    from azure.storage.blob import BlobServiceClient

    port = port_from_env("AXVORA_CI_AZURE_PORT")
    SECRET_VALUES.append(AZURITE_KEY)
    name = f"axvora-live-{uuid.uuid4().hex}"
    client = BlobServiceClient(
        f"http://127.0.0.1:{port}/devstoreaccount1",
        credential=AZURITE_KEY,
        api_version="2021-08-06",
        retry_total=0,
        connection_timeout=2,
        read_timeout=2,
    )

    def ready():
        try:
            client.create_container(name)
            return True
        except AzureError:
            return False

    try:
        wait_for(ready, "Azurite")
        run_test(
            args,
            "axvora-storage",
            "azure",
            "azure_live",
            "azure_store_round_trips_against_azurite",
            {
                "AXVORA_TEST_AZURE_PORT": str(port),
                "AXVORA_TEST_AZURE_CONTAINER": name,
            },
        )
    finally:
        client.close()


def s3(args):
    port = port_from_env("AXVORA_CI_S3_PORT")
    access, secret = (
        os.environ["AXVORA_CI_S3_ACCESS_KEY"],
        os.environ["AXVORA_CI_S3_SECRET_KEY"],
    )
    SECRET_VALUES.extend([access, secret])

    def ready():
        try:
            with OPENER.open(
                f"http://127.0.0.1:{port}/minio/health/ready", timeout=2
            ) as response:
                return response.status == 200
        except urllib.error.HTTPError:
            return False

    wait_for(ready, "MinIO")
    run_test(
        args,
        "axvora-storage",
        "s3",
        "s3_live",
        "s3_store_round_trips_against_minio",
        {
            "AXVORA_TEST_S3_PORT": str(port),
            "AXVORA_TEST_S3_ACCESS_KEY": access,
            "AXVORA_TEST_S3_SECRET_KEY": secret,
        },
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path.cwd())
    parser.add_argument("--cargo-config", type=Path)
    parser.add_argument("--toolchain", default="1.94.0")
    args = parser.parse_args()
    args.repo = args.repo.resolve()
    if args.cargo_config:
        args.cargo_config = args.cargo_config.resolve()
    for test in (azure, s3):
        test(args)


if __name__ == "__main__":
    try:
        main()
    except (
        RuntimeError,
        subprocess.SubprocessError,
        OSError,
        KeyError,
        ValueError,
        ImportError,
    ) as error:
        print(redact(f"provider conformance failed: {error}"), file=sys.stderr)
        sys.exit(1)
