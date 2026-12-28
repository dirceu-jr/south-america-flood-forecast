#!/usr/bin/env python3
"""Upload processed GloFAS v5.0 sparse H3 JSON snapshots from data/processed/ to Cloudflare R2."""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import boto3
from dotenv import load_dotenv


def _collect_upload_files(processed_dir: Path) -> list[Path]:
    all_files = sorted(processed_dir.rglob("*.json"))
    sharded_res_dirs = {
        p.parents[1]
        for p in all_files
        if p.parent.name == "ts" and p.parents[1].name.startswith("res")
    }
    selected: list[Path] = []
    for path in all_files:
        # Skip monolithic timeseries.json when 5-char prefix shards exist (keeps Workers RAM < 128 MB)
        if path.name == "timeseries.json" and path.parent in sharded_res_dirs:
            continue
        selected.append(path)
    return selected


def _upload_via_s3(
    files: list[Path],
    processed_dir: Path,
    bucket: str,
    account_id: str,
    access_key: str,
    secret_key: str,
    workers: int,
) -> int:
    s3 = boto3.client(
        "s3",
        endpoint_url=f"https://{account_id}.r2.cloudflarestorage.com",
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="auto",
    )

    def _put(file_path: Path) -> tuple[str, float]:
        key = file_path.relative_to(processed_dir).as_posix()
        s3.upload_file(
            str(file_path),
            bucket,
            key,
            ExtraArgs={
                "ContentType": "application/json",
                "CacheControl": "public, max-age=3600",
            },
        )
        return key, file_path.stat().st_size / 1024.0

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = [pool.submit(_put, fp) for fp in files]
        for idx, fut in enumerate(as_completed(futures), start=1):
            key, size_kb = fut.result()
            if idx <= 5 or idx == len(files) or idx % 25 == 0:
                print(f"[r2] ({idx}/{len(files)}) Uploaded s3://{bucket}/{key} ({size_kb:.1f} KB)")

    print(f"[done] Uploaded {len(files)} forecast snapshot files to R2 bucket '{bucket}'.")
    return 0


def _upload_via_wrangler(
    files: list[Path],
    processed_dir: Path,
    bucket: str,
    wrangler_bin: str,
    workers: int,
) -> int:
    def _put(file_path: Path) -> tuple[str, float]:
        key = file_path.relative_to(processed_dir).as_posix()
        cmd = [
            wrangler_bin,
            "r2",
            "object",
            "put",
            f"{bucket}/{key}",
            "--file",
            str(file_path),
            "--content-type",
            "application/json",
            "--cache-control",
            "public, max-age=3600",
            "--remote",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True)
        if res.returncode != 0:
            raise RuntimeError(f"wrangler put failed for {key}: {res.stderr.strip() or res.stdout.strip()}")
        return key, file_path.stat().st_size / 1024.0

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = [pool.submit(_put, fp) for fp in files]
        for idx, fut in enumerate(as_completed(futures), start=1):
            key, size_kb = fut.result()
            if idx <= 5 or idx == len(files) or idx % 25 == 0:
                print(f"[r2/wrangler] ({idx}/{len(files)}) Uploaded {bucket}/{key} ({size_kb:.1f} KB)")

    print(f"[done] Uploaded {len(files)} forecast snapshot files to R2 bucket '{bucket}' via Wrangler.")
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Upload GloFAS v5.0 H3 JSON snapshots to Cloudflare R2.")
    parser.add_argument("--bucket", default=None, help="R2 bucket name (default: R2_BUCKET_NAME or glofas-south-america-forecasts)")
    parser.add_argument("--wrangler", action="store_true", help="Upload via local Wrangler OAuth session instead of S3 API keys")
    parser.add_argument("--wrangler-bin", default=None, help="Path to wrangler binary (when using --wrangler)")
    parser.add_argument("--workers", type=int, default=8, help="Parallel upload threads (default: 8)")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    project_root = Path(__file__).resolve().parents[1]
    load_dotenv(project_root / ".env")

    bucket = (args.bucket or os.environ.get("R2_BUCKET_NAME", "glofas-south-america-forecasts")).strip()
    processed_dir = project_root / "data" / "processed"
    json_files = _collect_upload_files(processed_dir)
    if not json_files:
        print(f"ERROR: No processed JSON files found in {processed_dir}. Run ingest_glofas.py first.", file=sys.stderr)
        return 1

    if args.wrangler:
        wrangler_bin = args.wrangler_bin or shutil.which("wrangler")
        if not wrangler_bin:
            print("ERROR: wrangler binary not found in PATH. Pass --wrangler-bin.", file=sys.stderr)
            return 1
        return _upload_via_wrangler(json_files, processed_dir, bucket, wrangler_bin, args.workers)

    account_id = os.environ.get("R2_ACCOUNT_ID", "").strip()
    access_key = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    secret_key = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()

    if not all([account_id, access_key, secret_key, bucket]):
        print(
            "ERROR: Set R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, and R2_BUCKET_NAME in .env "
            "(or pass --wrangler for local OAuth upload).",
            file=sys.stderr,
        )
        return 1

    return _upload_via_s3(json_files, processed_dir, bucket, account_id, access_key, secret_key, args.workers)


if __name__ == "__main__":
    raise SystemExit(main())
