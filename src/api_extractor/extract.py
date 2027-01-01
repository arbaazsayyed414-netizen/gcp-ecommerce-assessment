import argparse
import hashlib
import json
import os
import time
import uuid
from datetime import datetime, timezone

import google.auth.transport.requests
import google.oauth2.id_token
import requests
from google.api_core.exceptions import PreconditionFailed
from google.cloud import storage


API_URL = os.environ["SOURCE_API_URL"].rstrip("/")
RAW_BUCKET = os.environ["RAW_BUCKET"]

PAGE_SIZE = int(os.getenv("PAGE_SIZE", "1000"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "8"))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "30"))
MAX_PAGES = int(os.getenv("MAX_PAGES", "10000"))


def get_token():
    request = google.auth.transport.requests.Request()
    return google.oauth2.id_token.fetch_id_token(request, API_URL)


def fetch_page(session, entity, offset, start, end):
    params = {
        "limit": PAGE_SIZE,
        "offset": offset
    }

    if entity == "orders":
        params["start_time"] = start
        params["end_time"] = end

    for attempt in range(MAX_RETRIES + 1):
        try:
            response = session.get(
                f"{API_URL}/api/v1/{entity}",
                params=params,
                headers={"Authorization": f"Bearer {get_token()}"},
                timeout=REQUEST_TIMEOUT
            )

            if response.status_code in (429, 500, 502, 503, 504):
                if attempt == MAX_RETRIES:
                    response.raise_for_status()

                time.sleep(min(2 ** attempt, 30))
                continue

            response.raise_for_status()
            return response, attempt

        except (requests.exceptions.Timeout,
                requests.exceptions.ConnectionError):
            if attempt == MAX_RETRIES:
                raise

            time.sleep(min(2 ** attempt, 30))

    raise RuntimeError("API request failed after retries")


def upload_file(bucket, object_name, content):
    digest = hashlib.sha256(content).hexdigest()
    blob = bucket.blob(object_name)
    blob.metadata = {"sha256": digest}

    try:
        blob.upload_from_string(
            content,
            content_type="application/json",
            if_generation_match=0
        )
    except PreconditionFailed:
        existing = bucket.get_blob(object_name)
        if not existing or not existing.metadata:
            raise
        if existing.metadata.get("sha256") != digest:
            raise RuntimeError(f"GCS object already exists: {object_name}")

    return digest


def extract(args):
    started = time.monotonic()
    run_id = args.run_id or (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        + "_" + uuid.uuid4().hex[:8]
    )

    prefix = (
        f"api/entity={args.entity}/"
        f"window_start={args.start}/"
        f"window_end={args.end}/"
        f"run_id={run_id}"
    )

    bucket = storage.Client().bucket(RAW_BUCKET)
    session = requests.Session()

    pages = []
    offset = 0
    total_records = 0
    retry_count = 0

    try:
        for page_number in range(MAX_PAGES):
            response, retries = fetch_page(
                session, args.entity, offset, args.start, args.end
            )
            retry_count += retries

            payload = response.json()
            records = payload["data"]
            next_offset = payload["next_offset"]

            if not isinstance(records, list):
                raise ValueError("API data field is not a list")

            content = response.content
            object_name = f"{prefix}/pages/page_{page_number:06d}.json"

            digest = upload_file(bucket, object_name, content)

            pages.append({
                "page_number": page_number,
                "offset": offset,
                "records": len(records),
                "bytes": len(content),
                "sha256": digest,
                "object": object_name
            })

            total_records += len(records)

            if next_offset is None:
                break

            if int(next_offset) <= offset:
                raise ValueError("Pagination did not advance")

            offset = int(next_offset)

        else:
            raise RuntimeError(f"Exceeded MAX_PAGES={MAX_PAGES}")

        manifest = {
            "status": "SUCCESS",
            "entity": args.entity,
            "run_id": run_id,
            "window_start": args.start,
            "window_end": args.end,
            "window_filter_enabled": args.entity == "orders",
            "total_pages": len(pages),
            "total_records_including_duplicates": total_records,
            "retry_count": retry_count,
            "duration_seconds": round(time.monotonic() - started, 2),
            "pages": pages
        }

        manifest_bytes = json.dumps(
            manifest, indent=2, sort_keys=True
        ).encode("utf-8")

        manifest_digest = upload_file(
            bucket, f"{prefix}/manifest.json", manifest_bytes
        )

        marker = json.dumps({
            "status": "SUCCESS",
            "run_id": run_id,
            "manifest_sha256": manifest_digest,
            "completed_at": datetime.now(timezone.utc).isoformat()
        }).encode("utf-8")

        upload_file(bucket, f"{prefix}/_SUCCESS", marker)

        print(
            f"Extraction completed: {total_records} records, "
            f"{len(pages)} pages"
        )

    finally:
        session.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--entity",
        choices=["orders", "customers", "products"],
        default="orders"
    )
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--run-id")

    extract(parser.parse_args())
