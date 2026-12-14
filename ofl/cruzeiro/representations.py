"""Exact numeric JSON and empty CSV fields for missing observations."""

import csv
import hashlib
import io
import json

from fastapi.encoders import jsonable_encoder
from starlette.requests import Request
from starlette.responses import Response

OUTPUT_VERSION = b"cruzeiro-http-v1:"


def file_etag(fingerprint: str, checksum: str) -> str:
    """Prepare a table tag from verified release content without copying file bytes."""
    identity = (
        OUTPUT_VERSION
        + fingerprint.encode()
        + b"application/vnd.apache.parquet:"
        + checksum.encode()
    )
    return '"' + hashlib.sha256(identity).hexdigest() + '"'


def data_response(
    request: Request, version, payload, *, media_type="application/json", headers=None, etag=None
):
    """Hash the exact representation and evaluate conditional reads after authorization."""
    if not isinstance(payload, bytes):
        payload = json.dumps(
            jsonable_encoder(payload), allow_nan=False, separators=(",", ":")
        ).encode()
    if etag is None:
        identity = OUTPUT_VERSION + version.run_id.encode() + media_type.encode() + payload
        etag = '"' + hashlib.sha256(identity).hexdigest() + '"'
    output_headers = {"ETag": etag, **(headers or {})}
    matches = [
        value.strip().removeprefix("W/")
        for value in request.headers.get("if-none-match", "").split(",")
    ]
    if etag in matches or "*" in matches:
        return Response(status_code=304, headers=output_headers)
    return Response(payload, media_type=media_type, headers=output_headers)


def observation_response(request, version, rows, continuation, format, *, attribution):
    """Serialize the bounded page without casting decimals or nonfinite floats."""
    headers = {}
    if continuation:
        headers["X-Next-Cursor"] = continuation
    if attribution.license_url:
        headers["Link"] = f'<{attribution.license_url}>; rel="license"'
    if format == "csv":
        output = io.StringIO(newline="")
        writer = csv.writer(output)
        writer.writerow(["date", "value"])
        writer.writerows((row.date.isoformat(), row.value) for row in rows)
        return data_response(
            request, version, output.getvalue().encode(), media_type="text/csv", headers=headers
        )
    # The refresh refuses infinite values and turns NaN into None, so every other value's text is a JSON number.
    observations = [
        f'{{"date":"{row.date}","value":{"null" if row.value is None else row.value}}}'
        for row in rows
    ]
    payload = (
        '{"snapshot_id":'
        + json.dumps(version.run_id)
        + ',"observations":['
        + ",".join(observations)
        + '],"next_cursor":'
        + json.dumps(continuation)
        + ',"attribution":'
        + attribution.model_dump_json()
        + "}"
    ).encode()
    return data_response(request, version, payload, headers=headers)
