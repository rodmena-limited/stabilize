"""HTTP response processing functions."""

from __future__ import annotations

import contextlib
import json
import logging
from http.client import HTTPException
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.error import HTTPError

from stabilize.redaction import redact_userinfo
from stabilize.tasks.http.constants import CHUNK_SIZE, DEFAULT_MAX_RESPONSE_SIZE
from stabilize.tasks.http.failure import (
    HTTP_STATUS,
    INVALID_REQUEST,
    NO_RESPONSE,
    RESPONSE_TOO_LARGE,
    ResponseTooLargeError,
    failure,
    require_complete,
    transport_code,
)
from stabilize.tasks.http.utils import decode_body, format_error, get_charset
from stabilize.tasks.result import TaskResult
from stabilize.tasks.secret_values import masked

if TYPE_CHECKING:
    from collections.abc import Callable
    from http.client import HTTPResponse

logger = logging.getLogger(__name__)


def process_response(
    response: HTTPResponse | HTTPError | None,
    context: dict[str, Any],
    url: str,
    elapsed_ms: int,
    continue_on_failure: bool,
    body_read: Callable[[], None] | None = None,
    save_to: str | None = None,
    hidden: list[str] | None = None,
) -> TaskResult:
    """Process HTTP response and build TaskResult.

    Args:
        response: HTTP response or error object
        context: Request context with response handling options
        url: Original request URL
        elapsed_ms: Request duration in milliseconds
        continue_on_failure: Whether to return failed_continue on error
        body_read: Called once the body has been read to its end
        save_to: The checked path that the body is written to
        hidden: Texts to mask in the URL

    Returns:
        TaskResult with response data or error
    """
    if response is None:
        return failure("No response received", NO_RESPONSE)

    # Extract status and headers
    response_obj: HTTPResponse | HTTPError
    if isinstance(response, HTTPError):
        # HTTPError
        status_code = response.code
        response_headers = dict(response.headers)
        response_obj = response
    else:
        # HTTPResponse
        status_code = response.status
        response_headers = dict(response.headers)
        response_obj = response

    content_type = response_headers.get("Content-Type", "")
    try:
        content_length = int(response_headers.get("Content-Length", 0))
    except (TypeError, ValueError):
        content_length = 0  # malformed header must not crash response handling

    # Get final URL (after redirects)
    reached = response_obj.geturl() if hasattr(response_obj, "geturl") else url
    final_url = redact_userinfo(masked(reached, hidden or []))

    # Download to file or read body
    max_size = context.get("max_response_size", DEFAULT_MAX_RESPONSE_SIZE)
    parse_json = context.get("parse_json", False)

    body: str = ""
    body_json: dict[str, Any] | list[Any] | None = None

    try:
        if save_to:
            bytes_written = 0
            with Path(save_to).open("wb") as f:
                while chunk := response_obj.read(CHUNK_SIZE):
                    bytes_written += len(chunk)
                    if bytes_written > max_size:
                        raise ResponseTooLargeError(f"Response exceeds max size ({max_size} bytes)")
                    f.write(chunk)
            require_complete(response_obj, bytes_written)
            if body_read is not None:
                body_read()
            body = masked(context.get("download_to") or save_to, hidden or [])
            content_length = bytes_written
        else:
            body_bytes = response_obj.read(max_size + 1)
            if len(body_bytes) > max_size:
                raise ResponseTooLargeError(f"Response exceeds max size ({max_size} bytes)")
            require_complete(response_obj, len(body_bytes))
            if body_read is not None:
                body_read()

            body = decode_body(body_bytes, get_charset(content_type))
            content_length = len(body_bytes)

            if parse_json:
                with contextlib.suppress(json.JSONDecodeError):
                    body_json = json.loads(body)

    except (ValueError, TimeoutError, ConnectionError, HTTPException) as e:
        if isinstance(e, ValueError):
            error, code = str(e), RESPONSE_TOO_LARGE if isinstance(e, ResponseTooLargeError) else INVALID_REQUEST
        else:
            error, code = format_error(e), transport_code(e)
        return failure(
            error,
            code,
            continue_on_failure=continue_on_failure,
            outputs={"status_code": status_code, "response_status": status_code, "url": final_url},
        )

    # Build outputs
    outputs: dict[str, Any] = {
        "status_code": status_code,
        "headers": response_headers,
        "body": body,
        "elapsed_ms": elapsed_ms,
        "url": final_url,
        "content_type": content_type,
        "content_length": content_length,
        "response_status": status_code,
        "response_headers": response_headers,
        "response_body": body,
    }

    if body_json is not None:
        outputs["body_json"] = body_json
        outputs["response_body_json"] = body_json

    # Check expected status
    expected_status = context.get("expected_status")
    if expected_status is not None:
        if isinstance(expected_status, int):
            expected_status = [expected_status]

        if status_code not in expected_status:
            error_msg = f"Unexpected status {status_code}, expected {expected_status}"
            return failure(
                error_msg, HTTP_STATUS, continue_on_failure=continue_on_failure, outputs=outputs, context=outputs
            )
        # Status is in expected list - this is success
        logger.debug("HTTPTask success (expected status %s)", status_code)
        return TaskResult.success(outputs=outputs)

    # Success for 2xx, failure otherwise
    if 200 <= status_code < 300:
        logger.debug("HTTPTask success: %s", status_code)
        return TaskResult.success(outputs=outputs)
    return failure(
        f"HTTP {status_code}", HTTP_STATUS, continue_on_failure=continue_on_failure, outputs=outputs, context=outputs
    )
