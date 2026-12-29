"""HTTPTask for making HTTP requests using Python stdlib.

This module provides HTTPTask with:
- All HTTP methods (GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS)
- JSON and form-encoded request bodies
- File upload (multipart/form-data)
- File download (streaming)
- Custom headers and authentication (Basic, Bearer)
- Retry logic with configurable backoff
- SSL/TLS configuration (verification, client certs)
- Placeholder substitution in URL, headers, and body
- Secret masking in logs

Zero external dependencies - uses only Python stdlib.
"""

from __future__ import annotations

import logging
import time
from datetime import timedelta
from http.client import HTTPException
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.error import HTTPError, URLError
from urllib.request import BaseHandler, HTTPSHandler, build_opener

from resilient_circuit import ExponentialDelay, RetryWithBackoffPolicy
from resilient_circuit.exceptions import RetryLimitReached

from stabilize.models.stage.planned_digests import declared_or_current, guarded_context
from stabilize.redaction import redact_userinfo
from stabilize.tasks.addresses import is_blocked as _is_blocked
from stabilize.tasks.http.constants import (
    DEFAULT_RETRY_ON_STATUS,
    DEFAULT_TIMEOUT,
    RESPONSE_CONTEXT_KEYS,
    SUPPORTED_METHODS,
)
from stabilize.tasks.http.failure import BLOCKED_ADDRESS, INVALID_REQUEST, failure, refused, transport_code
from stabilize.tasks.http.guarded_opener import build_guarded_handlers
from stabilize.tasks.http.kept import kept_session
from stabilize.tasks.http.request import build_request
from stabilize.tasks.http.response import process_response
from stabilize.tasks.http.ssl_context import build_ssl_context
from stabilize.tasks.http.url_guard import CarefulRedirectHandler, host_of, validate_url_safety
from stabilize.tasks.http.url_guard import validate_url_safety as _validate_url_safety
from stabilize.tasks.http.utils import (
    format_error,
    substitute_placeholders,
)
from stabilize.tasks.secret_values import masked, secret_values, url_forms, without_secrets
from stabilize.tasks.worker_policy import GuardedTask

if TYPE_CHECKING:
    from collections.abc import Callable
    from http.client import HTTPResponse

    from stabilize.models.stage import StageExecution
    from stabilize.tasks.http.kept import KeptSession
    from stabilize.tasks.result import TaskResult

logger = logging.getLogger(__name__)


class HTTPTask(GuardedTask):
    """Make HTTP requests using Python's stdlib urllib.

    Supports all standard HTTP methods, file upload/download, authentication,
    retries, and SSL/TLS configuration with zero external dependencies.

    Context Parameters:
        url (str): Request URL (required)
        method (str): HTTP method - GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS
                      (default: GET)

        Request Body (mutually exclusive):
            body (str|bytes): Raw request body
            json (dict): JSON body (auto-serialized, sets Content-Type)
            form (dict): Form-encoded body (application/x-www-form-urlencoded)

        Headers & Auth:
            headers (dict): Custom request headers
            auth (tuple|list): Basic auth as [username, password]
            bearer_token (str): Bearer token for Authorization header

        File Upload (multipart/form-data):
            upload_file (str): Path to file to upload, in a directory the worker allows
                (STABILIZE_TASK_FILE_ROOTS, by default its working directory)
            upload_field (str): Form field name (default: "file")
            upload_filename (str): Override filename in upload
            upload_form (dict): Additional form fields with upload

        File Download:
            download_to (str): Path to save response body (streams large files), in such a directory

        Timeouts & Retries:
            timeout (int|float): Request timeout in seconds (default: 30)
            retries (int): Number of retries on transient failure (default: 0)
            retry_delay (float): Delay between retries in seconds (default: 1.0)
            retry_on_status (list[int]): Status codes to retry (default: [502, 503, 504])

        SSL/TLS:
            verify_ssl (bool): Verify SSL certificates (default: True)
            ca_cert (str): Path to CA certificate bundle
            client_cert (str): Path to client certificate for mTLS
            client_key (str): Path to client private key for mTLS

        Response Handling:
            expected_status (int|list[int]): Expected status code(s), fail if mismatch
            max_response_size (int): Max response body in bytes (default: 10MB)
            parse_json (bool): Auto-parse JSON response body (default: False)

        Error Handling:
            continue_on_failure (bool): Return failed_continue instead of terminal
            secrets (list[str]): Context keys to mask in logs
            keep_alive (bool): Send on a kept connection to the host and keep it after (default: False)

    Outputs:
        response_status (int): HTTP response status
        response_headers (dict): Response headers
        response_body (str): Response body (or file path if download_to)
        response_body_json (dict|list|None): Parsed JSON (if parse_json=True and valid)
        status_code, headers, body, body_json: the same four values under their names
            before 0.35.0, written until 2.0.0. A downstream stage does not send
            ``headers`` or ``body`` it only received this way; it sends the ones it declares.
        elapsed_ms (int): Request duration in milliseconds
        url (str): Final URL after redirects
        content_type (str): Response Content-Type header
        content_length (int): Response body size in bytes

    Examples:
        # Simple GET
        context = {"url": "https://api.example.com/users"}

        # POST with JSON
        context = {
            "url": "https://api.example.com/users",
            "method": "POST",
            "json": {"name": "John", "email": "john@example.com"},
            "parse_json": True,
        }

        # With authentication
        context = {
            "url": "https://api.example.com/private",
            "bearer_token": "my-api-token",
        }

        # File upload
        context = {
            "url": "https://api.example.com/upload",
            "method": "POST",
            "upload_file": "/path/to/file.pdf",
            "upload_field": "document",
        }

        # File download
        context = {
            "url": "https://example.com/large-file.zip",
            "download_to": "/tmp/downloaded.zip",
        }

        # With retries
        context = {
            "url": "https://api.example.com/flaky",
            "retries": 3,
            "retry_delay": 2.0,
        }
    """

    request_context_keys: tuple[str, ...] = ("url", "headers", "body")
    reset_context_keys: tuple[str, ...] = RESPONSE_CONTEXT_KEYS

    def execute(self, stage: StageExecution) -> TaskResult:
        """Execute HTTP request."""
        sessions: list[KeptSession] = []
        try:
            return without_secrets(self._execute(stage, sessions), stage.context)
        finally:
            for session in sessions:
                session.settle()

    def _execute(self, stage: StageExecution, sessions: list[KeptSession]) -> TaskResult:
        context = guarded_context(stage.context, "http")
        continue_on_failure = context.get("continue_on_failure", False)
        secrets = context.get("secrets") or []
        hidden = url_forms(secret_values(secrets, context))

        # Extract and validate URL
        url = declared_or_current(context, "url")
        if not url:
            return failure("No 'url' specified in context", INVALID_REQUEST)

        # Substitute placeholders in URL
        url = substitute_placeholders(url, context, secrets)

        # SSRF protection: block requests to private/loopback addresses
        check_url, is_blocked, lists_host = self._address_rules()
        if not context.get("allow_private_urls", False):
            try:
                check_url(url)
            except ValueError as e:
                return failure(masked(str(e), hidden), BLOCKED_ADDRESS)

        # Validate method
        method = context.get("method", "GET").upper()
        if method not in SUPPORTED_METHODS:
            return failure(f"Unsupported method '{method}'. Supported: {sorted(SUPPORTED_METHODS)}", INVALID_REQUEST)

        # Build request
        try:
            save_to = self._allowed_files(context)
            request, body_bytes = build_request(method, url, context, secrets)
        except ValueError as e:
            return failure(str(e), INVALID_REQUEST)
        except FileNotFoundError as e:
            return failure(f"File not found: {e}", INVALID_REQUEST)

        # Build SSL context
        ssl_context = build_ssl_context(context)

        # Build opener with SSRF-safe redirect handling AND connect-time peer
        # enforcement. Validating the hostname alone is a TOCTOU: urllib
        # resolves the name again when it connects, so a rebinding attacker can
        # answer the two lookups differently. The guarded handlers check the
        # address the socket actually reached.
        allow_private = context.get("allow_private_urls", False)
        opener_handlers: list[BaseHandler] = [CarefulRedirectHandler(None if allow_private else check_url)]
        kept: KeptSession | None = None
        if context.get("keep_alive"):
            kept, kept_handlers = kept_session(
                context,
                allow_private=allow_private,
                is_blocked=is_blocked,
                ssl_context=ssl_context,
                lists_host=lists_host,
                private_hosts=self._private_hosts(),
            )
            sessions.append(kept)
            opener_handlers.extend(kept_handlers)
        elif allow_private:
            if ssl_context:
                opener_handlers.append(HTTPSHandler(context=ssl_context))
        else:
            opener_handlers.extend(build_guarded_handlers(is_blocked, ssl_context, lists_host))
        _opener = build_opener(*opener_handlers)

        # Retry configuration
        retries = context.get("retries", 0)
        # POST/PATCH are not idempotent: a retry after a timeout or 5xx can
        # duplicate the side effect on the server. Default keeps the existing
        # behavior (retries apply to all methods when enabled); set
        # retry_non_idempotent=False to restrict retries to idempotent methods.
        if retries and not context.get("retry_non_idempotent", True) and method in {"POST", "PATCH"}:
            logger.debug("Retries disabled for non-idempotent %s (retry_non_idempotent=False)", method)
            retries = 0
        retry_delay = context.get("retry_delay", 1.0)
        retry_on_status = context.get("retry_on_status", DEFAULT_RETRY_ON_STATUS)
        timeout = context.get("timeout", DEFAULT_TIMEOUT)

        # Logging (mask secrets)
        log_url = redact_userinfo(masked(url, hidden))
        logger.debug("HTTPTask %s %s", method, log_url)

        # Execute with retries using resilient-circuit
        start_time = time.time()
        last_error: Exception | None = None
        last_response: HTTPResponse | HTTPError | None = None

        # Create retry configuration with exponential backoff
        http_backoff = ExponentialDelay(
            min_delay=timedelta(seconds=retry_delay),
            max_delay=timedelta(seconds=retry_delay * 10),
            factor=2,
            jitter=0.1,
        )

        # Custom exception for retryable status codes
        class RetryableStatusError(Exception):
            """Raised when response has a retryable status code."""

            def __init__(self, response: HTTPResponse) -> None:
                self.response = response
                super().__init__(f"Retryable status: {response.status}")

        def should_retry(e: Exception) -> bool:
            """Check if error should trigger retry."""
            if refused(e):
                # An SSRF refusal is deterministic; retrying re-resolves the
                # name, which is the attacker's second chance.
                return False
            if isinstance(e, RetryableStatusError):
                return True
            if isinstance(e, HTTPError) and e.code in retry_on_status:
                return True
            return bool(isinstance(e, (URLError, TimeoutError, OSError, HTTPException)))

        http_retry_policy = RetryWithBackoffPolicy(
            max_retries=retries,
            backoff=http_backoff,
            should_handle=should_retry,
        )

        @http_retry_policy
        def make_request() -> HTTPResponse | HTTPError:
            nonlocal last_error
            try:
                if not allow_private:
                    check_url(url)
                resp: HTTPResponse = _opener.open(
                    request,
                    data=body_bytes,
                    timeout=timeout,
                )

                # Check if we should retry based on status
                if resp.status in retry_on_status:
                    logger.debug("HTTPTask got %s, will retry", resp.status)
                    raise RetryableStatusError(resp)

            except HTTPError as e:
                last_error = e
                if e.code in retry_on_status:
                    logger.debug("HTTPTask got HTTP %s, will retry", e.code)
                    raise  # Let retry policy handle it
                # Non-retryable HTTP error - return it for processing
                return e

            except (URLError, TimeoutError, OSError, HTTPException) as e:
                last_error = e
                logger.debug("HTTPTask error: %s, will retry", masked(format_error(e), hidden))
                raise
            else:
                return resp

        # Execute with retry
        if retries > 0:
            try:
                last_response = make_request()
            except RetryLimitReached as e:
                # Max retries exceeded - use last error or response
                cause = e.__cause__
                if cause is not None:
                    if isinstance(cause, RetryableStatusError):
                        last_response = cause.response
                    elif isinstance(cause, HTTPError):
                        last_response = cause
                    elif isinstance(cause, Exception):
                        last_error = cause
            except RetryableStatusError as e:
                # Shouldn't happen, but handle gracefully
                last_response = e.response
            except (ValueError, OSError) as e:
                # An SSRF refusal from the pre-connect revalidation or the
                # connect-time peer guard is not retryable and must not escape
                # as an unhandled exception.
                last_error = e
        else:
            # No retries configured - single attempt
            try:
                if not allow_private:
                    check_url(url)
                response = _opener.open(
                    request,
                    data=body_bytes,
                    timeout=timeout,
                )
                last_response = response
            except HTTPError as e:
                last_response = e
            except ValueError as e:
                # The pre-connect revalidation and the connect-time peer guard
                # both refuse by raising. Without this the task would escape
                # execute() with an unhandled exception rather than returning a
                # terminal TaskResult, turning a blocked request into a crash.
                last_error = e
            except (URLError, TimeoutError, OSError, HTTPException) as e:
                last_error = e

        elapsed_ms = int((time.time() - start_time) * 1000)

        # Handle connection/timeout errors
        if last_response is None and last_error is not None:
            attempt = {"elapsed_ms": elapsed_ms, "url": log_url}
            return failure(
                masked(format_error(last_error), hidden),
                transport_code(last_error),
                continue_on_failure=continue_on_failure,
                outputs=attempt,
                context=attempt,
            )

        # Process response
        return process_response(
            response=last_response,
            context=context,
            url=url,
            elapsed_ms=elapsed_ms,
            continue_on_failure=continue_on_failure,
            body_read=kept.body_read if kept is not None else None,
            save_to=save_to,
            hidden=hidden,
        )

    def _private_hosts(self) -> tuple[str, ...]:
        """The private hosts of a policy given to the constructor; the environment of the worker names none here."""
        return self.policy.private_hosts if self.policy is not None else ()

    def _address_rules(
        self,
    ) -> tuple[Callable[[str], None], Callable[[Any], bool], Callable[[str], bool] | None]:
        """The check of a URL, the check of a connected address, and the names that may have any address."""
        policy = self.policy
        if policy is None or not policy.private_hosts:
            return _validate_url_safety, _is_blocked, None

        def check_url(url: str) -> None:
            if not policy.lists_host(host_of(url)):
                validate_url_safety(url, policy.refuses)

        return check_url, policy.refuses, policy.lists_host

    def _allowed_files(self, context: dict[str, Any]) -> str | None:
        """Put the checked paths of the files to read into *context*; return the one of ``download_to``."""
        policy = self.worker_policy()
        for key in ("ca_cert", "client_cert", "client_key"):
            if context.get(key):
                context[key] = policy.allowed_file(key, context[key])
        if upload := context.get("upload_file"):
            context.setdefault("upload_filename", Path(upload).name)
            context["upload_file"] = policy.allowed_file("upload_file", upload)
        download = context.get("download_to")
        return policy.allowed_file("download_to", download) if download else None
