"""Opens a service URL that a stage names, within what the worker allows."""

from __future__ import annotations

from typing import TYPE_CHECKING
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, OpenerDirector, build_opener

from stabilize.tasks.addresses import UnresolvedHostError
from stabilize.tasks.http.guarded_opener import build_guarded_handlers
from stabilize.tasks.http.url_guard import host_of, origin_of, validate_url_safety
from stabilize.tasks.worker_policy import PRIVATE_HOSTS, NotAllowedError

if TYPE_CHECKING:
    from http.client import HTTPMessage
    from typing import IO
    from urllib.request import Request

    from stabilize.tasks.worker_policy import WorkerPolicy


class NoRedirect(HTTPRedirectHandler):
    """Raises the answer of a server that redirects as an ``HTTPError``."""

    def redirect_request(
        self, req: Request, fp: IO[bytes], code: int, msg: str, headers: HTTPMessage, newurl: str
    ) -> Request | None:
        return None


def same_server(url: str, *others: str) -> bool:
    """Whether *url* has the scheme, host and port of one of *others*."""
    try:
        return origin_of(url) in [origin_of(other) for other in others if other]
    except ValueError:
        return False


def stage_opener(policy: WorkerPolicy, key: str, url: str) -> OpenerDirector:
    """An opener for the URL in *key*, which follows no redirect and connects to allowed addresses only.

    Raises:
        NotAllowedError: The URL is not http or https, or its host is private and the worker does not list it
        URLError: The name of the host cannot be resolved now
    """
    try:
        if policy.lists_host(host_of(url)):
            return build_opener(NoRedirect())
        validate_url_safety(url, policy.refuses)
    except UnresolvedHostError as error:
        raise URLError(str(error)) from error
    except ValueError as error:
        web = urlsplit(url).scheme.lower() in {"http", "https"}
        hint = f" The worker allows private hosts in {PRIVATE_HOSTS}." if web else ""
        raise NotAllowedError(f"'{key}': {error}.{hint}") from error
    return build_opener(NoRedirect(), *build_guarded_handlers(policy.refuses, None))
