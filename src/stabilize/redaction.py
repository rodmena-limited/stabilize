"""Redaction helpers for values that must never reach logs or stored state."""

from __future__ import annotations

import re

_MASKED_KEYWORDS = "password|passfile|sslpassword|oauth_client_secret|scram_client_key|scram_server_key"
_KEYWORDS = (
    _MASKED_KEYWORDS + "|host|hostaddr|port|dbname|user|require_auth|channel_binding|connect_timeout|client_encoding"
    "|options|application_name|fallback_application_name|keepalives|keepalives_idle|keepalives_interval"
    "|keepalives_count|tcp_user_timeout|replication|gssencmode|sslmode|requiressl|sslnegotiation|sslcompression"
    "|sslcert|sslkey|sslkeylogfile|sslcertmode|sslrootcert|sslcrl|sslcrldir|sslsni|requirepeer"
    "|ssl_min_protocol_version|ssl_max_protocol_version|min_protocol_version|max_protocol_version|krbsrvname|gsslib"
    "|gssdelegation|service|servicefile|target_session_attrs|load_balance_hosts|oauth_issuer|oauth_client_id"
    "|oauth_scope"
)
_VALUE = r"(?:'(?:[^'\\]|\\.)*'|(?!')(?:\\.|[^\s\\])*)"
_SECRET_RE = re.compile(rf"(?i)\b({_MASKED_KEYWORDS})\s*=\s*")
_VALUE_RE = re.compile(rf"(?s){_VALUE}")
_REST_RE = re.compile(rf"(?is)(?:\s+(?:{_KEYWORDS})\s*=\s*{_VALUE})*\s*\Z")
_NEXT_PART_RE = re.compile(rf"(?i)\s+(?:{_KEYWORDS})\s*=|\n")

_ECHO_LIMIT = 200


def redact_userinfo(url: str) -> str:
    """Return *url* with any userinfo password replaced by ``***``.

    Splits on the LAST ``@`` so that a password containing ``@`` or ``/`` --
    neither of which a malformed URL is obliged to percent-encode -- is
    covered rather than partially echoed.
    """
    scheme, separator, rest = url.partition("://")
    if not separator:
        rest = url

    userinfo, at_sign, hostpart = rest.rpartition("@")
    if not at_sign:
        return url

    user, colon, _password = userinfo.partition(":")
    if not colon:
        return url

    prefix = f"{scheme}://" if separator else ""
    return f"{prefix}{user}:***@{hostpart}"


def _redact_bare_userinfo(url: str) -> str:
    """Redact ``scheme://user:secret`` where the ``@host`` is missing.

    A DSN typed without its host still carries a password, and the echo path
    exists precisely for DSNs that failed to parse. A colon whose right-hand
    side is not a port number is treated as a password.
    """
    scheme, separator, rest = url.partition("://")
    if not separator:
        rest = url
    if "@" in rest:
        return url

    authority, slash, tail = rest.partition("/")
    head, colon, candidate = authority.partition(":")
    if not colon or not candidate or candidate.isdigit():
        return url

    prefix = f"{scheme}://" if separator else ""
    return f"{prefix}{head}:***{slash}{tail}"


def _mask_keyword_secrets(text: str, *, keep_message: bool) -> str:
    """*text* with the value of each libpq secret replaced.

    A value ends where libpq ends it, if only libpq keywords follow. Otherwise a part of the secret may
    stand behind that place. All text after it is then masked, or with *keep_message* the text up to the
    next libpq keyword or the end of the line.
    """
    kept: list[str] = []
    position = 0
    while (secret := _SECRET_RE.search(text, position)) is not None:
        kept.append(f"{text[position : secret.start()]}{secret.group(1)}=***")
        value = _VALUE_RE.match(text, secret.end())
        position = value.end() if value is not None else secret.end()
        if value is not None and _REST_RE.match(text, position):
            continue
        following = _NEXT_PART_RE.search(text, position) if keep_message else None
        position = following.start() if following is not None else len(text)
    return "".join([*kept, text[position:]])


def redact_db_url(url: str) -> str:
    """Return *url* safe to echo in an error message.

    Covers every DSN form an operator may supply: ``postgres://`` userinfo,
    a host-less ``user:password``, and libpq keyword/value secrets. Control
    characters are escaped so a crafted value cannot forge a second log line,
    and the result is length-capped. Where the end of a keyword's secret is
    not clear, the rest of the text is masked too.
    """
    redacted = _mask_keyword_secrets(_redact_bare_userinfo(redact_userinfo(url)), keep_message=False)
    redacted = redacted.encode("unicode_escape").decode("ascii")
    if len(redacted) > _ECHO_LIMIT:
        redacted = f"{redacted[:_ECHO_LIMIT]}... (truncated)"
    return redacted


_URL_TOKEN_RE = re.compile(r"[^\s\"']*://[^\s\"']+")


def redact_text(text: str) -> str:
    """Return *text* with the password of every DSN it quotes, and every libpq keyword secret, replaced by ``***``.

    For messages that may quote a DSN back, such as a psycopg error raised
    while parsing a connection string. Only the URLs inside the text are
    rewritten; the rest of the message is kept. Control characters are
    escaped; the length is not capped.
    """
    redacted = _URL_TOKEN_RE.sub(lambda m: _redact_bare_userinfo(redact_userinfo(m.group(0))), text)
    redacted = _mask_keyword_secrets(redacted, keep_message=True)
    return redacted.encode("unicode_escape").decode("ascii")


_KV_SECRET_VALUE_RE = re.compile(rf"(?i)\b(?:{_MASKED_KEYWORDS})\s*=\s*('(?:[^'\\]|\\.)*'|.*?)(?=\s+[A-Za-z_]+\s*=|$)")

_MIN_BARE_FRAGMENT = 4


def _secret_fragments(source: str) -> list[str]:
    fragments: list[str] = []
    for token in _URL_TOKEN_RE.findall(source) or [source]:
        _scheme, separator, rest = token.partition("://")
        if separator:
            userinfo, at_sign, _host = rest.rpartition("@")
            _user, colon, password = userinfo.partition(":")
            if at_sign and colon and password:
                fragments.append(password)
    for match in _KV_SECRET_VALUE_RE.finditer(source):
        value = match.group(1).strip().strip("'")
        if value:
            fragments.append(value)
            fragments.extend(value.split())
    return sorted({f for f in fragments if f}, key=len, reverse=True)


def redact_against(text: str, source: str) -> str:
    """Return *text* with every password fragment found in *source* removed, then :func:`redact_text` applied.

    For an error raised while parsing *source*: libpq quotes back whatever
    part of the input it could not tokenise, which for an unquoted password
    containing a space is the part after the space.
    """
    for fragment in _secret_fragments(source):
        text = text.replace(f'"{fragment}"', '"***"')
        if len(fragment) >= _MIN_BARE_FRAGMENT:
            text = text.replace(fragment, "***")
    text = _QUOTED_RE.sub(lambda m: _redact_quoted_input(m.group(1), source), text)
    return redact_text(text)


_QUOTED_RE = re.compile(r'"([^"]*)"')
_SAFE_WORD_RE = re.compile(r"[A-Za-z0-9_.+=\-]*")
_SAFE_SCHEME_RE = re.compile(r"[A-Za-z][A-Za-z0-9+.!\-]*")
_SAFE_HOST_RE = re.compile(r"[A-Za-z0-9_.\-:/\[\]]+")


def _redact_quoted_input(fragment: str, source: str) -> str:
    """Render a fragment of *source* that libpq quoted back, showing only parts that cannot hold a credential."""
    if not fragment or fragment not in source or _SAFE_WORD_RE.fullmatch(fragment):
        return f'"{fragment}"'
    scheme = fragment.partition("://")[0] if "://" in fragment else ""
    host = fragment.rpartition("@")[2] if "@" in fragment else ""
    rendered = f"{scheme}://" if _SAFE_SCHEME_RE.fullmatch(scheme) else ""
    rendered += "***"
    if _SAFE_HOST_RE.fullmatch(host):
        rendered += f"@{host}"
    return f'"{rendered}"'
