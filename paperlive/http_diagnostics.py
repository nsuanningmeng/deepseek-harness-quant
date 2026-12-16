"""Best-effort HTTP failure metadata. Never log a body, headers or parsing errors."""
from contextlib import closing, suppress
import json
import re
import socket
from threading import Thread
import time
import unicodedata
from urllib.parse import urlsplit


# Reject a full buffer: a valid JSON prefix need not be the whole document.
_READ_LIMIT = 64 * 1024
_READ_SECONDS = 0.1
_MESSAGE_LIMIT = 200
_MASK = '[REDACTED]'

# Discard the entire tail at a sensitive label. Quoted, multi-word and
# truncated credentials must not leave a suffix behind.
_SENSITIVE = re.compile(
    r'(?:proxy[ _-]?)?authorization|(?<![a-z])auth(?![a-z])|bearer|basic\s|(?:api|access|secret|private)[ _-]*key|key|'
    r'token|secret|passw(?:or)?d|cookie|credential|signature|session|sk[ _-]|'
    r'(?:request|req|trace|correlation|span|client|user|account|org)[ ._-]*(?:id|no\b|number)|'
    r'(?:req|trace|msg|org)[_.-]|\bid\s*[:=]|'
    r'密钥|秘钥|令牌|口令|密码|凭证|请求[ ._-]*(?:ID|号|编号|标识)|追踪|跟踪|'
    r'[a-f0-9]{8}-[a-f0-9]{4}-|[a-f0-9]{12,}|\d{7,}|[a-z0-9_+/.=-]{32,}', re.I)
_ECHO = re.compile(
    r'https?:|www\.|@|[{}\[\]<>\\]|'
    r'prompt|payload|headers?|body|messages|input|system|content|response|curl|'
    r'request\s*[:=]|(?:GET|POST|PUT)\s+/|'
    r'请求体|请求头|提示词|输入内容|响应体|原文', re.I)


def _message(value, key):
    # Bound normalization work, leaving lookahead for labels at the cut.
    text = unicodedata.normalize('NFKC', value.strip()[:2 * _MESSAGE_LIMIT])
    if not text or any(unicodedata.category(c) in ('Cc', 'Cf', 'Cs') for c in text):
        return None
    if key and (key in value or key in text):
        return _MASK
    # Inspect before truncation, including labels straddling the boundary.
    marker = _SENSITIVE.search(text)
    prefix = text[:marker.start()].rstrip() if marker else text
    if _ECHO.search(prefix):
        return _MASK
    if marker and len(prefix) < _MESSAGE_LIMIT:
        prefix = (prefix[:_MESSAGE_LIMIT - len(_MASK) - 1] + ' ' + _MASK).strip()
    return prefix[:_MESSAGE_LIMIT]


def _reject_constant(_):
    raise ValueError


def _fields(raw, key):
    body = json.loads(raw.decode('utf-8'), parse_constant=_reject_constant)
    error = body.get('error', body) if isinstance(body, dict) else None
    if not isinstance(error, dict):
        return {}
    result = {}
    for field in ('type', 'code'):
        value = error.get(field)
        if field == 'code' and type(value) is int and abs(value) < 10**7:
            if not key or key not in str(value):
                result[field] = value
        elif isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,63}', value):
            if not _SENSITIVE.search(value) and (not key or key not in value):
                result[field] = value
    value = error.get('message')
    if isinstance(value, str):
        message = _message(value, key)
        if message:
            result['message'] = message
    return result


def capture_http_error(exc, origin, deadline, key):
    """Take at most one bounded read within the original request's remaining time."""
    started = False
    try:
        target = urlsplit(exc.geturl())
        end = min(deadline, time.monotonic() + _READ_SECONDS)
        if (target.scheme + '://' + target.netloc != origin or time.monotonic() >= end
                or type(exc.code) is not int or not 400 <= exc.code <= 599):
            return None
        response = exc.fp
        sock = getattr(getattr(getattr(response, 'fp', None), 'raw', None), '_sock', None)
        result = {}

        def read():
            # The reader owns close(), which can itself wait for a buffered I/O
            # lock. Never join it without a deadline, even on a slow chunk header.
            with suppress(Exception), closing(exc):
                if time.monotonic() < end:
                    raw = response.read(_READ_LIMIT)
                    if (0 < len(raw) < _READ_LIMIT and not getattr(response, 'length', None)
                            and time.monotonic() < end):
                        result.update(_fields(raw, key))

        reader = Thread(target=read, daemon=True)
        reader.start()
        started = True
        reader.join(max(0, end - time.monotonic()))
        if reader.is_alive():
            if sock is not None:
                sock.shutdown(socket.SHUT_RDWR)
            return None
        if result and time.monotonic() < end:
            return result
    except Exception:
        # Even a failed close, invalid URL, decoder recursion or interrupted read
        # must leave the original HTTP classification and exception untouched.
        pass
    finally:
        if not started:
            with suppress(Exception):
                exc.close()
    return None
