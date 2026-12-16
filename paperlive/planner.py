"""Bounded JSON-only AI proposals. No tools or brokerage calls are available."""
from datetime import datetime
from copy import deepcopy
from contextlib import contextmanager, suppress
from dataclasses import dataclass
import hashlib
from math import ceil
import os
from pathlib import Path
import re
import secrets
import socket
import tempfile
from threading import Timer
import time
from urllib.request import Request, build_opener, HTTPRedirectHandler, ProxyHandler
from urllib.parse import urlsplit
from urllib.error import HTTPError, URLError
from uuid import uuid4
import json
import yaml

from .http_diagnostics import capture_http_error


def _json_digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                    separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def _request_payload(system, data, model, max_tokens, response_format, reasoning_effort=None):
    payload = {'model': model, 'stream': False, 'max_tokens': max_tokens,
               'messages': [{'role': 'system', 'content': system},
                            {'role': 'user', 'content': json.dumps(data, ensure_ascii=False)}]}
    if response_format is not None:
        payload['response_format'] = deepcopy(response_format)
    if reasoning_effort:
        payload['reasoning_effort'] = reasoning_effort
    return payload


@dataclass(frozen=True)
class BoundJsonResponse:
    """Local transport receipt; none of these identity fields come from the model."""
    value: dict
    raw_content: str
    receipt: dict
    # Local observations for diagnostics, independent of the receipt being checked.
    requested_model: str | None = None
    http_status: int | None = None


def bind_json_response(system, data, value, *, binding, model, provider,
                       max_tokens, timeout, response_format=None, raw_content=None, reasoning_effort=None,
                       http_status=None):
    """Bind the parsed completion at the synchronous request boundary.

    This is an integrity/provenance record, not a claim that the model understood
    its input, and does not authenticate a provider's internal processing.
    """
    content = json.dumps(value, ensure_ascii=False) if raw_content is None else raw_content
    payload = _request_payload(system, data, model, max_tokens, response_format, reasoning_effort)
    receipt = {'version': 1, 'binding': deepcopy(binding), 'binding_sha256': _json_digest(binding),
               'provider': provider, 'model': model,
               'request_sha256': _json_digest(payload), 'request_data_sha256': _json_digest(data),
               'response_sha256': _json_digest(value),
               'raw_content_sha256': hashlib.sha256(content.encode()).hexdigest(),
               'max_tokens': max_tokens, 'timeout_seconds': timeout}
    if reasoning_effort:
        receipt['reasoning_effort'] = reasoning_effort
    # Detect accidental mutation of local metadata (including budgets). This is
    # an integrity checksum, not a signature against an attacker with file access.
    receipt['receipt_sha256'] = _json_digest(receipt)
    return BoundJsonResponse(deepcopy(value), content, receipt, requested_model=model, http_status=http_status)


def validate_bound_json_response(result, system, data, *, binding, provider,
                                 max_tokens, response_format, reasoning_effort=None):
    if not isinstance(result, BoundJsonResponse):
        raise ValueError('角色返回缺少本机请求收据')
    if not isinstance(result.value, dict) or not isinstance(result.raw_content, str):
        raise ValueError('角色原始响应结构无效')
    receipt = result.receipt
    if (not isinstance(receipt, dict) or not isinstance(receipt.get('model'), str)
            or not receipt['model'].strip() or type(receipt.get('timeout_seconds')) not in (int, float)
            or not 0 < receipt['timeout_seconds'] < float('inf')):
        raise ValueError('角色请求收据结构无效')
    content = result.raw_content.strip()
    if content.startswith('```'):
        if not content.endswith('```'):
            raise ValueError('角色原始响应结构无效')
        content = '\n'.join(content.splitlines()[1:-1])
    if json.loads(content) != result.value:
        raise ValueError('角色原始响应与解析结果不一致')
    expected = bind_json_response(system, data, result.value, binding=binding,
        model=receipt['model'], provider=provider, max_tokens=max_tokens,
        timeout=receipt['timeout_seconds'], response_format=response_format, raw_content=result.raw_content,
        reasoning_effort=reasoning_effort)
    if receipt != expected.receipt:
        raise ValueError('角色请求或响应收据与当前输入不一致')
    return deepcopy(result.value)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class AiRequestError(ValueError):
    """Exception text is local. Redacted HTTP details stay in diagnostics only."""
    def __init__(self, category, diagnostics):
        self.transport_diagnostics = {**diagnostics, 'category': category}
        detail = category
        if 'http_status' in diagnostics:
            detail += ':HTTP' + str(diagnostics['http_status'])
        super().__init__('AI请求未通过（' + detail + '），本轮不下单')


class AiConnectionChanged(ValueError):
    """A local configuration failure must never trigger provider failover."""
    def __init__(self, model, http_status=None):
        super().__init__('AI配置已改变，本轮停止分析')
        self.diagnostics = {'model': model}
        if http_status is not None:
            self.diagnostics['http_status'] = http_status


# Compatibility profile from the two macOS arm64 Claude Code 2.1.119 print-mode POSTs.
_CLAUDE_ENDPOINT = '/messages?beta=true'
_CLAUDE_SYSTEM = "You are a Claude agent, built on Anthropic's Claude Agent SDK."
_CLAUDE_HEADERS = {
    'Accept': 'application/json', 'Content-Type': 'application/json',
    'User-Agent': 'claude-cli/2.1.119 (external, sdk-cli)',
    'X-Stainless-Arch': 'arm64', 'X-Stainless-Lang': 'js', 'X-Stainless-OS': 'MacOS',
    'X-Stainless-Package-Version': '0.81.0', 'X-Stainless-Retry-Count': '0',
    'X-Stainless-Runtime': 'node', 'X-Stainless-Runtime-Version': 'v24.3.0',
    'anthropic-beta': ('claude-code-20250219,interleaved-thinking-2025-05-14,'
                       'context-management-2025-06-27,prompt-caching-scope-2026-01-05,effort-2025-11-24'),
    'anthropic-dangerous-direct-browser-access': 'true',
    'anthropic-version': '2023-06-01',
    'x-app': 'cli',
}
_CLAUDE_STREAM_LIMIT = 4 * 1024 * 1024
_CLAUDE_FINISH = {'end_turn': 'stop', 'max_tokens': 'length',
                  'tool_use': 'tool_calls', 'refusal': 'content_filter'}
_CLAUDE_STOP_REASONS = _CLAUDE_FINISH.keys() | {'stop_sequence', 'pause_turn', 'model_context_window_exceeded'}
_CLAUDE_SESSION_ID = str(uuid4())


def _renew_claude_session():
    global _CLAUDE_SESSION_ID
    _CLAUDE_SESSION_ID = str(uuid4())


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_renew_claude_session)


def _claude_device_id(runtime_dir):
    import fcntl
    path = Path(runtime_dir) / 'claude-code-identity.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    # Lock a stable inode: replacing the identity itself would release competing
    # readers onto a different inode during first use or corruption recovery.
    with path.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            with path.open('rb') as saved:
                raw = saved.read(4097)
            identity = json.loads(raw) if len(raw) <= 4096 else None
            device = identity.get('device_id') if isinstance(identity, dict) else None
            if isinstance(device, str) and re.fullmatch(r'[0-9a-fA-F]{64}', device):
                return device.lower()
        except (FileNotFoundError, ValueError, RecursionError):
            pass
        device = secrets.token_hex(32)
        temp = tempfile.NamedTemporaryFile(dir=path.parent, mode='w', delete=False)
        try:
            with temp:
                json.dump({'device_id': device}, temp)
            os.replace(temp.name, path)
        finally:
            Path(temp.name).unlink(missing_ok=True)
        return device


def _claude_cached_text(text):
    return {'type': 'text', 'text': text, 'cache_control': {'type': 'ephemeral'}}


def _anthropic_wire(system, data, *, connection, max_tokens, reasoning_effort, timeout, runtime_dir):
    base, key, model = connection
    user_id = {'device_id': _claude_device_id(runtime_dir), 'account_uuid': '',
               'session_id': _CLAUDE_SESSION_ID}
    # The CLI prefixes its system blocks with a per-request billing marker.
    # Its cch value cannot be derived from the captures. Keep only the SDK
    # identity and the caller's own system instructions and user data.
    payload = {
        'model': model,
        'messages': [{'role': 'user', 'content': [_claude_cached_text(json.dumps(data, ensure_ascii=False))]}],
        'system': [_claude_cached_text(prompt) for prompt in (_CLAUDE_SYSTEM, system) if prompt],
        'metadata': {'user_id': json.dumps(user_id, separators=(',', ':'))},
        'max_tokens': max_tokens,
        'thinking': {'type': 'adaptive'},
        'context_management': {'edits': [{'type': 'clear_thinking_20251015', 'keep': 'all'}]},
    }
    if reasoning_effort:
        payload['output_config'] = {'effort': reasoning_effort}
    payload['stream'] = True
    headers = {**_CLAUDE_HEADERS, 'x-api-key': key, 'X-Stainless-Timeout': str(ceil(timeout)),
               'X-Claude-Code-Session-Id': _CLAUDE_SESSION_ID}
    return Request(base.rstrip('/') + _CLAUDE_ENDPOINT, headers=headers, method='POST',
                   data=json.dumps(payload, ensure_ascii=False, separators=(',', ':')).encode())


def _remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError
    return seconds


@contextmanager
def _stream_deadline(response, deadline):
    # HTTPResponse.read1() may read an entire HTTP chunk header/trailer before
    # yielding any body bytes. A trickle there can reset a socket idle timeout.
    fp = getattr(response, 'fp', None)
    sock = getattr(getattr(fp, 'raw', None), '_sock', None)
    if sock is None:
        yield
        return

    def interrupt_read():
        with suppress(OSError):
            sock.shutdown(socket.SHUT_RDWR)

    timer = Timer(_remaining(deadline), interrupt_read)
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        timer.cancel()


def _sse_lines(response, deadline, diagnostics):
    partial = bytearray()
    previous_cr = False
    while True:
        _remaining(deadline)
        capacity = _CLAUDE_STREAM_LIMIT - diagnostics['response_bytes']
        try:
            chunk = response.read1(min(65536, capacity + 1))
        finally:
            # A socket interrupted mid-chunk can raise IncompleteRead instead of TimeoutError.
            _remaining(deadline)
        if not chunk:
            return
        diagnostics['response_bytes'] += len(chunk)
        if len(chunk) > capacity:
            raise AiRequestError('response_too_large', diagnostics)
        if previous_cr:
            chunk = chunk.removeprefix(b'\n')
        previous_cr = chunk.endswith(b'\r')
        lines = chunk.replace(b'\r\n', b'\n').replace(b'\r', b'\n').split(b'\n')
        for line in lines[:-1]:
            if partial:
                partial.extend(line)
                line = bytes(partial)
                partial.clear()
            yield line
        partial.extend(lines[-1])


def _anthropic_events(response, deadline, diagnostics):
    fields = []
    name = b''
    for line in _sse_lines(response, deadline, diagnostics):
        if not line:
            _remaining(deadline)
            if name == b'error':
                raise AiRequestError('provider_stream_error', diagnostics)
            if fields:
                event = json.loads(b'\n'.join(fields))
                yield event.get('type', name.decode('utf-8')), event
            fields.clear()
            name = b''
        else:
            field, _, value = line.partition(b':')
            if field == b'event':
                name = value.removeprefix(b' ')
            elif field == b'data':
                fields.append(value.removeprefix(b' '))


def _read_anthropic_stream(response, deadline, diagnostics):
    """Collect visible deltas and translate the terminal reason for the shared completion checks."""
    diagnostics.update(phase='provider_stream', response_bytes=0, content_chars=0, content_utf8_bytes=0,
                       thinking_blocks=0, thinking_chars=0, signature_chars=0, redacted_thinking_chars=0)
    parts = []
    finish = None
    tool_use = False
    for kind, event in _anthropic_events(response, deadline, diagnostics):
        if kind == 'error':
            raise AiRequestError('provider_stream_error', diagnostics)
        if kind in ('message_start', 'message_delta'):
            source = event['message'] if kind == 'message_start' else event
            usage = source.get('usage') or {}
            for key, label in (('input_tokens', 'prompt_tokens'), ('output_tokens', 'completion_tokens')):
                count = usage.get(key)
                if type(count) is int and 0 <= count <= 10**9:
                    diagnostics[label] = count
            if kind == 'message_delta':
                reason = event['delta'].get('stop_reason')
                if reason is not None:
                    diagnostics['stop_reason'] = reason if reason in _CLAUDE_STOP_REASONS else 'other'
                    finish = _CLAUDE_FINISH.get(reason)
        elif kind == 'content_block_start':
            block = event['content_block']
            if block['type'] in ('thinking', 'redacted_thinking'):
                diagnostics['thinking_blocks'] += 1
                for key, label in (('thinking', 'thinking_chars'), ('signature', 'signature_chars'),
                                   ('data', 'redacted_thinking_chars')):
                    if isinstance(block.get(key), str):
                        diagnostics[label] += len(block[key])
            elif block['type'] == 'tool_use':
                tool_use = True
        elif kind == 'content_block_delta':
            delta = event['delta']
            if delta['type'] == 'text_delta':
                parts.append(delta['text'])
                diagnostics['content_chars'] += len(delta['text'])
                diagnostics['content_utf8_bytes'] += len(delta['text'].encode('utf-8', errors='surrogatepass'))
            elif delta['type'] == 'thinking_delta':
                diagnostics['thinking_chars'] += len(delta['thinking'])
            elif delta['type'] == 'signature_delta':
                diagnostics['signature_chars'] += len(delta['signature'])
        elif kind == 'message_stop':
            if finish is None:
                break
            return {'finish_reason': finish, 'message': {'content': ''.join(parts), 'tool_calls': tool_use}}
    # A disconnect may leave a perfectly parseable JSON prefix. Require the
    # provider's terminal event before accepting it or creating a receipt.
    raise AiRequestError('invalid_response_structure', diagnostics)


class PrimaryBreaker:
    """Persisted consecutive-failure breaker for the primary model (no ledger, no secrets)."""
    def __init__(self, path, threshold, cooldown_seconds, *, now=None):
        from pathlib import Path
        self.path, self.threshold, self.cooldown = Path(path), threshold, cooldown_seconds
        self.now = now or (lambda: datetime.now().astimezone())

    def _read(self):
        try:
            value = json.loads(self.path.read_text())
            return value if isinstance(value, dict) else {}
        except (OSError, ValueError):
            return {}

    def _write(self, value):
        import os
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + '.tmp')
        tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2))
        os.replace(tmp, self.path)

    def open_until(self):
        """ISO time while the breaker skips the primary; None when the primary may be tried."""
        until = self._read().get('open_until')
        try:
            return until if until and datetime.fromisoformat(until) > self.now() else None
        except (TypeError, ValueError):
            return None

    def record_failure(self, diagnostics):
        state = self._read()
        count = state.get('consecutive_failures')
        count = (count if type(count) is int and count >= 0 else 0) + 1
        now = self.now()
        state = {'consecutive_failures': count, 'threshold': self.threshold,
                 'cooldown_seconds': self.cooldown, 'last_failure_at': now.isoformat(),
                 'last_failure': {key: diagnostics.get(key) for key in ('category', 'http_status', 'phase')
                                  if diagnostics.get(key) is not None},
                 'open_until': state.get('open_until'), 'updated_at': now.isoformat()}
        if count >= self.threshold:
            from datetime import timedelta
            state['open_until'] = (now + timedelta(seconds=self.cooldown)).isoformat()
            state['consecutive_failures'] = 0
            state['opened_at'] = now.isoformat()
        self._write(state)
        return state

    def record_success(self):
        state = self._read()
        if state.get('consecutive_failures') or state.get('open_until'):
            now = self.now().isoformat()
            self._write({'consecutive_failures': 0, 'threshold': self.threshold,
                         'cooldown_seconds': self.cooldown, 'open_until': None,
                         'last_success_at': now, 'updated_at': now})


class AiPlanner:
    def __init__(self, cfg):
        self.cfg = cfg

    def _credentials(self):
        try:
            return yaml.safe_load(Path(self.cfg['ai']['credentials_file']).read_text()) or {}
        except (ValueError, yaml.YAMLError):
            # PyYAML's marked errors can quote the credential line.
            raise ValueError('AI relay credential file is invalid') from None

    def connection(self):
        cfg = self.cfg['ai']
        settings = yaml.safe_load(Path(cfg['settings_file']).read_text())
        provider = settings.get('llm-pi-ai', {}).get('providers', {}).get(cfg['provider'])
        if not provider or provider.get('api') != 'openai-completions':
            raise ValueError('AI provider must be configured as Chat Completions')
        url = provider['baseURL'].rstrip('/')
        parsed = urlsplit(url)
        origin = parsed.scheme + '://' + parsed.netloc
        if (parsed.scheme != 'https' or parsed.username or parsed.password or parsed.query or parsed.fragment
                or origin != cfg['allowed_origin']):
            raise ValueError('AI provider requires an HTTPS base URL without embedded credentials')
        credentials = self._credentials()
        key = credentials.get(provider.get('apiKeyEnv'))
        if not isinstance(key, str) or not key.strip():
            raise ValueError('AI relay credential is not configured')
        selected = settings['agent-default-model']
        if selected['provider'] != cfg['provider']:
            raise ValueError('Default AI provider does not match the paper configuration')
        return url, key, selected['model']

    def fallback_connections(self):
        """Ordered same-provider, same-origin fallback models as [(route, connection)]; each uses its own key."""
        from .config import fallback_chain, fallback_route
        chain = fallback_chain(self.cfg['ai'])
        if not chain:
            return []
        url, _, primary = self.connection()
        credentials = self._credentials()
        result, seen = [], {primary}
        for index, fallback in enumerate(chain):
            key = credentials.get(fallback['apiKeyEnv'])
            if not isinstance(key, str) or not key.strip():
                raise ValueError('AI fallback credential is not configured')
            if fallback['model'] in seen:
                raise ValueError('AI fallback model must differ from the primary model')
            seen.add(fallback['model'])
            result.append((fallback_route(index), (url, key, fallback['model'])))
        return result

    def fallback_connection(self):
        """First fallback connection; None when not configured."""
        rows = self.fallback_connections()
        return rows[0][1] if rows else None

    def _connections(self):
        result = {'primary': self.connection(), 'fallback': None}
        result.update(self.fallback_connections())
        return result

    @staticmethod
    def _fallback_routes(connections):
        return [route for route, value in connections.items() if route != 'primary' and value is not None]

    def primary_breaker(self):
        from .config import fallback_chain
        chain = fallback_chain(self.cfg['ai'])
        fallback = chain[0] if chain else {}
        if not fallback.get('primary_failure_threshold'):
            return None
        from pathlib import Path
        return PrimaryBreaker(Path(self.cfg['runtime_dir']) / 'ai-primary-breaker.json',
                              fallback['primary_failure_threshold'], fallback['primary_cooldown_seconds'])

    def _council_request(self, connections):
        def request(system, data, route='primary', **budget):
            connection = connections.get(route)
            if connection is None:
                raise ValueError('AI备用模型未配置，本轮不下单')
            return self._request_json(system, data, connection=connection, **budget)
        return request

    def describe(self):
        try:
            url, key, model = self.connection()
            fallbacks = self.fallback_connections()
            fallback = fallbacks[0][1] if fallbacks else None
            from .council import describe_policy
            council = describe_policy(self.cfg)
            return {'configured': True, 'provider': self.cfg['ai']['provider'], 'model': model,
                    'fallback_model': fallback[2] if fallback else None,
                    'fallback_models': [row[1][2] for row in fallbacks], 'council': council}
        except Exception as exc:
            return {'configured': False, 'provider': self.cfg['ai']['provider'], 'model': '',
                    'error': str(exc) if isinstance(exc, ValueError) else 'AI 本机配置暂不可读'}

    def _request_json(self, system, data, *, connection, max_tokens, timeout, response_format=None,
                      binding=None, diagnostics=None):
        base, key, model = connection
        claude = model.startswith('claude-')
        deadline = time.monotonic() + timeout
        if connection not in self._current_connections():
            raise AiConnectionChanged(model)
        # Freeze the public request before opening the connection. The receipt
        # below must describe precisely this invocation, not a later mutation.
        data = deepcopy(data)
        binding = deepcopy(binding)
        response_format = deepcopy(response_format)
        reasoning_effort = self._reasoning_effort(model)
        if diagnostics is None:
            diagnostics = {}
        diagnostics.clear()
        diagnostics.update(phase='transport', model=model, max_tokens=max_tokens, timeout_seconds=timeout)
        if not claude:
            payload = _request_payload(system, data, model, max_tokens, response_format, reasoning_effort)
            request = Request(base + '/chat/completions', data=json.dumps(payload).encode(),
                              headers={'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json'}, method='POST')
        try:
            open_timeout = timeout
            if claude:
                request = _anthropic_wire(system, data, connection=connection, max_tokens=max_tokens,
                                          reasoning_effort=reasoning_effort, timeout=timeout,
                                          runtime_dir=self.cfg['runtime_dir'])
                open_timeout = _remaining(deadline)
            with build_opener(ProxyHandler({}), NoRedirect()).open(request, timeout=open_timeout) as response:
                status = getattr(response, 'status', None)
                if type(status) is int and 100 <= status <= 599:
                    diagnostics['http_status'] = status
                target = urlsplit(response.geturl())
                if target.scheme + '://' + target.netloc != self.cfg['ai']['allowed_origin']:
                    raise AiRequestError('unexpected_origin', diagnostics)
                if claude:
                    with _stream_deadline(response, deadline):
                        choice = _read_anthropic_stream(response, deadline, diagnostics)
                    usage = None  # Stream usage has already been recorded event by event.
                else:
                    raw = response.read(1048577)
                    diagnostics['response_bytes'] = len(raw)
                    if len(raw) > 1048576:
                        raise AiRequestError('response_too_large', diagnostics)
                    diagnostics['phase'] = 'provider_json'
                    provider = json.loads(raw)
                    choice = provider['choices'][0]
                    usage = provider.get('usage')
            diagnostics['phase'] = 'completion'
            finish = choice.get('finish_reason')
            diagnostics['finish_reason'] = finish if finish in ('stop', 'length', 'tool_calls', 'function_call', 'content_filter') else 'other'
            message = choice['message']
            for key, label in (('content', 'content_chars'), ('reasoning_content', 'reasoning_chars')):
                if isinstance(message.get(key), str):
                    diagnostics[label] = len(message[key])
            if isinstance(usage, dict):
                for name in ('prompt_tokens', 'completion_tokens', 'total_tokens'):
                    if type(usage.get(name)) is int and 0 <= usage[name] <= 10**9:
                        diagnostics[name] = usage[name]
                details = usage.get('completion_tokens_details')
                if isinstance(details, dict) and type(details.get('reasoning_tokens')) is int and 0 <= details['reasoning_tokens'] <= 10**9:
                    diagnostics['reasoning_tokens'] = details['reasoning_tokens']
            if finish == 'length':
                raise AiRequestError('completion_truncated', diagnostics)
            if choice['message'].get('tool_calls') or finish in ('tool_calls', 'function_call'):
                raise AiRequestError('unexpected_tool_call', diagnostics)
            if finish == 'content_filter':
                raise AiRequestError('completion_filtered', diagnostics)
            content = message.get('content')
            if ((content is None or isinstance(content, str) and not content.strip())
                    and diagnostics.get('completion_tokens') in (None, 0)):
                # HTTP 200 with no text and zero completion tokens: relay/model produced nothing.
                raise AiRequestError('empty_completion', diagnostics)
            text = choice['message']['content']
            if not isinstance(text, str):
                raise AiRequestError('missing_text_content', diagnostics)
            raw_content = text
            text = text.strip()
            if text.startswith('```'):
                if not text.endswith('```'):
                    raise AiRequestError('incomplete_json_fence', diagnostics)
                text = '\n'.join(text.splitlines()[1:-1])
            diagnostics['phase'] = 'model_json'
            value = json.loads(text)
            if not isinstance(value, dict):
                raise AiRequestError('json_object_required', diagnostics)
            if binding is not None:
                # json.loads can admit non-finite numbers and isolated surrogates.
                # Classify only an unencodable answer here, never a bad local receipt.
                try:
                    _json_digest(value)
                except ValueError:
                    diagnostics['json_error_code'] = 'noncanonical_model_json'
                    raise AiRequestError('invalid_json', diagnostics) from None
            if claude:
                _remaining(deadline)
        except AiRequestError:
            raise
        except HTTPError as exc:
            if type(exc.code) is int and 100 <= exc.code <= 599:
                diagnostics['http_status'] = exc.code
            upstream = capture_http_error(exc, self.cfg['ai'].get('allowed_origin'), deadline, key)
            if upstream:
                diagnostics['upstream_error'] = upstream
            raise AiRequestError('http_error', diagnostics) from None
        except TimeoutError:
            raise AiRequestError('timeout', diagnostics) from None
        except URLError as exc:
            raise AiRequestError('timeout' if isinstance(exc.reason, TimeoutError) else 'network_error', diagnostics) from None
        except json.JSONDecodeError as exc:
            diagnostics.update(json_line=exc.lineno, json_column=exc.colno, json_position=exc.pos)
            if diagnostics['phase'] == 'model_json':
                # Classify malformed model output without persisting its text.
                codes = {'Expecting value': 'expected_value', 'Extra data': 'extra_data',
                         'Expecting property name enclosed in double quotes': 'expected_property_name',
                         "Expecting ',' delimiter": 'expected_comma',
                         "Expecting ':' delimiter": 'expected_colon'}
                diagnostics.update(json_error_code=codes.get(exc.msg, 'invalid_json_syntax'),
                    parsed_content_chars=len(text),
                    raw_content_sha256=hashlib.sha256(raw_content.encode('utf-8', errors='surrogatepass')).hexdigest())
            raise AiRequestError('invalid_json', diagnostics) from None
        except UnicodeDecodeError:
            raise AiRequestError('invalid_encoding', diagnostics) from None
        except (KeyError, IndexError, TypeError, AttributeError):
            raise AiRequestError('invalid_response_structure', diagnostics) from None
        except Exception:
            raise AiRequestError('transport_failure', diagnostics) from None
        if connection not in self._current_connections():
            raise AiConnectionChanged(model, diagnostics.get('http_status'))
        if binding is not None:
            return bind_json_response(system, data, value, binding=binding, model=model,
                provider=self.cfg['ai']['provider'], max_tokens=max_tokens, timeout=timeout,
                response_format=response_format, raw_content=raw_content, reasoning_effort=reasoning_effort,
                http_status=diagnostics.get('http_status'))
        return value

    def _reasoning_effort(self, model):
        """Optional per-model reasoning_effort: ai.primary_reasoning_effort for the primary, else its fallback row."""
        from .config import fallback_chain
        for row in fallback_chain(self.cfg['ai']):
            if row.get('model') == model:
                return row.get('reasoning_effort') or None
        # A fallback model never equals the primary (enforced), so anything else is the primary.
        return self.cfg['ai'].get('primary_reasoning_effort') or None

    def _current_connections(self):
        return [self.connection()] + [row[1] for row in self.fallback_connections()]

    def verify_council(self):
        """Real two-role protocol verification with no securities or account input."""
        from .council import ReviewCouncil
        from .market import SHANGHAI
        connections = self._connections()
        context = {'now': datetime.now(SHANGHAI).isoformat(),
                   'purpose': 'empty_input_protocol_verification'}
        routes = self._fallback_routes(connections)
        result = ReviewCouncil(self.cfg).run(context, self._council_request(connections),
            verification_only=True, fallback_available=bool(routes), fallback_routes=routes,
            breaker=self.primary_breaker() if routes else None)
        return {'ok': True, 'model': connections['primary'][2], 'answered_model': result['model'],
                'answered_models': deepcopy(result['council'].get('models')),
                'answered_routes': deepcopy(result['council'].get('routes')), 'council_verified': True,
                'roles': [result['council'][key]['id'] for key in ('analyst', 'reviewer')],
                'council_fingerprint': result['council']['config_fingerprint'], 'council': result['council']}

    def verify_connection(self):
        """Small connection verification; no quotes, account data or orders."""
        if self.cfg.get('council', {}).get('enabled'):
            return self.verify_council()
        connection = self.connection()
        base, key, model = connection
        prompt = '这是接口连通与结构验证。只输出这个JSON对象，不要代码块，不要分析，不要建议买卖：{"summary":"AI连接正常","orders":[]}'
        max_tokens = self.cfg['activation']['ai_probe_max_tokens']
        timeout = self.cfg['ai']['timeout_seconds']
        if not model.startswith('claude-'):
            payload = {'model': model, 'stream': False, 'max_tokens': max_tokens,
                       'messages': [{'role': 'user', 'content': prompt}]}
            request = Request(base + '/chat/completions', data=json.dumps(payload).encode(),
                              headers={'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json'}, method='POST')
        try:
            if model.startswith('claude-'):
                value = self._request_json(prompt, {}, connection=connection, max_tokens=max(max_tokens, 1024),
                                           timeout=self.cfg['ai'].get('primary_timeout_seconds') or timeout)
            else:
                with build_opener(ProxyHandler({}), NoRedirect()).open(request, timeout=timeout) as response:
                    target = urlsplit(response.geturl())
                    if target.scheme + '://' + target.netloc != self.cfg['ai']['allowed_origin']:
                        raise ValueError('Unexpected AI response origin')
                    text = json.load(response)['choices'][0]['message']['content'].strip()
                if text.startswith('```'):
                    text = '\n'.join(text.splitlines()[1:-1])
                value = json.loads(text)
            if not isinstance(value, dict) or value.get('orders') != [] or not isinstance(value.get('summary'), str):
                raise ValueError('JSON probe must not contain orders')
        except Exception:
            raise ValueError('AI连接验证未通过；不会产生委托') from None
        return {'ok': True, 'model': model}

    def propose(self, account, quotes, instruments, session, now, *, all_instruments=None):
        from .models import D, execution_price

        if not session.get('open') or not session.get('calendar_verified'):
            raise ValueError('No AI trading proposals outside verified trading sessions')
        positions, portfolio = _portfolio_input(account, instruments if all_instruments is None else all_instruments,
                                               quotes, self.cfg, now)
        session = {**session, 'portfolio': portfolio}
        current = []
        buy_references = {}
        cooled_buys = {r['symbol'] for r in session.get('review_cooldown', []) if r['side'] == 'BUY'}
        for symbol, quote in quotes.items():
            if symbol not in instruments or symbol in cooled_buys:
                continue
            age = (now - quote.timestamp).total_seconds()
            if not 0 <= age <= self.cfg['market']['max_quote_age_seconds']:
                continue
            if quote.bid <= 0 or quote.ask <= 0 or quote.limit_up is None or quote.limit_down is None:
                continue
            if 'ST' in quote.name.upper() or quote.name.upper().startswith(('XD', 'XR', 'DR')):
                continue
            rule = self.cfg['boards'][instruments[symbol].board]
            buy = execution_price(quote.ask, 'BUY', self.cfg['broker']['slippage_bps'], rule['price_tick'])
            if buy * rule['min_buy'] > D(self.cfg['risk']['max_order_notional']):
                continue
            buy_references[symbol] = buy
            current.append(quote)
        current.sort(key=lambda q: q.volume * q.last, reverse=True)
        current = current[:self.cfg['strategy']['max_candidates']]
        council_enabled = self.cfg.get('council', {}).get('enabled')
        if not current and not council_enabled and not any(
                row['execution_reference'] and row.get('available', 0) > 0 for row in positions):
            return {'summary': '没有新鲜、可验证的候选报价，本轮保持观望', 'orders': [], 'asof': now.isoformat()}
        public = [{k: q.to_dict()[k] for k in ['symbol', 'name', 'last', 'bid', 'ask', 'previous_close',
                                               'open', 'high', 'low', 'volume', 'timestamp', 'limit_up', 'limit_down']}
                  for q in current]
        for value in public:
            instrument = instruments[value['symbol']]
            rule = self.cfg['boards'][instrument.board]
            buy = buy_references[value['symbol']]
            value.update({'board': instrument.board, 'sector': instrument.sector, 'listed_date': instrument.listed_date,
                          'quantity_rules': rule,
                          'min_buy_notional': str(buy * rule['min_buy']),
                          'execution_reference': {
                              'buy_price': str(buy),
                              'sell_price': str(execution_price(value['bid'], 'SELL', self.cfg['broker']['slippage_bps'], rule['price_tick'])),
                              'slippage_bps': self.cfg['broker']['slippage_bps'],
                              'price_tick': rule['price_tick'], 'quote_time': value['timestamp'],
                              'requires_new_quote_after_order': True,
                              'meaning': '当前盘口按配置滑点和价格档位估算；非保证成交价。买入限价低于buy_price表示等待价格回落。'}})
        snapshot = account.get('account', account)
        policy = {k: v for k, v in self.cfg['risk'].items() if k != 'kill_switch_file'}
        request_data = {'now': now.isoformat(), 'session': session, 'account': snapshot,
                        'positions': positions, 'candidates': public, 'risk': policy,
                        'costs': {k: v for k, v in self.cfg['broker'].items() if k != 'initial_cash'},
                        'max_orders': self.cfg['strategy']['max_orders_per_plan']}
        if self.cfg.get('activation', {}).get('enabled'):
            from .activation import verified_research_summary
            request_data['research'] = verified_research_summary(self.cfg, session.get('research_target_date'),
                                                                {q.symbol for q in current})
        if council_enabled:
            from .council import ReviewCouncil
            connections = self._connections()
            # The plan model is the council trace model: the one(s) that actually answered.
            routes = self._fallback_routes(connections)
            return ReviewCouncil(self.cfg).run(request_data, self._council_request(connections),
                fallback_available=bool(routes), fallback_routes=routes,
                breaker=self.primary_breaker() if routes else None)
        system = ('你是虚拟A股模拟账户的研究计划生成器。仅依据给定的当前时间、已知报价和虚拟账户，'
                  '不可假设未来价格、保证收益或把盘口视为保证成交。已收盘研究仅供参考，不得直接转换为委托，证据不足应观望。'
                  '仅返回JSON对象：{"summary":"简短依据或观望原因","orders":[{"side":"BUY或SELL",'
                  '"symbol":"候选或已有持仓代码","quantity":整数,"limit_price":"十进制限价",'
                  '"reason":"依据"}]}。可以返回空orders。买入仅限候选，卖出仅限可卖持仓；遵守T+1、'
                  '单股和总仓位/单笔金额限制。普通股数量100股整数倍，科创板最低200股。'
                  '禁止工具调用、代码、实盘委托或改变规则。所有建议仍由独立程序拒绝或接受。')
        connection = self.connection()
        plan = self._request_json(system, request_data, connection=connection,
                                  max_tokens=self.cfg['ai']['max_tokens'], timeout=self.cfg['ai']['timeout_seconds'])
        if not isinstance(plan, dict) or not isinstance(plan.get('orders'), list):
            raise ValueError('AI 计划结构无效，本轮不下单')
        if len(plan['orders']) > self.cfg['strategy']['max_orders_per_plan']:
            raise ValueError('AI 计划超过每轮委托上限，本轮不下单')
        allowed = {q.symbol for q in current}
        owned = {p['symbol'] for p in positions if p.get('symbol')}
        for order in plan['orders']:
            if (not isinstance(order, dict) or order.get('side') not in {'BUY', 'SELL'}
                    or not isinstance(order.get('quantity'), int) or isinstance(order['quantity'], bool)
                    or order['quantity'] <= 0):
                raise ValueError('AI 委托字段无效，本轮不下单')
            eligible = allowed if order['side'] == 'BUY' else owned
            if order.get('symbol') not in eligible:
                raise ValueError('AI 委托超出允许的股票范围，本轮不下单')
            if D(order.get('limit_price', 0)) <= 0:
                raise ValueError('AI 委托限价无效，本轮不下单')
        return {'summary': str(plan.get('summary', ''))[:1200], 'orders': plan['orders'],
                'asof': now.isoformat(), 'model': connection[2]}


def _portfolio_input(account, instruments, quotes, cfg, now):
    """Add evidence for reduction/rotation decisions to copies of the ledger's marks."""
    from .models import D, execution_price

    book = account.get('account', account)
    equity = D(book.get('equity') or 0)
    peak = D(book.get('peak_equity') or 0)
    sectors, positions = {}, []
    unknown_value = D(0)
    for holding in account.get('positions', []):
        symbol = holding['symbol']
        instrument = instruments.get(symbol)
        sector = instrument.sector if instrument and instrument.sector else 'unknown'
        value = holding.get('market_value')
        cost = D(holding.get('cost') or 0)
        pos = {**holding, 'sector': sector, 'equity_weight': None, 'cost_return': None,
               'execution_reference': None, 'quantity_rules': None}
        if value is not None:
            mark = D(value)
            pos['equity_weight'] = str(mark / equity) if equity > 0 else None
            pos['cost_return'] = str((mark - cost) / cost) if cost > 0 else None
            if sector == 'unknown':
                unknown_value += mark
            else:
                sectors[sector] = sectors.get(sector, D(0)) + mark
        quote = quotes.get(symbol)
        if instrument:
            pos['quantity_rules'] = cfg['boards'].get(instrument.board)
        if (pos['quantity_rules'] and not holding.get('stale') and quote and quote.symbol == symbol
                and quote.received_at and quote.timestamp.date() == now.date()
                and quote.timestamp <= quote.received_at <= now
                and (now - quote.timestamp).total_seconds() <= cfg['market']['max_quote_age_seconds']
                and quote.limit_down is not None and quote.limit_up is not None
                and 0 < quote.limit_down < quote.bid <= quote.ask <= quote.limit_up
                and min(quote.bid_size, quote.ask_size) > 0
                and not quote.name.upper().startswith(('XD', 'XR', 'DR'))):
            sell = execution_price(quote.bid, 'SELL', cfg['broker']['slippage_bps'],
                                   pos['quantity_rules']['price_tick'])
            if sell >= quote.limit_down:
                pos['execution_reference'] = {'sell_price': str(sell), 'quote_time': quote.timestamp.isoformat(),
                                              'bid': str(quote.bid), 'bid_size': quote.bid_size}
        positions.append(pos)
    pending_buys = [{key: order[key] for key in ('symbol', 'remaining', 'limit_price', 'reserved_cash')}
                    for order in account.get('orders', [])
                    if order['side'] == 'BUY' and order['status'] in ('OPEN', 'PARTIALLY_FILLED')]
    for order in pending_buys:
        quote = quotes.get(order['symbol'])
        order['marked_notional'] = None
        if (quote and quote.symbol == order['symbol'] and quote.timestamp.date() == now.date()
                and 0 <= (now - quote.timestamp).total_seconds() <= cfg['market']['max_quote_age_seconds']):
            order['marked_notional'] = str(max(D(order['limit_price']), quote.last) * order['remaining'])
    reserved = sum((D(order['reserved_cash']) for order in pending_buys), D(0))
    summary = {
        'sector_weights': {name: str(value / equity) for name, value in sectors.items() if equity > 0},
        'unknown_sector_market_value': str(unknown_value),
        'account_drawdown': str((peak - equity) / peak) if book.get('equity') is not None and peak > 0 else None,
        'invested_weight': str(D(book['market_value']) / equity)
                           if book.get('market_value') is not None and equity > 0 else None,
        'pending_buys': pending_buys,
        'pending_buys_complete': book.get('frozen_cash') is not None and reserved == D(book['frozen_cash']),
        'rotation_sale': None}
    # The ledger returns the latest fills in fill-ID order. Use at most one sale and
    # only once its proceeds are in cash, with no subsequent fill or live buy reservation.
    fills = account.get('fills', [])
    if fills and book.get('frozen_cash') is not None and D(book['frozen_cash']) == 0:
        last = fills[-1]
        instrument = instruments.get(last['symbol'])
        if (last['side'] == 'SELL' and last['executed_at'][:10] == now.date().isoformat()
                and instrument and instrument.sector and instrument.sector != 'unknown'):
            summary['rotation_sale'] = {key: last[key] for key in
                                        ('fill_id', 'symbol', 'executed_at', 'quantity', 'notional')}
            summary['rotation_sale'].update(sector=instrument.sector,
                                            net_proceeds=str(D(last['notional']) - D(last['fees'])))
    return positions, summary
