import json
import hashlib
from copy import deepcopy
from datetime import datetime
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from uuid import UUID
from zoneinfo import ZoneInfo
import yaml

from paperlive.config import load_config
from paperlive.models import Quote, Instrument, D
from paperlive.planner import AiPlanner, AiRequestError, BoundJsonResponse, _json_digest, validate_bound_json_response


FIXTURE_API_KEY = '-'.join(('fixture', 'only', 'not', 'a', 'secret'))


class StreamResponse(BytesIO):
    status = 200

    def __init__(self, data, url='https://new.lemonapi.site/v1/messages?beta=true'):
        super().__init__(data)
        self.url = url

    def geturl(self):
        return self.url


def sse_event(kind, **fields):
    data = json.dumps({'type': kind, **fields}, ensure_ascii=False)
    return f'event: {kind}\ndata: {data}\n\n'.encode()


def message_stream(text='{}', *, reason='end_turn', final_usage=None, thinking_blocks=None):
    events = [sse_event('message_start', message={
        'type': 'message', 'role': 'assistant', 'content': [],
        'usage': {'input_tokens': 20, 'output_tokens': 1}})]
    if thinking_blocks is None:
        thinking_blocks = [
            ({'type': 'thinking', 'thinking': ''},
             [{'type': 'thinking_delta', 'thinking': '思考标记'},
              {'type': 'thinking_delta', 'thinking': 'abc'},
              {'type': 'signature_delta', 'signature': 'private-signature'}]),
            ({'type': 'redacted_thinking', 'data': 'private-redacted-block'}, []),
        ]
    blocks = [
        *thinking_blocks,
        ({'type': 'text', 'text': ''},
         [{'type': 'text_delta', 'text': text[:len(text) // 2]},
          {'type': 'text_delta', 'text': text[len(text) // 2:]}]),
    ]
    for index, (block, deltas) in enumerate(blocks):
        events.append(sse_event('content_block_start', index=index, content_block=block))
        for delta in deltas:
            events.append(sse_event('content_block_delta', index=index, delta=delta))
        events.append(sse_event('content_block_stop', index=index))
    events.append(sse_event('message_delta', delta={'stop_reason': reason},
                            usage={'output_tokens': 12} if final_usage is None else final_usage))
    events.append(sse_event('message_stop'))
    return b''.join(events)


class PlannerFixture(TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.cfg = load_config(root / 'isolated-paper.yaml')
        self.cfg['activation']['enabled'] = False
        self.cfg['council'] = {'enabled': False, 'config_file': str(root / 'council.yaml')}
        self.cfg['ai']['settings_file'] = str(root / 'settings.yaml')
        self.cfg['ai']['credentials_file'] = str(root / 'credentials.yaml')
        self.settings = {'agent-default-model': {'provider': 'lemonapi', 'model': 'fixture-model'},
                         'llm-pi-ai': {'providers': {'lemonapi': {'api': 'openai-completions',
                           'baseURL': 'https://new.lemonapi.site/v1', 'apiKeyEnv': 'FIXTURE_KEY'}}}}
        (root / 'settings.yaml').write_text(yaml.safe_dump(self.settings))
        (root / 'credentials.yaml').write_text(f'FIXTURE_KEY: {FIXTURE_API_KEY}\n')

    def planner_for_model(self, model='claude-fable-5-2'):
        self.settings['agent-default-model']['model'] = model
        self.settings['llm-pi-ai']['providers']['lemonapi']['baseURL'] = 'https://new.lemonapi.site/v1/'
        Path(self.cfg['ai']['settings_file']).write_text(yaml.safe_dump(self.settings))
        self.cfg['ai']['primary_reasoning_effort'] = 'xhigh'
        self.cfg['runtime_dir'] = str(Path(self.temp.name) / 'runtime' / 'paperlive-50000')
        self.opener = Mock()
        patcher = patch('paperlive.planner.build_opener', return_value=self.opener)
        patcher.start()
        self.addCleanup(patcher.stop)
        return AiPlanner(self.cfg)


class PlannerTests(PlannerFixture):
    def setUp(self):
        # PlannerChainTests borrows this method without inheriting PlannerTests.
        PlannerFixture.setUp(self)
        self.now = datetime(2026, 11, 11, 10, 30, tzinfo=ZoneInfo('Asia/Shanghai'))
        self.quote = Quote('600000.SH', '示例证券', *[D(v) for v in ['10', '9.99', '10.01']],
                           10000, 10000, *[D(v) for v in ['10', '10', '10.1', '9.9']],
                           100000, self.now, D('11'), D('9'), received_at=self.now)
        self.instrument = Instrument('600000.SH', '示例证券', 'MAIN', '2000-01-01')

    def propose(self, orders):
        content = json.dumps({'summary': 'fixture', 'orders': orders})
        response = Mock()
        response.geturl.return_value = 'https://new.lemonapi.site/v1/chat/completions'
        response.read.return_value = json.dumps({'choices': [{'message': {'content': content}}]}).encode()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=None)
        opener = Mock()
        opener.open.return_value = response
        with patch('paperlive.planner.build_opener', return_value=opener):
            return AiPlanner(self.cfg).propose({'account': {}, 'positions': []},
                {self.quote.symbol: self.quote}, {self.instrument.symbol: self.instrument},
                {'open': True, 'calendar_verified': True}, self.now)

    def test_no_network_outside_verified_market_session(self):
        with patch('paperlive.planner.build_opener') as network:
            with self.assertRaises(ValueError):
                AiPlanner(self.cfg).propose({}, {}, {}, {'open': False}, self.now)
            network.assert_not_called()

    def test_only_authorized_relay_origin_gets_credentials(self):
        self.settings['llm-pi-ai']['providers']['lemonapi']['baseURL'] = 'https://unapproved.example/v1'
        Path(self.cfg['ai']['settings_file']).write_text(yaml.safe_dump(self.settings))
        with self.assertRaises(ValueError):
            AiPlanner(self.cfg).connection()

    def test_unknown_stock_and_boolean_quantity_are_rejected(self):
        for order in [{'side': 'BUY', 'symbol': '000001.SZ', 'quantity': 100, 'limit_price': '10'},
                      {'side': 'BUY', 'symbol': '600000.SH', 'quantity': True, 'limit_price': '10'},
                      {'side': 'BUY', 'symbol': '600000.SH', 'quantity': 100, 'limit_price': 'NaN'}]:
            with self.subTest(order=order), self.assertRaises(ValueError):
                self.propose([order])

    def test_hold_is_valid_and_never_fabricates_orders(self):
        self.assertEqual(self.propose([])['orders'], [])

    def test_valid_proposal_remains_only_a_proposal(self):
        order = {'side': 'BUY', 'symbol': '600000.SH', 'quantity': 100, 'limit_price': '10'}
        self.assertEqual(self.propose([order])['orders'], [order])

    def test_connection_probe_sends_no_account_and_rejects_nonempty_orders(self):
        for orders in ([], [{'side':'BUY','symbol':'600000.SH','quantity':100,'limit_price':'10'}]):
            response=Mock()
            response.geturl.return_value='https://new.lemonapi.site/v1/chat/completions'
            response.read.return_value=json.dumps({'choices':[{'message':{'content':json.dumps({'summary':'probe','orders':orders})}}]}).encode()
            response.__enter__=Mock(return_value=response)
            response.__exit__=Mock(return_value=None)
            opener=Mock()
            opener.open.return_value=response
            with patch('paperlive.planner.build_opener',return_value=opener):
                if orders:
                    with self.assertRaises(ValueError):AiPlanner(self.cfg).verify_connection()
                else:self.assertTrue(AiPlanner(self.cfg).verify_connection()['ok'])
            payload=json.loads(opener.open.call_args.args[0].data)
            self.assertNotIn('account',payload)
            self.assertNotIn('candidates',payload)
            self.assertEqual(payload['max_tokens'],self.cfg['activation']['ai_probe_max_tokens'])

    def test_transport_rejects_truncated_tool_or_redirected_response(self):
        for changes in ({'finish_reason': 'length'}, {'tool_calls': [{'type': 'function'}]},
                        {'target': 'https://unapproved.example/chat/completions'}):
            with self.subTest(changes=changes):
                choice = {'message': {'content': '{"summary":"fixture","orders":[]}'}}
                if 'tool_calls' in changes:
                    choice['message']['tool_calls'] = changes['tool_calls']
                if 'finish_reason' in changes:
                    choice['finish_reason'] = changes['finish_reason']
                response = Mock()
                response.geturl.return_value = changes.get('target', 'https://new.lemonapi.site/v1/chat/completions')
                response.read.return_value = json.dumps({'choices': [choice]}).encode()
                response.__enter__ = Mock(return_value=response)
                response.__exit__ = Mock(return_value=None)
                opener = Mock(); opener.open.return_value = response
                with patch('paperlive.planner.build_opener', return_value=opener), self.assertRaises(ValueError):
                    planner = AiPlanner(self.cfg)
                    planner._request_json('fixture', {}, connection=planner.connection(), max_tokens=20, timeout=1)

    def test_changed_connection_after_request_is_rejected_without_echoing_credential(self):
        response = Mock()
        response.geturl.return_value = 'https://new.lemonapi.site/v1/chat/completions'
        response.read.return_value = json.dumps({'choices': [{'message': {'content': '{"orders":[]}'}}]}).encode()
        response.__enter__ = Mock(return_value=response); response.__exit__ = Mock(return_value=None)
        opener = Mock(); opener.open.return_value = response
        planner = AiPlanner(self.cfg)
        original = ('https://new.lemonapi.site/v1', 'before-fixture', 'fixture-model')
        changed = ('https://new.lemonapi.site/v1', 'after-fixture', 'fixture-model')
        with patch('paperlive.planner.build_opener', return_value=opener), patch.object(planner, 'connection', side_effect=[original, changed]):
            with self.assertRaises(ValueError) as caught:
                planner._request_json('fixture', {}, connection=original, max_tokens=20, timeout=1)
        self.assertNotIn('fixture', str(caught.exception))

    def test_response_format_forwarded_exactly_and_optional_for_legacy(self):
        schema = {'type': 'json_schema', 'json_schema': {'name': 'fixture', 'strict': True,
                  'schema': {'type': 'object', 'properties': {}, 'required': [], 'additionalProperties': False}}}
        for response_format in (None, schema):
            with self.subTest(response_format=response_format):
                response = Mock()
                response.geturl.return_value = 'https://new.lemonapi.site/v1/chat/completions'
                response.read.return_value = json.dumps({'choices': [{'message': {'content': '{}'}}]}).encode()
                response.__enter__ = Mock(return_value=response); response.__exit__ = Mock(return_value=None)
                opener = Mock(); opener.open.return_value = response
                planner = AiPlanner(self.cfg)
                with patch('paperlive.planner.build_opener', return_value=opener):
                    result = planner._request_json('fixture', {}, connection=planner.connection(),
                        max_tokens=20, timeout=1, response_format=response_format)
                self.assertEqual(result, {})
                payload = json.loads(opener.open.call_args.args[0].data)
                if response_format is None:
                    self.assertNotIn('response_format', payload)
                else:
                    self.assertEqual(payload['response_format'], schema)

    def test_provider_rejecting_schema_does_not_retry_or_downgrade(self):
        opener = Mock()
        opener.open.side_effect = HTTPError('https://new.lemonapi.site/v1/chat/completions', 400,
                                            'fixture unsupported schema', {}, None)
        planner = AiPlanner(self.cfg)
        with patch('paperlive.planner.build_opener', return_value=opener), self.assertRaises(ValueError):
            planner._request_json('fixture', {}, connection=planner.connection(), max_tokens=20, timeout=1,
                                  response_format={'type': 'json_schema'})
        self.assertEqual(opener.open.call_count, 1)

    def test_bound_transport_records_exact_public_request_and_original_content(self):
        content = '  {"summary": "fixture", "proposals": []}\n'
        response = Mock()
        response.geturl.return_value = 'https://new.lemonapi.site/v1/chat/completions'
        response.read.return_value = json.dumps({'choices': [{'finish_reason': 'stop',
            'message': {'content': content}}]}).encode()
        response.__enter__ = Mock(return_value=response); response.__exit__ = Mock(return_value=None)
        opener = Mock(); opener.open.return_value = response
        planner = AiPlanner(self.cfg)
        binding = {'request_id': 'a' * 32, 'context_id': 'b' * 64, 'stage': 'analysis'}
        data = {'input': {'now': self.now.isoformat()}}
        schema = {'type': 'json_schema'}
        with patch('paperlive.planner.build_opener', return_value=opener):
            result = planner._request_json('fixture-system', data, connection=planner.connection(),
                max_tokens=100, timeout=5, response_format=schema, binding=binding)
        self.assertIsInstance(result, BoundJsonResponse)
        self.assertEqual(result.raw_content, content)
        actual_payload = json.loads(opener.open.call_args.args[0].data)
        self.assertEqual(result.receipt['request_sha256'], _json_digest(actual_payload))
        self.assertEqual(result.receipt['binding'], binding)
        self.assertNotIn(FIXTURE_API_KEY, json.dumps(result.receipt))
        self.assertEqual(validate_bound_json_response(result, 'fixture-system', data,
            binding=binding, provider=self.cfg['ai']['provider'], max_tokens=100,
            response_format=schema), {'summary': 'fixture', 'proposals': []})
        # Changing the request association is a hard error, even with the same
        # successful business response; there is no identity repair/retry.
        with self.assertRaises(ValueError):
            validate_bound_json_response(result, 'fixture-system', data,
                binding={**binding, 'request_id': 'c' * 32}, provider=self.cfg['ai']['provider'],
                max_tokens=100, response_format=schema)
        self.assertEqual(opener.open.call_count, 1)

    def test_safe_transport_categories_do_not_expose_error_detail(self):
        for error, category, status in [
                (HTTPError('https://sensitive-fixture.invalid', 429, 'sensitive-fixture-body', {}, None), 'http_error', 429),
                (TimeoutError('sensitive-fixture-timeout'), 'timeout', None),
                (URLError(TimeoutError('sensitive-fixture-timeout')), 'timeout', None),
                (URLError('sensitive-fixture-host'), 'network_error', None),
                (OSError('sensitive-fixture-path'), 'transport_failure', None)]:
            with self.subTest(category=category):
                opener = Mock(); opener.open.side_effect = error
                planner = AiPlanner(self.cfg)
                with patch('paperlive.planner.build_opener', return_value=opener), self.assertRaises(AiRequestError) as caught:
                    planner._request_json('fixture', {}, connection=planner.connection(), max_tokens=2000, timeout=45)
                diagnostic = caught.exception.transport_diagnostics
                self.assertEqual(diagnostic['category'], category)
                self.assertEqual(diagnostic.get('http_status'), status)
                self.assertNotIn('sensitive-fixture', str(caught.exception) + json.dumps(diagnostic))
                self.assertEqual(opener.open.call_count, 1)

    def test_truncated_completion_records_only_usage_and_lengths(self):
        raw = json.dumps({'usage': {'prompt_tokens': 1234, 'completion_tokens': 2000,
                           'completion_tokens_details': {'reasoning_tokens': 1800}},
                          'choices': [{'finish_reason': 'length', 'message': {
                              'content': 'sensitive-fixture-content', 'reasoning_content': 'sensitive-fixture-reasoning'}}]}).encode()
        response = Mock(); response.status = 200
        response.geturl.return_value = 'https://new.lemonapi.site/v1/chat/completions'
        response.read.return_value = raw
        response.__enter__ = Mock(return_value=response); response.__exit__ = Mock(return_value=None)
        opener = Mock(); opener.open.return_value = response
        planner = AiPlanner(self.cfg)
        with patch('paperlive.planner.build_opener', return_value=opener), self.assertRaises(AiRequestError) as caught:
            planner._request_json('fixture', {}, connection=planner.connection(), max_tokens=2000, timeout=45)
        diagnostic = caught.exception.transport_diagnostics
        self.assertEqual(diagnostic['category'], 'completion_truncated')
        self.assertEqual(diagnostic['http_status'], 200)
        self.assertEqual(diagnostic['finish_reason'], 'length')
        self.assertEqual(diagnostic['response_bytes'], len(raw))
        self.assertEqual(diagnostic['completion_tokens'], 2000)
        self.assertEqual(diagnostic['reasoning_tokens'], 1800)
        self.assertNotIn('sensitive-fixture', json.dumps(diagnostic))

    def test_json_parse_diagnostics_distinguish_provider_and_model_without_body(self):
        for raw, phase in [(b'{"sensitive-fixture":', 'provider_json'),
                           (json.dumps({'choices': [{'finish_reason': 'stop', 'message': {'content': '{"sensitive-fixture":'}}]}).encode(), 'model_json')]:
            response = Mock()
            response.geturl.return_value = 'https://new.lemonapi.site/v1/chat/completions'
            response.read.return_value = raw
            response.__enter__ = Mock(return_value=response); response.__exit__ = Mock(return_value=None)
            opener = Mock(); opener.open.return_value = response
            planner = AiPlanner(self.cfg)
            with patch('paperlive.planner.build_opener', return_value=opener), self.assertRaises(AiRequestError) as caught:
                planner._request_json('fixture', {}, connection=planner.connection(), max_tokens=2000, timeout=45)
            diagnostic = caught.exception.transport_diagnostics
            self.assertEqual(diagnostic['category'], 'invalid_json')
            self.assertEqual(diagnostic['phase'], phase)
            self.assertIsInstance(diagnostic['json_position'], int)
            self.assertNotIn('sensitive-fixture', json.dumps(diagnostic))
            if phase == 'provider_json':
                for key in ('json_error_code', 'parsed_content_chars', 'raw_content_sha256'):
                    self.assertNotIn(key, diagnostic)

    def test_model_json_error_positions_use_unfenced_text_but_digest_original_content(self):
        body = '{"summary":"sensitive-fixture-中文","proposals":[}'
        with self.assertRaises(json.JSONDecodeError) as expected:
            json.loads(body)
        for content in (body, ' \n' + body + '\t ', ' \n```json\n' + body + '\n```\t '):
            with self.subTest(content_shape='fenced' if '```' in content else 'plain'):
                response = Mock(); response.status = 200
                response.geturl.return_value = 'https://new.lemonapi.site/v1/chat/completions'
                response.read.return_value = json.dumps({'choices': [{'finish_reason': 'stop',
                    'message': {'content': content}}]}, ensure_ascii=False).encode()
                response.__enter__ = Mock(return_value=response); response.__exit__ = Mock(return_value=None)
                opener = Mock(); opener.open.return_value = response
                planner = AiPlanner(self.cfg)
                with patch('paperlive.planner.build_opener', return_value=opener), self.assertRaises(AiRequestError) as caught:
                    planner._request_json('fixture', {}, connection=planner.connection(), max_tokens=2000, timeout=60)
                diagnostic = caught.exception.transport_diagnostics
                self.assertEqual(diagnostic['category'], 'invalid_json')
                self.assertEqual(diagnostic['phase'], 'model_json')
                self.assertEqual(diagnostic['http_status'], 200)
                self.assertEqual(diagnostic['finish_reason'], 'stop')
                self.assertEqual(diagnostic['json_error_code'], 'expected_value')
                self.assertEqual(diagnostic['parsed_content_chars'], len(body))
                self.assertEqual(diagnostic['content_chars'], len(content))
                self.assertEqual(diagnostic['json_position'], expected.exception.pos)
                self.assertEqual(diagnostic['json_line'], expected.exception.lineno)
                self.assertEqual(diagnostic['json_column'], expected.exception.colno)
                self.assertEqual(diagnostic['raw_content_sha256'], hashlib.sha256(content.encode()).hexdigest())
                self.assertNotIn('sensitive-fixture', str(caught.exception) + json.dumps(diagnostic))
                self.assertNotIn('中文', json.dumps(diagnostic, ensure_ascii=False))
                self.assertEqual(opener.open.call_count, 1)

    def request_stream(self, planner, stream, **options):
        self.opener.open.return_value = stream
        return planner._request_json('中文系统提示', {'标的': ['示例']}, connection=planner.connection(),
                                     max_tokens=2048, timeout=90, **options)

    def test_claude_code_wire_headers_messages_and_effort(self):
        planner = self.planner_for_model()
        result = self.request_stream(planner, StreamResponse(message_stream()),
                                     response_format={'type': 'json_schema'})
        self.assertEqual(result, {})
        request = self.opener.open.call_args.args[0]
        self.assertEqual(request.full_url, 'https://new.lemonapi.site/v1/messages?beta=true')
        self.assertEqual(request.get_method(), 'POST')
        self.opener.open.assert_called_once()
        headers = {k.lower(): v for k, v in request.header_items()}
        expected = {
            'content-type': 'application/json', 'accept': 'application/json',
            'x-api-key': FIXTURE_API_KEY,
            'anthropic-version': '2023-06-01', 'x-app': 'cli',
            'anthropic-dangerous-direct-browser-access': 'true',
            'user-agent': 'claude-cli/2.1.119 (external, sdk-cli)',
            'x-stainless-arch': 'arm64', 'x-stainless-lang': 'js', 'x-stainless-os': 'MacOS',
            'x-stainless-package-version': '0.81.0', 'x-stainless-retry-count': '0',
            'x-stainless-runtime': 'node', 'x-stainless-runtime-version': 'v24.3.0',
            'x-stainless-timeout': '90',
            'anthropic-beta': ('claude-code-20250219,interleaved-thinking-2025-05-14,context-management-2025-06-27,'
                               'prompt-caching-scope-2026-01-05,effort-2025-11-24'),
        }
        for name, value in expected.items():
            self.assertEqual(headers[name], value, name)
        self.assertNotIn('authorization', headers)
        payload = json.loads(request.data)
        self.assertEqual(list(payload), [
            'model', 'messages', 'system', 'metadata', 'max_tokens', 'thinking',
            'context_management', 'output_config', 'stream'])
        self.assertEqual(payload['model'], 'claude-fable-5-2')
        self.assertEqual(payload['max_tokens'], 2048)
        self.assertIs(payload['stream'], True)
        ephemeral = {'type': 'ephemeral'}
        self.assertEqual(payload['system'], [
            {'type': 'text', 'text': "You are a Claude agent, built on Anthropic's Claude Agent SDK.",
             'cache_control': ephemeral},
            {'type': 'text', 'text': '中文系统提示', 'cache_control': ephemeral}])
        self.assertEqual(payload['messages'], [{'role': 'user', 'content': [
            {'type': 'text', 'text': '{"标的": ["示例"]}', 'cache_control': ephemeral}]}])
        self.assertEqual(payload['thinking'], {'type': 'adaptive'})
        self.assertEqual(payload['context_management'], {'edits': [{'type': 'clear_thinking_20251015', 'keep': 'all'}]})
        self.assertEqual(payload['output_config'], {'effort': 'xhigh'})
        self.assertEqual(list(payload['metadata']), ['user_id'])
        identity = json.loads(payload['metadata']['user_id'])
        self.assertEqual(list(identity), ['device_id', 'account_uuid', 'session_id'])
        self.assertEqual(payload['metadata']['user_id'], json.dumps(identity, separators=(',', ':')))
        self.assertRegex(identity['device_id'], r'^[0-9a-f]{64}$')
        self.assertEqual(identity['account_uuid'], '')
        self.assertEqual(str(UUID(identity['session_id'])), headers['x-claude-code-session-id'])
        self.assertEqual(UUID(identity['session_id']).version, 4)
        self.assertEqual(identity['session_id'], headers['x-claude-code-session-id'])

    def test_claude_stream_joins_only_text_and_preserves_receipt(self):
        planner = self.planner_for_model()
        raw_content = ' \n```json\n{"summary":"成功","orders":[]}\n```\t'
        stream = message_stream(raw_content, final_usage={'input_tokens': 22, 'output_tokens': 13})
        # CRLF framing, UTF-8 payload, and small reads split across SSE fields and characters.
        response = StreamResponse(stream.replace(b'\n', b'\r\n'))
        read1 = response.read1
        response.read1 = lambda size: read1(min(size, 7))
        binding = {'request_id': 'a' * 32, 'context_id': 'b' * 64, 'stage': 'analysis'}
        schema = {'type': 'json_schema'}
        diag = {}
        result = self.request_stream(planner, response, binding=binding, response_format=schema, diagnostics=diag)
        self.assertEqual(result.raw_content, raw_content)
        expected_request = {
            'model': 'claude-fable-5-2', 'stream': False, 'max_tokens': 2048,
            'messages': [{'role': 'system', 'content': '中文系统提示'},
                         {'role': 'user', 'content': '{"标的": ["示例"]}'}],
            'response_format': schema, 'reasoning_effort': 'xhigh',
        }
        self.assertEqual(result.receipt['request_sha256'], _json_digest(expected_request))
        parsed = validate_bound_json_response(result, '中文系统提示', {'标的': ['示例']}, binding=binding,
            provider=self.cfg['ai']['provider'], max_tokens=2048, response_format=schema, reasoning_effort='xhigh')
        self.assertEqual(parsed, {'summary': '成功', 'orders': []})
        self.assertEqual(diag['finish_reason'], 'stop')
        self.assertEqual(diag['stop_reason'], 'end_turn')
        self.assertEqual(diag['http_status'], 200)
        self.assertEqual(diag['thinking_blocks'], 2)
        self.assertEqual(diag['thinking_chars'], len('思考标记abc'))
        self.assertEqual(diag['signature_chars'], len('private-signature'))
        self.assertEqual(diag['redacted_thinking_chars'], len('private-redacted-block'))
        self.assertEqual(diag['content_chars'], len(raw_content))
        self.assertEqual((diag['prompt_tokens'], diag['completion_tokens']), (22, 13))
        self.assertTrue({'thinking_blocks', 'thinking_chars'}.isdisjoint(result.receipt))
        persisted = json.dumps([diag, result.receipt], ensure_ascii=False)
        for secret in ('private-signature', 'private-redacted-block', '思考标记', FIXTURE_API_KEY):
            self.assertNotIn(secret, persisted)

    def test_claude_fallback_uses_its_own_credential_and_effort(self):
        planner = self.planner_for_model('deepseek-v4.1-flash')
        self.cfg['ai']['primary_reasoning_effort'] = 'low'
        fallback_key_env = '_'.join(('LEMONAPI', 'FALLBACK2', 'KEY'))
        primary_key = '-'.join(('primary', 'fixture'))
        fallback_key = '-'.join(('claude', 'fixture'))
        self.cfg['ai']['fallbacks'] = [
            {'model': 'glm-5.3', 'apiKeyEnv': 'FIXTURE_KEY', 'reasoning_effort': 'medium'},
            {'model': 'claude-fable-5-2', 'apiKeyEnv': fallback_key_env, 'reasoning_effort': 'xhigh'},
        ]
        Path(self.cfg['ai']['credentials_file']).write_text(yaml.safe_dump(
            {'FIXTURE_KEY': primary_key, fallback_key_env: fallback_key}))
        route, connection = planner.fallback_connections()[1]
        self.assertEqual(route, 'fallback2')
        self.opener.open.return_value = StreamResponse(message_stream())
        self.assertEqual(planner._request_json('fixture', {}, connection=connection, max_tokens=2048, timeout=90), {})
        request = self.opener.open.call_args.args[0]
        self.assertEqual(json.loads(request.data)['output_config'], {'effort': 'xhigh'})
        headers = {k.lower(): v for k, v in request.header_items()}
        self.assertNotIn('authorization', headers)
        self.assertEqual(headers['x-api-key'], fallback_key)

    def test_claude_effort_tracks_route_even_when_unset(self):
        planner = self.planner_for_model()
        for effort in (None, 'low', 'max'):
            with self.subTest(effort=effort):
                self.cfg['ai']['primary_reasoning_effort'] = effort
                self.request_stream(planner, StreamResponse(message_stream()))
                payload = json.loads(self.opener.open.call_args.args[0].data)
                if effort is None:
                    self.assertNotIn('output_config', payload)
                else:
                    self.assertEqual(payload['output_config'], {'effort': effort})
                self.assertEqual(payload['thinking'], {'type': 'adaptive'})

    def test_claude_abnormal_stop_reason_categories_and_partial_usage(self):
        planner = self.planner_for_model()
        for reason, category, finish in [('max_tokens', 'completion_truncated', 'length'),
                                         ('tool_use', 'unexpected_tool_call', 'tool_calls'),
                                         ('refusal', 'completion_filtered', 'content_filter')]:
            with self.subTest(reason=reason), self.assertRaises(AiRequestError) as caught:
                self.request_stream(planner, StreamResponse(message_stream(reason=reason)))
            diag = caught.exception.transport_diagnostics
            self.assertEqual(diag['category'], category)
            self.assertEqual(diag['finish_reason'], finish)
            self.assertEqual(diag['stop_reason'], reason)
            self.assertEqual((diag['prompt_tokens'], diag['completion_tokens']), (20, 12))

    def test_claude_sse_and_http_errors_do_not_disclose_provider_messages(self):
        planner = self.planner_for_model()
        secret = FIXTURE_API_KEY
        stream = sse_event('error', error={'type': 'api_error', 'message': secret})
        with self.assertRaises(AiRequestError) as caught:
            self.request_stream(planner, StreamResponse(stream))
        error = caught.exception
        self.assertEqual(error.transport_diagnostics['category'], 'provider_stream_error')
        self.assertNotIn(secret, str(error) + json.dumps(error.transport_diagnostics))
        self.opener.open.side_effect = HTTPError(planner.connection()[0], 429, secret, {}, BytesIO(secret.encode()))
        with self.assertRaises(AiRequestError) as caught:
            self.request_stream(planner, StreamResponse(b''))
        error = caught.exception
        self.assertEqual(error.transport_diagnostics['category'], 'http_error')
        self.assertEqual(error.transport_diagnostics['http_status'], 429)
        self.assertNotIn(secret, str(error) + json.dumps(error.transport_diagnostics))

    def test_claude_recheck_of_malformed_credentials_hides_yaml_excerpt(self):
        planner = self.planner_for_model()
        connection = planner.connection()
        Path(self.cfg['ai']['credentials_file']).write_text(f'FIXTURE_KEY: [{FIXTURE_API_KEY}')
        with self.assertRaises(ValueError) as caught:
            planner._request_json('fixture', {}, connection=connection, max_tokens=1024, timeout=90)
        self.assertNotIn(FIXTURE_API_KEY, str(caught.exception))
        self.opener.open.assert_not_called()

    def test_claude_stream_uses_total_deadline_during_reads(self):
        planner = self.planner_for_model()
        clock = [1000.0]
        response = StreamResponse(message_stream())
        read1 = response.read1

        def trickle(size):
            clock[0] += 31
            return read1(min(size, 64))

        response.read1 = trickle
        with patch('paperlive.planner.time.monotonic', side_effect=lambda: clock[0]), self.assertRaises(AiRequestError) as caught:
            self.request_stream(planner, response)
        self.assertEqual(caught.exception.transport_diagnostics['category'], 'timeout')
        self.assertLessEqual(clock[0], 1124)

    def test_claude_stream_counts_all_wire_bytes_including_comments(self):
        planner = self.planner_for_model()
        # A single oversized unterminated line and many individually small SSE comments.
        for padding in (b':' + b'x' * (4 * 1024**2), (b':' + b'x' * 1022 + b'\n') * 4096):
            with self.subTest(line_length=padding.find(b'\n')), self.assertRaises(AiRequestError) as caught:
                self.request_stream(planner, StreamResponse(padding + b'\n\n' + message_stream()))
            self.assertEqual(caught.exception.transport_diagnostics['category'], 'response_too_large')

    def test_claude_stream_requires_message_stop(self):
        planner = self.planner_for_model()
        partial = message_stream().removesuffix(sse_event('message_stop'))
        with self.assertRaises(AiRequestError):
            self.request_stream(planner, StreamResponse(partial))

    def test_claude_stream_retains_model_output_validation(self):
        planner = self.planner_for_model()
        for content, category in [('', 'empty_completion'), ('```json\n{}', 'incomplete_json_fence'),
                                  ('[]', 'json_object_required'), ('{"sensitive-fixture":', 'invalid_json')]:
            with self.subTest(category=category), self.assertRaises(AiRequestError) as caught:
                stream = message_stream(content, final_usage={'output_tokens': 0 if not content else 12})
                self.request_stream(planner, StreamResponse(stream))
            diag = caught.exception.transport_diagnostics
            self.assertEqual(diag['category'], category)
            self.assertNotIn('sensitive-fixture', str(caught.exception) + json.dumps(diag))

    def test_claude_device_id_is_persisted_and_rebuilt_if_corrupt(self):
        planner = self.planner_for_model()
        path = Path(self.cfg['runtime_dir']) / 'claude-code-identity.json'

        def identity(current_planner):
            self.request_stream(current_planner, StreamResponse(message_stream()))
            payload = json.loads(self.opener.open.call_args.args[0].data)
            return json.loads(payload['metadata']['user_id'])

        first = identity(planner)
        self.assertEqual(json.loads(path.read_text())['device_id'], first['device_id'])
        self.assertEqual(identity(AiPlanner(self.cfg)), first)
        current = first
        for corrupt in (b'broken-json', b'{"device_id":"invalid"}', b'\xff'):
            with self.subTest(corrupt=corrupt):
                path.write_bytes(corrupt)
                updated = identity(AiPlanner(self.cfg))
                self.assertRegex(updated['device_id'], r'^[0-9a-f]{64}$')
                self.assertNotEqual(updated['device_id'], current['device_id'])
                self.assertEqual(updated['session_id'], first['session_id'])
                self.assertEqual(json.loads(path.read_text())['device_id'], updated['device_id'])
                current = updated

    def test_claude_verify_connection_uses_same_wire_and_enforces_probe_budget(self):
        planner = self.planner_for_model()
        for budget in (128, 1500):
            with self.subTest(budget=budget):
                self.cfg['activation']['ai_probe_max_tokens'] = budget
                self.opener.open.return_value = StreamResponse(message_stream('{"summary":"AI连接正常","orders":[]}'))
                self.assertTrue(planner.verify_connection()['ok'])
                request = self.opener.open.call_args.args[0]
                self.assertTrue(request.full_url.endswith('/messages?beta=true'))
                payload = json.loads(request.data)
                self.assertEqual(payload['max_tokens'], max(budget, 1024))
                self.assertEqual(payload['thinking'], {'type': 'adaptive'})
                self.assertEqual(payload['output_config'], {'effort': 'xhigh'})
                self.assertIs(payload['stream'], True)
        self.opener.open.return_value = StreamResponse(message_stream('{"summary":"probe","orders":[{}]}'))
        with self.assertRaises(ValueError):
            planner.verify_connection()

    def test_non_claude_models_keep_chat_completions_bytes_and_headers(self):
        for model in ('deepseek-v4.1-flash', 'glm-5.3'):
            with self.subTest(model=model):
                planner = self.planner_for_model(model)
                url = 'https://new.lemonapi.site/v1/chat/completions'
                self.opener.open.return_value = StreamResponse(b'{"choices":[{"message":{"content":"{}"}}]}', url)
                self.assertEqual(planner._request_json('说明', {'标的': '浦发'}, connection=planner.connection(),
                    max_tokens=48, timeout=30, response_format={'type': 'json_object'}), {})
                request = self.opener.open.call_args.args[0]
                self.assertEqual(request.full_url, url)
                expected = {'model': model, 'stream': False, 'max_tokens': 48,
                            'messages': [{'role': 'system', 'content': '说明'},
                                         {'role': 'user', 'content': '{"标的": "浦发"}'}],
                            'response_format': {'type': 'json_object'}, 'reasoning_effort': 'xhigh'}
                self.assertEqual(request.data, json.dumps(expected).encode())
                self.assertEqual({k.lower(): v for k, v in request.header_items()},
                    {'authorization': f'Bearer {FIXTURE_API_KEY}', 'content-type': 'application/json'})
                probe_value = {'summary': 'AI连接正常', 'orders': []}
                raw = json.dumps({'choices': [{'message': {'content': json.dumps(probe_value)}}]}).encode()
                self.opener.open.return_value = StreamResponse(raw, url)
                self.assertTrue(planner.verify_connection()['ok'])
                probe = self.opener.open.call_args.args[0]
                self.assertEqual(probe.full_url, request.full_url)
                self.assertEqual(probe.header_items(), request.header_items())
                prompt = '这是接口连通与结构验证。只输出这个JSON对象，不要代码块，不要分析，不要建议买卖：{"summary":"AI连接正常","orders":[]}'
                self.assertEqual(probe.data, json.dumps({
                    'model': model, 'stream': False, 'max_tokens': self.cfg['activation']['ai_probe_max_tokens'],
                    'messages': [{'role': 'user', 'content': prompt}]}).encode())
                self.assertFalse(Path(self.cfg['runtime_dir']).exists())
