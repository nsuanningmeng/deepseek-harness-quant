"""Synthetic HTTP failures through the planner and the isolated paper runner."""
from http.client import HTTPResponse
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import time
from unittest import TestCase
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from paperlive.http_diagnostics import _READ_LIMIT
from paperlive.planner import AiPlanner, AiRequestError
from tests import test_paperlive_council_runtime as runner
from tests.test_paperlive_fallback_chain import configure_chain


ORIGIN = 'https://synthetic.invalid'
PRIVATE = 'fixture-only-value'
CANARY = 'unwanted-fixture'


def failure(status, body, origin=ORIGIN):
    if isinstance(body, dict):
        body = json.dumps(body, ensure_ascii=False).encode()
    fp = BytesIO(body) if isinstance(body, bytes) else body
    return HTTPError(origin + '/v1', status, CANARY, {'X-Extra': CANARY}, fp)


class HttpDiagnosticsTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.planner = AiPlanner({'ai': {'allowed_origin': ORIGIN}, 'runtime_dir': tmp.name})

    def request(self, error, model='backup', timeout=2):
        connection = (ORIGIN + '/v1', PRIVATE, model)
        opener = Mock()
        opener.open.side_effect = error
        with (patch.object(self.planner, '_current_connections', return_value=[connection]),
              patch('paperlive.planner.build_opener', return_value=opener),
              self.assertRaises(AiRequestError) as caught):
            self.planner._request_json(CANARY, {'fixture': CANARY}, connection=connection,
                                       max_tokens=20, timeout=timeout)
        exc = caught.exception
        self.assertEqual(str(exc), f'AI请求未通过（http_error:HTTP{error.code}），本轮不下单')
        diag = exc.transport_diagnostics
        self.assertEqual((diag['category'], diag['phase'], diag['http_status']),
                         ('http_error', 'transport', error.code))
        self.assertEqual(diag['timeout_seconds'], timeout)
        self.assertEqual(opener.open.call_count, 1)
        if not model.startswith('claude-'):
            self.assertEqual(opener.open.call_args.kwargs['timeout'], timeout)
        for marker in (PRIVATE, CANARY):
            self.assertNotIn(marker, json.dumps(diag))
        return diag.get('upstream_error')

    def test_nested_and_flat_errors_copy_only_safe_fields(self):
        safe = {'type': 'permission_error', 'code': 'model_not_allowed', 'message': 'Access denied'}
        error = failure(403, {'type': 'error', 'error': {**safe, 'param': CANARY}, 'message': CANARY})
        self.assertEqual(self.request(error, 'claude-fixture'), safe)
        self.assertTrue(error.fp.closed)
        fields = {'type': 'invalid_request_error', 'code': 'request_timeout'}
        self.assertEqual(self.request(failure(400, {'error': fields})), fields)
        flat = {'code': 1302, 'message': '服务暂不可用'}
        self.assertEqual(self.request(failure(503, {**flat, 'details': CANARY})), flat)

    def test_sensitive_values_and_identifiers_do_not_cross_the_boundary(self):
        for label in ('api_key = ', 'X-API-Key: ', 'accessToken ', 'Authorization: ', 'Bearer ',
                      'sk-', 'REQUEST id: ', 'req_', 'trace-id=', '请求编号：', '令牌 ', 'key "',
                      'x_auth=', '请求_id=', 'req.id=', 'x-request-id: '):
            with self.subTest(label=label):
                value = label + CANARY + ' second part'
                fields = self.request(failure(429, {'message': 'Denied ' + value,
                                                    'type': 'sk-' + CANARY, 'code': 'req_' + CANARY}))
                self.assertEqual(set(fields), {'message'})
                self.assertIn('[REDACTED]', fields['message'])
                self.assertNotIn('second part', fields['message'])

    def test_unlabelled_active_value_echoes_and_links(self):
        for value in (PRIVATE, 'https://example.invalid/' + CANARY, 'input: ' + CANARY,
                      'system_prompt=' + CANARY, '原始prompt=' + CANARY, 'input_text=' + CANARY,
                      json.dumps({'messages': [CANARY]}), 'a' * 64, '12345678-abcd-1234-abcd-' + CANARY):
            with self.subTest():
                fields = self.request(failure(400, {'error': {'type': PRIVATE, 'code': PRIVATE, 'message': value}}))
                self.assertEqual(fields, {'message': '[REDACTED]'})

    def test_truncate_characters_after_redaction(self):
        text = '服务忙' * 2000
        fields = self.request(failure(503, {'message': text}))
        self.assertEqual(fields['message'], text[:200])
        crossing = '忙' * 197 + 'Bearer ' + CANARY
        msg = self.request(failure(403, {'message': crossing}))['message']
        self.assertLessEqual(len(msg), 200)
        self.assertNotIn('Be', msg)

    def test_invalid_documents_and_unsafe_field_shapes_are_absent(self):
        for bad in (b'', b'<html>blocked</html>', b'\xff', b'{"message":"x"', b'[]',
                    b'{"message":"wrong","code":NaN}', b'[' * 2000 + b']' * 2000,
                    {'error': CANARY, 'message': CANARY}, {'request_id': CANARY},
                    {'type': [CANARY], 'code': True, 'message': {'text': CANARY}},
                    {'type': 'x' * 100, 'code': 123456789012, 'message': ' '}):
            with self.subTest():
                error = failure(502, bad)
                self.assertIsNone(self.request(error))
                self.assertTrue(error.fp.closed)

    def test_one_capped_read_rejects_even_a_valid_json_prefix(self):
        raw = b'{"message":"discard"}'.ljust(_READ_LIMIT) + b'x'
        stream = Mock(wraps=BytesIO(raw), length=None)
        self.assertIsNone(self.request(failure(404, stream)))
        stream.read.assert_called_once_with(_READ_LIMIT)
        stream.close.assert_called_once()
        self.assertLessEqual(_READ_LIMIT, 65536)

    def test_http_framing_and_incomplete_content_length(self):
        body = b'{"error":{"message":"Model unavailable"}}'
        for extra in (0, 1):
            sock = Mock()
            header = f'HTTP/1.1 503 Busy\r\nContent-Length: {len(body) + extra}\r\n\r\n'
            sock.makefile.return_value = BytesIO(header.encode() + body)
            response = HTTPResponse(sock)
            response.begin()
            self.assertEqual(self.request(failure(503, response)),
                             None if extra else {'message': 'Model unavailable'})
            self.assertTrue(response.closed)

    def test_origin_budget_and_read_faults_never_replace_http_error(self):
        for model in ('claude-fixture', 'backup'):
            with self.subTest(model=model):
                stream = Mock()
                self.assertIsNone(self.request(failure(403, stream, 'https://other.invalid'), model))
                stream.read.assert_not_called()
                stream.close.assert_called_once()
                expired = Mock()
                with patch('paperlive.planner.time.monotonic', side_effect=[0, 0, 3, 3] if
                           model.startswith('claude-') else [0, 3, 3]):
                    self.assertIsNone(self.request(failure(503, expired), model))
                expired.read.assert_not_called()
                expired.close.assert_called_once()
                broken = Mock()
                broken.read.side_effect = OSError(CANARY)
                broken.close.side_effect = ValueError(CANARY)
                self.assertIsNone(self.request(failure(503, broken), model))

    def test_reader_failure_preserves_http_error_and_closes_without_reading(self):
        stream = Mock()
        with patch('paperlive.http_diagnostics.Thread.start', side_effect=RuntimeError(CANARY)):
            self.assertIsNone(self.request(failure(404, stream)))
        stream.read.assert_not_called()
        stream.close.assert_called_once()

    def test_blocked_read_is_bounded_and_late_body_is_ignored(self):
        for model in ('claude-fixture', 'backup'):
            with self.subTest(model=model):
                release, closed = Event(), Event()
                stream = Mock(length=None)
                def blocked_read(size):
                    release.wait(2)
                    return b'{"message":"late"}'
                stream.read.side_effect = blocked_read
                stream.close.side_effect = closed.set
                started = time.monotonic()
                try:
                    self.assertIsNone(self.request(failure(503, stream), model))
                    self.assertLess(time.monotonic() - started, 1)
                    stream.read.assert_called_once_with(_READ_LIMIT)
                    stream.fp.raw._sock.shutdown.assert_called_once()
                finally:
                    release.set()
                    self.assertTrue(closed.wait(1))


class HttpPlanTests(TestCase):
    # Exercise the existing synthetic feed and temporary runner through actual
    # atomic plan writes, replacing only the network and connection selection.
    setUp = runner.CouncilRuntimeTests.setUp
    _quotes = runner.CouncilRuntimeTests._quotes

    def run_http(self, *steps):
        self.cfg['ai']['allowed_origin'] = ORIGIN
        configure_chain(self.cfg)
        self.cfg['ai']['fallbacks'][0].update(primary_failure_threshold=1, primary_cooldown_seconds=60)
        connections = {route: (ORIGIN + '/v1', PRIVATE, model) for route, model in
                       (('primary', 'claude-fixture'), ('fallback', 'backup-model'), ('fallback2', 'backup2-model'))}
        responses = []
        for step in steps:
            if type(step) is int:
                responses.append(failure(step, {'error': {'message': 'Denied. Request ID: ' + CANARY,
                    'type': 'api_error', 'code': step, 'details': CANARY}}))
            else:
                response = Mock(status=200)
                response.geturl.return_value = ORIGIN + '/v1'
                response.read.return_value = json.dumps({'choices': [{'finish_reason': 'stop',
                    'message': {'content': json.dumps(step)}}]}).encode()
                response.__enter__ = Mock(return_value=response)
                response.__exit__ = Mock(return_value=None)
                responses.append(response)
        opener = Mock()
        opener.open.side_effect = responses
        with (patch.object(self.planner, 'fallback_connections', return_value=list(connections.items())[1:]),
              patch.object(self.planner, '_connections', return_value=connections),
              patch.object(self.planner, '_current_connections',
                           side_effect=lambda: [self.planner.connection(), *connections.values()]),
              patch('paperlive.planner.build_opener', return_value=opener)):
            runner.CouncilRuntimeTests._run(self, responder=self.planner._request_json)
        self.assertEqual(opener.open.call_count, len(steps))
        for marker in (PRIVATE, CANARY):
            self.assertNotIn(marker, json.dumps([self.plan, self.state]))
        if self.cfg['council']['enabled']:
            trace = self.plan['council']
            self.assertEqual(trace['format_retries'], [])
            for abandoned, status in zip(trace['fallbacks'], (403, 404)):
                self.assertEqual(abandoned['diagnostics']['upstream_error'],
                                 {'message': 'Denied. [REDACTED]', 'type': 'api_error', 'code': status})
            breaker = json.loads((Path(self.cfg['runtime_dir']) / 'ai-primary-breaker.json').read_text())
            self.assertEqual(breaker['last_failure'], {'category': 'http_error', 'phase': 'transport',
                                                       'http_status': 403})
            self.assertTrue(breaker['open_until'])
            return trace

    def test_success_after_two_switches_persists_abandoned_routes(self):
        trace = self.run_http(403, 404, {'summary': 'hold', 'proposals': []}, {'summary': 'ok', 'reviews': []})
        self.assertEqual([row['from_route'] for row in trace['fallbacks']], ['primary', 'fallback'])
        self.assertEqual(trace['routes'], {'analyst': 'fallback2', 'reviewer': 'fallback2'})
        self.assertNotIn('transport_error', trace)
        self.assertEqual(self.plan['execution'], 'risk_processed')

    def test_all_routes_fail_and_final_503_is_separate(self):
        trace = self.run_http(403, 404, 503)
        self.assertEqual(len(trace['fallbacks']), 2)
        self.assertEqual(trace['transport_error']['route'], 'fallback2')
        self.assertEqual(trace['transport_error']['upstream_error']['code'], 503)
        self.assertEqual(self.plan['error'], 'analyst: http_error (HTTP 503)')
        self.assertEqual(self.plan['orders'], [])

    def test_reviewer_http_failure_and_validation_error_do_not_mix(self):
        trace = self.run_http(403, {'summary': 'hold', 'proposals': []}, 404, {'summary': 'invalid'})
        self.assertEqual(trace['fallbacks'][1]['stage'], 'reviewer')
        self.assertEqual(trace['validation_error']['check'], 'envelope_fields')
        self.assertEqual(trace['validation_error']['http_status'], 200)
        self.assertNotIn('upstream_error', trace['validation_error'])
        self.assertNotIn('transport_error', trace)
        self.assertEqual(self.plan['error'], 'reviewer: validation_failed (envelope_fields)')

    def test_single_model_failed_file_carries_only_http_metadata(self):
        self.cfg['council']['enabled'] = False
        self.run_http(403)
        self.assertEqual(self.plan['error'], 'planner: http_error (HTTP 403)')
        self.assertEqual(self.plan['transport_error']['upstream_error']['code'], 403)
        self.assertNotIn('council', self.plan)
