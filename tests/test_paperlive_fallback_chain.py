"""Ordered fallback chain (no same-model retry), empty_completion handling and per-model reasoning_effort."""
from copy import deepcopy
import json
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

import yaml

from paperlive.config import fallback_chain, fallback_route, load_config
from paperlive.council import CouncilError, ReviewCouncil, config_fingerprint, validate_execution_plan
from paperlive.planner import AiPlanner, AiRequestError, bind_json_response
from paperlive.runtime import _failed_plan
from tests import test_paperlive_council as _base
from tests import test_paperlive_planner as _planner

MODELS = {'primary': 'fixture-model', 'fallback': 'backup-model', 'fallback2': 'backup2-model'}


def err(category='http_error', status=None, **extra):
    diagnostics = {'phase': 'transport', 'max_tokens': 1200, 'timeout_seconds': 60, **extra}
    if status is not None:
        diagnostics['http_status'] = status
    return AiRequestError(category, diagnostics)


def configure_chain(cfg, caps=None):
    cfg['ai'].pop('fallback', None)
    cfg['ai']['fallbacks'] = [{'model': 'backup-model', 'apiKeyEnv': 'BACKUP_KEY', **(caps or {})},
                              {'model': 'backup2-model', 'apiKeyEnv': 'BACKUP2_KEY'}]


class FallbackChainTests(TestCase):
    setUp = _base.CouncilTests.setUp

    def scripted(self, failures, caps=None, *, mutate=None):
        configure_chain(self.cfg, caps)
        self.attempts = []
        def request(system, data, route='primary', **budget):
            stage = 'reviewer' if 'analysis' in data else 'analyst'
            self.attempts.append((stage, route, budget['timeout']))
            queue = failures.get((stage, route), [])
            if queue:
                raise queue.pop(0)
            out = {'summary': 'fixture summary'}
            if stage == 'analyst':
                out['proposals'] = [deepcopy(self.proposal)]
            else:
                out['reviews'] = [deepcopy(self.review)]
            if mutate:
                mutate(stage, route, out)
            return bind_json_response(system, data, out, binding=budget['binding'],
                provider=self.cfg['ai']['provider'], model=MODELS[route],
                max_tokens=budget['max_tokens'], timeout=budget['timeout'],
                response_format=budget['response_format'])
        return request

    def run_chain(self, request, **kwargs):
        return ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_routes=['fallback', 'fallback2'], **kwargs)

    def test_fallback_transient_error_switches_to_next_model_without_same_model_retry(self):
        for failure in (err(status=503), err(status=400), err(status=500), err(category='timeout'),
                        err(category='empty_completion', status=200, completion_tokens=0)):
            with self.subTest(category=failure.transport_diagnostics['category'],
                              status=failure.transport_diagnostics.get('http_status')):
                request = self.scripted({('analyst', 'primary'): [err(status=502)],
                                         ('analyst', 'fallback'): [failure]})
                plan = self.run_chain(request)
                self.assertEqual([a[:2] for a in self.attempts], [('analyst', 'primary'), ('analyst', 'fallback'),
                                                                 ('analyst', 'fallback2'), ('reviewer', 'fallback2')])
                trace = plan['council']
                self.assertEqual(trace['models'], {'analyst': 'backup2-model', 'reviewer': 'backup2-model'})
                self.assertEqual(trace['routes'], {'analyst': 'fallback2', 'reviewer': 'fallback2'})
                self.assertNotIn('fallback_retries', trace)
                self.assertEqual([(r['from_route'], r['to_route']) for r in trace['fallbacks']],
                                 [('primary', 'fallback'), ('fallback', 'fallback2')])
                self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_second_fallback_failure_switches_to_next_model(self):
        request = self.scripted({('analyst', 'primary'): [err(category='timeout')],
                                 ('analyst', 'fallback'): [err(category='timeout')]})
        plan = self.run_chain(request)
        trace = plan['council']
        self.assertEqual(trace['models'], {'analyst': 'backup2-model', 'reviewer': 'backup2-model'})
        self.assertEqual(plan['model'], 'backup2-model')
        self.assertEqual([(r['from_route'], r['to_route']) for r in trace['fallbacks']],
                         [('primary', 'fallback'), ('fallback', 'fallback2')])
        self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_reviewer_can_use_later_model_and_tampering_backwards_is_rejected(self):
        request = self.scripted({('reviewer', 'primary'): [err(status=500)],
                                 ('reviewer', 'fallback'): [err(status=400)]})
        plan = self.run_chain(request)
        self.assertEqual(plan['council']['models'], {'analyst': 'fixture-model', 'reviewer': 'backup2-model'})
        self.assertEqual(plan['council']['routes'], {'analyst': 'primary', 'reviewer': 'fallback2'})
        self.assertTrue(validate_execution_plan(plan, self.cfg))
        forged = deepcopy(plan)
        forged['council']['models'] = {'analyst': 'backup2-model', 'reviewer': 'backup-model'}
        forged['council']['model'] = 'backup2-model / backup-model'
        with self.assertRaises(ValueError):
            validate_execution_plan(forged, self.cfg)

    def test_all_models_failing_is_final(self):
        request = self.scripted({('analyst', 'primary'): [err(status=502)],
                                 ('analyst', 'fallback'): [err(status=502)],
                                 ('analyst', 'fallback2'): [err(status=504)]})
        with self.assertRaises(CouncilError) as caught:
            self.run_chain(request)
        self.assertEqual(caught.exception.council['transport_error']['http_status'], 504)
        self.assertEqual([a[1] for a in self.attempts], ['primary', 'fallback', 'fallback2'])

    def test_invalid_role_output_switches_route_without_repair_or_extra_format_retry(self):
        _base.CouncilTests.format_retry_policy(self, 1)
        for role, updates, check in (
                ('analyst', {'extra': 'private-fixture'}, 'proposal_fields'),
                ('analyst', {'symbol': []}, 'proposal_symbol'),
                ('analyst', {'quantity': True}, 'proposal_quantity'),
                ('analyst', {'limit_price': 'NaN'}, 'proposal_limit_price'),
                ('analyst', {'limit_price': 'private-fixture'}, 'proposal_limit_price'),
                ('analyst', {'evidence_refs': ['risk_policy']}, 'proposal_symbol_evidence'),
                ('reviewer', {'proposal_id': []}, 'review_proposal_id'),
                ('reviewer', {'quantity': 999}, 'review_fields'),
                ('reviewer', {'evidence_refs': ['risk_policy']}, 'review_evidence_link')):
            with self.subTest(role=role, check=check):
                def mutate(stage, route, out):
                    if stage == role and route == 'primary':
                        out['summary'] = 'private-fixture'
                        out['proposals' if stage == 'analyst' else 'reviews'][0].update(updates)
                plan = self.run_chain(self.scripted({}, mutate=mutate))
                trace = plan['council']
                self.assertEqual([a[1] for a in self.attempts],
                                 ['primary', 'fallback', 'fallback'] if role == 'analyst'
                                 else ['primary', 'primary', 'fallback'])
                switch, = trace['fallbacks']
                self.assertEqual(switch['diagnostics']['check'], check)
                self.assertEqual(switch['diagnostics']['model'], MODELS['primary'])
                self.assertNotIn('http_status', switch['diagnostics'])
                receipt = trace[role]['transport']['receipt']['binding']
                self.assertNotEqual(switch['failed_request_id'], receipt['request_id'])
                self.assertEqual(switch['context_id'], receipt['context_id'])
                self.assertEqual(trace['format_retries'], [])
                self.assertNotIn('validation_error', trace)
                self.assertNotIn('private-fixture', json.dumps(trace))
                self.assertTrue(validate_execution_plan(plan, self.cfg))

    def failed_http_plan(self, content, *, connection_changed=False):
        # Exercise the real HTTP-status, parser, receipt, and failure-record boundaries.
        configure_chain(self.cfg)
        planner = AiPlanner(self.cfg)
        connections = {route: (self.cfg['ai']['allowed_origin'] + '/v1', 'synthetic', model)
                       for route, model in MODELS.items()}
        current = list(connections.values())
        opener = PlannerChainTests.opener({'choices': [{'finish_reason': 'stop', 'message': {'content': content}}]})
        with (patch.object(planner, '_current_connections', return_value=current,
                           side_effect=[current, []] if connection_changed else None),
              patch('paperlive.planner.build_opener', return_value=opener),
              self.assertRaises(CouncilError) as caught):
            self.run_chain(planner._council_request(connections))
        self.assertEqual(opener.open.call_count, 1 if connection_changed else 3)
        return _failed_plan(caught.exception, None, self.now)

    def test_unencodable_model_json_keeps_status_and_switches_routes(self):
        for literal in ('NaN', '1e999', r'"\ud800"'):
            with self.subTest(literal=literal):
                failed = self.failed_http_plan('{"private-fixture":' + literal + '}')
                error = failed['council']['transport_error']
                self.assertEqual(error['category'], 'invalid_json')
                self.assertEqual(error['json_error_code'], 'noncanonical_model_json')
                self.assertEqual(error['model'], MODELS['fallback2'])
                self.assertEqual(error['http_status'], 200)
                self.assertNotIn('private-fixture', json.dumps(failed))

    def test_connection_change_after_http_200_stops_without_fallback(self):
        failed = self.failed_http_plan('{"summary":"private-fixture","proposals":[]}', connection_changed=True)
        trace = failed['council']
        self.assertNotIn('fallbacks', trace)
        self.assertNotIn('private-fixture', json.dumps(failed))
        self.assertEqual(trace['validation_error']['check'], 'connection_changed')
        self.assertEqual(trace['validation_error']['model'], MODELS['primary'])
        self.assertEqual(trace['validation_error']['http_status'], 200)

    def test_invalid_evidence_exhausts_routes_and_failed_file_has_only_local_diagnostics(self):
        proposal = {**self.proposal, 'evidence_refs': ['private-fixture']}
        failed = self.failed_http_plan(json.dumps({'summary': 'private-fixture', 'proposals': [proposal]}))
        trace = failed['council']
        self.assertEqual(failed['orders'], [])
        self.assertEqual(failed['error'], 'analyst: validation_failed (evidence_refs_unknown)')
        self.assertIsNone(trace['analyst'])
        self.assertIsNone(trace['reviewer'])
        self.assertNotIn('transport_error', trace)
        errors = [entry['diagnostics'] for entry in trace['fallbacks']] + [trace['validation_error']]
        self.assertEqual([(e['route'], e['model'], e['http_status'], e['check']) for e in errors],
                         [(r, m, 200, 'evidence_refs_unknown') for r, m in MODELS.items()])
        self.assertNotIn('private-fixture', json.dumps(failed))

    def test_invalid_review_after_format_retry_does_not_accept_or_repeat_it(self):
        _base.CouncilTests.format_retry_policy(self, 1)
        def mutate(stage, route, out):
            if stage == 'reviewer':
                out['reviews'] = []
        request = self.scripted({('reviewer', 'primary'): [_base.CouncilTests.malformed_json_error()]},
                                mutate=mutate)
        with self.assertRaises(CouncilError) as caught:
            self.run_chain(request)
        failed = _failed_plan(caught.exception, None, self.now)
        trace = failed['council']
        self.assertEqual([a[1] for a in self.attempts], ['primary'] * 3 + ['fallback', 'fallback2'])
        self.assertEqual(len(trace['fallbacks'][0]['abandoned_format_retries']), 1)
        self.assertEqual(trace['validation_error']['stage'], 'reviewer')
        self.assertEqual(trace['validation_error']['check'], 'review_coverage')
        self.assertEqual(set(trace['analyst']['transport']), {'receipt'})
        self.assertNotIn('summary', trace['analyst'])
        self.assertNotIn('reason', trace['analyst']['proposals'][0])
        self.assertEqual(failed['orders'], [])

    def test_receipt_failure_on_fallback_is_terminal_and_does_not_report_previous_503(self):
        respond = self.scripted({('analyst', 'primary'): [err(status=503)]})
        def corrupt(*args, **kwargs):
            response = respond(*args, **kwargs)
            response.receipt['binding']['request_id'] = '0' * 32
            return response
        with self.assertRaises(CouncilError) as caught:
            self.run_chain(corrupt)
        trace = caught.exception.council
        self.assertEqual([a[1] for a in self.attempts], ['primary', 'fallback'])
        self.assertEqual(trace['validation_error']['check'], 'response_receipt')
        self.assertEqual(trace['validation_error']['route'], 'fallback')
        self.assertEqual(trace['validation_error']['model'], MODELS['fallback'])
        self.assertNotIn('http_status', trace['validation_error'])
        self.assertNotIn('transport_error', trace)

    def test_non_transient_fallback_error_switches_without_retry(self):
        request = self.scripted({('analyst', 'primary'): [err(status=502)],
                                 ('analyst', 'fallback'): [err(status=401)]})
        plan = self.run_chain(request)
        self.assertEqual([a[1] for a in self.attempts], ['primary', 'fallback', 'fallback2', 'fallback2'])
        self.assertNotIn('fallback_retries', plan['council'])
        self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_empty_completion_is_counted_and_switches_to_next_model(self):
        empty = lambda: err(category='empty_completion', status=200, completion_tokens=0)
        request = self.scripted({('analyst', 'primary'): [empty()], ('analyst', 'fallback'): [empty()]})
        plan = self.run_chain(request)
        trace = plan['council']
        self.assertEqual([r['route'] for r in trace['empty_completions']], ['primary', 'fallback'])
        self.assertEqual(trace['models']['analyst'], 'backup2-model')
        self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_breaker_open_starts_at_first_fallback_and_may_continue_down_chain(self):
        breaker = Mock(); breaker.open_until.return_value = '2099-01-01T00:00:00+08:00'
        request = self.scripted({('analyst', 'fallback'): [err(status=502)]})
        plan = self.run_chain(request, breaker=breaker)
        self.assertEqual([a[1] for a in self.attempts], ['fallback', 'fallback2', 'fallback2'])
        self.assertEqual(plan['council']['primary_skipped']['reason'], 'circuit_breaker')
        self.assertTrue(validate_execution_plan(plan, self.cfg))
        breaker.record_failure.assert_not_called()

    def test_per_fallback_timeout_cap_is_applied(self):
        request = self.scripted({('analyst', 'primary'): [err(status=502)]}, caps={'timeout_seconds': 7})
        self.run_chain(request)
        self.assertEqual([a[2] for a in self.attempts if a[1] == 'fallback'], [7, 7])

    def run_timed_chain(self, failures, durations, *, breaker=None):
        policy = yaml.safe_load(self.policy.read_text())
        policy.update(max_duration_seconds=300, max_format_retries=1)
        self.policy.write_text(yaml.safe_dump(policy))
        self.cfg['strategy']['max_plan_age_seconds'] = 330
        self.cfg['ai'].update(timeout_seconds=240, primary_timeout_seconds=150)
        request = self.scripted(failures, caps={'timeout_seconds': 90})
        elapsed = 0
        steps = iter(durations)

        def timed(system, data, **kwargs):
            nonlocal elapsed
            seconds = next(steps)
            if seconds is None:
                seconds = kwargs['timeout']  # Deadline reached on this call.
            self.assertLessEqual(seconds, kwargs['timeout'])
            elapsed += seconds
            return request(system, data, **kwargs)

        return ReviewCouncil(self.cfg, clock=lambda: elapsed).run(
            self.snapshot, timed, fallback_routes=['fallback', 'fallback2'], breaker=breaker)

    def test_timed_out_analysts_leave_last_model_time_for_both_roles(self):
        plan = self.run_timed_chain(
            {('analyst', 'primary'): [err('timeout')], ('analyst', 'fallback'): [err('timeout')]},
            [None, None, 45, 40])
        self.assertEqual(self.attempts, [('analyst', 'primary', 150), ('analyst', 'fallback', 50),
                                         ('analyst', 'fallback2', 50), ('reviewer', 'fallback2', 55)])
        self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_stream_200_then_timeout_then_503_stops_without_orders_or_another_call(self):
        with self.assertRaises(CouncilError) as caught:
            self.run_timed_chain({
                ('analyst', 'primary'): [err('timeout', 200, phase='provider_stream')],
                ('analyst', 'fallback'): [err('timeout')],
                ('analyst', 'fallback2'): [err(status=503)]}, [None, None, 1])
        self.assertEqual(self.attempts, [('analyst', 'primary', 150), ('analyst', 'fallback', 50),
                                         ('analyst', 'fallback2', 50)])
        failed = _failed_plan(caught.exception, None, self.now)
        trace = failed['council']
        self.assertEqual([f['diagnostics']['category'] for f in trace['fallbacks']], ['timeout', 'timeout'])
        self.assertEqual(trace['fallbacks'][0]['diagnostics']['http_status'], 200)
        self.assertNotIn('http_status', trace['fallbacks'][1]['diagnostics'])
        self.assertEqual(trace['transport_error']['route'], 'fallback2')
        self.assertEqual(failed['error'], 'analyst: http_error (HTTP 503)')
        self.assertEqual(trace['elapsed_seconds'], 201)
        self.assertEqual(trace['format_retries'], [])
        self.assertEqual(failed['orders'], [])

    def test_breaker_open_last_analyst_cannot_spend_reviewer_budget(self):
        breaker = Mock()
        breaker.open_until.return_value = '2099-01-01T00:00:00+08:00'
        with self.assertRaises(CouncilError) as caught:
            self.run_timed_chain(
                {('analyst', 'fallback'): [err('timeout')], ('analyst', 'fallback2'): [err('timeout')]},
                [None, None], breaker=breaker)
        self.assertEqual(self.attempts, [('analyst', 'fallback', 90), ('analyst', 'fallback2', 105)])
        self.assertEqual(caught.exception.council['elapsed_seconds'], 195)
        self.assertIsNone(caught.exception.council['reviewer'])
        self.assertEqual(caught.exception.council['approved_proposal_ids'], [])

    def test_fallback_format_retry_and_reviewer_leave_next_route_time(self):
        plan = self.run_timed_chain(
            {('analyst', 'primary'): [err('timeout')],
             ('analyst', 'fallback'): [_base.CouncilTests.malformed_json_error()],
             ('reviewer', 'fallback'): [err('timeout')]}, [None, 33, 24, None, 40])
        self.assertEqual(self.attempts, [('analyst', 'primary', 150), ('analyst', 'fallback', 50),
                                         ('analyst', 'fallback', 39), ('reviewer', 'fallback', 46.5),
                                         ('reviewer', 'fallback2', 46.5)])
        self.assertEqual(len(plan['council']['format_retries']), 1)
        self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_primary_reviewer_deadline_leaves_time_for_fallback(self):
        plan = self.run_timed_chain({('reviewer', 'primary'): [err('timeout')]}, [144, None, 20])
        self.assertEqual(self.attempts, [('analyst', 'primary', 150), ('reviewer', 'primary', 97.5),
                                         ('reviewer', 'fallback', 29.25)])
        self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_fallback_models_enter_fingerprint(self):
        self.scripted({})
        before = config_fingerprint(self.cfg)
        self.cfg['ai']['fallbacks'][1]['model'] = 'other-model'
        self.assertNotEqual(before, config_fingerprint(self.cfg))


class FallbackConfigTests(TestCase):
    def test_chain_helpers_and_legacy_compatibility(self):
        self.assertEqual(fallback_chain({'fallback': {'model': 'a', 'apiKeyEnv': 'A'}}), [{'model': 'a', 'apiKeyEnv': 'A'}])
        self.assertEqual(fallback_chain({}), [])
        self.assertEqual([fallback_route(i) for i in range(3)], ['fallback', 'fallback2', 'fallback3'])

    def test_live_config_declares_ordered_chain(self):
        cfg = load_config('config/paperlive.yaml')
        self.assertEqual([row['model'] for row in fallback_chain(cfg['ai'])],
                         ['deepseek-v4.1-flash', 'glm-5.3'])
        self.assertEqual([row['apiKeyEnv'] for row in fallback_chain(cfg['ai'])],
                         ['LEMONAPI_FALLBACK_KEY', 'LEMONAPI_API_KEY'])
        self.assertEqual(cfg['ai']['max_tokens'], 32768)
        self.assertEqual(cfg['ai']['timeout_seconds'], 240)
        self.assertEqual(cfg['ai']['primary_timeout_seconds'], 150)
        self.assertEqual(cfg['ai']['primary_reasoning_effort'], 'xhigh')
        self.assertTrue(all('reasoning_effort' not in row for row in fallback_chain(cfg['ai'])))
        self.assertEqual(cfg['risk']['max_total_weight'], 1.0)

    def test_live_settings_primary_is_claude_with_its_own_key_env(self):
        settings = yaml.safe_load(Path('harness/home/settings.yaml').read_text())
        self.assertEqual(settings['agent-default-model']['model'], 'claude-fable-5-2')
        self.assertEqual(settings['llm-pi-ai']['providers']['lemonapi']['apiKeyEnv'], 'LEMONAPI_FALLBACK2_KEY')

    def test_reasoning_effort_config_validation(self):
        import tempfile, os
        base = yaml.safe_load(Path('config/paperlive.yaml').read_text())
        for mutate, valid in ((lambda a: a['fallbacks'][0].update(reasoning_effort='high'), True),
                              (lambda a: a['fallbacks'][0].update(reasoning_effort=''), False),
                              (lambda a: a['fallbacks'][0].update(reasoning_effort=5), False),
                              (lambda a: a.update(primary_reasoning_effort='High!'), False),
                              (lambda a: a.update(primary_reasoning_effort=None), True)):
            cfg = deepcopy(base); mutate(cfg['ai'])
            with tempfile.TemporaryDirectory() as tmp:
                path = os.path.join(tmp, 'p.yaml'); Path(path).write_text(yaml.safe_dump(cfg))
                if valid:
                    load_config(path)
                else:
                    with self.assertRaises(ValueError):
                        load_config(path)


class PlannerChainTests(TestCase):
    setUp = _planner.PlannerTests.setUp

    @staticmethod
    def opener(body):
        response = Mock()
        response.status = 200
        response.geturl.return_value = 'https://new.lemonapi.site/v1/chat/completions'
        response.read.return_value = json.dumps(body).encode()
        response.__enter__ = Mock(return_value=response); response.__exit__ = Mock(return_value=None)
        opener = Mock(); opener.open.return_value = response
        return opener

    def test_empty_message_with_zero_tokens_is_empty_completion(self):
        planner = AiPlanner(self.cfg)
        for message in ({'role': 'assistant'}, {'role': 'assistant', 'content': ''}, {'role': 'assistant', 'content': None}):
            with self.subTest(message=message):
                body = {'choices': [{'message': message, 'finish_reason': 'stop'}],
                        'usage': {'prompt_tokens': 10, 'completion_tokens': 0, 'total_tokens': 10}}
                with patch('paperlive.planner.build_opener', return_value=self.opener(body)), \
                        self.assertRaises(AiRequestError) as caught:
                    planner._request_json('fixture', {}, connection=planner.connection(), max_tokens=20, timeout=1,
                                          response_format={'type': 'json_object'})
                self.assertEqual(caught.exception.transport_diagnostics['category'], 'empty_completion')

    def test_missing_content_with_tokens_keeps_old_category(self):
        planner = AiPlanner(self.cfg)
        body = {'choices': [{'message': {'role': 'assistant'}, 'finish_reason': 'stop'}],
                'usage': {'completion_tokens': 5}}
        with patch('paperlive.planner.build_opener', return_value=self.opener(body)), \
                self.assertRaises(AiRequestError) as caught:
            planner._request_json('fixture', {}, connection=planner.connection(), max_tokens=20, timeout=1)
        self.assertNotEqual(caught.exception.transport_diagnostics['category'], 'empty_completion')

    def test_fallback_connections_use_own_keys_in_order(self):
        from pathlib import Path
        Path(self.cfg['ai']['credentials_file']).write_text('FIXTURE_KEY: a\nB1: b\nB2: c\n')
        self.cfg['ai']['fallbacks'] = [{'model': 'm1', 'apiKeyEnv': 'B1'}, {'model': 'm2', 'apiKeyEnv': 'B2'}]
        rows = AiPlanner(self.cfg).fallback_connections()
        self.assertEqual([(route, conn[1], conn[2]) for route, conn in rows], [('fallback', 'b', 'm1'), ('fallback2', 'c', 'm2')])
        self.assertEqual(AiPlanner(self.cfg)._fallback_routes(AiPlanner(self.cfg)._connections()), ['fallback', 'fallback2'])
        self.cfg['ai']['fallbacks'][1]['model'] = 'fixture-model'
        with self.assertRaises(ValueError):
            AiPlanner(self.cfg).fallback_connections()

    def test_reasoning_effort_only_sent_to_configured_models(self):
        Path(self.cfg['ai']['credentials_file']).write_text(
            'FIXTURE_KEY: a\nB1_KEY: b\nB2_KEY: c\n')
        self.cfg['ai']['primary_reasoning_effort'] = 'xhigh'
        self.cfg['ai']['fallbacks'] = [{'model': 'backup-model', 'apiKeyEnv': 'B1_KEY'},
                                       {'model': 'backup2-model', 'apiKeyEnv': 'B2_KEY'}]
        planner = AiPlanner(self.cfg)
        sent = {}
        for route, connection in planner._connections().items():
            if connection is None:
                continue
            body = {'choices': [{'message': {'content': '{"orders":[]}'}, 'finish_reason': 'stop'}]}
            opener = self.opener(body)
            with patch('paperlive.planner.build_opener', return_value=opener):
                result = planner._request_json('fixture', {}, connection=connection, max_tokens=20, timeout=1,
                                               binding={'x': 1})
            sent[connection[2]] = json.loads(opener.open.call_args[0][0].data)
            self.assertEqual(result.receipt.get('reasoning_effort'), 'xhigh' if route == 'primary' else None)
        self.assertEqual(sent['fixture-model']['reasoning_effort'], 'xhigh')
        self.assertNotIn('reasoning_effort', sent['backup-model'])
        self.assertNotIn('reasoning_effort', sent['backup2-model'])
        base = {k: v for k, v in sent['backup-model'].items() if k != 'model'}
        self.assertEqual({k: v for k, v in sent['backup2-model'].items() if k != 'model'}, base)
        # Unconfigured request is identical to the pre-existing payload shape.
        self.assertEqual(sorted(base), ['max_tokens', 'messages', 'stream'])


class ReasoningEffortCouncilTests(TestCase):
    setUp = _base.CouncilTests.setUp

    def test_reasoning_effort_enters_fingerprint(self):
        before = config_fingerprint(self.cfg)
        self.cfg['ai']['primary_reasoning_effort'] = 'xhigh'
        middle = config_fingerprint(self.cfg)
        self.cfg['ai']['fallbacks'] = [{'model': 'b', 'apiKeyEnv': 'B_KEY', 'reasoning_effort': 'high'}]
        last = config_fingerprint(self.cfg)
        self.cfg['ai']['fallbacks'][0]['reasoning_effort'] = 'low'
        self.assertEqual(len({before, middle, last, config_fingerprint(self.cfg)}), 4)

    def test_receipt_must_match_configured_effort_per_route(self):
        self.cfg['ai']['primary_reasoning_effort'] = 'xhigh'
        def request(system, data, route='primary', **budget):
            stage = 'reviewer' if 'analysis' in data else 'analyst'
            out = {'summary': 'fixture summary'}
            if stage == 'analyst':
                out['proposals'] = [deepcopy(self.proposal)]
            else:
                out['reviews'] = [deepcopy(self.review)]
            return bind_json_response(system, data, out, binding=budget['binding'],
                provider=self.cfg['ai']['provider'], model='fixture-model',
                max_tokens=budget['max_tokens'], timeout=budget['timeout'],
                response_format=budget['response_format'], reasoning_effort=self.sent)
        self.sent = 'xhigh'
        self.assertTrue(validate_execution_plan(ReviewCouncil(self.cfg).run(self.snapshot, request), self.cfg))
        self.sent = None  # receipt claims no effort although xhigh is configured for the primary
        with self.assertRaises(CouncilError):
            ReviewCouncil(self.cfg).run(self.snapshot, request)
