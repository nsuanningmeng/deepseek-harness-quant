from copy import deepcopy
from unittest import TestCase

import yaml

from paperlive.council import CouncilError, ReviewCouncil, config_fingerprint, validate_execution_plan
from paperlive.planner import AiPlanner, AiRequestError, bind_json_response
from tests import test_paperlive_council as _base


class FallbackModelTests(TestCase):
    setUp = _base.CouncilTests.setUp
    malformed_json_error = staticmethod(_base.CouncilTests.malformed_json_error)
    format_retry_policy = _base.CouncilTests.format_retry_policy

    def http_error(self, code=502, category='http_error'):
        return AiRequestError(category, {'phase': 'transport', 'http_status': code,
                                         'max_tokens': 1200, 'timeout_seconds': 60})

    def scripted(self, failures):
        """failures: {(stage, route): [exceptions to raise in order]}"""
        self.cfg['ai']['fallback'] = {'model': 'backup-model', 'apiKeyEnv': 'BACKUP_KEY'}
        self.attempts = []
        def request(system, data, route='primary', **budget):
            stage = 'reviewer' if 'analysis' in data else 'analyst'
            self.attempts.append((stage, route, budget['binding'].get('retry_of_request_id')))
            queue = failures.get((stage, route), [])
            if queue:
                raise queue.pop(0)
            out = {'summary': 'fixture summary'}
            if stage == 'analyst':
                out['proposals'] = [deepcopy(self.proposal)]
            else:
                out['reviews'] = [deepcopy(self.review)]
            return bind_json_response(system, data, out, binding=budget['binding'],
                provider=self.cfg['ai']['provider'],
                model='fixture-model' if route == 'primary' else 'backup-model',
                max_tokens=budget['max_tokens'], timeout=budget['timeout'],
                response_format=budget['response_format'])
        return request

    def test_primary_http_502_switches_both_roles_to_fallback(self):
        request = self.scripted({('analyst', 'primary'): [self.http_error()]})
        plan = ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True)
        self.assertEqual([a[:2] for a in self.attempts],
                         [('analyst', 'primary'), ('analyst', 'fallback'), ('reviewer', 'fallback')])
        trace = plan['council']
        self.assertEqual(trace['models'], {'analyst': 'backup-model', 'reviewer': 'backup-model'})
        self.assertEqual(plan['model'], 'backup-model')
        self.assertEqual(trace['fallbacks'][0]['stage'], 'analyst')
        self.assertEqual(trace['fallbacks'][0]['diagnostics']['http_status'], 502)
        self.assertNotIn('transport_error', trace)
        self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_reviewer_timeout_uses_fallback_with_per_role_models(self):
        request = self.scripted({('reviewer', 'primary'): [self.http_error(category='timeout')]})
        plan = ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True)
        self.assertEqual(plan['council']['models'], {'analyst': 'fixture-model', 'reviewer': 'backup-model'})
        self.assertEqual(plan['model'], 'fixture-model / backup-model')
        self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_format_retry_then_fallback_keeps_retry_records_consistent(self):
        self.format_retry_policy(1)
        request = self.scripted({('analyst', 'primary'): [self.malformed_json_error(), self.malformed_json_error()]})
        plan = ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True)
        trace = plan['council']
        self.assertEqual(trace['format_retries'], [])
        self.assertEqual(len(trace['fallbacks'][0]['abandoned_format_retries']), 1)
        self.assertTrue(validate_execution_plan(plan, self.cfg))

    def test_without_fallback_or_on_origin_anomaly_failure_is_unchanged(self):
        request = self.scripted({('analyst', 'primary'): [self.http_error()]})
        with self.assertRaises(CouncilError):
            ReviewCouncil(self.cfg).run(self.snapshot, request)
        request = self.scripted({('analyst', 'primary'): [self.http_error(category='unexpected_origin')]})
        with self.assertRaises(CouncilError):
            ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True)
        self.assertEqual([a[1] for a in self.attempts], ['primary'])

    def test_fallback_failure_is_final(self):
        # No same-model retry: the last model failing ends the round.
        request = self.scripted({('analyst', 'primary'): [self.http_error()],
                                 ('analyst', 'fallback'): [self.http_error(503)]})
        with self.assertRaises(CouncilError) as caught:
            ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True)
        self.assertEqual(caught.exception.council['transport_error']['http_status'], 503)

    def test_tampered_model_records_are_rejected(self):
        request = self.scripted({('reviewer', 'primary'): [self.http_error()]})
        plan = ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True)
        forged = deepcopy(plan)
        forged['council']['fallbacks'] = []
        with self.assertRaises(ValueError):
            validate_execution_plan(forged, self.cfg)
        forged = deepcopy(plan)
        forged['model'] = 'fixture-model'
        with self.assertRaises(ValueError):
            validate_execution_plan(forged, self.cfg)

    def test_fallback_config_changes_fingerprint(self):
        before = config_fingerprint(self.cfg)
        self.cfg['ai']['fallback'] = {'model': 'backup-model', 'apiKeyEnv': 'BACKUP_KEY'}
        middle = config_fingerprint(self.cfg)
        self.cfg['ai']['fallback']['model'] = 'other-model'
        self.assertEqual(len({before, middle, config_fingerprint(self.cfg)}), 3)

    def test_planner_fallback_connection_routes_same_origin(self):
        from pathlib import Path
        Path(self.cfg['ai']['settings_file']).write_text(yaml.safe_dump({
            'agent-default-model': {'provider': self.cfg['ai']['provider'], 'model': 'fixture-model'},
            'llm-pi-ai': {'providers': {self.cfg['ai']['provider']: {
                'api': 'openai-completions', 'baseURL': self.cfg['ai']['allowed_origin'] + '/v1',
                'apiKeyEnv': 'PRIMARY_KEY'}}}}))
        Path(self.cfg['ai']['credentials_file']).write_text(yaml.safe_dump({'PRIMARY_KEY': 'p-fixture'}))
        self.cfg['ai']['fallback'] = {'model': 'backup-model', 'apiKeyEnv': 'BACKUP_KEY'}
        planner = AiPlanner(self.cfg)
        with self.assertRaises(ValueError):
            planner.fallback_connection()
        Path(self.cfg['ai']['credentials_file']).write_text(yaml.safe_dump({'PRIMARY_KEY': 'p-fixture', 'BACKUP_KEY': 'b-fixture'}))
        base, key, model = planner.fallback_connection()
        self.assertEqual((base, key, model), (self.cfg['ai']['allowed_origin'] + '/v1', 'b-fixture', 'backup-model'))
        self.assertEqual(planner.describe()['fallback_model'], 'backup-model')


class PrimaryBreakerTests(TestCase):
    setUp = _base.CouncilTests.setUp
    http_error = FallbackModelTests.http_error
    scripted = FallbackModelTests.scripted

    def breaker(self, clock):
        from paperlive.planner import PrimaryBreaker
        return PrimaryBreaker(self.root / 'breaker.json', 2, 1800, now=lambda: clock[0])

    def test_two_primary_failures_open_breaker_and_skip_primary(self):
        from datetime import timedelta
        clock = [self.now]
        breaker = self.breaker(clock)
        for _ in range(2):
            request = self.scripted({('analyst', 'primary'): [self.http_error()]})
            plan = ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True, breaker=breaker)
        self.assertIn('primary_breaker_opened', plan['council'])
        request = self.scripted({})
        plan = ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True, breaker=breaker)
        self.assertEqual([a[1] for a in self.attempts], ['fallback', 'fallback'])
        self.assertEqual(plan['council']['primary_skipped']['reason'], 'circuit_breaker')
        self.assertEqual(plan['model'], 'backup-model')
        self.assertTrue(validate_execution_plan(plan, self.cfg))
        forged = deepcopy(plan)
        forged['council'].pop('primary_skipped')
        with self.assertRaises(ValueError):
            validate_execution_plan(forged, self.cfg)
        clock[0] = self.now + timedelta(seconds=1801)
        request = self.scripted({})
        ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True, breaker=breaker)
        self.assertEqual([a[1] for a in self.attempts], ['primary', 'primary'])

    def test_primary_success_resets_count_and_state_persists(self):
        clock = [self.now]
        request = self.scripted({('analyst', 'primary'): [self.http_error()]})
        ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True, breaker=self.breaker(clock))
        self.assertEqual(self.breaker(clock)._read()['consecutive_failures'], 1)
        ReviewCouncil(self.cfg).run(self.snapshot, self.scripted({}), fallback_available=True, breaker=self.breaker(clock))
        self.assertEqual(self.breaker(clock)._read()['consecutive_failures'], 0)
        request = self.scripted({('analyst', 'primary'): [self.http_error()]})
        ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True, breaker=self.breaker(clock))
        self.assertIsNone(self.breaker(clock).open_until())

    def test_origin_anomaly_does_not_count(self):
        clock = [self.now]
        request = self.scripted({('analyst', 'primary'): [self.http_error(category='unexpected_origin')]})
        with self.assertRaises(CouncilError):
            ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_available=True, breaker=self.breaker(clock))
        self.assertEqual(self.breaker(clock)._read(), {})

    def test_primary_timeout_only_limits_primary(self):
        self.cfg['ai']['timeout_seconds'] = 60
        self.cfg['ai']['primary_timeout_seconds'] = 20
        request = self.scripted({('analyst', 'primary'): [self.http_error(category='timeout')]})
        seen = []
        def wrapped(system, data, **budget):
            seen.append((budget.get('route', 'primary'), budget['timeout']))
            return request(system, data, **budget)
        plan = ReviewCouncil(self.cfg).run(self.snapshot, wrapped, fallback_available=True)
        self.assertEqual(seen[0][0], 'primary')
        self.assertLessEqual(seen[0][1], 20)
        self.assertGreater(seen[1][1], 20)
        self.assertTrue(validate_execution_plan(plan, self.cfg))
