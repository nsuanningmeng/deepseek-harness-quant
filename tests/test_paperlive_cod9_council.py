"""Paper review protocol checks with scripted model receipts and a temporary paper ledger."""
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from unittest import TestCase
from unittest.mock import Mock, patch

from paperlive.activation import ai_configuration_fingerprint
from paperlive.config import load_config
from paperlive.council import CouncilError, ReviewCouncil, describe_policy, validate_execution_plan
from paperlive.ledger import Ledger
from paperlive.models import D
from tests import test_paperlive_council as council_fixture
from tests import test_paperlive_fallback_chain as chain_fixture
from tests.test_paperlive_ledger import instrument, quote


class PaperReviewProtocolTests(TestCase):
    setUp = council_fixture.CouncilTests.setUp
    responder = council_fixture.CouncilTests.responder
    scripted = chain_fixture.FallbackChainTests.scripted

    def test_all_routes_receive_identical_role_criteria_and_inputs(self):
        calls = {}
        for index, route in enumerate(('primary', 'fallback', 'fallback2')):
            failures = {('analyst', r): [chain_fixture.err(status=503)]
                        for r in ('primary', 'fallback')[:index]}
            answer = self.scripted(failures)
            captured = {}

            def request(system, data, **budget):
                if budget.get('route', 'primary') == route:
                    captured['reviewer' if 'analysis' in data else 'analyst'] = (
                        system, data, budget['response_format'])
                return answer(system, data, **budget)

            plan = ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_routes=['fallback', 'fallback2'])
            self.assertTrue(validate_execution_plan(plan, self.cfg))
            calls[route] = captured

        self.assertEqual(calls['primary'], calls['fallback'])
        self.assertEqual(calls['primary'], calls['fallback2'])
        for stage in ('analyst', 'reviewer'):
            prompt = calls['primary'][stage][0]
            for text in ('quantity_rules.min_buy', '因子未校准仅降低试仓置信度', '行业权重≥35%',
                         'account_drawdown≥10%', '总持仓权重≤50%', 'cost_return从低到高',
                         'lag_trading_days', 'review_cooldown', '置换跨轮先卖', 'net_proceeds'):
                self.assertIn(text, prompt)

    def test_regime_allows_independent_sell_review_and_never_forces_an_order(self):
        self.snapshot['research']['market_regime'] = {'signal': 'exit', 'state': 'panic'}
        self.snapshot['session']['portfolio'] = {'sector_weights': {'有色': '0.38'}, 'account_drawdown': '0.11'}
        sale = {**self.proposal, 'proposal_id': 'S1', 'symbol': '000001.SZ', 'side': 'SELL',
                'evidence_refs': ['position:000001.SZ']}
        approved = {**self.review, 'proposal_id': 'S1', 'evidence_refs': ['position:000001.SZ']}
        veto = {**self.review, 'decision': 'reject', 'reason': '没有已成交的卖腿', 'evidence_refs': ['market_session']}
        plan = ReviewCouncil(self.cfg).run(self.snapshot, self.responder([sale, self.proposal], [approved, veto]))
        self.assertEqual([row['side'] for row in plan['orders']], ['SELL'])
        hold = ReviewCouncil(self.cfg).run(self.snapshot, self.responder([], []))
        self.assertEqual(hold['orders'], [])

    def test_direct_fallback_explains_circuit_skip_without_fabricating_failure(self):
        request = self.scripted({})
        breaker = Mock()
        breaker.open_until.return_value = '2026-11-12T11:00:00+08:00'
        plan = ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_routes=['fallback', 'fallback2'],
                                          breaker=breaker)
        self.assertTrue(validate_execution_plan(plan, self.cfg))
        event, = plan['council']['fallbacks']
        self.assertEqual((event['reason'], event['from_route'], event['to_route']),
                         ('circuit_breaker', 'primary', 'fallback'))
        self.assertEqual(event['open_until'], breaker.open_until.return_value)
        self.assertNotIn('failed_request_id', event)
        forged = deepcopy(plan)
        forged['council']['fallbacks'].clear()
        with self.assertRaises(ValueError):
            validate_execution_plan(forged, self.cfg)

    def test_new_review_protocol_invalidates_both_verification_fingerprints(self):
        def fingerprints():
            desc = {'model': 'fixture-model', 'council': describe_policy(self.cfg)}
            return desc['council']['config_fingerprint'], ai_configuration_fingerprint(self.cfg, desc)

        with patch('paperlive.council.PROTOCOL_VERSION', 7):
            old_inner, old_outer = fingerprints()
        inner, outer = fingerprints()
        self.assertNotEqual(inner, old_inner)
        self.assertNotEqual(outer, old_outer)

    def test_terminal_local_validation_does_not_report_prior_route_error(self):
        self.cfg['ai']['fallbacks'] = [{'model': 'backup-model', 'apiKeyEnv': 'BACKUP_KEY'}]
        invalid = self.responder([{**self.proposal, 'unknown_field': 1}], model='backup-model')

        def request(system, data, route='primary', **budget):
            if route == 'primary':
                raise chain_fixture.err(status=503)
            return invalid(system, data, **budget)

        with self.assertRaisesRegex(CouncilError, '未知或缺失字段') as caught:
            ReviewCouncil(self.cfg).run(self.snapshot, request, fallback_routes=['fallback'])
        trace = caught.exception.council
        self.assertEqual(trace['fallbacks'][0]['diagnostics']['http_status'], 503)
        self.assertNotIn('transport_error', trace)

    def test_rotation_uses_t1_sell_fill_then_fee_covered_buy_under_production_limits(self):
        production = load_config()
        self.cfg.update(broker=production['broker'], risk=dict(production['risk']),
                        runtime_dir=str(self.root / 'ledger'))
        self.cfg['risk']['kill_switch_file'] = str(self.root / 'STOP')
        seller = replace(instrument('000001.SZ'), sector='有色')
        peer = replace(instrument('600001.SH'), sector='有色')
        buyer = replace(instrument('600000.SH'), sector='食品')
        yesterday = self.now - timedelta(days=1)
        with patch('paperlive.ledger._now', return_value=yesterday):
            ledger = Ledger(self.cfg)

        def book(at, stock):
            if stock == buyer:
                return quote(at, stock, last='9.5', bid='9.49', ask='9.50')
            return quote(at, stock)

        def quotes(at):
            return {stock.symbol: book(at, stock) for stock in (seller, peer, buyer)}

        stocks = {stock.symbol: stock for stock in (seller, peer, buyer)}
        for stock in (seller, peer):
            self.assertEqual(ledger.submit('BUY', stock.symbol, 1000, '10.05', stock,
                                           yesterday, True, stock.symbol)['status'], 'OPEN')
        yesterday_fill = yesterday + timedelta(seconds=1)
        self.assertEqual(len(ledger.match(quotes(yesterday_fill), stocks, yesterday_fill, True)), 2)
        self.assertEqual(ledger.submit('SELL', seller.symbol, 100, '9.95', seller, yesterday_fill, True,
                                       'same-day')['reason'], 'insufficient_sellable_shares_t1')
        close = yesterday.replace(hour=15, minute=0, second=0)
        ledger.snapshot(quotes(close), close)
        ledger.end_session(close + timedelta(seconds=1))

        def review_order(at, stock, side, price, sale=None):
            snap = ledger.snapshot(quotes(at), at)
            self.snapshot.update(now=at.isoformat(), account=snap['account'], positions=snap['positions'])
            self.snapshot['session']['portfolio'] = {'rotation_sale': sale}
            refs = [('quote:' if side == 'BUY' else 'position:') + stock.symbol]
            if sale:
                refs.append('fill:' + str(sale['fill_id']))
            proposal = {**self.proposal, 'side': side, 'symbol': stock.symbol, 'limit_price': price,
                        'quantity': 100, 'evidence_refs': refs}
            plan = ReviewCouncil(self.cfg).run(self.snapshot,
                                               self.responder([proposal], [{**self.review, 'evidence_refs': refs}]))
            self.assertTrue(validate_execution_plan(plan, self.cfg))
            order, = plan['orders']
            return ledger.submit(order['side'], order['symbol'], order['quantity'], order['limit_price'],
                                 stock, at, True, side)

        self.assertEqual(review_order(self.now, seller, 'SELL', '9.95')['reserved_quantity'], 100)
        at = self.now + timedelta(seconds=1)
        sold, = ledger.match(quotes(at), stocks, at, True)
        proceeds = D(sold['notional']) - D(sold['fees'])
        sale = {'fill_id': sold['fill_id'], 'sector': seller.sector, 'net_proceeds': str(proceeds)}
        next_round = self.now + timedelta(minutes=30)
        bought = review_order(next_round, buyer, 'BUY', '9.52', sale)
        self.assertEqual(bought['status'], 'OPEN')
        self.assertLessEqual(D(bought['reserved_cash']), proceeds)
        after = next_round + timedelta(seconds=1)
        fill, = ledger.match(quotes(after), stocks, after, True)
        self.assertEqual((fill['side'], fill['symbol']), ('BUY', buyer.symbol))
        self.assertTrue(ledger.snapshot(now=after)['reconciliation']['ok'])
