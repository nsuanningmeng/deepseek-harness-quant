"""COD-9 decision inputs use verified exchange dates, filled transactions and broker lot rules."""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from paperlive.config import load_config
from paperlive.models import D
from paperlive.planner import AiPlanner, _portfolio_input
from paperlive.runtime import _research_timing, _review_cooldown
from tests.test_paperlive_ledger import instrument, quote


class Cod9InputTests(TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.cfg = load_config(self.root / 'absent.yaml')
        self.cfg['risk']['max_order_notional'] = 12500
        self.cfg['broker']['slippage_bps'] = 5
        self.cfg['activation']['enabled'] = True
        self.cfg['council']['enabled'] = True
        self.now = datetime.fromisoformat('2026-12-07T14:00:00+08:00')
        self.session = {'date': '2026-12-07', 'research_target_date': '2026-12-04',
                        'calendar_verified': True, 'open': True}

    def ai_input(self, instruments, quotes, *, book=None, all_instruments=None):
        planner = AiPlanner(self.cfg)
        with (patch.object(planner, '_connections', return_value={}),
              patch('paperlive.council.ReviewCouncil') as council,
              patch('paperlive.activation.verified_research_summary', return_value={}) as research):
            planner.propose(book or {}, quotes, instruments, self.session, self.now,
                            all_instruments=all_instruments)
        data = council.return_value.run.call_args.args[0]
        self.assertEqual(research.call_args.args[2], {c['symbol'] for c in data['candidates']})
        return data

    def test_official_calendar_weekend_and_close_boundary(self):
        calendar = {'source': 'tushare:trade_cal',
                    'dates': {f'2026-12-{day:02d}': day not in (5, 6) for day in range(3, 9)}}
        facts = _research_timing(calendar, self.session, self.now, '15:00')
        self.assertEqual(facts, {'source': 'tushare:trade_cal', 'research_date': '2026-12-04',
                                 'latest_closed_trading_date': '2026-12-04', 'lag_trading_days': 0})
        at_close = self.now.replace(hour=15)
        facts = _research_timing(calendar, self.session, at_close, '15:00')
        self.assertEqual((facts['latest_closed_trading_date'], facts['lag_trading_days']), ('2026-12-07', 1))
        # A missing Sunday must not be silently treated as an exchange holiday.
        del calendar['dates']['2026-12-06']
        self.assertIsNone(_research_timing(calendar, self.session, at_close, '15:00')['lag_trading_days'])
        self.assertIsNone(_research_timing(calendar, self.session, self.now, '15:00')['latest_closed_trading_date'])
        calendar['source'] = 'unverified'
        self.assertIsNone(_research_timing(calendar, self.session, at_close, '15:00')['lag_trading_days'])

    def test_reference_lot_budget_before_turnover_limit_and_research(self):
        self.cfg['strategy']['max_candidates'] = 2
        instruments, quotes = {}, {}
        # Slightly higher quotes tip both boards over 12500 after adverse tick rounding.
        for symbol, board, ask, volume in [('600001.SH', 'MAIN', '124.93', 200),
                                           ('688001.SH', 'STAR', '62.46', 100),
                                           ('600002.SH', 'MAIN', '124.94', 90000),
                                           ('688002.SH', 'STAR', '62.47', 90000)]:
            inst = instrument(symbol, board)
            instruments[symbol] = inst
            quotes[symbol] = quote(self.now, inst, ask=ask, bid=ask, last=ask, volume=volume, upper='200')
        data = self.ai_input(instruments, quotes)
        candidates = data['candidates']
        self.assertEqual([c['symbol'] for c in candidates], ['600001.SH', '688001.SH'])
        self.assertEqual([c['quantity_rules']['min_buy'] for c in candidates], [100, 200])
        self.assertEqual([D(c['min_buy_notional']) for c in candidates], [D(12500), D(12500)])
        self.assertEqual(len(instruments), 4)
        self.assertEqual(len(quotes), 4)

    def test_filtered_or_nonmember_holding_keeps_sell_evidence_and_signed_hold_path(self):
        expensive = replace(instrument('688002.SH', 'STAR'), sector='电子')
        other = replace(instrument('600001.SH'), sector='unknown')
        instruments = {expensive.symbol: expensive, other.symbol: other}
        quotes = {sym: quote(self.now, inst, ask='62.47', bid='62.46', last='62.46', upper='70')
                  for sym, inst in instruments.items()}
        book = {'account': {'equity': '50000', 'peak_equity': '56250', 'market_value': '30000',
                            'frozen_cash': '0'},
                'positions': [{'symbol': expensive.symbol, 'cost': '20000', 'market_value': '18000',
                               'available': 200, 'quantity': 300, 'frozen_quantity': 0},
                              {'symbol': other.symbol, 'cost': '12000', 'market_value': '12000',
                               'available': 0, 'quantity': 200, 'frozen_quantity': 0}]}
        original = deepcopy(book)
        data = self.ai_input({expensive.symbol: expensive}, quotes, book=book, all_instruments=instruments)
        self.assertEqual(data['candidates'], [])
        electronic, outsider = data['positions']
        self.assertEqual(electronic['available'], 200)
        self.assertEqual(outsider['available'], 0)
        self.assertEqual(electronic['execution_reference']['sell_price'], '62.42')
        self.assertEqual(electronic['quantity_rules']['min_buy'], 200)
        self.assertEqual(D(electronic['cost_return']), D('-.1'))
        summary = data['session']['portfolio']
        self.assertEqual(summary['sector_weights'], {'电子': '0.36'})
        self.assertEqual(summary['unknown_sector_market_value'], '12000')
        self.assertEqual(summary['invested_weight'], '0.6')
        self.assertEqual(D(summary['account_drawdown']), D(1)/9)
        self.assertEqual(book, original)
        # With no eligible buy or owned share the empty input still goes through
        # the council and obtains a verifiable hold, avoiding a missing-trace failure.
        data = self.ai_input({}, {})
        self.assertEqual((data['candidates'], data['positions']), ([], []))

    def test_rotation_requires_latest_same_day_net_sale_and_no_pending_buy(self):
        inst = instrument()
        fill = {'fill_id': 12, 'symbol': inst.symbol, 'side': 'SELL', 'quantity': 100,
                'notional': '1000.00', 'fees': '5.50', 'executed_at': self.now.isoformat()}
        account = {'account': {'frozen_cash': '0'}, 'positions': [], 'fills': [fill]}
        def summary():
            return _portfolio_input(account, {inst.symbol: inst}, {}, self.cfg, self.now)[1]
        self.assertEqual(summary()['rotation_sale']['net_proceeds'], '994.50')
        self.assertEqual(summary()['rotation_sale']['sector'], inst.sector)
        account['account']['frozen_cash'] = '1005'
        self.assertFalse(summary()['pending_buys_complete'])
        account['orders'] = [{'side': 'BUY', 'status': 'OPEN', 'symbol': inst.symbol,
                              'limit_price': '10', 'remaining': 100, 'reserved_cash': '1005'}]
        self.assertTrue(summary()['pending_buys_complete'])
        self.assertIsNone(summary()['rotation_sale'])
        account['orders'] = []
        account['account']['frozen_cash'] = '0'
        account['fills'].append({**fill, 'fill_id': 13, 'side': 'BUY'})
        self.assertIsNone(summary()['rotation_sale'])
        account['fills'] = [{**fill, 'executed_at': (self.now-timedelta(days=1)).isoformat()}]
        self.assertIsNone(summary()['rotation_sale'])

    def test_review_streak_skips_failed_and_hold_then_expires_or_resets(self):
        symbol = '601899.SH'
        def record(minutes, side, decision, failed=False):
            when = self.now - timedelta(minutes=minutes)
            proposal = {'proposal_id': 'P1', 'symbol': symbol, 'side': side}
            decisions = [{'proposal_id': 'P1', 'decision': decision}] if decision else []
            trace = {'status': 'failed' if failed else ('hold' if not decision else
                                'approved' if decision == 'approve' else 'review_rejected'),
                     'analyst': {'proposals': [proposal] if decision else []}, 'reviewer': {'reviews': decisions}}
            name = ('failed-' if failed else '') + when.isoformat().replace(':', '-') + '.json'
            (self.root / name).write_text(json.dumps({'asof': when.isoformat(), 'council': trace}))
        record(100, 'BUY', 'reject')
        record(80, 'BUY', None)
        record(30, 'BUY', 'reject')
        record(25, 'BUY', 'approve', failed=True)
        record(20, 'SELL', 'approve')
        cooldown = _review_cooldown(self.root, self.now, 1800)
        self.assertEqual([(r['symbol'], r['side']) for r in cooldown], [(symbol, 'BUY')])
        self.assertEqual(len(cooldown[0]['rejected_asof']), 2)
        self.assertFalse(_review_cooldown(self.root, self.now + timedelta(minutes=30), 1800))
        inst = instrument(symbol)
        self.session['review_cooldown'] = cooldown
        data = self.ai_input({symbol: inst}, {symbol: quote(self.now, inst)})
        self.assertEqual(data['candidates'], [])
        record(10, 'BUY', 'approve')
        self.assertFalse(_review_cooldown(self.root, self.now, 1800))
