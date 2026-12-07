"""Local paper-account configuration, deliberately without broker credentials."""
from copy import deepcopy
from pathlib import Path
from decimal import Decimal
import re
import yaml

ROOT = Path(__file__).resolve().parent.parent


def load_config(path=None):
    template = ROOT / 'config/paperlive.yaml.example'
    cfg = yaml.safe_load(template.read_text())
    path = Path(path) if path else ROOT / 'config/paperlive.yaml'
    if path.exists():
        supplied = yaml.safe_load(path.read_text())
        def merge(target, source):
            for key, value in source.items():
                if key not in target:
                    raise ValueError('Unknown paper-live configuration key: ' + key)
                if isinstance(target[key], dict) and isinstance(value, dict):
                    merge(target[key], value)
                else:
                    target[key] = value
        merge(cfg, supplied or {})
    if cfg['mode'] != 'paper':
        raise ValueError('This module supports virtual paper accounts only')
    if cfg['market']['universe'] != 'hs300':
        raise ValueError('The current market reader supports current HS300 constituents')
    if cfg['market']['provider'] not in {'tushare', 'tencent_baostock', 'tencent_tushare'}:
        raise ValueError('Unsupported real-time data provider')
    if cfg['strategy']['mode'] not in {'ai', 'manual'}:
        raise ValueError('Unsupported paper decision mode')
    council = cfg['council']
    if (type(council.get('enabled')) is not bool
            or not isinstance(council.get('config_file'), str) or not council['config_file'].strip()):
        raise ValueError('Invalid paper research council configuration')
    if council['enabled'] and cfg['strategy']['mode'] != 'ai':
        raise ValueError('The research council requires AI decision mode')
    activation = cfg['activation']
    if type(activation.get('enabled')) is not bool:
        raise ValueError('Invalid paper activation flag')
    for key in ('expected_universe_count', 'ai_verification_max_age_seconds', 'ai_probe_retry_seconds',
                'ai_probe_max_tokens', 'research_summary_max_characters'):
        if type(activation.get(key)) is not int or activation[key] <= 0:
            raise ValueError('Invalid paper activation policy')
    if (not Decimal(str(activation['expected_initial_cash'])).is_finite()
            or Decimal(str(activation['expected_initial_cash'])) <= 0
            or not isinstance(activation.get('waiting_stop_text'), str) or not activation['waiting_stop_text']
            or not isinstance(activation.get('required_products'), list) or not activation['required_products']
            or len(set(activation['required_products'])) != len(activation['required_products'])):
        raise ValueError('Invalid paper activation evidence configuration')
    for section in ['market', 'broker', 'risk', 'strategy', 'ai', 'tushare']:
        for key, value in cfg[section].items():
            if isinstance(value, (int, float)):
                number = Decimal(str(value))
                if not number.is_finite() or number <= 0:
                    raise ValueError('Paper settings must be positive and finite: ' + key)
    for section, keys in [('risk', ['max_symbol_weight', 'max_total_weight', 'max_drawdown']),
                          ('broker', ['max_book_fraction'])]:
        for key in keys:
            if cfg[section][key] > 1:
                raise ValueError('A ratio may not exceed one: ' + key)
    for key in ['trading_sessions']:
        for start, end in cfg['market'][key]:
            if not all(re.fullmatch(r'\d{2}:\d{2}', x) for x in [start, end]) or start >= end:
                raise ValueError('Invalid continuous-session window')
    for group, key in [(None, 'runtime_dir'), ('risk', 'kill_switch_file'),
                       ('ai', 'settings_file'), ('ai', 'credentials_file'), ('tushare', 'credentials_file'),
                       ('council', 'config_file')]:
        mapping = cfg[group] if group else cfg
        value = Path(mapping[key])
        mapping[key] = str(value if value.is_absolute() else ROOT / value)
    ai = cfg['ai']
    if ai.get('fallback') is not None and ai.get('fallbacks') is not None:
        raise ValueError('Configure either ai.fallback or ai.fallbacks, not both')
    chain = fallback_chain(ai)
    breaker_keys = ('primary_failure_threshold', 'primary_cooldown_seconds')
    for index, fallback in enumerate(chain):
        allowed = {'model', 'apiKeyEnv', 'timeout_seconds', 'reasoning_effort'} | (set(breaker_keys) if index == 0 else set())
        if (not isinstance(fallback, dict)
                or not {'model', 'apiKeyEnv'} <= set(fallback)
                or not set(fallback) <= allowed
                or not isinstance(fallback['model'], str) or not fallback['model'].strip()
                or not isinstance(fallback['apiKeyEnv'], str)
                or not re.fullmatch(r'[A-Z][A-Z0-9_]*', fallback['apiKeyEnv'])
                or ('reasoning_effort' in fallback and not _valid_effort(fallback['reasoning_effort']))
                or any(key in fallback and (type(fallback[key]) is not int or fallback[key] <= 0)
                       for key in breaker_keys)
                or ('primary_failure_threshold' in fallback) != ('primary_cooldown_seconds' in fallback)
                or ('timeout_seconds' in fallback and (type(fallback['timeout_seconds']) not in (int, float)
                    or isinstance(fallback['timeout_seconds'], bool)
                    or not 0 < fallback['timeout_seconds'] <= ai['timeout_seconds']))):
            raise ValueError('Invalid AI fallback model configuration')
    if len({row['model'] for row in chain}) != len(chain) or len(chain) > 4:
        raise ValueError('Invalid AI fallback model configuration')
    primary_timeout = cfg['ai'].get('primary_timeout_seconds')
    if primary_timeout is not None and (type(primary_timeout) not in (int, float) or isinstance(primary_timeout, bool)
            or not 0 < primary_timeout <= cfg['ai']['timeout_seconds']):
        raise ValueError('Invalid AI primary timeout configuration')
    if cfg['ai'].get('primary_reasoning_effort') is not None and not _valid_effort(cfg['ai']['primary_reasoning_effort']):
        raise ValueError('Invalid AI primary reasoning effort configuration')
    if not re.fullmatch(r'[A-Z][A-Z0-9_]*', cfg['tushare']['token_env']):
        raise ValueError('Invalid Tushare token environment name')
    if type(cfg['tushare']['query_batch_size']) is not int or cfg['tushare']['query_batch_size'] > 6000:
        raise ValueError('Invalid Tushare quote batch size')
    return deepcopy(cfg)


def _valid_effort(value):
    return isinstance(value, str) and re.fullmatch(r'[a-z][a-z0-9_]{0,31}', value) is not None


def route_reasoning_effort(ai, route):
    """Configured reasoning_effort of a route ('primary' or 'fallback', 'fallback2', ...); None when unset."""
    if route == 'primary':
        return ai.get('primary_reasoning_effort') or None
    chain = fallback_chain(ai)
    for index, row in enumerate(chain):
        if fallback_route(index) == route and isinstance(row, dict):
            return row.get('reasoning_effort') or None
    return None


def fallback_chain(ai):
    """Ordered fallback models: ai.fallbacks (list) or the legacy single ai.fallback."""
    rows = ai.get('fallbacks')
    if rows is None:
        return [ai['fallback']] if ai.get('fallback') is not None else []
    if not isinstance(rows, list):
        raise ValueError('Invalid AI fallback model configuration')
    return list(rows)


def fallback_route(index):
    """Route name of the index-th fallback ('fallback', 'fallback2', ...)."""
    return 'fallback' if index == 0 else 'fallback' + str(index + 1)
