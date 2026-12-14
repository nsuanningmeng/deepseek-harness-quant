"""Two-role research review with deterministic approval and no trading tools."""
from copy import deepcopy
from datetime import datetime
from decimal import InvalidOperation
import hashlib
import json
from pathlib import Path
import re
import time
from uuid import uuid4

import yaml

from .models import D

ROOT = Path(__file__).resolve().parents[1]
PROTOCOL_VERSION = 8
SUMMARY_LIMIT = 1200
REASON_LIMIT = 600

# Both stages and every provider receive the same paper-account decision criteria.
PAPER_REVIEW_POLICY = (
    '【模拟盘提案和复核的共同口径】各模型按相同阈值评估，依次检查可卖持仓、跨行业置换、小额试仓；'
    '观望时说明哪一项触发条件或可执行证据欠缺。'
    '试仓限单票一次一手，即quantity_rules.min_buy；按限价验算金额≤max_order_notional，'
    '计入已有持仓、挂买和费用后单股权重≤max_symbol_weight，并满足可用现金和其余风控。'
    '用session.portfolio.pending_buys核对在途买单；pending_buys_complete为假则暂缓新增买腿。'
    'candidate/monitoring、因子未校准仅降低试仓置信度，不得成为单独否决理由。'
    '须有独立可核实的报价/持仓依据、试仓逻辑和可观测退出条件；把未校准胜率当事实仍应驳回。'
    '研究时效只引用session.research_timing.lag_trading_days（相对最近已收盘交易日）；'
    '0表示已对齐，缺值说明未知，禁止按自然日或自行推算。'
    '行业用sector，行业权重=同行业持仓市值之和/账户净值；引用session.portfolio.sector_weights。'
    '行业权重≥35%时评估减该行业，成交后低于35%即停止该理由的减仓。'
    '账户自峰值回撤session.portfolio.account_drawdown≥10%且总持仓市值/净值>50%时评估减仓；'
    '回撤低于10%或总持仓权重≤50%即停止该理由的减仓。'
    '卖出只在报价新鲜且available>0的可卖持仓中选择；行业触发只选该行业。'
    '按行业权重从高到低、cost_return从低到高、市值从大到小、证券代码升序逐级排序。'
    '缺行业或估值时说明未知，不猜行业、不把未知值当零；行业未知不能证明跨行业置换。'
    '减仓先评估一手，零股仅在按板块规则卖清可卖余额时使用。'
    '退出条件写在reason中：触发指标/当前值/阈值、减哪只及数量、何时复核或停止。'
    '试仓示例：成本收益率≤-8%或可核验的原假设失效时复核退出，T+1可卖后再评估。'
    '这些阈值只触发研究评估，须逐笔提案、复核。'
    'wait/exit/panic下允许主动卖出、降行业集中度及卖一买一的跨行业置换；'
    '不能以大盘偏弱同时否决减仓卖出和有成交支持的降风险置换。买腿欠缺证据可单独批准合规卖腿。'
    '置换跨轮先卖，成交后再买。两腿不联动，同轮只提交先行卖腿；不得预支待成交卖款、仓位或持仓名额。'
    '后续买腿须引用session.portfolio.rotation_sale的当日实收卖款、卖出行业和fill:成交编号证据，'
    '买不同且较低权重行业，两行业中的最大权重须较置换前下降。用当前净值同口径估算：'
    '卖方行业当前权重加该笔卖出notional/净值估算置换前权重，买方行业当前权重加拟买名义额/净值估算买后权重。'
    '买款含费用≤该笔net_proceeds且≤当前可用现金。'
    '缺成交凭据或挂买占款时暂缓买腿；回撤达到max_drawdown等硬约束仍禁止新增买入。'
    '引用session.review_cooldown。近期同标的同向反复被驳时优先其他机会；卖出若再次提出须说明新触发或证据变化。'
)


def _digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                    separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def _path(value):
    path = Path(value)
    return path if path.is_absolute() else ROOT / path


def _file_version(value):
    try:
        result = _path(value).stat()
        return [result.st_size, result.st_mtime_ns, result.st_ino]
    except (OSError, TypeError):
        return None


def load_policy(cfg):
    settings = cfg.get('council', {})
    if settings.get('enabled') is not True:
        return None
    try:
        policy = yaml.safe_load(_path(settings['config_file']).read_text())
        if not isinstance(policy, dict):
            raise ValueError('角色配置必须是结构化对象')
        catalog = yaml.safe_load(_path(policy['catalog_file']).read_text())
        if not isinstance(catalog, dict):
            raise ValueError('角色目录必须是结构化对象')
        if policy.get('schema_version') != 1 or policy.get('enabled') is not True or catalog.get('schema_version') != 1:
            raise ValueError('角色配置未启用或版本无效')
        rows = catalog['personas']
        if not isinstance(rows, list) or len({row['id'] for row in rows}) != len(rows):
            raise ValueError('角色目录重复或无效')
        indexed = {row['id']: row for row in rows}
        identities = [policy['analyst_id'], policy['reviewer_id']]
        if len(set(identities)) != 2:
            raise ValueError('分析与复核必须使用不同角色')
        roles = []
        for identity, stage in zip(identities, ('analysis', 'review')):
            row = indexed[identity]
            if not all(isinstance(row.get(key), str) and row[key].strip() for key in ('id', 'name', 'tag', 'style')):
                raise ValueError('角色定义不完整')
            roles.append({key: row.get(key, '') for key in ('id', 'name', 'tag', 'style', 'skill')} | {'stage': stage})
        for key in ('max_decisions', 'max_response_tokens', 'max_duration_seconds'):
            if type(policy.get(key)) is not int or policy[key] <= 0:
                raise ValueError('角色调用预算无效')
        if policy['max_duration_seconds'] > cfg['strategy']['max_plan_age_seconds']:
            raise ValueError('角色总耗时预算不得超过交易计划有效期')
        retries = policy.get('max_format_retries', 0)
        if type(retries) is not int or retries not in (0, 1):
            raise ValueError('格式重试预算只能为0或1')
        policy = deepcopy(policy)
        policy['max_format_retries'] = retries
        policy['roles'] = roles
        # Only public configuration is hashed. Credential files are not read here.
        relevant = {key: cfg.get(key) for key in ('mode', 'runtime_dir', 'market', 'broker', 'risk', 'strategy', 'boards', 'activation', 'council')}
        relevant['ai'] = {key: cfg['ai'].get(key) for key in ('provider', 'allowed_origin', 'timeout_seconds', 'max_tokens', 'fallback', 'fallbacks', 'primary_timeout_seconds', 'primary_reasoning_effort')}
        relevant['ai']['settings_version'] = _file_version(cfg['ai'].get('settings_file'))
        relevant['ai']['credentials_version'] = _file_version(cfg['ai'].get('credentials_file'))
        policy['config_fingerprint'] = _digest({'protocol_version': PROTOCOL_VERSION,
                                                'policy': policy, 'catalog': catalog, 'execution': relevant})
        return policy
    except (KeyError, TypeError, OSError, yaml.YAMLError) as exc:
        raise ValueError('分析角色配置或共享目录不可用') from None


def config_fingerprint(cfg):
    policy = load_policy(cfg)
    return policy['config_fingerprint'] if policy else None


def describe_policy(cfg):
    policy = load_policy(cfg)
    if policy is None:
        return {'enabled': False, 'configured': False, 'roles': [], 'config_fingerprint': None}
    return {'enabled': True, 'configured': True,
            'roles': [{key: role[key] for key in ('id', 'name', 'stage', 'tag')} for role in policy['roles']],
            'config_fingerprint': policy['config_fingerprint'],
            'max_duration_seconds': policy['max_duration_seconds'],
            'max_format_retries': policy['max_format_retries'],
            'max_decisions': min(policy['max_decisions'], cfg['strategy']['max_orders_per_plan'])}


class CouncilError(ValueError):
    def __init__(self, message, council):
        super().__init__(message)
        self.council = deepcopy(council)
        self.evidence = self.council


def _evidence_catalog(snapshot):
    result = {'risk_policy', 'market_session'}
    result.update('quote:' + row['symbol'] for row in snapshot.get('candidates', []))
    result.update('position:' + row['symbol'] for row in snapshot.get('positions', []) if row.get('symbol'))
    sale = snapshot.get('session', {}).get('portfolio', {}).get('rotation_sale')
    if isinstance(sale, dict) and type(sale.get('fill_id')) is int:
        result.add('fill:' + str(sale['fill_id']))
    for row in snapshot.get('research', {}).get('sources', []):
        if isinstance(row.get('step'), str):
            result.add('research:' + row['step'])
    return sorted(result)


class _RoleValidationError(ValueError):
    """A failed model-output check, distinct from a local integrity failure."""
    def __init__(self, check, message):
        super().__init__(message)
        self.transport_diagnostics = {'category': 'validation_failed', 'phase': 'role_validation', 'check': check}


class _RoleTextError(ValueError):
    def __init__(self, field):
        super().__init__('角色输出的' + field + '为空或超长')
        self.transport_diagnostics = {'category': 'invalid_text_field', 'phase': 'role_validation', 'field': field}


def _text(value, field, limit=SUMMARY_LIMIT):
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise _RoleTextError(field)
    return value.strip()


def _references(value, catalog, *, nonempty=True):
    if not isinstance(value, list) or len(value) > 12 or any(not isinstance(item, str) for item in value):
        raise _RoleValidationError('evidence_refs_shape', '角色证据列表结构或数量无效')
    if nonempty and not value:
        raise _RoleValidationError('evidence_refs_empty', '角色证据列表不能为空')
    if len(set(value)) != len(value):
        raise _RoleValidationError('evidence_refs_duplicate', '角色引用了重复的证据')
    if not set(value) <= set(catalog):
        raise _RoleValidationError('evidence_refs_unknown', '角色引用了输入中不存在的证据')
    return list(value)


def _envelope(value, *, stage):
    collection = 'proposals' if stage == 'analyst' else 'reviews'
    if not isinstance(value, dict) or set(value) != {'summary', collection}:
        raise _RoleValidationError('envelope_fields', '角色输出包含未知或缺失字段')
    return _text(value.get('summary'), '摘要')


def _proposals(value, snapshot, maximum):
    if not isinstance(value, list) or len(value) > maximum:
        raise _RoleValidationError('proposals_shape', '分析提案数量或结构无效')
    allowed = {row['symbol'] for row in snapshot.get('candidates', [])}
    owned = {row['symbol'] for row in snapshot.get('positions', []) if row.get('symbol')}
    output, seen, intents = [], set(), set()
    for row in value:
        if not isinstance(row, dict):
            raise _RoleValidationError('proposal_object', '分析提案必须是结构化对象')
        if set(row) != {'proposal_id', 'side', 'symbol', 'quantity', 'limit_price', 'reason', 'evidence_refs'}:
            raise _RoleValidationError('proposal_fields', '分析提案包含未知或缺失字段')
        identity = row.get('proposal_id')
        if not isinstance(identity, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,32}', identity) or identity in seen:
            raise _RoleValidationError('proposal_id', '分析提案编号无效或重复')
        side, symbol, quantity = row.get('side'), row.get('symbol'), row.get('quantity')
        if side not in ('BUY', 'SELL'):
            raise _RoleValidationError('proposal_side', '分析提案方向无效')
        if type(quantity) is not int or quantity <= 0:
            raise _RoleValidationError('proposal_quantity', '分析提案数量无效')
        if not isinstance(symbol, str) or symbol not in (allowed if side == 'BUY' else owned):
            raise _RoleValidationError('proposal_symbol', '分析提案超出允许证券范围')
        if (side, symbol) in intents:
            raise _RoleValidationError('proposal_duplicate', '同一方向和证券的提案重复')
        try:
            price = D(row.get('limit_price', 0))
        except (InvalidOperation, ValueError):
            raise _RoleValidationError('proposal_limit_price', '分析提案限价无效') from None
        if price <= 0:
            raise _RoleValidationError('proposal_limit_price', '分析提案限价无效')
        refs = _references(row.get('evidence_refs'), snapshot['evidence_catalog'])
        required = ('quote:' if side == 'BUY' else 'position:') + symbol
        if required not in refs:
            raise _RoleValidationError('proposal_symbol_evidence', '提案缺少相应证券的报价或持仓证据')
        output.append({'proposal_id': identity, 'side': side, 'symbol': symbol,
                       'quantity': quantity, 'limit_price': str(price),
                       'reason': _text(row.get('reason'), '提案依据', REASON_LIMIT), 'evidence_refs': refs})
        seen.add(identity)
        intents.add((side, symbol))
    return output


def _reviews(value, proposals, snapshot):
    if not isinstance(value, list) or len(value) != len(proposals):
        raise _RoleValidationError('review_coverage', '复核必须逐项覆盖所有原始提案')
    indexed = {row['proposal_id']: row for row in proposals}
    output, seen = [], set()
    for row in value:
        if not isinstance(row, dict):
            raise _RoleValidationError('review_object', '复核必须是结构化对象')
        identity = row.get('proposal_id')
        if not isinstance(identity, str) or identity not in indexed or identity in seen:
            raise _RoleValidationError('review_proposal_id', '复核提案编号未知或重复')
        if row.get('decision') not in ('approve', 'reject'):
            raise _RoleValidationError('review_decision', '复核结论无效')
        # A reviewer may only accept or veto the original order, never replace it.
        if set(row) != {'proposal_id', 'decision', 'reason', 'evidence_refs'}:
            raise _RoleValidationError('review_fields', '复核角色不得修改或新增委托参数')
        refs = _references(row.get('evidence_refs'), snapshot['evidence_catalog'],
                           nonempty=row['decision'] == 'approve')
        if row['decision'] == 'approve' and not set(refs) & set(indexed[identity]['evidence_refs']):
            raise _RoleValidationError('review_evidence_link', '复核批准未关联原提案的证据')
        output.append({'proposal_id': identity, 'decision': row['decision'],
                       'reason': _text(row.get('reason'), '复核依据', REASON_LIMIT), 'evidence_refs': refs})
        seen.add(identity)
    return output


def _role_record(value, role, snapshot, maximum, analysis=None):
    stage = 'analyst' if role['stage'] == 'analysis' else 'reviewer'
    record = {'id': role['id'], 'name': role['name'], 'summary': _envelope(value, stage=stage)}
    if stage == 'analyst':
        record['proposals'] = _proposals(value.get('proposals'), snapshot, maximum)
        if snapshot['verification_only'] and record['proposals']:
            raise _RoleValidationError('verification_proposals', '角色连通验证不得生成提案')
    else:
        record['reviews'] = _reviews(value.get('reviews'), analysis['proposals'], snapshot)
    return record


def _final_orders(proposals, reviews):
    approved = {row['proposal_id'] for row in reviews if row['decision'] == 'approve'}
    return [{key: row[key] for key in ('proposal_id', 'side', 'symbol', 'quantity', 'limit_price', 'reason')}
            for row in proposals if row['proposal_id'] in approved]


def _schema_name(stage):
    return 'paper_council_analysis' if stage == 'analysis' else 'paper_council_review'


def _response_format(stage, maximum):
    """Ask the provider for a JSON object only; strict json_schema caused empty relay
    completions. Local field-by-field validation remains authoritative."""
    return {'type': 'json_object'}


def _public_role(record):
    return {key: value for key, value in record.items() if key != 'transport'}


def _role_body(value, stage):
    """Accept the relay's exact one-layer schema-name envelope.

    Transport receipts continue to bind the unmodified response. The caller's
    normal role validation still rejects every unknown inner field and any
    wrong-stage, extra-key, recursive or non-object wrapper.
    """
    name = _schema_name(stage)
    if isinstance(value, dict) and set(value) == {name}:
        value = value[name]
    return deepcopy(value)


def _role_request(policy, role, snapshot, context_id, asof, maximum, analysis=None):
    common = ('你是虚拟A股账户的研究角色，属于人格风格模拟，不代表本人或其真实交易信号。'
              '仅使用给定input快照。不得执行工具、代码、联网、下单或改变风控。'
              '未发生的收益不能假设，收益目标不构成交易依据，证据不足应观望。'
              '历史未校准信号只能作研究参考，不能视为可靠胜率或未来承诺。'
              f'仅输出一个JSON对象，summary为简短非空摘要，最多{SUMMARY_LIMIT}字。'
              f'每条reason为非空依据，最多{REASON_LIMIT}字。输出只含summary与proposals或reviews；'
              'JSON Schema的name只是格式名称，不是输出字段，不要将结果包装在角色名称或格式名称下面。'
              'context_id、asof、请求身份由本机程序记录，不要在输出中复制或生成这些字段。'
              'evidence_refs只能使用input.evidence_catalog现有标识，不得编造数据或引用。')
    if role['stage'] == 'analysis':
        contract = ('你的职责是提出可供独立复核的研究草案。输出结构：'
                    '{"summary":"分析或观望依据","proposals":[{"proposal_id":"P1","side":"BUY或SELL",'
                    '"symbol":"允许证券代码","quantity":整数,"limit_price":"十进制字符串","reason":"依据",'
                    '"evidence_refs":["quote:证券代码"]}]}。'
                    '买入只限input.candidates，卖出只限input.positions的可卖持仓；'
                    '遵守input中的全部风控、费用、板块数量规则和max_orders。'
                    'execution_reference仅是该帧盘口按配置滑点和价格档位计算的参考价，不保证成交；'
                    '买入限价等于卖一通常不足以覆盖滑点，可选择等待回落的限价，但应说明等待意图。'
                    '每个提案编号唯一，BUY须引用该证券quote证据，SELL须引用该证券position证据。'
                    '没有足够依据时proposals=[]，无需为完成任务制造交易。')
    else:
        contract = ('你的职责是逐项审查analysis.proposals的输入证据、逻辑、风险与时间。输出结构：'
                    '{"summary":"复核总结","reviews":[{"proposal_id":"原提案编号",'
                    '"decision":"approve或reject","reason":"明确依据","evidence_refs":["输入已有证据标识"]}]}。'
                    '必须覆盖每个原提案一次；不得省略、新增、重复提案或改写量价/方向/证券。'
                    '批准至少引用一条与原提案相同的已有证据；证据不足、未校准当作已证明、'
                    '风控不符或逻辑冲突必须reject。没有提案时reviews=[]。')
    system = common + '\n【角色】' + role['name'] + '\n' + role['style'] + '\n' + contract
    system += '\n' + PAPER_REVIEW_POLICY
    if snapshot['verification_only']:
        system += '\n本轮是空输入结构连通验证，必须返回空proposals或空reviews，禁止给出任何证券或委托。'
    data = {'context_id': context_id, 'asof': asof, 'input': deepcopy(snapshot)}
    if analysis is not None:
        data['analysis'] = deepcopy(_public_role(analysis))
    return system, data, _response_format(role['stage'], maximum)


def _transport_binding(trace, role, request_id, *, retry_of_request_id=None):
    if not isinstance(request_id, str) or not re.fullmatch(r'[a-f0-9]{32}', request_id):
        raise ValueError('角色请求编号无效')
    binding = {'protocol_version': PROTOCOL_VERSION, 'request_id': request_id,
            'context_id': trace['context_id'], 'asof': trace['asof'],
            'config_fingerprint': trace['config_fingerprint'], 'role_id': role['id'], 'stage': role['stage']}
    if retry_of_request_id is not None:
        if (not isinstance(retry_of_request_id, str)
                or not re.fullmatch(r'[a-f0-9]{32}', retry_of_request_id)
                or retry_of_request_id == request_id):
            raise ValueError('角色重试请求编号无效')
        binding['retry_of_request_id'] = retry_of_request_id
    return binding


def _check_record_transport(record, trace, policy, role, maximum, cfg, analysis=None):
    from .planner import BoundJsonResponse, validate_bound_json_response
    transport = record.get('transport')
    if not isinstance(transport, dict) or set(transport) != {'raw_response', 'raw_content', 'receipt'}:
        raise ValueError('角色记录缺少原始响应与本机请求收据')
    receipt = transport.get('receipt')
    if not isinstance(receipt, dict) or not isinstance(receipt.get('binding'), dict):
        raise ValueError('角色记录缺少绑定收据')
    if (type(receipt.get('timeout_seconds')) not in (int, float)
            or not 0 < receipt['timeout_seconds'] <= min(policy['max_duration_seconds'], cfg['ai']['timeout_seconds'])):
        raise ValueError('角色请求收据超出调用预算')
    binding = _transport_binding(trace, role, receipt['binding'].get('request_id'),
                                 retry_of_request_id=receipt['binding'].get('retry_of_request_id'))
    system, data, schema = _role_request(policy, role, trace['input_snapshot'],
        trace['context_id'], trace['asof'], maximum, analysis)
    result = BoundJsonResponse(transport['raw_response'], transport['raw_content'], receipt)
    stage = 'analyst' if role['stage'] == 'analysis' else 'reviewer'
    routes = trace.get('routes') if isinstance(trace.get('routes'), dict) else {}
    from .config import route_reasoning_effort
    value = validate_bound_json_response(result, system, data, binding=binding,
        provider=cfg['ai']['provider'], max_tokens=min(policy['max_response_tokens'], cfg['ai']['max_tokens']),
        response_format=schema, reasoning_effort=route_reasoning_effort(cfg['ai'], routes.get(stage, 'primary')))
    if receipt['model'] != _stage_models(trace, cfg)[stage]:
        raise ValueError('角色响应模型与计划不一致')
    return _role_body(value, role['stage'])


def _combined_model(models):
    return models['analyst'] if models['analyst'] == models['reviewer'] else models['analyst'] + ' / ' + models['reviewer']


def _stage_models(trace, cfg):
    """Per-role answering models; a differing reviewer model is only valid via the configured fallback."""
    models = trace.get('models')
    if models is None:
        model = trace.get('model')
        return {'analyst': model, 'reviewer': model}
    from .config import fallback_chain
    fallbacks = [row.get('model') for row in fallback_chain(cfg['ai']) if isinstance(row, dict)]
    if (not isinstance(models, dict) or set(models) != {'analyst', 'reviewer'}
            or not all(isinstance(value, str) and value for value in models.values())
            or trace.get('model') != _combined_model(models)):
        raise ValueError('角色模型记录无效')
    records = trace.get('fallbacks', [])
    if not isinstance(records, list) or not all(isinstance(record, dict) for record in records):
        raise ValueError('备用模型切换记录无效')
    used = {record.get('stage') for record in records if 'failed_request_id' in record}
    skipped = trace.get('primary_skipped')
    if skipped is not None and (not isinstance(skipped, dict) or skipped.get('reason') != 'circuit_breaker'
                                or not fallbacks or not set(models.values()) <= set(fallbacks)):
        raise ValueError('主模型熔断记录与实际模型不一致')
    skips = [record for record in records if record.get('reason') == 'circuit_breaker']
    if skips != ([{**skipped, 'stage': 'analyst', 'from_route': 'primary', 'to_route': 'fallback',
                   'context_id': trace['context_id']}] if skipped is not None else []):
        raise ValueError('备用模型缺少对应的主模型熔断原因')
    for stage, model in models.items():
        if model in fallbacks:
            if not used and not (skipped is not None and model == fallbacks[0]):
                raise ValueError('备用模型缺少切换记录')
        elif stage in used:
            raise ValueError('备用模型切换记录与实际模型不一致')
    rank = {model: index for index, model in enumerate(fallbacks)}
    if models['analyst'] != models['reviewer'] and (
            models['reviewer'] not in rank or rank[models['reviewer']] < rank.get(models['analyst'], -1)):
        raise ValueError('两角色使用了不同模型')
    return models


def _retryable_format_error(diagnostics, stage):
    if not isinstance(diagnostics, dict):
        return False
    if diagnostics.get('category') == 'invalid_text_field':
        return (set(diagnostics) == {'category', 'phase', 'field'}
                and diagnostics['phase'] == 'role_validation'
                and diagnostics['field'] in ('摘要', '提案依据' if stage == 'analyst' else '复核依据'))
    return (diagnostics.get('category') == 'invalid_json'
            and diagnostics.get('phase') == 'model_json'
            and diagnostics.get('http_status') == 200
            and diagnostics.get('finish_reason') == 'stop')


def _check_format_retries(trace, policy):
    records = trace.get('format_retries')
    if not isinstance(records, list) or len(records) > policy['max_format_retries']:
        raise ValueError('角色格式重试记录缺失或超出预算')
    successful_ids = {trace[name]['transport']['receipt']['binding']['request_id']
                      for name in ('analyst', 'reviewer')}
    retried_stages = {name for name in ('analyst', 'reviewer')
                     if 'retry_of_request_id' in trace[name]['transport']['receipt']['binding']}
    if retried_stages != {r.get('stage') for r in records if isinstance(r, dict)}:
        raise ValueError('角色重试记录与成功收据缺少对应关系')
    for record in records:
        fields = {'stage', 'role_id', 'context_id', 'failed_request_id',
                  'retry_request_id', 'elapsed_seconds', 'diagnostics'}
        if not isinstance(record, dict) or set(record) != fields:
            raise ValueError('角色格式重试记录无效')
        stage = record['stage']
        if stage not in ('analyst', 'reviewer'):
            raise ValueError('角色格式重试阶段无效')
        role = policy['roles'][0 if stage == 'analyst' else 1]
        _transport_binding(trace, role, record['failed_request_id'])
        expected_id = trace[stage]['transport']['receipt']['binding']['request_id']
        expected_failed_id = trace[stage]['transport']['receipt']['binding'].get('retry_of_request_id')
        elapsed = record['elapsed_seconds']
        if (record['role_id'] != role['id'] or record['context_id'] != trace['context_id']
                or record['retry_request_id'] != expected_id
                or record['failed_request_id'] != expected_failed_id
                or record['failed_request_id'] in successful_ids
                or type(elapsed) not in (int, float)
                or not 0 <= elapsed <= policy['max_duration_seconds']
                or not _retryable_format_error(record['diagnostics'], stage)):
            raise ValueError('角色格式重试与实际请求收据不一致')


def validate_execution_plan(plan, cfg):
    """Recheck the current policy and exact approved orders immediately before submission."""
    policy = load_policy(cfg)
    if policy is None:
        if plan.get('council', {}).get('enabled'):
            raise ValueError('角色配置已改变，旧计划不得执行')
        return True
    trace = plan.get('council')
    if (not isinstance(trace, dict) or trace.get('protocol_version') != PROTOCOL_VERSION
            or trace.get('enabled') is not True or trace.get('verification_only') is not False
            or trace.get('config_fingerprint') != policy['config_fingerprint']
            or trace.get('status') not in ('approved', 'hold', 'review_rejected')):
        raise ValueError('当前角色复核证据缺失或已经过期')
    snapshot = trace.get('input_snapshot')
    if not isinstance(snapshot, dict) or _digest(snapshot) != trace.get('context_id') or snapshot.get('now') != plan.get('asof') or trace.get('asof') != plan.get('asof'):
        raise ValueError('角色复核输入内容或时间已改变')
    if snapshot.get('evidence_catalog') != _evidence_catalog(snapshot):
        raise ValueError('角色证据目录与实际输入不一致')
    analyst, reviewer = trace.get('analyst', {}), trace.get('reviewer', {})
    if analyst.get('id') != policy['roles'][0]['id'] or reviewer.get('id') != policy['roles'][1]['id']:
        raise ValueError('实际分析与复核角色不匹配')
    maximum = min(policy['max_decisions'], cfg['strategy']['max_orders_per_plan'])
    first = _check_record_transport(analyst, trace, policy, policy['roles'][0], maximum, cfg)
    checked_analyst = _role_record(first, policy['roles'][0], snapshot, maximum)
    if _public_role(analyst) != checked_analyst:
        raise ValueError('分析记录与原始响应不一致')
    second = _check_record_transport(reviewer, trace, policy, policy['roles'][1], maximum, cfg, analyst)
    checked_reviewer = _role_record(second, policy['roles'][1], snapshot, maximum, checked_analyst)
    if _public_role(reviewer) != checked_reviewer:
        raise ValueError('复核记录与原始响应不一致')
    if analyst['transport']['receipt']['binding']['request_id'] == reviewer['transport']['receipt']['binding']['request_id']:
        raise ValueError('两角色不得复用请求编号')
    _check_format_retries(trace, policy)
    if plan.get('model', trace['model']) != trace['model']:
        raise ValueError('计划模型与角色收据不一致')
    proposals, reviews = checked_analyst['proposals'], checked_reviewer['reviews']
    expected = _final_orders(proposals, reviews)
    if (trace.get('approved_proposal_ids') != [row['proposal_id'] for row in reviews if row['decision'] == 'approve']
            or trace.get('rejected_proposal_ids') != [row['proposal_id'] for row in reviews if row['decision'] == 'reject']
            or trace.get('status') != ('approved' if expected else 'review_rejected' if proposals else 'hold')):
        raise ValueError('角色复核摘要与逐项决定不一致')
    if plan.get('orders') != expected:
        raise ValueError('最终委托不等于获批的原始提案，停止执行')
    return True


def _round_call_budget(seconds_left, stage, route, retry, routes, caps, default_cap):
    cap = caps.get(route) or default_cap
    if len(routes) == 1:
        return min(seconds_left, cap)
    if route == 'primary' and not retry:
        if stage == 'analyst':
            # Give the two mandatory roles equal access to the round on a healthy path.
            return min(seconds_left / 2, cap)
        # Keep a reviewer failover window proportional to the configured call caps.
        backup_cap = caps.get(routes[1]) or default_cap
        return min(seconds_left * cap / (cap + backup_cap), cap)
    # After degradation, budget for this attempt, each later route and the
    # mandatory reviewer if still analyzing. Fast responses release unused time.
    slots = len(routes) - routes.index(route) + int(stage == 'analyst')
    return min(seconds_left / slots, cap)


class ReviewCouncil:
    def __init__(self, cfg, *, clock=time.monotonic):
        self.cfg, self.policy, self.clock = cfg, load_policy(cfg), clock
        if self.policy is None:
            raise ValueError('分析角色未启用')

    def run(self, request_data, request_json, *, verification_only=False, fallback_available=False,
            fallback_routes=None, breaker=None):
        policy = self.policy
        snapshot = deepcopy(request_data)
        # Keep the established conservative plan clock and full observation
        # identity. Models no longer generate either clock or request identity.
        observed = datetime.fromisoformat(snapshot['now'])
        if observed.tzinfo is None or observed.utcoffset() is None:
            raise ValueError('角色输入时间必须包含时区')
        snapshot['observed_at'] = snapshot['now']
        snapshot['now'] = observed.isoformat(timespec='seconds')
        snapshot['verification_only'] = verification_only
        snapshot['evidence_catalog'] = _evidence_catalog(snapshot)
        context_id, asof = _digest(snapshot), snapshot['now']
        trace = {'enabled': True, 'protocol_version': PROTOCOL_VERSION,
                 'verification_only': verification_only, 'status': 'analyzing',
                 'context_id': context_id, 'asof': asof, 'config_fingerprint': policy['config_fingerprint'],
                 'input_snapshot': snapshot, 'analyst': None, 'reviewer': None,
                 'approved_proposal_ids': [], 'rejected_proposal_ids': [], 'format_retries': []}
        started = self.clock()
        from .config import fallback_chain, route_reasoning_effort
        if fallback_routes is None:
            fallback_routes = ['fallback'] if fallback_available else []
        fallback_routes = list(fallback_routes)
        fallback_available = bool(fallback_routes)
        chain = fallback_chain(self.cfg['ai'])
        route_caps = {route: row.get('timeout_seconds') for route, row in zip(fallback_routes, chain)
                      if isinstance(row, dict)}
        routing = {'route': 'primary', 'format_retries_used': 0}
        trace['routes'] = {}
        routes = ['primary', *fallback_routes]
        route_caps['primary'] = self.cfg['ai'].get('primary_timeout_seconds')
        request_cap = self.cfg['ai']['timeout_seconds']
        if fallback_available and breaker is not None:
            open_until = breaker.open_until()
            if open_until:
                # Breaker open: skip the primary for this whole round and record why.
                routing['route'] = fallback_routes[0]
                trace['primary_skipped'] = {'reason': 'circuit_breaker', 'open_until': open_until}
                trace['fallbacks'] = [{**trace['primary_skipped'], 'stage': 'analyst',
                                       'from_route': 'primary', 'to_route': routing['route'],
                                       'context_id': context_id}]
        maximum = min(policy['max_decisions'], self.cfg['strategy']['max_orders_per_plan'])
        def call(role, analysis=None):
            from .planner import AiConnectionChanged, AiRequestError, BoundJsonResponse, validate_bound_json_response
            role_started = self.clock()
            system, data, schema = _role_request(policy, role, snapshot, context_id, asof, maximum, analysis)
            maximum_tokens = min(policy['max_response_tokens'], self.cfg['ai']['max_tokens'])
            stage = 'analyst' if role['stage'] == 'analysis' else 'reviewer'
            failed = None
            while True:
                current = self.clock()
                round_left = policy['max_duration_seconds'] - (current - started)
                role_left = request_cap - (current - role_started)
                if min(round_left, role_left) <= 0:
                    if failed is not None:
                        trace['retry_skipped_reason'] = 'budget_exhausted'
                    raise ValueError('角色分析超过调用有效预算')
                if config_fingerprint(self.cfg) != policy['config_fingerprint']:
                    if failed is not None:
                        trace['retry_skipped_reason'] = 'configuration_changed'
                    raise ValueError('角色或风控配置已改变，停止本轮分析')
                binding = _transport_binding(trace, role, uuid4().hex,
                    retry_of_request_id=failed['request_id'] if failed is not None else None)
                if failed is not None:
                    trace['format_retries'].append({
                        'stage': 'analyst' if role['stage'] == 'analysis' else 'reviewer',
                        'role_id': role['id'], 'context_id': context_id,
                        'failed_request_id': failed['request_id'], 'retry_request_id': binding['request_id'],
                        'elapsed_seconds': round(current - started, 3), 'diagnostics': failed['diagnostics']})
                timeout = min(role_left, _round_call_budget(round_left, stage, routing['route'],
                              failed is not None, routes, route_caps, request_cap))
                route = {} if routing['route'] == 'primary' else {'route': routing['route']}
                attempt = {'route': routing['route']}
                trace.pop('transport_error', None)
                check = 'request'
                try:
                    response = request_json(system, deepcopy(data), max_tokens=maximum_tokens, timeout=timeout,
                                            response_format=deepcopy(schema), binding=deepcopy(binding), **route)
                    if isinstance(response, BoundJsonResponse):
                        if response.requested_model:
                            attempt['model'] = response.requested_model
                        status = response.http_status
                        if type(status) is int and 100 <= status <= 599:
                            attempt['http_status'] = status
                    check = 'round_budget'
                    if self.clock() - started > policy['max_duration_seconds']:
                        raise ValueError('双角色分析超过计划有效预算')
                    check = 'role_budget'
                    if self.clock() - role_started > self.cfg['ai']['timeout_seconds']:
                        raise ValueError('角色分析超过调用有效预算')
                    check = 'config_fingerprint'
                    if config_fingerprint(self.cfg) != policy['config_fingerprint']:
                        raise ValueError('角色或风控配置在分析期间改变')
                    check = 'response_receipt'
                    value = validate_bound_json_response(response, system, data, binding=binding,
                        provider=self.cfg['ai']['provider'], max_tokens=maximum_tokens, response_format=schema,
                        reasoning_effort=route_reasoning_effort(self.cfg['ai'], routing['route']))
                    model = response.receipt['model']
                    attempt.setdefault('model', model)
                    check = 'receipt_timeout'
                    if response.receipt['timeout_seconds'] != timeout:
                        raise ValueError('角色请求预算与收据不一致')
                    check = 'reviewer_model'
                    if stage == 'reviewer' and routing['route'] == 'primary' and model != trace['models']['analyst']:
                        raise ValueError('两角色使用了不同模型')
                    check = 'role_record'
                    record = _role_record(_role_body(value, role['stage']), role, snapshot, maximum, analysis)
                except (AiRequestError, _RoleTextError, _RoleValidationError) as exc:
                    # Preserve the original strict retry proof. Add local attempt
                    # metadata only to diagnostics for failed and abandoned routes.
                    diagnostics = {**deepcopy(exc.transport_diagnostics), **attempt}
                    key = 'validation_error' if isinstance(exc, _RoleValidationError) else 'transport_error'
                    trace[key] = {'stage': stage, **diagnostics}
                    if exc.transport_diagnostics.get('category') == 'empty_completion':
                        trace.setdefault('empty_completions', []).append({
                            'stage': stage, 'route': routing['route'], 'request_id': binding['request_id'],
                            'elapsed_seconds': round(self.clock() - started, 3)})
                    if (routing['format_retries_used'] >= policy['max_format_retries']
                            or not _retryable_format_error(exc.transport_diagnostics, stage)):
                        if (not fallback_available
                                or exc.transport_diagnostics.get('category') == 'unexpected_origin'):
                            raise
                        if routing['route'] != 'primary':
                            position = fallback_routes.index(routing['route'])
                            if position + 1 >= len(fallback_routes):
                                raise
                            next_route = fallback_routes[position + 1]
                        else:
                            next_route = fallback_routes[0]
                            if breaker is not None:
                                state = breaker.record_failure(diagnostics)
                                if state.get('opened_at'):
                                    trace['primary_breaker_opened'] = {'open_until': state['open_until']}
                        # Schema and evidence failures go straight to the next route.
                        # As for transport failures, never reuse or repair a failed answer.
                        abandoned = [r for r in trace['format_retries'] if r['stage'] == stage]
                        trace['format_retries'] = [r for r in trace['format_retries'] if r['stage'] != stage]
                        trace.setdefault('fallbacks', []).append({
                            'stage': stage, 'role_id': role['id'], 'context_id': context_id,
                            'failed_request_id': binding['request_id'],
                            'elapsed_seconds': round(self.clock() - started, 3),
                            'diagnostics': diagnostics,
                            'abandoned_format_retries': abandoned,
                            'from_route': routing['route'], 'to_route': next_route})
                        trace.pop(key)
                        routing['route'] = next_route
                        role_started = self.clock()
                        failed = None
                        continue
                    routing['format_retries_used'] += 1
                    # Retry the same input and schema with a fresh request identity.
                    # The failed response itself is never repaired or reused.
                    failed = {'request_id': binding['request_id'],
                              'diagnostics': deepcopy(exc.transport_diagnostics)}
                except ValueError as exc:
                    # Local checks never authorize a retry or a route change.
                    if isinstance(exc, AiConnectionChanged):
                        check = 'connection_changed'
                        attempt.update(exc.diagnostics)
                    trace['validation_error'] = {'stage': stage, 'phase': 'local_validation',
                                                 'category': 'validation_failed', 'check': check, **attempt}
                    raise
                else:
                    if breaker is not None and routing['route'] == 'primary':
                        breaker.record_success()
                    break
            models = trace.setdefault('models', {})
            models[stage] = model
            trace['routes'][stage] = routing['route']
            trace['model'] = models['analyst'] if stage == 'analyst' else _combined_model(models)
            transport = {'raw_response': deepcopy(value), 'raw_content': response.raw_content,
                         'receipt': deepcopy(response.receipt)}
            return {**record, 'transport': transport}
        try:
            analyst, reviewer = policy['roles']
            trace['analyst'] = call(analyst)
            trace['status'] = 'reviewing'
            trace['reviewer'] = call(reviewer, trace['analyst'])
            proposals, reviews = trace['analyst']['proposals'], trace['reviewer']['reviews']
            trace['approved_proposal_ids'] = [row['proposal_id'] for row in reviews if row['decision'] == 'approve']
            trace['rejected_proposal_ids'] = [row['proposal_id'] for row in reviews if row['decision'] == 'reject']
            orders = _final_orders(proposals, reviews)
            trace['status'] = 'approved' if orders else 'review_rejected' if proposals else 'hold'
            trace['elapsed_seconds'] = round(self.clock() - started, 3)
            result = {'summary': (trace['analyst']['summary'] + '；复核：' + trace['reviewer']['summary'])[:SUMMARY_LIMIT],
                      'orders': orders, 'asof': asof, 'model': trace['model'], 'council': trace}
            if not verification_only:
                validate_execution_plan(result, self.cfg)
            return result
        except Exception as exc:
            trace.update(status='failed', elapsed_seconds=round(self.clock() - started, 3),
                         error=str(exc)[:250] if isinstance(exc, ValueError) else '双角色调用未完成，本轮停止提交')
            raise CouncilError(trace['error'], trace) from None
