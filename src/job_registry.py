"""
采集 / 聚合 / 校验任务注册表。
mode: incr=增量, full=全量（映射到各 handler 的 full / fullHistory）。
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

HERE = Path(__file__).resolve().parent
CONFIG_PATH = HERE / 'mid_platform_config.json'


def load_mid_config() -> dict:
    cfg = {
        'api_base': os.environ.get('NB_STOCK_API_BASE', 'http://127.0.0.1:8082'),
        'aggregate_timeout_sec': 7200,
    }
    if CONFIG_PATH.exists():
        try:
            with CONFIG_PATH.open(encoding='utf-8') as f:
                cfg.update(json.load(f) or {})
        except Exception:
            pass
    if os.environ.get('NB_STOCK_API_BASE'):
        cfg['api_base'] = os.environ['NB_STOCK_API_BASE']
    return cfg


def _mode_full(kwargs: dict) -> bool:
    mode = str(kwargs.get('mode') or 'incr').strip().lower()
    if mode in ('full', '1', 'true', 'yes'):
        return True
    return bool(kwargs.get('full', False))


def _run_stock_list(**kwargs):
    import dig_stock_list
    # bootstrap_new：新股入库后补日线/因子/财报（对齐原 dig_new_stock_info）
    boot = kwargs.get('bootstrap_new', True)
    if isinstance(boot, str):
        boot = boot.strip().lower() not in ('0', 'false', 'no')
    dig_stock_list.dig_stock_list(bootstrap_new=bool(boot))


def _run_day_raw(**kwargs):
    import dig_bar_raw
    dig_bar_raw.dig_day_raw(full=_mode_full(kwargs))


def _run_adj(**kwargs):
    import dig_adj_factor
    dig_adj_factor.dig_adj_factor(full=_mode_full(kwargs))


def _run_daily_basic(**kwargs):
    import dig_daily_basic
    full = _mode_full(kwargs)
    if full:
        dig_daily_basic.dig_daily_basic(
            start_date=kwargs.get('full_from') or '20180101',
            end_date=kwargs.get('end_date') or None,
        )
    else:
        dig_daily_basic.dig_daily_basic()


def _run_stock_company(**kwargs):
    import dig_stock_company
    dig_stock_company.dig_stock_company()


def _run_finance_latest(**kwargs):
    import dig_finance_report_tushare as dig_tsh
    dig_tsh.dig_latest_finance_reports(
        target_period=kwargs.get('target_period') or '20260930',
    )


def _run_finance_check(**kwargs):
    import dig_finance_report_tushare as dig_tsh
    dig_tsh.check_finance_report_completeness(
        output_csv=kwargs.get('output_csv') or 'doc/finance_report_check.csv',
        target_period=kwargs.get('target_period') or '20260930',
    )


def _http_get_json(url: str, timeout: int) -> Any:
    req = Request(url, method='GET')
    with urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode('utf-8', errors='replace')
    try:
        return json.loads(raw)
    except Exception:
        return {'raw': raw[:2000]}


def _run_aggregate(scope: str, **kwargs):
    """scope=week|month|quarter|year → nb-stock-api"""
    from utils.logger import log

    cfg = load_mid_config()
    base = str(cfg.get('api_base', 'http://127.0.0.1:8082')).rstrip('/')
    timeout = int(cfg.get('aggregate_timeout_sec') or 7200)
    full = _mode_full(kwargs)
    fh = 'true' if full else 'false'
    stock_id = (kwargs.get('stock_id') or '').strip()

    if scope == 'week':
        url = f'{base}/market-bar/aggregate-week?fullHistory={fh}'
    else:
        url = f'{base}/market-bar/aggregate-period?scope={scope}&fullHistory={fh}'
    if stock_id:
        url += f'&stockId={stock_id}'

    log.info(f'[aggregate] GET {url} timeout={timeout}s')
    try:
        data = _http_get_json(url, timeout=timeout)
        log.info(f'[aggregate] response: {json.dumps(data, ensure_ascii=False)[:800]}')
    except HTTPError as e:
        body = e.read().decode('utf-8', errors='replace')[:500] if hasattr(e, 'read') else ''
        raise RuntimeError(f'聚合 HTTP {e.code}: {body or e}') from e
    except URLError as e:
        raise RuntimeError(
            f'无法连接 nb-stock-api ({base})，请确认服务已启动: {e}'
        ) from e


def _run_agg_week(**kwargs):
    _run_aggregate('week', **kwargs)


def _run_agg_month(**kwargs):
    _run_aggregate('month', **kwargs)


def _run_agg_quarter(**kwargs):
    _run_aggregate('quarter', **kwargs)


def _run_agg_year(**kwargs):
    _run_aggregate('year', **kwargs)


MODE_PARAM = {
    'key': 'mode',
    'label': '模式',
    'type': 'mode',
    'default': 'incr',
    'options': [
        {'value': 'incr', 'label': '增量'},
        {'value': 'full', 'label': '全量'},
    ],
}

# cadence: daily=交易日该跑; rare=低频; period=财报季; optional=可选
# order: 勾选多任务时按此顺序串行执行（数字小先跑）
JOBS: List[Dict[str, Any]] = [
    {
        'id': 'dig_stock_list',
        'name': '股票列表更新',
        'group': '行情采集',
        'desc': '新股(basic→日线→因子→财报) / 退市·暂停 / ST·摘帽；stock_basic + stock_st',
        'handler': _run_stock_list,
        'params': [
            {
                'key': 'bootstrap_new',
                'label': '新股补数',
                'type': 'mode',
                'default': 'true',
                'options': [
                    {'value': 'true', 'label': '补行情+财报'},
                    {'value': 'false', 'label': '仅名单'},
                ],
            },
        ],
        'cadence': 'daily',
        'order': 5,
        'depends_on': [],
    },
    {
        'id': 'dig_day_raw',
        'name': '日线不复权',
        'group': '行情采集',
        'desc': 'dig_day_raw → stock_bar_raw day/raw（日频；建议先跑股票列表）',
        'handler': _run_day_raw,
        'params': [MODE_PARAM],
        'cadence': 'daily',
        'order': 10,
        'depends_on': ['dig_stock_list'],
    },
    {
        'id': 'dig_adj_factor',
        'name': '复权因子',
        'group': '行情采集',
        'desc': 'dig_adj_factor → stock_adj_factor（日频；聚合前复权依赖）',
        'handler': _run_adj,
        'params': [MODE_PARAM],
        'cadence': 'daily',
        'order': 20,
        'depends_on': [],
    },
    {
        'id': 'dig_daily_basic',
        'name': '每日指标（含股息率）',
        'group': '行情采集',
        'desc': 'PE/PB/dv_ttm/市值 → MySQL；并回写 stock_basic_info 市值快照',
        'handler': _run_daily_basic,
        'params': [MODE_PARAM],
        'cadence': 'daily',
        'order': 30,
        'depends_on': [],
    },
    {
        'id': 'agg_week',
        'name': '聚合周线',
        'group': '周期聚合',
        'desc': 'HTTP → nb-stock-api /market-bar/aggregate-week（需日线+复权已新）',
        'handler': _run_agg_week,
        'params': [MODE_PARAM],
        'cadence': 'daily',
        'order': 40,
        'depends_on': ['dig_day_raw', 'dig_adj_factor'],
    },
    {
        'id': 'agg_month',
        'name': '聚合月线',
        'group': '周期聚合',
        'desc': 'HTTP → /market-bar/aggregate-period?scope=month',
        'handler': _run_agg_month,
        'params': [MODE_PARAM],
        'cadence': 'daily',
        'order': 50,
        'depends_on': ['dig_day_raw', 'dig_adj_factor'],
    },
    {
        'id': 'agg_quarter',
        'name': '聚合季线',
        'group': '周期聚合',
        'desc': 'HTTP → /market-bar/aggregate-period?scope=quarter',
        'handler': _run_agg_quarter,
        'params': [MODE_PARAM],
        'cadence': 'daily',
        'order': 60,
        'depends_on': ['dig_day_raw', 'dig_adj_factor'],
    },
    {
        'id': 'agg_year',
        'name': '聚合年线',
        'group': '周期聚合',
        'desc': 'HTTP → /market-bar/aggregate-period?scope=year',
        'handler': _run_agg_year,
        'params': [MODE_PARAM],
        'cadence': 'daily',
        'order': 70,
        'depends_on': ['dig_day_raw', 'dig_adj_factor'],
    },
    {
        'id': 'dig_stock_company',
        'name': '公司简介',
        'group': '行情采集',
        'desc': 'introduction/主营业务 → MySQL stock_company_info（低频，约每月）',
        'handler': _run_stock_company,
        'params': [],
        'cadence': 'rare',
        'order': 80,
        'depends_on': [],
    },
    {
        'id': 'dig_finance_latest',
        'name': '财报智能增量',
        'group': '财报',
        'desc': '利润表/资产负债表/现金流补到目标报告期（财报季按需）',
        'handler': _run_finance_latest,
        'params': [
            {'key': 'target_period', 'label': '报告期', 'type': 'str', 'default': '20260930'},
        ],
        'cadence': 'period',
        'order': 90,
        'depends_on': [],
    },
    {
        'id': 'check_finance',
        'name': '财报完整性检测（可选）',
        'group': '校验',
        'desc': '可选；日常流水线无需勾选',
        'handler': _run_finance_check,
        'params': [
            {'key': 'target_period', 'label': '报告期', 'type': 'str', 'default': '20260930'},
        ],
        'cadence': 'optional',
        'order': 100,
        'depends_on': [],
    },
]

CADENCE_LABEL = {
    'daily': '每日',
    'rare': '低频',
    'period': '财报季',
    'optional': '可选',
}


def list_jobs() -> List[Dict[str, Any]]:
    out = []
    for j in sorted(JOBS, key=lambda x: x.get('order', 999)):
        out.append({
            'id': j['id'],
            'name': j['name'],
            'group': j['group'],
            'desc': j['desc'],
            'params': j.get('params') or [],
            'cadence': j.get('cadence'),
            'cadence_label': CADENCE_LABEL.get(j.get('cadence') or '', j.get('cadence')),
            'order': j.get('order', 999),
            'depends_on': list(j.get('depends_on') or []),
        })
    return out


def sort_job_ids(job_ids: List[str]) -> List[str]:
    order_map = {j['id']: j.get('order', 999) for j in JOBS}
    return sorted(job_ids, key=lambda i: (order_map.get(i, 999), i))


def get_handler(job_id: str) -> Optional[Callable[..., Any]]:
    for j in JOBS:
        if j['id'] == job_id:
            return j['handler']
    return None
