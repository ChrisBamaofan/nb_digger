"""
根据库内数据新鲜度，推断「现在该跑哪些任务」。

逻辑原则（不依赖交易日历表，节假日可能多提示一次，增量任务空跑无害）：
1. 先估一个「期望最新交易日」expected（工作日收盘后=今天，否则=上一工作日）
2. 日频采集：库内 MAX(trade_date) < expected → due
3. 周期聚合：周期线最新日落后于日线最新日 → due
4. 低频任务：按 updated_at / 最近成功运行间隔判断
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, time
from pathlib import Path
from typing import Any, Dict, List, Optional

from job_registry import JOBS
from sqlalchemy import text

HERE = Path(__file__).resolve().parent
RUNS_PATH = HERE.parent / 'data' / 'job_runs.jsonl'


def _as_date(v) -> Optional[date]:
    if v is None:
        return None
    if isinstance(v, date) and not isinstance(v, datetime):
        return v
    if isinstance(v, datetime):
        return v.date()
    if hasattr(v, 'date') and not isinstance(v, str):
        try:
            return v.date() if hasattr(v, 'hour') else v
        except Exception:
            pass
    s = str(v).strip()[:10]
    if not s or s.lower() == 'none':
        return None
    try:
        return datetime.strptime(s.replace('/', '-'), '%Y-%m-%d').date()
    except Exception:
        try:
            return datetime.strptime(s.replace('-', ''), '%Y%m%d').date()
        except Exception:
            return None


def _fmt(d: Optional[date]) -> Optional[str]:
    return d.isoformat() if d else None


def expected_trade_date(now: Optional[datetime] = None):
    """粗估期望最新交易日（与采集端一致：约 18:00 后才期望有当日；跳过周末）。"""
    try:
        from utils.market_ready import available_daily_end_date
        return available_daily_end_date(now=now)
    except Exception:
        now = now or datetime.now()
        d = now.date()
        market_ready = now.time() >= time(18, 0)
        if d.weekday() >= 5 or not market_ready:
            if not market_ready and d.weekday() < 5:
                d -= timedelta(days=1)
            while d.weekday() >= 5:
                d -= timedelta(days=1)
            return d
        return d


def _scalar_date(session, sql: str):
    try:
        return _as_date(session.execute(text(sql)).scalar())
    except Exception:
        return None


def _scalar_any(session, sql: str):
    try:
        return session.execute(text(sql)).scalar()
    except Exception:
        return None


def _last_ok_run(job_id: str) -> Optional[datetime]:
    if not RUNS_PATH.exists():
        return None
    try:
        lines = RUNS_PATH.read_text(encoding='utf-8').splitlines()
    except Exception:
        return None
    for line in reversed(lines):
        line = line.strip()
        if not line:
            continue
        try:
            import json
            rec = json.loads(line)
        except Exception:
            continue
        if rec.get('job_id') != job_id or not rec.get('ok'):
            continue
        ts = rec.get('finished_at') or rec.get('started_at')
        if not ts:
            continue
        try:
            return datetime.fromisoformat(str(ts)[:19])
        except Exception:
            continue
    return None


def _job_meta() -> Dict[str, dict]:
    return {j['id']: j for j in JOBS}


def compute_due(now: Optional[datetime] = None) -> Dict[str, Any]:
    from database.db_manager import DBManager

    now = now or datetime.now()
    expected = expected_trade_date(now)
    meta = _job_meta()

    freshness: Dict[str, Optional[date]] = {}
    company_updated = None
    company_rows = 0

    db = DBManager()
    with db.Session() as session:
        freshness['bar_day'] = _scalar_date(
            session, "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='day'"
        )
        freshness['bar_week'] = _scalar_date(
            session, "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='week'"
        )
        freshness['bar_month'] = _scalar_date(
            session, "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='month'"
        )
        freshness['bar_quarter'] = _scalar_date(
            session, "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='quarter'"
        )
        freshness['bar_year'] = _scalar_date(
            session, "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='year'"
        )
        freshness['daily_basic'] = _scalar_date(
            session, 'SELECT MAX(trade_date) FROM stock_daily_basic'
        )
        freshness['adj_factor'] = _scalar_date(
            session, 'SELECT MAX(trade_date) FROM stock_adj_factor'
        )
        try:
            company_rows = int(_scalar_any(session, 'SELECT COUNT(*) FROM stock_company_info') or 0)
            company_updated = _scalar_any(session, 'SELECT MAX(updated_at) FROM stock_company_info')
        except Exception:
            company_rows = 0
            company_updated = None

    day = freshness.get('bar_day')
    due: List[dict] = []
    ok_jobs: List[dict] = []

    def add_due(job_id: str, reason: str, severity: str = 'warn', optional: bool = False):
        j = meta.get(job_id) or {'id': job_id, 'name': job_id}
        due.append({
            'job_id': job_id,
            'name': j.get('name') or job_id,
            'group': j.get('group'),
            'cadence': j.get('cadence'),
            'order': j.get('order', 999),
            'reason': reason,
            'severity': severity,
            'default_mode': 'incr',
            'optional': optional,
        })

    def add_ok(job_id: str, detail: str):
        j = meta.get(job_id) or {'id': job_id, 'name': job_id}
        ok_jobs.append({
            'job_id': job_id,
            'name': j.get('name') or job_id,
            'detail': detail,
            'cadence': j.get('cadence'),
            'order': j.get('order', 999),
        })

    # ---- 股票列表（新股/退市/ST）：按最近成功运行间隔 ----
    last_list = _last_ok_run('dig_stock_list')
    if last_list is None:
        add_due('dig_stock_list', '未见成功运行；建议先同步新股/退市/ST', 'warn')
    elif (now - last_list).total_seconds() >= 20 * 3600:
        add_due(
            'dig_stock_list',
            f'距上次成功已 {(now - last_list).total_seconds() / 3600:.0f} 小时，建议每日同步',
            'warn',
        )
    else:
        add_ok('dig_stock_list', f'最近成功 {last_list.isoformat(sep=" ", timespec="seconds")}')

    # ---- 日频采集 ----
    for job_id, key, label in [
        ('dig_day_raw', 'bar_day', '日线'),
        ('dig_adj_factor', 'adj_factor', '复权因子'),
        ('dig_daily_basic', 'daily_basic', '每日指标'),
    ]:
        d = freshness.get(key)
        if d is None:
            add_due(job_id, f'{label}无数据，需先拉取', 'bad')
        elif d < expected:
            add_due(job_id, f'{label}最新 {_fmt(d)}，落后期望 {_fmt(expected)}', 'warn')
        else:
            add_ok(job_id, f'{label}已到 {_fmt(d)}')

    # ---- 周期聚合：落后于日线则建议跑 ----
    if day is not None:
        for job_id, key, label in [
            ('agg_week', 'bar_week', '周线'),
            ('agg_month', 'bar_month', '月线'),
            ('agg_quarter', 'bar_quarter', '季线'),
            ('agg_year', 'bar_year', '年线'),
        ]:
            d = freshness.get(key)
            if d is None:
                add_due(job_id, f'{label}无数据；日线已到 {_fmt(day)}，建议聚合', 'warn')
            elif d < day:
                add_due(job_id, f'{label}最新 {_fmt(d)} < 日线 {_fmt(day)}，需增量聚合', 'warn')
            else:
                add_ok(job_id, f'{label}已到 {_fmt(d)}')
    else:
        for job_id in ('agg_week', 'agg_month', 'agg_quarter', 'agg_year'):
            add_ok(job_id, '日线尚未就绪，暂不建议聚合')

    # ---- 公司简介：低频 ----
    cu_dt: Optional[datetime] = None
    if isinstance(company_updated, datetime):
        cu_dt = company_updated
    elif company_updated is not None:
        try:
            cu_dt = datetime.fromisoformat(str(company_updated)[:19])
        except Exception:
            cu_dt = None

    last_company_run = _last_ok_run('dig_stock_company')
    company_ref = cu_dt or last_company_run
    if company_rows <= 0:
        add_due('dig_stock_company', '公司简介表为空，建议全量拉取一次', 'warn')
    elif company_ref is None:
        add_due('dig_stock_company', '无更新记录，建议补跑一次（低频）', 'info')
    elif (now - company_ref).days >= 30:
        add_due(
            'dig_stock_company',
            f'距上次更新已 {(now - company_ref).days} 天（建议每月一次）',
            'info',
        )
    else:
        add_ok('dig_stock_company', f'最近更新 {company_ref.isoformat(sep=" ", timespec="seconds")}')

    # ---- 财报：不自动强推 ----
    last_fin = _last_ok_run('dig_finance_latest')
    if last_fin is None:
        add_due(
            'dig_finance_latest',
            '未见成功运行记录；财报季可按需勾选',
            'info',
            optional=True,
        )
    else:
        add_ok('dig_finance_latest', f'最近成功 {last_fin.isoformat(sep=" ", timespec="seconds")}')

    due.sort(key=lambda x: (0 if not x.get('optional') else 1, x.get('order', 999)))
    ok_jobs.sort(key=lambda x: x.get('order', 999))

    required = [x for x in due if not x.get('optional')]
    pipeline = [x['job_id'] for x in required]

    return {
        'generated_at': now.isoformat(timespec='seconds'),
        'expected_trade_date': _fmt(expected),
        'freshness': {k: _fmt(v) for k, v in freshness.items()},
        'company_rows': company_rows,
        'due': due,
        'ok': ok_jobs,
        'pipeline': pipeline,
        'summary': (
            f'期望交易日 {_fmt(expected)}；'
            + (f'建议按序执行 {len(pipeline)} 项' if pipeline else '日频/聚合数据已对齐')
        ),
    }
