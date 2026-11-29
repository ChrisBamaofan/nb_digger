# src/utils/logger.py
from __future__ import annotations

from loguru import logger
import sys
import os
from pathlib import Path
from datetime import datetime
from typing import Optional
from utils.config_loader import get_log_config

_configured = False


def _project_log_dir(configured: Optional[str] = None) -> Path:
    """统一落到 nb_digger/data/logs，避免 cwd=src 时写到 src/data/logs。"""
    project_root = Path(__file__).resolve().parent.parent.parent
    if configured:
        p = Path(configured)
        if not p.is_absolute():
            p = project_root / p
        return p
    return project_root / 'data' / 'logs'


def setup_logger():
    """配置项目日志系统（幂等：避免二次 remove 清掉外部临时 sink，如数据中台任务日志）。"""
    global _configured
    if _configured:
        return logger

    config = get_log_config()

    # 清除默认配置（仅首次）
    logger.remove()

    # 控制台日志配置
    logger.add(
        sys.stdout,
        level=config.get('console_level', 'INFO'),
        format=config.get(
            'console_format',
            '<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | '
            '<cyan>{module}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>',
        ),
        colorize=True,
    )

    log_dir = _project_log_dir(config.get('log_dir'))
    log_dir.mkdir(parents=True, exist_ok=True)

    # Windows 上 job_server 与 job_worker 会同时持有同一文件；轮转 rename 易 OSError。
    # 按 PID 拆文件，避免多进程争用。
    pid = os.getpid()
    day = datetime.now().strftime('%Y%m%d')

    logger.add(
        log_dir / f'stock_data_{day}.{pid}.log',
        level=config.get('file_level', 'DEBUG'),
        format=config.get(
            'file_format',
            '{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {module}:{function}:{line} - {message}',
        ),
        rotation=config.get('rotation', '00:00'),
        retention=config.get('retention', '30 days'),
        compression=config.get('compression', 'zip'),
        enqueue=True,
        encoding='utf-8',
    )

    logger.add(
        log_dir / f'error.{pid}.log',
        level='ERROR',
        format=config.get(
            'error_format',
            '{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {module}:{function}:{line} - {message}',
        ),
        rotation='100 MB',
        retention='90 days',
        compression='zip',
        enqueue=True,
        encoding='utf-8',
    )

    _configured = True
    return logger


# 导出已配置的logger实例
log = setup_logger()
