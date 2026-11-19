# -*- coding: utf-8 -*-
"""
行情 C 端压测：对准 nb-stock-api /stock/kline 等读接口。

用法见同目录 README.md
"""
from __future__ import annotations

import os
import random
from typing import List

from locust import HttpUser, between, task, tag


def _csv(name: str, default: str) -> List[str]:
    raw = os.getenv(name, default)
    return [x.strip() for x in raw.split(",") if x.strip()]


STOCKS = _csv(
    "LOADTEST_STOCKS",
    "000001,000002,600000,600519,000858,300750,601318,000568,002594,601012",
)
SCOPES = _csv("LOADTEST_SCOPES", "day,week,month")
LIMIT = int(os.getenv("LOADTEST_LIMIT", "120"))
HOT_STOCK = os.getenv("LOADTEST_HOT_STOCK", STOCKS[0])


class HotStockUser(HttpUser):
    """场景 A：热点单票反复查询（模拟热门个股详情页刷 K 线）。"""

    wait_time = between(0.2, 1.0)
    weight = 1

    @tag("hot")
    @task
    def kline_hot(self):
        scope = random.choice(SCOPES)
        self.client.get(
            "/stock/kline",
            params={
                "stockId": HOT_STOCK,
                "scope": scope,
                "limit": LIMIT,
                "source": "mysql",
            },
            name="/stock/kline [hot]",
        )


class ColdScanUser(HttpUser):
    """场景 B：随机多票多周期（缓存未命中 / 打库）。"""

    wait_time = between(0.5, 2.0)
    weight = 1

    @tag("cold")
    @task
    def kline_cold(self):
        stock = random.choice(STOCKS)
        scope = random.choice(SCOPES)
        self.client.get(
            "/stock/kline",
            params={
                "stockId": stock,
                "scope": scope,
                "limit": LIMIT,
                "source": "mysql",
            },
            name="/stock/kline [cold]",
        )


class MixedUser(HttpUser):
    """场景 C：约 80% 热点 + 20% 冷扫（更接近真实访问）。"""

    wait_time = between(0.3, 1.5)
    weight = 3

    @tag("mixed")
    @task(8)
    def kline_hot(self):
        scope = random.choice(("day", "week"))
        self.client.get(
            "/stock/kline",
            params={
                "stockId": HOT_STOCK,
                "scope": scope,
                "limit": LIMIT,
                "source": "mysql",
            },
            name="/stock/kline [mixed-hot]",
        )

    @tag("mixed")
    @task(2)
    def kline_cold(self):
        stock = random.choice(STOCKS)
        scope = random.choice(SCOPES)
        self.client.get(
            "/stock/kline",
            params={
                "stockId": stock,
                "scope": scope,
                "limit": LIMIT,
                "source": "mysql",
            },
            name="/stock/kline [mixed-cold]",
        )

    @tag("mixed")
    @task(1)
    def stock_detail(self):
        """附带详情接口（若路径/鉴权不同可改或删）。"""
        stock = random.choice(STOCKS)
        with self.client.get(
            "/stock/detail",
            params={"stockId": stock},
            name="/stock/detail",
            catch_response=True,
        ) as resp:
            # 404/业务码不当时不把整场压测判死，仅记失败
            if resp.status_code >= 500:
                resp.failure(f"status={resp.status_code}")
            else:
                resp.success()
