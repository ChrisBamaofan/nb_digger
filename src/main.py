from datasource.akshare_client import AKShareClient
from database.db_manager import DBManager
from datasource.tushare_client import TushareService
from utils.logger import setup_logger,log
from datetime import date
from database.tdengine_writer import TDEngineWriter
import time
import dig_data
import database.tdengine_connector
import dig_finance_report_tushare as dig_tsh
import dig_market_data as dig_mkt
import dig_bar_raw
import dig_adj_factor
import dig_daily_basic
import check_week_vs_final
import check_bar_raw_vs_final
import align_final_week_from_bar_raw

import akshare as ak
from checkPerDayFinal import fixDataAfterFQ, checkData

def updateCycleValue():
    setup_logger()
    ak = AKShareClient()
    db_manager = DBManager()

    stock_list = db_manager.get_stock_id_list()
    for stock in stock_list:
        time.sleep(3)
        stock_id = stock.stock_id
        basic = ak.get_stock_basic(stock_id)
        db_manager.update_basic_info(basic)

def updatePosition():
    setup_logger()
    ak = AKShareClient()
    db_manager = DBManager()
    # 获取持仓

    # 获取最新价格
    df = ak.get_realtime_data('000001')
    print(df)

def getHoldSituation():
    setup_logger()
    ak = AKShareClient()
    stock_ggcg_em_df = ak.getHold("600986")
    print(stock_ggcg_em_df)

# 更新已经退市的股票信息为 1
def updateRetiredStocks():
    setup_logger()
    ts_service = TushareService()
    db_manager = DBManager()

    stock_list = db_manager.get_stock_id_list_all()
    stock_id_list = [stock.stock_id for stock in stock_list if stock.stock_id is not None]
    retired_list = ts_service.check_delisted_stocks(stock_id_list)
    print(retired_list)
    db_manager.update_delisted_status(retired_list)

# 新股上市
def updateNewStocks():
    setup_logger()
    ts = TushareService()
    db_manager = DBManager()
    stock_list = db_manager.get_stock_id_list()
    # 获取当前数据库中已有的A股股票id列表
    stock_id_list = [
        ts.convert_stock_id(stock.stock_id, stock.location)
        for stock in stock_list 
        if stock.stock_id is not None and stock.location is not None
    ]
    # 从tushare获取当前上市的A股股票列表
    new_list = ts.check_new_stocks(stock_id_list)


if __name__ == "__main__":

    ts = TushareService()

    # 每周交易数据 废除（市值请用 dig_daily_basic；简介用 dig_stock_company）
    # ts.update_basic_get_stock()
    # dig_daily_basic.dig_daily_basic()           # 含市值时序 + 回写 basic 快照
    # dig_stock_company.dig_stock_company()       # 公司简介 → stock_company_info
    # 新股
    # dig_data.dig_new_stock_info()

    # ====== 财报 ======
    # 方式1：智能增量 —— 自动检测每只股票缺失的报告期并补采（推荐日常使用）
    # dig_tsh.dig_latest_finance_reports()
    # dig_tsh.dig_latest_finance_reports(target_period='20260930')
    # 方式2：全量更新 —— 遍历所有股票拉全部历史（首次或补数据用，约2.6小时）
    # dig_tsh.dig_income_statment_tushare()
    # dig_tsh.dig_income_statment_yoy_tushare()
    # dig_tsh.dig_balance_sheet_tushare()
    # dig_tsh.dig_balance_sheet_yoy_tushare()
    # dig_tsh.dig_cash_flow_statement_tushare()
    # dig_tsh.dig_cash_flow_statement_yoy_tushare()

    # ======财报 完整性检测 ======
    # dig_tsh.check_finance_report_completeness(
    #     output_csv='doc/finance_report_check.csv',
    #     target_period='20260930',
    # )

    # 股票列表：新上市 / 退市·暂停 / ST / 摘帽（中台任务 dig_stock_list）
    # import dig_stock_list; dig_stock_list.dig_stock_list()
    # 退市 / 赋权后修数 / 校验（旧入口，已被 dig_stock_list 覆盖退市部分）
    # updateRetiredStocks()
    # fixDataAfterFQ()
    # checkData()

    # ====== 行情不复权 + 因子（新）======
    # dig_bar_raw.dig_day_raw(stock_ids=['000001'], full=True)
    # dig_adj_factor.dig_adj_factor(stock_ids=['000001'], full=True)
    # dig_bar_raw.dig_day_raw(full=True)
    # dig_adj_factor.dig_adj_factor(full=True)
    # 1 增量拉取day级别行情数据和复权因子
    # dig_bar_raw.dig_day_raw()
    # dig_adj_factor.dig_adj_factor()
    # 每日指标（含股息率 dv_ttm / PE/PB 等）→ MySQL stock_daily_basic
    # dig_daily_basic.dig_daily_basic(last_n_trade_days=5)  # 试跑
    # dig_daily_basic.dig_daily_basic()                    # 增量
    # 周线聚合在 nb-stock-api: WeekBarAggregateTest / GET /market-bar/aggregate-week

    # ====== 推荐：先起 NB 门户（启停 web/api/中台），不必再改本文件注释 ======
    # cd src → ..\.venv\Scripts\python.exe -u nb_portal.py
    # 浏览器 http://127.0.0.1:8700/
    # 数据中台单独起：..\.venv\Scripts\python.exe -u job_server.py → http://127.0.0.1:8765/

    # ====== 周线：用 bar_raw 对齐 final 脏段（1991~1999）后对拍 ======
    # align_final_week_from_bar_raw.align_final_week('000001', before_date='2000-01-01')
    # check_week_vs_final.compare_week_with_final(
    #     stock_id='000001',
    #     price_threshold=0.01,
    # )

    # ====== 全 A：bar_raw(week/month/quarter/year) vs final（缺则 Tushare）======
    # 试跑单票
    # check_bar_raw_vs_final.compare_all_scopes_bar_raw_vs_final(
    #     stock_ids=['000001'],
    #     price_threshold=0.02,
    # )
    # 全市场（耗时长；final 空才调 Tushare；结论 CSV 在 doc/）
    # check_bar_raw_vs_final.compare_all_scopes_bar_raw_vs_final(
    #     scopes=['week', 'month', 'quarter', 'year'],
    #     price_threshold=0.02,
    #     week_since='2000-01-01',
    #     use_tushare_fallback=True,
    #     tushare_when_final_empty_only=True,
    # )

