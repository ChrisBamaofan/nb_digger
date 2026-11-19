from typing import List, Optional, Tuple
from sqlalchemy import create_engine,update
from sqlalchemy.orm import sessionmaker
from .models import Base
from utils.config_loader import load_db_config
from loguru import logger
import pandas as pd
from sqlalchemy import desc  
from database.models import StockDaily, StockBasicInfo
from sqlalchemy import text
from decimal import Decimal, ROUND_HALF_UP, InvalidOperation

class DBManager:
    @staticmethod
    def quantize_price(value, decimals: int = 2) -> Optional[Decimal]:
        """将价格安全量化为指定小数位 Decimal（默认 2 位，对账用）；NaN/None/无效值返回 None。"""
        if value is None:
            return None
        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass
        try:
            price = Decimal(str(value))
            if not price.is_finite():
                return None
            if decimals < 0 or decimals > 12:
                raise ValueError(f'invalid decimals: {decimals}')
            q = Decimal(1).scaleb(-decimals)  # 10^-decimals
            return price.quantize(q, rounding=ROUND_HALF_UP)
        except (InvalidOperation, ValueError, TypeError):
            return None

    @staticmethod
    def _price_series_to_float(series: pd.Series, decimals: int = 6) -> pd.Series:
        """OHLC 序列量化后转 float（默认 6 位，对齐 stock_bar_raw decimal(15,6)）；无效值填 0。"""
        return series.apply(
            lambda v: float(p) if (p := DBManager.quantize_price(v, decimals=decimals)) is not None else 0.0
        )

    def __init__(self):
        config = load_db_config()
        print("Loaded DB config:", config)  # 调试输出
        

        self.engine = create_engine(
            f"mysql+pymysql://{config['user']}:{config['password']}@"
            f"{config['host']}:{config['port']}/{config['database']}",
            pool_size=config['pool_size'],
            max_overflow=config['max_overflow']
        )
        self.Session = sessionmaker(bind=self.engine)

    def save_data(self, data_df, model_class):
        """保存数据到数据库"""
        session = self.Session()
        try:
            records = [model_class(**row) for row in data_df.to_dict('records')]
            session.add_all(records)
            session.commit()
            logger.success(f"成功保存{len(records)}条数据")
        except Exception as e:
            session.rollback()
            logger.error(f"数据保存失败: {e}")
        finally:
            session.close()

    def save_daily_data(self, data_df: pd.DataFrame):
        """保存日线数据到stock_per_day_final表"""
        session = self.Session()
        try:
            # 定义所有数值列的默认值
            numeric_columns_defaults = {
                'amount': 0,
                'volume': 0,
                'start_price': 0,
                'end_price': 0,
                'high_price': 0,
                'low_price': 0,
                'change_price': 0,
                'change_percent': 0,
                'turnover_ratio': 0
            }
            
            # 只填充数据框中实际存在的列
            existing_columns = {col: default for col, default in numeric_columns_defaults.items() 
                            if col in data_df.columns}
            
            # 转换NaN为默认值
            data_df = data_df.fillna(existing_columns)
            
            # 确保数据类型正确
            for col in existing_columns:
                if col in data_df.columns:
                    data_df[col] = pd.to_numeric(data_df[col], errors='coerce').fillna(0)
            
            # 转换为ORM对象
            records = [StockDaily(**row) for row in data_df.to_dict('records')]
            
            # 使用merge实现upsert操作
            for record in records:
                session.merge(record)
                
            session.commit()
            logger.success(f"成功保存/更新{len(records)}条交易数据")
        except Exception as e:
            session.rollback()
            logger.error(f"数据保存失败: {e}")
            raise
        finally:
            session.close()

    def get_stock_id_list_all(self)  -> List[StockBasicInfo] :
            session=self.Session()
            try:
                stock_daily_list = session.query(StockBasicInfo.stock_id,StockBasicInfo.location,StockBasicInfo.launch_date).where(StockBasicInfo.is_retired==0).all()
                return stock_daily_list
            except Exception as e:
                logger.error(f"获取stock列表失败: {e}")
                raise
            finally:
                session.close()

    def get_all_stock_basic_rows(self, include_retired: bool = True) -> List[StockBasicInfo]:
        """返回完整 StockBasicInfo 实体（含退市），供列表同步使用。"""
        session = self.Session()
        try:
            q = session.query(StockBasicInfo)
            if not include_retired:
                q = q.where(StockBasicInfo.is_retired == 0)
            rows = q.order_by(StockBasicInfo.stock_id.asc()).all()
            # 脱离 session，避免后续跨 session 访问过期
            session.expunge_all()
            return rows
        except Exception as e:
            logger.error(f"获取完整股票列表失败: {e}")
            raise
        finally:
            session.close()
                
    def get_stock_id_list(self, trade_date: str = '2026-04-03 00:00:00')  -> List[StockBasicInfo] :
        """获取在stock_per_day_final中缺少指定trade_date数据的未退市股票"""
        session=self.Session()
        try:
            sql = text("""
            SELECT sbi.stock_id, sbi.location, sbi.launch_date FROM stock_basic_info sbi
            WHERE sbi.is_retired = 0
            ORDER BY sbi.stock_id ASC
            """)
            
            result = session.execute(sql, {'trade_date': trade_date})
            stock_daily_list = result.fetchall()
            return stock_daily_list # type: ignore
        except Exception as e:
            logger.error(f"获取stock列表失败: {e}")
            raise
        finally:
            session.close()

    def get_new_stock_id_list(self)  -> List[StockBasicInfo] :
        session=self.Session()
        try:
            stock_daily_list = session.query(StockBasicInfo.stock_id,StockBasicInfo.location,StockBasicInfo.launch_date).where(StockBasicInfo.is_retired==0,
                                                                                                                               StockBasicInfo.is_new == 1).all()
            return stock_daily_list
        except Exception as e:
            logger.error(f"获取新股列表失败: {e}")
            raise
        finally:
            session.close()

    def get_new_stock_entities(self) -> List[StockBasicInfo]:
        """is_new=1 且未退市的完整实体，供新股补行情/财报。"""
        session = self.Session()
        try:
            rows = (
                session.query(StockBasicInfo)
                .where(StockBasicInfo.is_retired == 0, StockBasicInfo.is_new == 1)
                .order_by(StockBasicInfo.stock_id.asc())
                .all()
            )
            session.expunge_all()
            return rows
        except Exception as e:
            logger.error(f"获取新股实体失败: {e}")
            raise
        finally:
            session.close()
            
    def get_beijing_stock_list(self)  -> List[StockBasicInfo] :
        session = self.Session()
        try:
            stock_daily_list = session.query(StockBasicInfo.stock_id,StockBasicInfo.location).where(StockBasicInfo.is_retired==0,StockBasicInfo.location == 'china.beijing',StockBasicInfo.pid >= 6391).all()
            return stock_daily_list
        except Exception as e:
            logger.error(f"获取stock列表失败: {e}")
            raise
        finally:
            session.close()

    def get_stock_id_list_point(self) -> List[StockBasicInfo]:
        """获取需要处理的股票列表"""
        session = self.Session()
        try:
            sql = """
            SELECT sbi.* FROM stock_basic_info sbi
            WHERE sbi.is_retired = 0 
            AND sbi.stock_id NOT IN (
                SELECT spdf.stock_id FROM stock_per_day_final spdf
                WHERE spdf.scope_type = 'week' 
                AND spdf.trade_date = '2025-09-26 00:00:00'
            )
            order by sbi.stock_id asc
            """
            
            # 使用from_statement方法直接映射到模型
            stock_list = session.query(StockBasicInfo).from_statement(text(sql)).all()
            
            return stock_list
            
        except Exception as e:
            logger.error(f"获取股票列表失败: {e}")
            raise
        finally:
            session.close()

    def get_stock_basic_info(self,stock_id:str) -> StockBasicInfo:
        session=self.Session()
        try:
            stock_daily_list = session.query(StockBasicInfo.stock_id,StockBasicInfo.launch_date).where(StockBasicInfo.stock_id== stock_id).one()
            
            # logger.success(stock_daily_list)
            return stock_daily_list
        except Exception as e:
            logger.error(f"获取基本数据列表失败: {e}")
            raise
        finally:
            session.close()

    def get_stock_per_day(self, stock_id: str, period: str,trade_date: str) -> StockDaily:
        session = self.Session()
        try:
            result = session.query(StockDaily).where(
                StockDaily.stock_id == stock_id,
                StockDaily.scope_type == period,
                StockDaily.trade_date == trade_date
            ).one()
            logger.info(f"成功获取股票{stock_id}数据")
            return result
        except Exception as e:
            logger.warning(f"未找到{stock_id}的{period}周期数据")
            return None
        finally:
            session.close()

    def get_stock_per_day_list(self, stock_id: str, period: str,trade_date: str) -> List[StockDaily]:
        session = self.Session()
        try:
            result = session.query(StockDaily).where(
                StockDaily.stock_id == stock_id,
                StockDaily.scope_type == period,
                StockDaily.trade_date <= trade_date
            ).order_by(desc(StockDaily.trade_date)).all()
            logger.info(f"成功获取股票{stock_id}的历史交易数据")
            return result
        except Exception as e:
            logger.warning(f"未找到{stock_id}的{period}周期数据")
            raise
        finally:
            session.close()


    def update_delisted_status(self, delisted_stocks: List[str]) -> int:
        """
        批量更新退市状态
        :param delisted_stocks: 已退市的股票代码列表
        :return: 更新的记录数
        """
        if not delisted_stocks:
            print("没有需要更新的退市股票")
            return 0
            
        session = self.Session()
        try:
            # 使用SQLAlchemy Core的update语句进行批量更新
            stmt = (
                update(StockBasicInfo)
                .where(StockBasicInfo.stock_id.in_(delisted_stocks))
                .values(is_retired=1)
            )
            
            result = session.execute(stmt)
            session.commit()
            
            updated_count = result.rowcount
            print(f"成功更新 {updated_count} 条退市记录")
            return updated_count
            
        except Exception as e:
            session.rollback()
            print(f"更新退市状态时出错: {e}")
            return 0
        finally:
            session.close()

            # 'total_stock': float(df[df['item'] == '总股本']['value'].iloc[0]),
            # 'circulating_stock': float(df[df['item'] == '流通股']['value'].iloc[0]),
            # 'total_mark_value': float(df[df['item'] == '总市值']['value'].iloc[0]),
            # 'circulating_market_value': float(df[df['item'] == '流通市值']['value'].iloc[0]),
            # 'industry': df[df['item'] == '行业']['value'].iloc[0]

    def update_basic_info(self, basic_df: dict):
        """更新股票基本信息 - 只更新传入的字段"""
        session = self.Session()
        try:
            # 数据预处理
            stock_id = basic_df['stock_id']
            
            existing = session.query(StockBasicInfo).filter_by(stock_id=stock_id).first()
            if existing:
                # 只更新传入的字段（未传入则保持原值）
                update_fields = [
                    'stock_name', 'location',
                    'circulating_market_value', 'total_market_value', 'circulating_stock',
                    'total_stock', 'industry', 'launch_date', 'fullname', 'enname',
                    'cnspell', 'market', 'is_hs', 'curr_type', 'delist_date',
                    'act_name', 'act_ent_type', 'is_new', 'is_retired', 'is_st', 'st_type',
                ]

                for field in update_fields:
                    if field not in basic_df:
                        continue
                    val = basic_df[field]
                    # 允许显式清空：delist_date / st_type 传 None
                    if field in ('delist_date', 'st_type'):
                        setattr(existing, field, val)
                    elif val is not None:
                        setattr(existing, field, val)

            else:
                session.add(StockBasicInfo(**basic_df))
                
            session.commit()
            logger.success(f"成功更新股票{stock_id}基本信息")
            
        except Exception as e:
            session.rollback()
            logger.error(f"股票基本信息更新失败: {e}")
            raise
        finally:
            session.close()

    def execute_sql(self,sql):
        session = self.Session()
        try:
            # 使用 text() 包装 SQL 语句
            rows = session.execute(text(sql))
            session.commit()
            return rows
        except Exception as e:
            session.rollback()
            raise e
        finally:
            session.close()


    # 批量更新
    def execute_bulk_price_adjustment(self, stock_id, adjustment_diff, adjustment_date,
                                       scope_types=None):
        """
        批量修正股价，默认修正 day/week/month（有 Tushare qfq 源的周期）。
        quarter/year 由聚合逻辑另行处理。
        
        :param scope_types: 要修正的 scope 列表，None 或省略 = ['day','week','month']
        """
        if scope_types is None:
            scope_types = ['day', 'week', 'month']
        
        scopes_placeholder = ','.join([f"'{s}'" for s in scope_types])
        
        sql = text(f"""
        UPDATE stock_per_day_final 
        SET 
            start_price = start_price + :diff,
            end_price = end_price + :diff,
            high_price = high_price + :diff,
            low_price = low_price + :diff
        WHERE 
            stock_id = :stock_id 
            AND trade_date <= :adjust_date
            AND scope_type IN ({scopes_placeholder})
        """)
        
        params = {
            'diff': adjustment_diff,
            'stock_id': stock_id,
            'adjust_date': adjustment_date
        }
        
        try:
            with self.Session() as session:
                result = session.execute(
                    sql,
                    params
                )
                session.commit()
                affected_rows = result
                
                print(f"成功调整股票 {stock_id}: 差值={adjustment_diff}, "
                      f"截止日期={adjustment_date}, 影响行数={affected_rows}")
                return affected_rows
                
        except Exception as e:
            print(f"调整股票 {stock_id} 失败: {str(e)}")
            # 可以在这里添加更详细的错误处理逻辑
            raise

    def delete_stock_data_by_date_range(self, stock_id: str, scope_type: str,
                                         start_date: str, end_date: str) -> int:
        """
        删除某股票某 scope 在指定日期范围内的所有数据。
        用于复权修正：删除脏数据后重新拉取插入。
        
        :param start_date: 开始日期 YYYYMMDD（包含）
        :param end_date:   结束日期 YYYYMMDD（包含）
        :return: 删除行数
        """
        sql = text("""
        DELETE FROM stock_per_day_final
        WHERE stock_id = :stock_id
          AND scope_type = :scope_type
          AND trade_date >= :start_date
          AND trade_date <= :end_date
        """)
        try:
            with self.Session() as session:
                result = session.execute(sql, {
                    'stock_id': stock_id,
                    'scope_type': scope_type,
                    'start_date': start_date,
                    'end_date': end_date,
                })
                session.commit()
                deleted = result.rowcount
                logger.info(f"删除 {stock_id} {scope_type} [{start_date}~{end_date}]: {deleted} 行")
                return deleted
        except Exception as e:
            logger.error(f"删除 {stock_id} {scope_type} 失败: {e}")
            raise

    def batch_insert_tushare_data(self, data_df: pd.DataFrame, scope_type: str,
                                   stock_id: str) -> int:
        """
        批量插入 Tushare qfq 数据（已通过 convert_to_db_format_tushare 转换格式），
        覆盖 stock_per_day_final 表。

        与 save_daily_data 区别：本方法使用 INSERT（不复用 session.merge），
        因为调用前已经 DELETE 了旧数据，不需要 upsert 行为，INSERT 更快。
        
        :param data_df:  已经转换好格式的 DataFrame（列名对齐 stock_per_day_final）
        :param scope_type: 'day'/'week'/'month' 等
        :param stock_id:  股票代码
        :return: 插入行数
        """
        if data_df.empty:
            return 0
        session = self.Session()
        try:
            data_df = data_df.copy()
            numeric_cols = ['amount', 'volume', 'start_price', 'end_price',
                            'high_price', 'low_price', 'change_price',
                            'change_percent', 'turnover_ratio']
            for col in numeric_cols:
                if col in data_df.columns:
                    data_df[col] = pd.to_numeric(data_df[col], errors='coerce').fillna(0)

            records = [StockDaily(**row) for row in data_df.to_dict('records')]
            session.add_all(records)
            session.commit()
            logger.info(f"批量插入 {stock_id} {scope_type}: {len(records)} 条")
            return len(records)
        except Exception as e:
            session.rollback()
            logger.error(f"批量插入 {stock_id} {scope_type} 失败: {e}")
            raise
        finally:
            session.close()

    def batch_upsert_tushare_data(self, data_df: pd.DataFrame, scope_type: str,
                                   stock_id: str) -> int:
        """
        批量 upsert（INSERT ON DUPLICATE KEY UPDATE），使用 MySQL 原生语法。
        依赖 stock_per_day_final 表的 UNIQUE KEY (stock_id, scope_type, trade_date)。
        无需先 DELETE，直接原地覆盖，性能远高于 DELETE + INSERT。

        :param data_df:   已通过 convert_to_db_format_tushare 转换好格式的 DataFrame
        :param scope_type: 'day'/'week'/'month' 等
        :param stock_id:  股票代码
        :return: 受影响行数
        """
        if data_df.empty:
            return 0

        data_df = data_df.copy()
        numeric_cols = ['amount', 'volume', 'start_price', 'end_price',
                        'high_price', 'low_price', 'change_price',
                        'change_percent', 'turnover_ratio']
        for col in numeric_cols:
            if col in data_df.columns:
                data_df[col] = pd.to_numeric(data_df[col], errors='coerce').fillna(0)

        # 构建 VALUES 列表
        value_rows = []
        for _, row in data_df.iterrows():
            trade_date = pd.to_datetime(row['trade_date']).strftime('%Y-%m-%d %H:%M:%S')
            value_rows.append(
                f"('{stock_id}', '{trade_date}', '{scope_type}', "
                f"{int(row['amount'])}, {int(row['volume'])}, "
                f"{float(row['start_price'])}, {float(row['end_price'])}, "
                f"{float(row['high_price'])}, {float(row['low_price'])}, "
                f"{float(row['change_price'])}, {float(row['change_percent'])}, "
                f"{float(row['turnover_ratio'])})"
            )

        sql = f"""
        INSERT INTO stock_per_day_final
            (stock_id, trade_date, scope_type,
             amount, volume, start_price, end_price, high_price, low_price,
             change_price, change_percent, turnover_ratio)
        VALUES {','.join(value_rows)}
        ON DUPLICATE KEY UPDATE
            amount = VALUES(amount),
            volume = VALUES(volume),
            start_price = VALUES(start_price),
            end_price = VALUES(end_price),
            high_price = VALUES(high_price),
            low_price = VALUES(low_price),
            change_price = VALUES(change_price),
            change_percent = VALUES(change_percent),
            turnover_ratio = VALUES(turnover_ratio)
        """
        try:
            with self.Session() as session:
                result = session.execute(text(sql))
                session.commit()
                affected = result.rowcount
                logger.info(f"UPSERT {stock_id} {scope_type}: {affected} 行")
                return affected
        except Exception as e:
            logger.error(f"UPSERT {stock_id} {scope_type} 失败: {e}")
            raise

    def get_daily_data_from_db(self, stock_id: str, start_date: str, end_date: str) -> pd.DataFrame:
        """从 MySQL 读取某只股票的日线数据，用于聚合季度/年度"""
        session = self.Session()
        try:
            sql = text("""
                SELECT trade_date, start_price as open, end_price as close,
                       high_price as high, low_price as low,
                       volume as vol, amount, change_price as `change`,
                       change_percent as pct_chg, turnover_ratio as turnover_rate
                FROM stock_per_day_final
                WHERE stock_id = :stock_id AND scope_type = 'day'
                  AND trade_date >= :start_date AND trade_date <= :end_date
                ORDER BY trade_date ASC
            """)
            result = session.execute(sql, {
                'stock_id': stock_id,
                'start_date': start_date,
                'end_date': end_date,
            })
            rows = result.fetchall()
            if not rows:
                return pd.DataFrame()
            columns = ['trade_date', 'open', 'close', 'high', 'low',
                        'vol', 'amount', 'change', 'pct_chg', 'turnover_rate']
            return pd.DataFrame(rows, columns=columns)
        except Exception as e:
            logger.error(f"查询日线数据失败: stock={stock_id} err={e}")
            return pd.DataFrame()
        finally:
            session.close()

    def get_latest_trade_date_by_scope(self, stock_id: str, scope_type: str):
        """查询某只股票某个周期已入库的最新交易日期，用于增量拉取"""
        session = self.Session()
        try:
            sql = text("""
                SELECT MAX(trade_date) as max_date
                FROM stock_per_day_final
                WHERE stock_id = :stock_id AND scope_type = :scope_type
            """)
            result = session.execute(sql, {'stock_id': stock_id, 'scope_type': scope_type})
            row = result.fetchone()
            if row and row[0]:
                return row[0]
            return None
        except Exception as e:
            logger.error(f"查询最新交易日失败: stock={stock_id} scope={scope_type} err={e}")
            return None
        finally:
            session.close()

    def get_latest_bar_raw_date(self, stock_id: str, scope_type: str = 'day'):
        """stock_bar_raw 某周期最新交易日"""
        session = self.Session()
        try:
            sql = text("""
                SELECT MAX(trade_date) AS max_date
                FROM stock_bar_raw
                WHERE stock_id = :stock_id AND scope_type = :scope_type
            """)
            row = session.execute(sql, {
                'stock_id': stock_id, 'scope_type': scope_type
            }).fetchone()
            return row[0] if row and row[0] else None
        except Exception as e:
            logger.error(f"查询 bar_raw 最新日失败: {stock_id} {scope_type} {e}")
            return None
        finally:
            session.close()

    def get_latest_adj_factor_date(self, stock_id: str):
        """stock_adj_factor 最新交易日"""
        session = self.Session()
        try:
            sql = text("""
                SELECT MAX(trade_date) AS max_date
                FROM stock_adj_factor
                WHERE stock_id = :stock_id
            """)
            row = session.execute(sql, {'stock_id': stock_id}).fetchone()
            return row[0] if row and row[0] else None
        except Exception as e:
            logger.error(f"查询 adj_factor 最新日失败: {stock_id} {e}")
            return None
        finally:
            session.close()

    def batch_upsert_bar_raw(self, data_df: pd.DataFrame, scope_type: str,
                             stock_id: str, price_type: str = 'raw') -> int:
        """
        upsert 到 stock_bar_raw。
        UNIQUE(stock_id, scope_type, trade_date)
        """
        if data_df is None or data_df.empty:
            return 0

        data_df = data_df.copy()
        numeric_cols = ['amount', 'volume', 'start_price', 'end_price',
                        'high_price', 'low_price', 'change_price',
                        'change_percent', 'turnover_ratio']
        for col in numeric_cols:
            if col in data_df.columns:
                data_df[col] = pd.to_numeric(data_df[col], errors='coerce').fillna(0)

        def _px(v) -> str:
            p = DBManager.quantize_price(v, decimals=6)
            return format(p if p is not None else Decimal('0'), 'f')

        value_rows = []
        for _, row in data_df.iterrows():
            trade_date = pd.to_datetime(row['trade_date']).strftime('%Y-%m-%d %H:%M:%S')
            value_rows.append(
                f"('{stock_id}', '{trade_date}', '{scope_type}', '{price_type}', "
                f"{int(row['amount'])}, {int(row['volume'])}, "
                f"{_px(row['start_price'])}, {_px(row['end_price'])}, "
                f"{_px(row['high_price'])}, {_px(row['low_price'])}, "
                f"{_px(row['change_price'])}, {float(row['change_percent'])}, "
                f"{float(row['turnover_ratio'])})"
            )

        sql = f"""
        INSERT INTO stock_bar_raw
            (stock_id, trade_date, scope_type, price_type,
             amount, volume, start_price, end_price, high_price, low_price,
             change_price, change_percent, turnover_ratio)
        VALUES {','.join(value_rows)}
        ON DUPLICATE KEY UPDATE
            price_type = VALUES(price_type),
            amount = VALUES(amount),
            volume = VALUES(volume),
            start_price = VALUES(start_price),
            end_price = VALUES(end_price),
            high_price = VALUES(high_price),
            low_price = VALUES(low_price),
            change_price = VALUES(change_price),
            change_percent = VALUES(change_percent),
            turnover_ratio = VALUES(turnover_ratio)
        """
        try:
            with self.Session() as session:
                result = session.execute(text(sql))
                session.commit()
                logger.info(f"UPSERT bar_raw {stock_id} {scope_type}/{price_type}: {result.rowcount} 行")
                return result.rowcount
        except Exception as e:
            logger.error(f"UPSERT bar_raw 失败 {stock_id} {scope_type}: {e}")
            raise

    def batch_upsert_adj_factor(self, stock_id: str, factor_df: pd.DataFrame) -> int:
        """upsert stock_adj_factor；factor_df 需含 trade_date, adj_factor"""
        if factor_df is None or factor_df.empty:
            return 0

        value_rows = []
        for _, row in factor_df.iterrows():
            td = pd.to_datetime(row['trade_date']).strftime('%Y-%m-%d')
            af = float(row['adj_factor'])
            value_rows.append(f"('{stock_id}', '{td}', {af}, 'tushare')")

        # 分批，避免单 SQL 过大
        total = 0
        batch_size = 500
        try:
            with self.Session() as session:
                for i in range(0, len(value_rows), batch_size):
                    chunk = value_rows[i:i + batch_size]
                    sql = f"""
                    INSERT INTO stock_adj_factor (stock_id, trade_date, adj_factor, source)
                    VALUES {','.join(chunk)}
                    ON DUPLICATE KEY UPDATE
                        adj_factor = VALUES(adj_factor),
                        source = VALUES(source)
                    """
                    result = session.execute(text(sql))
                    total += result.rowcount or 0
                session.commit()
                logger.info(f"UPSERT adj_factor {stock_id}: ~{total} 行")
                return total
        except Exception as e:
            logger.error(f"UPSERT adj_factor 失败 {stock_id}: {e}")
            raise

    def get_latest_daily_basic_date(self):
        """stock_daily_basic 全局最新交易日（按交易日整表增量）"""
        session = self.Session()
        try:
            row = session.execute(text(
                "SELECT MAX(trade_date) FROM stock_daily_basic"
            )).fetchone()
            return row[0] if row and row[0] else None
        except Exception as e:
            logger.error(f"查询 daily_basic 最新日失败: {e}")
            return None
        finally:
            session.close()

    def sync_basic_mv_from_daily_basic(self) -> int:
        """
        用每只股票 stock_daily_basic 最新一日的市值/股本回写 stock_basic_info 快照。
        daily_basic 单位=万元；basic_info 沿用历史口径：元（×10000）。
        """
        sql = """
        UPDATE stock_basic_info sbi
        INNER JOIN (
            SELECT d.stock_id, d.total_mv, d.circ_mv, d.total_share, d.float_share
            FROM stock_daily_basic d
            INNER JOIN (
                SELECT stock_id, MAX(trade_date) AS mx
                FROM stock_daily_basic
                GROUP BY stock_id
            ) t ON d.stock_id = t.stock_id AND d.trade_date = t.mx
        ) x ON sbi.stock_id = x.stock_id
        SET
            sbi.total_market_value = IFNULL(x.total_mv, 0) * 10000,
            sbi.circulating_market_value = IFNULL(x.circ_mv, 0) * 10000,
            sbi.total_stock = IFNULL(x.total_share, 0) * 10000,
            sbi.circulating_stock = IFNULL(x.float_share, 0) * 10000
        """
        try:
            with self.Session() as session:
                result = session.execute(text(sql))
                session.commit()
                n = result.rowcount or 0
                logger.success(f"sync_basic_mv_from_daily_basic 更新 {n} 行")
                return n
        except Exception as e:
            logger.error(f"sync_basic_mv_from_daily_basic 失败: {e}")
            raise

    def batch_upsert_stock_company_info(self, df: pd.DataFrame) -> int:
        """upsert stock_company_info（维表，按 stock_id）。参数化写入，避免简介中的 %/: 破坏 SQL。"""
        if df is None or df.empty:
            return 0

        def _s(v):
            if v is None or (isinstance(v, float) and pd.isna(v)) or pd.isna(v):
                return None
            return str(v)

        def _f(v):
            if v is None or (isinstance(v, float) and pd.isna(v)) or pd.isna(v):
                return None
            try:
                return float(v)
            except (TypeError, ValueError):
                return None

        def _i(v):
            if v is None or (isinstance(v, float) and pd.isna(v)) or pd.isna(v):
                return None
            try:
                return int(float(v))
            except (TypeError, ValueError):
                return None

        def _d(v):
            if v is None or (isinstance(v, float) and pd.isna(v)) or pd.isna(v) or not str(v).strip():
                return None
            try:
                return pd.to_datetime(str(v)).strftime('%Y-%m-%d')
            except Exception:
                return None

        params = []
        for _, row in df.iterrows():
            sid = str(row.get('stock_id') or '').strip()
            if not sid:
                continue
            params.append({
                'stock_id': sid,
                'com_name': _s(row.get('com_name')),
                'com_id': _s(row.get('com_id')),
                'exchange': _s(row.get('exchange')),
                'chairman': _s(row.get('chairman')),
                'manager': _s(row.get('manager')),
                'secretary': _s(row.get('secretary')),
                'reg_capital': _f(row.get('reg_capital')),
                'setup_date': _d(row.get('setup_date')),
                'province': _s(row.get('province')),
                'city': _s(row.get('city')),
                'introduction': _s(row.get('introduction')),
                'website': _s(row.get('website')),
                'email': _s(row.get('email')),
                'office': _s(row.get('office')),
                'employees': _i(row.get('employees')),
                'main_business': _s(row.get('main_business')),
                'business_scope': _s(row.get('business_scope')),
                'source': 'tushare',
            })

        if not params:
            return 0

        sql = text("""
            INSERT INTO stock_company_info (
                stock_id, com_name, com_id, exchange,
                chairman, manager, secretary, reg_capital, setup_date,
                province, city, introduction, website, email, office,
                employees, main_business, business_scope, source
            ) VALUES (
                :stock_id, :com_name, :com_id, :exchange,
                :chairman, :manager, :secretary, :reg_capital, :setup_date,
                :province, :city, :introduction, :website, :email, :office,
                :employees, :main_business, :business_scope, :source
            )
            ON DUPLICATE KEY UPDATE
                com_name = VALUES(com_name),
                com_id = VALUES(com_id),
                exchange = VALUES(exchange),
                chairman = VALUES(chairman),
                manager = VALUES(manager),
                secretary = VALUES(secretary),
                reg_capital = VALUES(reg_capital),
                setup_date = VALUES(setup_date),
                province = VALUES(province),
                city = VALUES(city),
                introduction = VALUES(introduction),
                website = VALUES(website),
                email = VALUES(email),
                office = VALUES(office),
                employees = VALUES(employees),
                main_business = VALUES(main_business),
                business_scope = VALUES(business_scope),
                source = VALUES(source)
        """)

        total = 0
        batch_size = 200
        try:
            with self.Session() as session:
                for i in range(0, len(params), batch_size):
                    chunk = params[i:i + batch_size]
                    result = session.execute(sql, chunk)
                    total += result.rowcount or 0
                session.commit()
            return total
        except Exception as e:
            logger.error(f"UPSERT stock_company_info 失败: {e}")
            raise

    def batch_upsert_daily_basic(self, df: pd.DataFrame) -> int:
        """
        upsert stock_daily_basic。
        df 列需含 stock_id, trade_date，以及可选估值/换手/市值字段。
        """
        if df is None or df.empty:
            return 0

        def _sql_num(v):
            if v is None or (isinstance(v, float) and pd.isna(v)) or pd.isna(v):
                return 'NULL'
            try:
                return str(float(v))
            except (TypeError, ValueError):
                return 'NULL'

        def _sql_int(v):
            if v is None or (isinstance(v, float) and pd.isna(v)) or pd.isna(v):
                return 'NULL'
            try:
                return str(int(float(v)))
            except (TypeError, ValueError):
                return 'NULL'

        value_rows = []
        for _, row in df.iterrows():
            sid = str(row['stock_id']).strip()
            td = pd.to_datetime(row['trade_date']).strftime('%Y-%m-%d')
            value_rows.append(
                "("
                f"'{sid}', '{td}', "
                f"{_sql_num(row.get('close'))}, "
                f"{_sql_num(row.get('turnover_rate'))}, "
                f"{_sql_num(row.get('turnover_rate_f'))}, "
                f"{_sql_num(row.get('volume_ratio'))}, "
                f"{_sql_num(row.get('pe'))}, "
                f"{_sql_num(row.get('pe_ttm'))}, "
                f"{_sql_num(row.get('pb'))}, "
                f"{_sql_num(row.get('ps'))}, "
                f"{_sql_num(row.get('ps_ttm'))}, "
                f"{_sql_num(row.get('dv_ratio'))}, "
                f"{_sql_num(row.get('dv_ttm'))}, "
                f"{_sql_num(row.get('total_share'))}, "
                f"{_sql_num(row.get('float_share'))}, "
                f"{_sql_num(row.get('free_share'))}, "
                f"{_sql_num(row.get('total_mv'))}, "
                f"{_sql_num(row.get('circ_mv'))}, "
                f"{_sql_int(row.get('limit_status'))}, "
                f"'tushare')"
            )

        total = 0
        batch_size = 400
        try:
            with self.Session() as session:
                for i in range(0, len(value_rows), batch_size):
                    chunk = value_rows[i:i + batch_size]
                    sql = f"""
                    INSERT INTO stock_daily_basic (
                        stock_id, trade_date, close_price,
                        turnover_rate, turnover_rate_f, volume_ratio,
                        pe, pe_ttm, pb, ps, ps_ttm,
                        dv_ratio, dv_ttm,
                        total_share, float_share, free_share,
                        total_mv, circ_mv, limit_status, source
                    ) VALUES {','.join(chunk)}
                    ON DUPLICATE KEY UPDATE
                        close_price = VALUES(close_price),
                        turnover_rate = VALUES(turnover_rate),
                        turnover_rate_f = VALUES(turnover_rate_f),
                        volume_ratio = VALUES(volume_ratio),
                        pe = VALUES(pe),
                        pe_ttm = VALUES(pe_ttm),
                        pb = VALUES(pb),
                        ps = VALUES(ps),
                        ps_ttm = VALUES(ps_ttm),
                        dv_ratio = VALUES(dv_ratio),
                        dv_ttm = VALUES(dv_ttm),
                        total_share = VALUES(total_share),
                        float_share = VALUES(float_share),
                        free_share = VALUES(free_share),
                        total_mv = VALUES(total_mv),
                        circ_mv = VALUES(circ_mv),
                        limit_status = VALUES(limit_status),
                        source = VALUES(source)
                    """
                    result = session.execute(text(sql))
                    total += result.rowcount or 0
                session.commit()
            return total
        except Exception as e:
            logger.error(f"UPSERT daily_basic 失败: {e}")
            raise

    @staticmethod
    def _tushare_change_pct_from_close(tushare_data: pd.DataFrame) -> Tuple[pd.Series, pd.Series]:
        """用本周(期)收盘相对上一周期收盘计算涨跌额、涨跌幅(%)，与日线 change/pct_chg 口径一致。"""
        close = pd.to_numeric(tushare_data['close'], errors='coerce')
        prev = close.shift(1)
        ch = close - prev
        pct = (ch / prev * 100).where(prev.notna() & (prev != 0), 0.0)
        return ch.fillna(0.0), pct.fillna(0.0)

    @staticmethod
    def _tushare_effective_change_pct(tushare_data: pd.DataFrame) -> Tuple[pd.Series, pd.Series]:
        """
        优先使用接口返回的 change / pct_chg；若缺列、全 NaN 或全为 0（周/月线 pro_bar 常见），则按收盘价推算。
        """
        close = pd.to_numeric(tushare_data['close'], errors='coerce')

        def _usable_series(name: str) -> Optional[pd.Series]:
            if name not in tushare_data.columns:
                return None
            s = pd.to_numeric(tushare_data[name], errors='coerce')
            if not s.notna().any():
                return None
            if (s.fillna(0).abs() < 1e-12).all():
                return None
            return s

        ch_api = _usable_series('change')
        pct_api = _usable_series('pct_chg')

        ch_fb, pct_fb = DBManager._tushare_change_pct_from_close(tushare_data)

        if ch_api is not None:
            change_price = ch_api.fillna(0.0)
        else:
            change_price = ch_fb

        if pct_api is not None:
            change_percent = pct_api.fillna(0.0)
        else:
            change_percent = pct_fb

        return change_price, change_percent

    @staticmethod
    def convert_to_db_format_tushare(stockId:str,tushare_data: pd.DataFrame, period: str) -> pd.DataFrame:
        """
        将Tushare数据转换为数据库表字段格式
        """
        if tushare_data.empty:
            return pd.DataFrame()

        change_price, change_percent = DBManager._tushare_effective_change_pct(tushare_data)

        tor = tushare_data['turnover_rate'] if 'turnover_rate' in tushare_data.columns else 0.0

        return pd.DataFrame({
            'stock_id': stockId,
            'trade_date': tushare_data['trade_date'],
            'amount': tushare_data['amount'],
            'volume': tushare_data['vol'],  # 注意字段名差异
            'start_price': DBManager._price_series_to_float(tushare_data['open']),
            'end_price': DBManager._price_series_to_float(tushare_data['close']),
            'high_price': DBManager._price_series_to_float(tushare_data['high']),
            'low_price': DBManager._price_series_to_float(tushare_data['low']),
            'change_price': change_price,
            'change_percent': change_percent,
            'turnover_ratio': tor,
            'scope_type': period,
            'create_user': 'system'
        })