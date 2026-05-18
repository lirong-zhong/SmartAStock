#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
╔══════════════════════════════════════════════════════════════════════╗
║       A股智能选股系统 v3.0  ——  同花顺iFinD专业版                    ║
║  数据源：同花顺iFinD Python SDK (iFinDPy)                            ║
║  策略体系：成交量八阶律 × 缠论结构 × 机构视角 × 海龟ATR仓位法        ║
╚══════════════════════════════════════════════════════════════════════╝

【安装步骤】
  1. 从 https://quantapi.51ifind.com 下载 Windows SDK 并安装
  2. 在 SuperCommand.exe 中完成Python环境修复（会自动注册iFinDPy）
  3. pip install pandas numpy tqdm rich   （辅助库）
  4. 在本文件顶部填入你的账号密码，运行即可

【运行方式】
  python stock_screener_ths.py                    # 默认AI+机器人+航天赛道
  python stock_screener_ths.py --sectors 光模块   # 指定单一赛道
  python stock_screener_ths.py --account 2000000  # 账户200万
  python stock_screener_ths.py --top 15 --fast    # 输出15只，快速模式
"""

# ════════════════════════════════════════════════════════════════
#  ★ 在此填写你的同花顺iFinD账号和密码 ★
# ════════════════════════════════════════════════════════════════
THS_USERNAME = "your_username_here"   # ← 替换为你的账号
THS_PASSWORD = "your_password_here"   # ← 替换为你的密码
# ════════════════════════════════════════════════════════════════

import sys
import os
import json
import time
import pickle
import logging
import re
import argparse
import warnings
from datetime import datetime, timedelta
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Semaphore

import numpy as np
import pandas as pd

warnings.filterwarnings("ignore")

# ── 日志 ─────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("screener_ths.log", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger(__name__)


# ════════════════════════════════════════════════════════════════
#  全局配置
# ════════════════════════════════════════════════════════════════
class Config:
    PROFILE           = "default"
    # ── 目标赛道（同花顺板块名称，需与iFinD内板块名精确对应）────
    TARGET_SECTORS = [
        "光模块",       # AI算力基础设施
        "液冷散热",     # 算力散热
        "人形机器人",   # 机器人执行器
        "机器视觉",     # 3D视觉/工业检测
        "商业航天",     # 火箭结构件
        "低空经济",     # eVTOL/无人机
        "北斗导航",     # 卫星通信
        "第三代半导体", # 碳化硅/氮化镓
    ]

    # ── Layer 0：基础过滤 ─────────────────────────────────────────
    MIN_FLOAT_MV_YI   = 10        # 最小流通市值（亿元）
    MAX_FLOAT_MV_YI   = 5000      # 最大流通市值（亿元）
    MIN_AMT_WANYUAN   = 1000      # 最小日均成交额（万元）
    EXCLUDE_ST        = True      # 排除ST
    LIST_DAYS_MIN     = 60        # 上市天数最低要求

    # ── Layer 2：基本面硬阈值 ─────────────────────────────────────
    MIN_GROSS_MARGIN   = 0.05     # 毛利率 ≥ 5%
    MIN_NET_MARGIN     = 0.00     # 净利率 ≥ 0%
    MAX_DEBT_RATIO     = 0.72     # 资产负债率 ≤ 72%
    MIN_ROE            = 0.00     # ROE ≥ 0%
    MAX_PE             = 400      # PE ≤ 400（成长股给更大空间）
    MIN_PROFIT_YOY     = -0.60    # 净利润同比 ≥ -60%

    # ── 评分权重（合计100%）─────────────────────────────────────
    W_FUNDAMENTAL  = 0.35
    W_VOLUME       = 0.25
    W_TECHNICAL    = 0.25
    W_INSTITUTION  = 0.15

    # ── 技术参数 ─────────────────────────────────────────────────
    MA_PERIODS       = [5, 10, 20, 60]
    MACD_FAST, MACD_SLOW, MACD_SIGNAL = 12, 26, 9
    ATR_PERIOD       = 20
    RSI_PERIOD       = 14
    VOL_MA_PERIOD    = 20
    HIST_DAYS        = 90         # 历史数据天数（减少流量消耗）

    # ── 海龟仓位参数 ─────────────────────────────────────────────
    ACCOUNT_SIZE     = 1_000_000  # 账户规模（元）
    RISK_PER_TRADE   = 0.01       # 单笔风险 1%
    STOP_LOSS_ATR    = 2.0        # 止损距离（倍ATR）

    # ── 并发与缓存 ───────────────────────────────────────────────
    # iFinD单函数QPS限制=10，并发2线程+请求间隔可保证不超限
    MAX_WORKERS      = 2          # 并发线程数（保守设置避免QPS超限）
    CACHE_HOURS      = 6          # 缓存有效期
    TOP_N            = 12         # 最终输出数量
    OUTPUT_DIR       = Path("./output_ths")
    CACHE_DIR        = Path("./cache_ths")


# ════════════════════════════════════════════════════════════════
#  同花顺iFinD API 封装层
#  所有iFinD接口调用集中在此，便于维护和错误处理
# ════════════════════════════════════════════════════════════════
class THSClient:
    """
    同花顺iFinD Python接口封装。
    核心函数说明（来自官方文档）：
    ─────────────────────────────────────────────────────────────
    THS_iFinDLogin(user, pwd)           → 登录（返回0或-201为成功）
    THS_DR(model, params, fields)       → 专题报表（获取板块成分、财务快报等）
    THS_BD(codes, indicators, params)   → 基础数据（财务指标、行情数据）
    THS_HistoryQuotes(codes, inds, params, start, end) → 历史行情
    THS_RQ(codes, indicators, params)   → 实时行情（当日数据）
    THS_DP(model, params, fields)       → 数据池（批量多维数据）
    ─────────────────────────────────────────────────────────────
    """

    # 同花顺标准板块ID（常用，覆盖主要A股板块）
    SECTOR_BLOCK_IDS = {
        # 通过 iFinD终端→工具→数据接口→板块ID查询 获取
        "全部A股":   "001005010",
        "沪深A股":   "001005345",
        "上证A股":   "001005020",
        "深证A股":   "001005030",
        "北证A股":   "001005343",
        "创业板":    "001005045",
        "创业板(注册制)": "001005047",
        "科创板":    "001005046",
        "科创板(已上市)": "001006001",
        "全部科创板": "001006002",
        "沪深300":   "001005290",
        "上证50":    "001005260",
        "科创50":    "001005339",
        "计算机、通信和其他电子设备制造业": "001070030270",
        "专用设备制造业": "001070030230",
        "通用设备制造业": "001070030220",
        "汽车制造业": "001070030240",
        "铁路、船舶、航空航天和其他运输设备制造业": "001070030250",
        "电气机械和器材制造业": "001070030260",
        "仪器仪表制造业": "001070030280",
        "医药制造业": "001070030150",
        "互联网服务和基础设施": "001015008001056141",
        "应用软件": "001015008001057141",
        "系统软件": "001015008001057142",
        "通信设备Ⅳ": "001015008002058145",
        "电脑硬件、储存设备及电脑周边": "001015008002059148",
        "电子设备和仪器": "001015008002060148",
        "电子元件": "001015008002060149",
        "半导体材料与设备": "001015008003063155",
        "半导体产品": "001015008003063156",
    }

    # 业务侧友好赛道名 -> iFinD 可查询板块/行业
    # 这些映射优先保证“能跑通”，后续拿到更精确的概念板块 ID 后可再替换。
    SECTOR_ALIASES = {
        "光模块": ["通信设备Ⅳ", "电子元件", "计算机、通信和其他电子设备制造业"],
        "液冷散热": ["专用设备制造业", "电气机械和器材制造业"],
        "人形机器人": ["专用设备制造业", "通用设备制造业"],
        "机器视觉": ["仪器仪表制造业", "专用设备制造业"],
        "商业航天": ["铁路、船舶、航空航天和其他运输设备制造业"],
        "低空经济": ["铁路、船舶、航空航天和其他运输设备制造业"],
        "北斗导航": ["通信设备Ⅳ", "计算机、通信和其他电子设备制造业"],
        "卫星导航": ["通信设备Ⅳ", "计算机、通信和其他电子设备制造业"],
        "卫星通信": ["通信设备Ⅳ", "计算机、通信和其他电子设备制造业"],
        "第三代半导体": ["半导体材料与设备", "半导体产品"],
        "算力": ["系统软件", "电脑硬件、储存设备及电脑周边"],
        "AI应用": ["应用软件", "互联网服务和基础设施"],
        "新能源车": ["汽车制造业"],
        "新能源汽车": ["汽车制造业"],
        "储能": ["电气机械和器材制造业"],
        "创新药": ["医药制造业"],
        "医疗器械": ["专用设备制造业", "医药制造业"],
        "军工电子": ["电子设备和仪器", "通信设备Ⅳ"],
        "消费电子": ["计算机、通信和其他电子设备制造业", "电子元件"],
        "半导体": ["半导体材料与设备", "半导体产品"],
        "芯片": ["半导体产品", "半导体材料与设备"],
        "工业自动化": ["专用设备制造业", "仪器仪表制造业"],
        "智能电网": ["电气机械和器材制造业"],
        "液冷服务器": ["专用设备制造业", "电气机械和器材制造业"],
    }

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.ths = None
        self._sem = Semaphore(cfg.MAX_WORKERS)
        self._hist_sem = Semaphore(1)
        self._block_dict = None
        cfg.CACHE_DIR.mkdir(exist_ok=True)
        cfg.OUTPUT_DIR.mkdir(exist_ok=True)

    def _load_block_dict(self):
        if self._block_dict is not None:
            return self._block_dict

        xlsx_path = Path(__file__).resolve().parent / "bankuanid.xlsx"
        if not xlsx_path.exists():
            self._block_dict = pd.DataFrame()
            return self._block_dict

        try:
            df = pd.read_excel(xlsx_path)
            df = df.rename(columns={
                "p03321_f001": "name",
                "p03321_f002": "level",
                "p03321_f003": "block_id",
                "p03321_f004": "parent_id",
            })
            df = df.dropna(subset=["name", "block_id"]).copy()
            df["name"] = df["name"].astype(str).str.strip()
            df["block_id"] = df["block_id"].astype(str).str.strip()
            self._block_dict = df
        except Exception as e:
            log.warning(f"读取板块字典失败: {e}")
            self._block_dict = pd.DataFrame()

        return self._block_dict

    def _search_block_candidates(self, keyword: str) -> list:
        df = self._load_block_dict()
        if df.empty or not keyword:
            return []

        key = str(keyword).strip()
        exact = df[df["name"] == key][["name", "block_id"]].drop_duplicates()
        if not exact.empty:
            return exact.to_dict("records")

        mask = df["name"].str.contains(re.escape(key), na=False, regex=True)
        rows = df.loc[mask, ["name", "block_id"]].drop_duplicates()
        return rows.to_dict("records")

    def _result_errorcode(self, result) -> int:
        if hasattr(result, "errorcode"):
            return getattr(result, "errorcode")
        if isinstance(result, dict):
            for key in ("errorcode", "errorCode", "ErrorCode", "errcode"):
                if key in result:
                    try:
                        return int(result[key])
                    except Exception:
                        return result[key]
        return 0 if result is not None else -1

    def _result_errmsg(self, result) -> str:
        if hasattr(result, "errmsg"):
            return str(getattr(result, "errmsg", "") or "")
        if isinstance(result, dict):
            for key in ("errmsg", "errorMsg", "ErrorMsg", "msg", "message"):
                if key in result:
                    return str(result[key] or "")
        return ""

    def _result_to_dataframe(self, result) -> pd.DataFrame:
        raw = getattr(result, "data", result)
        if isinstance(raw, pd.DataFrame):
            return raw.copy()

        if isinstance(result, dict):
            trans = getattr(self.ths, "THS_Trans2DataFrame", None)
            if callable(trans):
                try:
                    df = trans(result)
                    if isinstance(df, pd.DataFrame):
                        return df.copy()
                except Exception:
                    pass

        if hasattr(raw, "reset_index") and not isinstance(raw, (dict, list, tuple, str, bytes)):
            try:
                return raw.reset_index()
            except Exception:
                pass

        try:
            return pd.DataFrame(raw)
        except Exception:
            return pd.DataFrame()

    @staticmethod
    def _candidate_report_dates(trade_date: str, count: int = 6) -> list:
        try:
            dt = datetime.strptime(trade_date[:10], "%Y-%m-%d")
        except Exception:
            dt = datetime.now()

        quarter_ends = []
        for year in range(dt.year, dt.year - 3, -1):
            quarter_ends.extend([
                f"{year}1231",
                f"{year}0930",
                f"{year}0630",
                f"{year}0331",
            ])

        cutoff = dt.strftime("%Y%m%d")
        ordered = [d for d in quarter_ends if d <= cutoff]
        seen = []
        for d in ordered:
            if d not in seen:
                seen.append(d)
        return seen[:count]

    def login(self) -> bool:
        """登录同花顺iFinD接口。"""
        try:
            from iFinDPy import THS_iFinDLogin
            import iFinDPy as ths
            self.ths = ths

            log.info(f"正在登录同花顺iFinD... 账号: {THS_USERNAME}")
            code = THS_iFinDLogin(THS_USERNAME, THS_PASSWORD)

            # 返回0或-201均表示成功（-201=已登录）
            if code in (0, -201):
                log.info("✓ iFinD登录成功")
                return True
            else:
                log.error(f"✗ iFinD登录失败，错误码: {code}")
                log.error("  常见错误码：-100=账号密码错误  -340=网络不通  -302=账号过期")
                return False
        except ImportError:
            log.error("✗ iFinDPy 未安装！请按以下步骤操作：")
            log.error("  1. 从 https://quantapi.51ifind.com 下载 Windows SDK")
            log.error("  2. 解压后运行 Tool/SuperCommand.exe，用iFinD账号登录")
            log.error("  3. 菜单→工具→环境设置→选择Python→修复")
            log.error("  4. 重启电脑后再运行本程序")
            return False

    def logout(self):
        if self.ths:
            try:
                self.ths.THS_iFinDLogout()
                log.info("已退出iFinD")
            except Exception:
                pass

    # ── 缓存装饰器逻辑 ────────────────────────────────────────────
    def _cache_get(self, key: str):
        path = self.cfg.CACHE_DIR / f"{key}.pkl"
        if not path.exists():
            return None
        age = datetime.now() - datetime.fromtimestamp(path.stat().st_mtime)
        if age > timedelta(hours=self.cfg.CACHE_HOURS):
            return None
        try:
            with open(path, "rb") as f:
                return pickle.load(f)
        except Exception:
            return None

    def _cache_set(self, key: str, data):
        path = self.cfg.CACHE_DIR / f"{key}.pkl"
        with open(path, "wb") as f:
            pickle.dump(data, f)

    # ════════════════════════════════════════════════════════════
    #  核心数据接口
    # ════════════════════════════════════════════════════════════

    def get_all_a_stocks(self, trade_date: str = None) -> pd.DataFrame:
        """
        获取全部A股股票列表（代码+名称）。
        使用专题报表 THS_DR 的板块成分功能。
        trade_date: 交易日期，格式YYYY-MM-DD，默认最新
        """
        date_str = trade_date or datetime.now().strftime("%Y-%m-%d")
        cache_key = f"all_stocks_{date_str[:10]}"
        cached = self._cache_get(cache_key)
        if cached is not None:
            return cached

        try:
            # 专题报表：获取全部A股成分
            # p03291: 板块成分报表  blockname=001005010: 全部A股
            result = self.ths.THS_DR(
                "p03291",
                f"date={date_str.replace('-','')};blockname=001005010;iv_type=allcontract",
                "p03291_f001:Y,p03291_f002:Y,p03291_f003:Y"
            )
            if result.errorcode != 0:
                log.error(f"获取全量股票失败: {result.errmsg}")
                return pd.DataFrame()

            df = result.data.rename(columns={
                "p03291_f001": "date",
                "p03291_f002": "code",
                "p03291_f003": "name",
            })[["code", "name"]].drop_duplicates()

            log.info(f"✓ 全量A股: {len(df)} 只")
            self._cache_set(cache_key, df)
            return df

        except Exception as e:
            log.error(f"获取全量股票异常: {e}")
            return pd.DataFrame()

    def get_sector_stocks(self, sector_name: str,
                          trade_date: str = None) -> list:
        """
        获取指定板块/概念的成分股代码列表。
        sector_name: 板块名称（如"光模块"、"人形机器人"）
        """
        date_str = trade_date or datetime.now().strftime("%Y-%m-%d")
        cache_key = f"sector_{sector_name}_{date_str[:10]}"
        cached = self._cache_get(cache_key)
        if cached is not None:
            return cached

        aliases = self.SECTOR_ALIASES.get(sector_name)
        if aliases:
            merged_codes = set()
            for alias in aliases:
                merged_codes.update(self.get_sector_stocks(alias, trade_date=trade_date))
            codes = sorted(merged_codes)
            log.info(f"  赛道「{sector_name}」映射 {aliases} -> {len(codes)} 只")
            self._cache_set(cache_key, codes)
            return codes

        try:
            block_id = None
            if sector_name.isdigit():
                block_id = sector_name
            else:
                block_id = self.SECTOR_BLOCK_IDS.get(sector_name)

            if not block_id:
                candidates = self._search_block_candidates(sector_name)
                if candidates:
                    merged_codes = set()
                    picked = []
                    for item in candidates[:8]:
                        cid = item["block_id"]
                        cname = item["name"]
                        result = self.ths.THS_DR(
                            "p03291",
                            f"date={date_str.replace('-','')};blockname={cid};iv_type=allcontract",
                            "p03291_f002:Y,p03291_f003:Y"
                        )
                        if result.errorcode == 0:
                            codes = result.data.get("p03291_f002", pd.Series()).tolist()
                            if codes:
                                picked.append(f"{cname}/{cid}")
                                merged_codes.update(codes)
                    if merged_codes:
                        codes = sorted(merged_codes)
                        log.info(f"  板块字典匹配「{sector_name}」 -> {picked} -> {len(codes)} 只")
                        self._cache_set(cache_key, codes)
                        return codes

            if block_id:
                result = self.ths.THS_DR(
                    "p03291",
                    f"date={date_str.replace('-','')};blockname={block_id};iv_type=allcontract",
                    "p03291_f002:Y,p03291_f003:Y"
                )
                if result.errorcode != 0:
                    log.debug(f"板块ID「{block_id} / {sector_name}」查询失败: {result.errmsg}")
                    return []

                codes = result.data.get("p03291_f002", pd.Series()).tolist()
                log.info(f"  板块「{sector_name} / {block_id}」: {len(codes)} 只")
                self._cache_set(cache_key, codes)
                return codes

            # 方法：通过概念板块名称查询成分股
            # THS_DP: 数据池，block模型，按板块名查成分
            result = self.ths.THS_DP(
                "block",
                f"{date_str};{sector_name}",   # 日期;板块名称
                "date:Y,thscode:Y,security_name:Y"
            )
            if result.errorcode != 0:
                log.debug(f"板块「{sector_name}」查询失败: {result.errmsg}")
                return []

            codes = result.data.get("THSCODE", pd.Series()).tolist()
            log.info(f"  板块「{sector_name}」: {len(codes)} 只")
            self._cache_set(cache_key, codes)
            return codes

        except Exception as e:
            log.debug(f"板块查询异常 {sector_name}: {e}")
            return []

    def get_realtime_quotes(self, codes: list) -> pd.DataFrame:
        """
        获取实时行情数据（当日）。
        包含：价格、涨跌幅、成交额、流通市值、换手率、PE、PB等。
        使用 THS_RQ（实时行情）接口。
        """
        if not codes:
            return pd.DataFrame()

        cache_key = f"rq_{datetime.now().strftime('%Y%m%d')}_{hash(tuple(sorted(codes[:20])))}"
        cached = self._cache_get(cache_key)
        if cached is not None:
            return cached

        # THS_RQ 按官方手册与 SuperCommand 导出字段，使用实时字段名而非 ths_*_stock
        rq_indicators = (
            "latest;"
            "changeRatio;"
            "amount;"
            "volume;"
            "turnoverRatio;"
            "pb;"
            "pe_ttm;"
            "mv"
        )
        bd_indicators = (
            "ths_close_price_stock;"
            "ths_pct_chg_stock;"
            "ths_trans_money_stock;"
            "ths_float_market_value_stock;"
            "ths_turnover_stock;"
            "ths_pb_stock;"
            "ths_pe_ttm_stock;"
            "ths_market_value_stock"
        )
        bd_params = "100;100;100;100;100;100;100;100"

        # iFinD每次最多查询500只，分批处理
        batch_size = 200
        all_dfs = []
        failed_batches = 0

        for i in range(0, len(codes), batch_size):
            batch = codes[i:i + batch_size]
            codes_str = ",".join(batch)
            try:
                result = self.ths.THS_RQ(
                    codes_str,
                    rq_indicators,
                    ""
                )
                if result.errorcode == 0:
                    df = result.data.reset_index()
                    df = df.rename(columns={
                        "thscode": "code",
                        "THSCODE": "code",
                        "latest": "close",
                        "changeRatio": "pct_chg",
                        "amount": "amount",
                        "volume": "volume",
                        "turnoverRatio": "turnover",
                        "pb": "pb",
                        "pe_ttm": "pe_ttm",
                        "mv": "float_mv",
                    })
                    all_dfs.append(df)
                else:
                    log.warning(
                        f"实时行情批次失败[{i}:{i + len(batch)}] "
                        f"errorcode={result.errorcode} errmsg={getattr(result, 'errmsg', '')}，"
                        f"尝试回退 THS_BD"
                    )
                    bd_result = self.ths.THS_BD(codes_str, bd_indicators, bd_params)
                    if bd_result.errorcode == 0:
                        df = bd_result.data.reset_index()
                        df = df.rename(columns={"THSCODE": "code"})
                        all_dfs.append(df)
                    else:
                        failed_batches += 1
                        log.warning(
                            f"THS_BD 回退失败[{i}:{i + len(batch)}] "
                            f"errorcode={bd_result.errorcode} errmsg={getattr(bd_result, 'errmsg', '')}"
                        )
                time.sleep(0.1)
            except Exception as e:
                failed_batches += 1
                log.warning(f"实时行情批次异常[{i}:{i + len(batch)}]: {e}")

        if not all_dfs:
            log.error(f"实时行情全部批次失败，共 {failed_batches} 批")
            return pd.DataFrame()

        df_all = pd.concat(all_dfs, ignore_index=True)

        # 标准化列名
        col_map = {
            "ths_close_price_stock":          "close",
            "ths_pct_chg_stock":              "pct_chg",
            "ths_trans_money_stock":          "amount",       # 元
            "ths_float_market_value_stock":   "float_mv",     # 元
            "ths_turnover_stock":             "turnover",
            "ths_pe_ttm_stock":               "pe_ttm",
            "ths_pb_stock":                   "pb",
            "ths_market_value_stock":         "total_mv",
            "latest":                         "close",
            "changeRatio":                    "pct_chg",
            "turnoverRatio":                  "turnover",
            "mv":                             "float_mv",
        }
        df_all = df_all.rename(columns=col_map)
        if "total_mv" not in df_all.columns and "float_mv" in df_all.columns:
            df_all["total_mv"] = df_all["float_mv"]
        for col in col_map.values():
            if col in df_all.columns:
                df_all[col] = pd.to_numeric(df_all[col], errors="coerce")

        self._cache_set(cache_key, df_all)
        return df_all

    def get_daily_history(self, code: str, days: int = 90) -> pd.DataFrame:
        """
        获取个股日线历史数据（前复权OHLCV）。
        使用 THS_HistoryQuotes 接口。
        iFinD单函数QPS=10，并发调用时需控制请求频率。
        """
        end_date   = datetime.now().strftime("%Y-%m-%d")
        start_date = (datetime.now() - timedelta(days=int(days * 1.5))).strftime("%Y-%m-%d")
        cache_key  = f"hist_{code}_{end_date}"

        cached = self._cache_get(cache_key)
        if cached is not None:
            return cached

        # 最多重试3次，每次间隔递增
        for attempt in range(3):
            try:
                with self._hist_sem:
                    result = self.ths.THS_HistoryQuotes(
                        code,
                        "open;high;low;close;volume;amount;turnoverRatio",
                        "CPS:1,baseDate:1900-01-01,Currency:YSHB,Interval:D",
                        start_date,
                        end_date
                    )
                errorcode = self._result_errorcode(result)
                if errorcode != 0:
                    log.warning(f"历史数据 {code} errorcode={errorcode} "
                                f"errmsg={self._result_errmsg(result)} 第{attempt+1}次")
                    time.sleep(max(0.25, 0.5 * (attempt + 1)))
                    continue

                df = self._result_to_dataframe(result)
                if df.empty:
                    log.warning(f"历史数据 {code} 返回为空 第{attempt+1}次")
                    time.sleep(max(0.25, 0.5 * (attempt + 1)))
                    continue

                if "date" not in df.columns and "time" not in df.columns:
                    df = df.reset_index(drop=False)

                df = df.rename(columns={
                    "time": "date", "TIME": "date", "index": "date",
                    "thscode": "code", "THSCODE": "code",
                    "open": "open", "high": "high", "low": "low",
                    "close": "close", "volume": "volume", "amount": "amount",
                    "turnoverRatio": "turnover", "TURNOVERRATIO": "turnover"
                })
                if "date" not in df.columns:
                    log.warning(f"历史数据 {code} 缺少日期列，现有列: {list(df.columns)}")
                    time.sleep(max(0.25, 0.5 * (attempt + 1)))
                    continue

                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df = df.sort_values("date").tail(days).reset_index(drop=True)

                for col in ["open", "high", "low", "close", "volume", "amount", "turnover"]:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")

                df = df.dropna(subset=["date", "close"])
                if df.empty:
                    log.warning(f"历史数据 {code} 解析后为空")
                    return pd.DataFrame()

                self._cache_set(cache_key, df)
                # 请求间隔：避免QPS超限（单函数限制10次/秒，2线程需各自留出间隔）
                time.sleep(0.15)
                return df

            except Exception as e:
                log.warning(f"历史数据 {code} 异常(第{attempt+1}次): {e}")
                time.sleep(0.5 * (attempt + 1))

        return pd.DataFrame()

    def get_financial_indicators(self, codes: list,
                                  trade_date: str = None) -> pd.DataFrame:
        """
        批量获取财务指标。
        官方THS_BD格式：THS_BD(codes, 'ind1;ind2', 'param1;param2')
        每个指标只对应一个参数，分号分隔。
        """
        date_str = (trade_date or datetime.now().strftime("%Y-%m-%d"))[:10]
        cache_key = f"fin_batch_{date_str}_{len(codes)}"
        cached = self._cache_get(cache_key)
        if cached is not None:
            return cached

        # 这些字段已经在 SuperCommand 导出中验证可用，优先直接取最新值。
        indicators = (
            "ths_gross_selling_rate_stock;"
            "ths_net_sales_rate_stock;"
            "ths_roe_avg_by_ths_stock;"
            "ths_asset_liab_ratio_stock;"
            "ths_np_stock;"
            "ths_revenue_stock;"
            "ths_history_reportdate_pit_stock"
        )

        col_map = {
            "THSCODE":                     "code",
            "thscode":                     "code",
            "ths_gross_selling_rate_stock":"gross_margin",
            "ths_net_sales_rate_stock":    "net_margin",
            "ths_roe_avg_by_ths_stock":    "roe",
            "ths_asset_liab_ratio_stock":  "debt_ratio",
            "ths_np_stock":                "np_value",
            "ths_revenue_stock":           "revenue_value",
            "ths_history_reportdate_pit_stock": "report_date",
        }

        batch_size = 100
        all_dfs = []
        uniq_params = ["", ";".join(["20251231"] * 7), ";".join([date_str.replace("-", "")] * 7)]

        for i in range(0, len(codes), batch_size):
            batch = codes[i:i + batch_size]
            batch_codes = ",".join(batch)
            batch_df = pd.DataFrame()
            last_err = ""
            for p_idx, params in enumerate(uniq_params, start=1):
                try:
                    result = self.ths.THS_BD(batch_codes, indicators, params)
                    errorcode = self._result_errorcode(result)
                    if errorcode != 0:
                        last_err = f"errorcode={errorcode} errmsg={self._result_errmsg(result)}"
                        continue

                    df = self._result_to_dataframe(result)
                    if df.empty:
                        last_err = "empty dataframe"
                        continue

                    df = df.rename(columns=col_map)
                    if "code" not in df.columns:
                        last_err = f"missing code column: {list(df.columns)}"
                        continue
                    for col in ["gross_margin", "net_margin", "roe", "debt_ratio", "np_value", "revenue_value"]:
                        if col in df.columns:
                            df[col] = pd.to_numeric(df[col], errors="coerce")

                    batch_df = df
                    log.info(f"  财务数据批次{i//batch_size+1}: {len(df)} 只（参数模板{p_idx}命中）")
                    break
                except Exception as e:
                    last_err = str(e)

            if not batch_df.empty:
                all_dfs.append(batch_df)
            else:
                log.warning(f"  财务数据批次{i//batch_size+1} 全部模板失败: {last_err}")
            time.sleep(0.2)

        if not all_dfs:
            log.warning("财务数据全部批次失败，将跳过财务过滤")
            return pd.DataFrame()

        df_all = pd.concat(all_dfs, ignore_index=True)
        log.info(f"  财务数据合计: {len(df_all)} 只，列: {list(df_all.columns)}")
        self._cache_set(cache_key, df_all)
        return df_all

    def get_quarterly_profit_series(self, code: str) -> list:
        """
        获取单只股票最近4季度净利润增速（用于判断加速/减速）。
        使用 THS_DR 专题报表获取分季度数据。
        """
        cache_key = f"qprofit_{code}_{datetime.now().strftime('%Y%m%d')}"
        cached = self._cache_get(cache_key)
        if cached is not None:
            return cached

        try:
            result = self.ths.THS_DR(
                "p00804",   # 财务报告-净利润同比增长率报表
                f"reportType=0;seccode={code}",
                "p00804_f001:Y,p00804_f002:Y"
            )
            if result.errorcode != 0:
                return []
            vals = result.data.iloc[:, -1].dropna().tolist()[:4]
            vals = [float(v) / 100 if abs(float(v)) > 1 else float(v)
                    for v in vals]
            self._cache_set(cache_key, vals)
            return vals
        except Exception:
            return []

    def get_institution_holding_ratio(self, code: str) -> float:
        """
        获取最新机构持股比例（基金+QFII+社保等合计）。
        使用 THS_BD 的机构持股比例指标。
        """
        cache_key = f"inst_{code}_{datetime.now().strftime('%Y%m%d')}"
        cached = self._cache_get(cache_key)
        if cached is not None:
            return cached

        try:
            result = self.ths.THS_BD(
                [code],
                "ths_inst_hold_pct_stock",   # 机构持股比例
                "100"
            )
            if result.errorcode == 0:
                val = result.data.iloc[0, 0]
                ratio = float(val) / 100 if float(val) > 1 else float(val)
                self._cache_set(cache_key, ratio)
                return ratio
            return 0.0
        except Exception:
            return 0.0


# ════════════════════════════════════════════════════════════════
#  技术指标计算引擎（纯NumPy/Pandas，不依赖ta-lib）
# ════════════════════════════════════════════════════════════════
class TechEngine:

    @staticmethod
    def sma(s: pd.Series, n: int) -> pd.Series:
        return s.rolling(n).mean()

    @staticmethod
    def ema(s: pd.Series, n: int) -> pd.Series:
        return s.ewm(span=n, adjust=False).mean()

    @staticmethod
    def macd(close: pd.Series, fast=12, slow=26, sig=9):
        dif = TechEngine.ema(close, fast) - TechEngine.ema(close, slow)
        dea = TechEngine.ema(dif, sig)
        return dif, dea, (dif - dea) * 2

    @staticmethod
    def rsi(close: pd.Series, n=14) -> pd.Series:
        d = close.diff()
        up = d.clip(lower=0).rolling(n).mean()
        dn = (-d.clip(upper=0)).rolling(n).mean()
        return 100 - 100 / (1 + up / dn.replace(0, np.nan))

    @staticmethod
    def atr(high, low, close, n=20) -> pd.Series:
        tr = pd.concat([
            high - low,
            (high - close.shift()).abs(),
            (low  - close.shift()).abs()
        ], axis=1).max(axis=1)
        return tr.rolling(n).mean()

    @staticmethod
    def obv(close: pd.Series, volume: pd.Series) -> pd.Series:
        return (np.sign(close.diff()).fillna(0) * volume).cumsum()

    @staticmethod
    def vol_phase(close: pd.Series, volume: pd.Series, n=20) -> int:
        """
        成交量八阶律分类器。
        1=量增价平  2=量增价升★  3=量平价升★★  4=量减价升
        5=量减价平  6=量减价跌   7=量平价跌      8=量增价跌
        """
        if len(close) < n + 5:
            return 0
        vm  = volume.rolling(n).mean()
        w   = 5
        pc  = close.iloc[-1] / close.iloc[-w] - 1
        vr  = volume.iloc[-w:].mean() / (vm.iloc[-w - 1] + 1e-9)
        pu  = pc >  0.010;  pd_ = pc < -0.010
        vu  = vr >  1.15;   vd  = vr <  0.85
        if vu and not pu and not pd_: return 1
        if vu and pu:                 return 2
        if not vu and not vd and pu:  return 3
        if vd and pu:                 return 4
        if vd and not pu and not pd_: return 5
        if vd and pd_:                return 6
        if not vu and not vd and pd_: return 7
        if vu and pd_:                return 8
        return 0

    @staticmethod
    def detect_divergence(close: pd.Series, hist: pd.Series, w=20) -> dict:
        """检测MACD背驰（缠论核心信号）。"""
        if len(close) < w * 2:
            return {"top": False, "bottom": False}
        rc = close.iloc[-w:];  rh = hist.iloc[-w:]
        half = w // 2
        top = (rc.iloc[-1] >= rc.max() * 0.98 and
               rh.iloc[half:].max() < rh.iloc[:half].max() * 0.85)
        bot = (rc.iloc[-1] <= rc.min() * 1.02 and
               rh.iloc[half:].min() > rh.iloc[:half].min() * 0.85)
        return {"top": top, "bottom": bot}


# ════════════════════════════════════════════════════════════════
#  评分引擎（五维评分，每维 0~100 分）
# ════════════════════════════════════════════════════════════════
class Scorer:

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.te  = TechEngine()

    # ── 1. 基本面评分 ─────────────────────────────────────────────
    def fundamental(self, row: dict, profit_series: list) -> dict:
        """
        基于iFinD财务指标批量数据对单只股票打分。
        row: 财务数据行（来自get_financial_indicators结果）
        profit_series: 最近4季净利润同比增速列表（新→旧）
        """
        s = {}

        # ① 净利润增速加速度（30分）
        yoy = row.get("profit_yoy", 0) or 0
        if len(profit_series) >= 2:
            latest, prev = profit_series[0], profit_series[1]
            if latest > 0:
                if latest > prev:       # 正增长且加速
                    s["growth"] = min(70 + (latest - prev) * 30, 100)
                else:                   # 正增长但减速
                    s["growth"] = 50
            elif latest > -0.15:        # 微亏或小幅下滑
                s["growth"] = 30
            else:
                s["growth"] = 5
        elif yoy > 0.5:   s["growth"] = 85
        elif yoy > 0.2:   s["growth"] = 70
        elif yoy > 0:     s["growth"] = 55
        elif yoy > -0.15: s["growth"] = 30
        else:             s["growth"] = 5

        # ② 毛利率（20分）
        gm = row.get("gross_margin", 0) or 0
        gm = gm / 100 if gm > 1 else gm
        if gm >= 0.50:   s["gm"] = 100
        elif gm >= 0.35: s["gm"] = 85
        elif gm >= 0.25: s["gm"] = 68
        elif gm >= 0.15: s["gm"] = 48
        elif gm >= 0.10: s["gm"] = 28
        else:            s["gm"] = 5

        # ③ ROE（15分）
        roe = row.get("roe", 0) or 0
        roe = roe / 100 if roe > 1 else roe
        s["roe"] = min(max(roe / 0.30 * 100, 0), 100)

        # ④ 资产负债率（10分）
        dr = row.get("debt_ratio", 0.5) or 0.5
        dr = dr / 100 if dr > 1 else dr
        if dr <= 0.30:   s["debt"] = 100
        elif dr <= 0.50: s["debt"] = 75
        elif dr <= 0.65: s["debt"] = 50
        elif dr <= 0.72: s["debt"] = 25
        else:            s["debt"] = 0

        # ⑤ 营收增速（10分）
        rv = row.get("revenue_yoy", 0) or 0
        s["rev"] = min(max(rv * 150 + 50, 0), 100)

        # ⑥ PE合理性（5分）
        pe = row.get("pe_ttm", 999) or 999
        if 8 < pe <= 25:    s["pe"] = 100
        elif 25 < pe <= 50: s["pe"] = 75
        elif 50 < pe <= 80: s["pe"] = 50
        elif pe <= 8:       s["pe"] = 40
        else:               s["pe"] = 15

        # 加权汇总（权重：30+20+15+10+10+5 = 90，剩10分给后续加成）
        total = (s["growth"] * 0.30 + s["gm"] * 0.20 +
                 s["roe"] * 0.15 + s["debt"] * 0.10 +
                 s["rev"] * 0.10 + s["pe"] * 0.05)
        # 营收和利润双增速加成
        if yoy > 0 and (row.get("revenue_yoy", 0) or 0) > 0:
            total = min(total + 8, 100)

        return {"total": round(total, 1), "detail": s}

    # ── 2. 成交量评分 ────────────────────────────────────────────
    def volume(self, df: pd.DataFrame) -> dict:
        if df.empty or len(df) < 15:
            return {"total": 45, "phase": 0, "detail": {}}

        close, vol = df["close"], df["volume"]
        n = min(self.cfg.VOL_MA_PERIOD, len(df) - 5)

        phase = TechEngine.vol_phase(close, vol, n)
        # 阶段基础分（①②③为最优买入区间）
        phase_base = {1:72, 2:95, 3:88, 4:62, 5:28, 6:8, 7:13, 8:52, 0:50}
        base = phase_base.get(phase, 50)

        # OBV趋势加分
        obv = TechEngine.obv(close, vol)
        obv_ref = abs(obv.iloc[-20]) + 1e-9
        obv_bonus = min(max((obv.iloc[-1] - obv.iloc[-20]) / obv_ref * 18, -12), 12)

        # 散兵坑形态加分（上升途中无量短暂急跌后恢复）
        foxhole = 0
        if len(close) >= 15:
            mx = close.iloc[-15:].max()
            mn = close.iloc[-15:].min()
            dd = (mx - mn) / (mx + 1e-9)
            rc = (close.iloc[-1] - mn) / (mx - mn + 1e-9)
            vol_dd = vol.iloc[-15:].min() / (vol.rolling(n).mean().iloc[-1] + 1e-9)
            if 0.03 < dd < 0.09 and rc > 0.70 and vol_dd < 0.6:
                foxhole = 8

        # 涨跌量一致性
        up = df[close.diff() > 0]["volume"]
        dn = df[close.diff() < 0]["volume"]
        vm_mean = vol.rolling(n).mean().mean()
        consistency = 8 if (len(up) > 0 and len(dn) > 0 and
                            up.mean() > vm_mean * 1.1 and
                            dn.mean() < vm_mean * 0.9) else 0

        total = min(base + obv_bonus + foxhole + consistency, 100)
        return {
            "total": round(total, 1),
            "phase": phase,
            "detail": {
                "base": base,
                "obv_bonus": round(obv_bonus, 1),
                "foxhole": foxhole,
                "consistency": consistency,
            }
        }

    # ── 3. 技术面评分 ────────────────────────────────────────────
    def technical(self, df: pd.DataFrame) -> dict:
        if df.empty or len(df) < 20:
            return {"total": 40, "detail": {"atr": 0, "price": 0,
                    "ma": 0, "macd": 0, "rsi": 0, "above_ma60": 0,
                    "top_divergence": False, "bot_divergence": False}}

        close = df["close"]
        hi, lo = df["high"], df["low"]
        n = len(close)
        detail = {}

        # 均线多头排列（30分）—— 用实际可用均线
        available_periods = [p for p in self.cfg.MA_PERIODS if n >= p]
        if len(available_periods) >= 2:
            mas = [TechEngine.sma(close, p).iloc[-1] for p in available_periods]
            aligned = sum(1 for i in range(len(mas) - 1) if mas[i] > mas[i + 1])
            detail["ma"] = round(aligned / max(len(mas) - 1, 1) * 30, 1)
        else:
            detail["ma"] = 15

        # MACD + 背驰（35分）—— 至少35根才可靠
        if n >= 35:
            dif, dea, hist = TechEngine.macd(close)
            # 背驰检测需要60根以上才可靠，不足时跳过
            div = TechEngine.detect_divergence(close, hist) if n >= 60 \
                  else {"top": False, "bottom": False}
            mc = 0
            if dif.iloc[-1] > 0 and dea.iloc[-1] > 0: mc += 12
            if dif.iloc[-1] > dea.iloc[-1]:            mc += 10
            if hist.iloc[-1] > hist.iloc[-2]:          mc += 5
            if div["bottom"]:                           mc += 18
            if div["top"]:                              mc -= 35
            detail["macd"] = max(mc, 0)
            detail["top_divergence"] = div["top"]
            detail["bot_divergence"] = div["bottom"]
        else:
            detail["macd"] = 10
            detail["top_divergence"] = False
            detail["bot_divergence"] = False

        # RSI健康区间（20分）
        rsi_period = min(self.cfg.RSI_PERIOD, n - 1)
        if rsi_period >= 5:
            rsi = TechEngine.rsi(close, rsi_period).iloc[-1]
            lo_r, hi_r = 40, 70
            if lo_r <= rsi <= hi_r:   detail["rsi"] = 20
            elif 30 <= rsi < lo_r:    detail["rsi"] = 13
            elif rsi < 30:            detail["rsi"] = 8
            elif hi_r < rsi <= 80:    detail["rsi"] = max(0, 20 - (rsi - hi_r))
            else:                     detail["rsi"] = 0
        else:
            detail["rsi"] = 10

        # 位于均线上方（15分）—— 优先60日，不足则用20日
        if n >= 60:
            ma_long = TechEngine.sma(close, 60).iloc[-1]
            detail["above_ma60"] = 15 if close.iloc[-1] > ma_long else 0
        elif n >= 20:
            ma_long = TechEngine.sma(close, 20).iloc[-1]
            detail["above_ma60"] = 8 if close.iloc[-1] > ma_long else 0
        else:
            detail["above_ma60"] = 0

        # ATR（仓位计算用）
        atr_period = min(self.cfg.ATR_PERIOD, n - 1)
        if atr_period >= 5:
            atr_s = TechEngine.atr(hi, lo, close, atr_period)
            detail["atr"] = round(atr_s.iloc[-1], 2)
        else:
            detail["atr"] = 0
        detail["price"] = round(close.iloc[-1], 2)

        total = min(detail["ma"] + detail["macd"] + detail["rsi"] + detail["above_ma60"], 100)
        return {"total": round(total, 1), "detail": detail}

    # ── 4. 机构资金评分 ─────────────────────────────────────────
    def institution(self, inst_ratio: float, turnover: float) -> dict:
        # 机构持仓比例
        if inst_ratio >= 0.40:   is_ = 100
        elif inst_ratio >= 0.25: is_ = 85
        elif inst_ratio >= 0.15: is_ = 70
        elif inst_ratio >= 0.08: is_ = 55
        elif inst_ratio >= 0.03: is_ = 35
        else:                    is_ = 10

        # 换手率健康度（2%~8%为健康买入区间）
        if 2 <= turnover <= 8:    ts = 80
        elif 1 <= turnover < 2:   ts = 55
        elif 8 < turnover <= 15:  ts = 45
        elif turnover > 15:       ts = 20
        else:                     ts = 30

        total = is_ * 0.65 + ts * 0.35
        return {
            "total": round(total, 1),
            "detail": {"inst_ratio": round(inst_ratio, 3), "turnover": turnover}
        }

    # ── 海龟仓位计算 ────────────────────────────────────────────
    def turtle_position(self, atr: float, price: float) -> dict:
        if atr <= 0 or price <= 0:
            return {"shares": 0, "amount": 0, "stop_loss": 0}
        shares = int(
            self.cfg.ACCOUNT_SIZE * self.cfg.RISK_PER_TRADE / atr / 100
        ) * 100
        return {
            "shares":    shares,
            "amount":    round(shares * price),
            "stop_loss": round(price - self.cfg.STOP_LOSS_ATR * atr, 2),
            "position_ratio": round(shares * price / self.cfg.ACCOUNT_SIZE, 3),
        }


# ════════════════════════════════════════════════════════════════
#  主筛选引擎
# ════════════════════════════════════════════════════════════════
class StockScreener:

    def __init__(self, cfg: Config = None):
        self.cfg    = cfg or Config()
        self.client = THSClient(self.cfg)
        self.scorer = Scorer(self.cfg)
        self.results = []
        self.last_error = None

    def _classify_strategy_bucket(self, row: dict, f_score: dict, v_score: dict, t_score: dict) -> str:
        detail = f_score.get("detail", {})
        pe = float(row.get("pe_ttm", 0) or 0)
        gross_margin = float(detail.get("gross_margin", 0) or 0)
        roe = float(detail.get("roe", 0) or 0)
        debt_ratio = float(detail.get("debt_ratio", 0) or 0)
        growth = float(detail.get("growth", 0) or 0)
        phase = int(v_score.get("phase", 0) or 0)
        technical = float(t_score.get("total", 0) or 0)

        if ((0 < pe <= 30 and roe >= 8) or (pe <= 20 and gross_margin >= 15 and debt_ratio <= 60)):
            return "value_repair"
        if growth >= 70 or (technical >= 78 and phase in (2, 3)):
            return "tech_growth"
        return "defensive_base"

    def _apply_profile_adjustment(self, bucket: str, row: dict, f_score: dict, v_score: dict, t_score: dict, i_score: dict, composite: float) -> float:
        profile = getattr(self.cfg, "PROFILE", "default")
        pe = float(row.get("pe_ttm", 0) or 0)
        detail = f_score.get("detail", {})
        roe = float(detail.get("roe", 0) or 0)
        debt_ratio = float(detail.get("debt_ratio", 0) or 0)
        growth = float(detail.get("growth", 0) or 0)

        if profile == "cji":
            if bucket == "tech_growth":
                composite += 6
            if growth >= 75:
                composite += 3
            if t_score.get("detail", {}).get("above_ma60", 0) > 0:
                composite += 2
            if pe > 0 and pe <= 45 and roe >= 10:
                composite += 2
        else:
            if bucket == "value_repair":
                composite += 7
            if pe > 0 and pe <= 25:
                composite += 4
            if roe >= 8:
                composite += 2
            if debt_ratio > 0 and debt_ratio <= 55:
                composite += 2
            if growth >= 55:
                composite += 2
            if v_score.get("phase", 0) in (2, 3):
                composite += 1.5
            if i_score.get("detail", {}).get("turnover", 0) and i_score["detail"]["turnover"] <= 12:
                composite += 1

        return min(composite, 100)

    def _passes_profile_overlay(self, row: dict, f: dict) -> bool:
        profile = getattr(self.cfg, "PROFILE", "default")
        pe = float(row.get("pe_ttm", 0) or 0)
        gm = float(f.get("gross_margin", 0) or 0)
        roe = float(f.get("roe", 0) or 0)
        pyoy = f.get("profit_yoy", None)
        growth_ok = pyoy is None or pd.isna(pyoy) or float(pyoy) >= 0

        if profile == "cji":
            return (gm >= 10 or roe >= 6 or growth_ok)

        return ((0 < pe <= 35) or (roe >= 8) or (gm >= 15 and growth_ok))

    def run(self, sectors: list = None, fast: bool = False) -> list:
        """主流程：五层漏斗筛选。"""
        sectors = sectors or self.cfg.TARGET_SECTORS
        self.last_error = None

        # ── 登录 ──────────────────────────────────────────────
        if not self.client.login():
            self.last_error = "iFinD 登录失败"
            log.error("登录失败，程序退出")
            return []

        try:
            log.info("\n" + "═" * 60)
            log.info("  A股智能选股系统 v3.0 · 同花顺iFinD专业版")
            log.info(f"  目标赛道: {sectors}")
            log.info(f"  账户规模: {self.cfg.ACCOUNT_SIZE/1e4:.0f} 万元")
            log.info("═" * 60)

            # ── Layer 0：获取全量股票 ─────────────────────────
            log.info("\n[Layer 0] 获取全量A股列表...")
            all_stocks = self.client.get_all_a_stocks()
            if all_stocks.empty:
                self.last_error = "无法获取全量A股列表"
                log.error("无法获取股票列表，退出")
                return []
            log.info(f"  全量：{len(all_stocks)} 只")

            # ── Layer 1：赛道过滤 ─────────────────────────────
            log.info("\n[Layer 1] 赛道过滤...")
            sector_codes = set()
            for s in sectors:
                codes = self.client.get_sector_stocks(s)
                sector_codes.update(codes)
            log.info(f"  赛道命中：{len(sector_codes)} 只")

            pool_1 = all_stocks[all_stocks["code"].isin(sector_codes)]
            log.info(f"  通过 Layer 1: {len(pool_1)} 只")

            if pool_1.empty:
                self.last_error = "赛道过滤后为空，请检查板块名称是否与 iFinD 一致"
                log.warning("赛道过滤后为空，请检查板块名称是否与iFinD一致")
                return []

            codes_1 = pool_1["code"].tolist()

            # ── Layer 2：实时行情 + 基础过滤 ──────────────────
            log.info("\n[Layer 2] 获取实时行情，执行基础过滤...")
            quotes = self.client.get_realtime_quotes(codes_1)
            if quotes.empty:
                self.last_error = "获取实时行情失败"
                log.error("获取实时行情失败")
                return []

            if "code" in quotes.columns:
                name_map = pool_1[["code", "name"]].drop_duplicates()
                quotes = quotes.merge(name_map, on="code", how="left")

            pool_2 = self._basic_filter(quotes)
            log.info(f"  通过 Layer 2: {len(pool_2)} 只")

            if pool_2.empty:
                self.last_error = "基础过滤后无候选股票"
                return []

            codes_2 = pool_2["code"].tolist()

            # ── Layer 3：批量财务过滤 ──────────────────────────
            log.info("\n[Layer 3] 批量财务指标过滤...")
            fin_df = self.client.get_financial_indicators(codes_2)
            pool_3, fin_map = self._fundamental_filter(pool_2, fin_df)
            log.info(f"  通过 Layer 3: {len(pool_3)} 只")

            if fin_df.empty:
                self.last_error = None

            if pool_3.empty:
                self.last_error = "财务过滤后无候选股票"
                return []

            # ── Layer 4+5：深度技术+机构评分 ──────────────────
            log.info(f"\n[Layer 4+5] 深度评分（{len(pool_3)} 只）...")
            results = self._deep_score(pool_3, fin_map, fast)

            min_target = min(max(3, 1), self.cfg.TOP_N)
            if len(results) < min_target:
                log.info(f"深度评分结果仅 {len(results)} 只，启动宽松补足模式...")
                relaxed_results = self._deep_score(pool_3, fin_map, fast, relaxed=True)
                merged = {}
                for item in results + relaxed_results:
                    merged[item["code"]] = item
                results = list(merged.values())

            if not results:
                self.last_error = None
                log.warning("深度评分后无可用结果")
                return []

            # ── 排序输出 ───────────────────────────────────────
            results.sort(key=lambda x: x["composite"], reverse=True)
            self.results = results[:self.cfg.TOP_N]

            self._save_report()
            self._print_summary()
            return self.results

        finally:
            self.client.logout()

    # ── Layer 2：基础过滤 ─────────────────────────────────────────
    def _basic_filter(self, df: pd.DataFrame) -> pd.DataFrame:
        orig = len(df)
        cfg = self.cfg

        if "float_mv" in df.columns:
            df = df[df["float_mv"].between(
                cfg.MIN_FLOAT_MV_YI * 1e8,
                cfg.MAX_FLOAT_MV_YI * 1e8,
                inclusive="both"
            )]

        if "avg_amount" in df.columns:
            df = df[df["avg_amount"] >= cfg.MIN_AMT_WANYUAN * 1e4]
        elif "amount" in df.columns:
            df = df[df["amount"] >= cfg.MIN_AMT_WANYUAN * 1e4]

        if "pe_ttm" in df.columns:
            df = df[(df["pe_ttm"] > 0) & (df["pe_ttm"] <= cfg.MAX_PE)]

        if "close" in df.columns:
            df = df[df["close"] > 0]

        log.info(f"  基础过滤：{orig} → {len(df)}")
        return df.reset_index(drop=True)

    # ── Layer 3：财务过滤 ──────────────────────────────────────────
    def _fundamental_filter(self, pool: pd.DataFrame,
                             fin_df: pd.DataFrame) -> tuple:
        if fin_df.empty:
            log.warning("财务数据为空，跳过财务过滤")
            return pool, {}

        fin_map = fin_df.set_index("code").to_dict(orient="index") if "code" in fin_df.columns else {}
        cfg = self.cfg
        passed = []

        for _, row in pool.iterrows():
            code = row.get("code", "")
            f = fin_map.get(code, {})
            if not f:
                passed.append(row)  # 无财务数据的保留（避免漏掉）
                continue

            gm = f.get("gross_margin", 0) or 0
            gm = gm / 100 if gm > 1 else gm
            if gm < cfg.MIN_GROSS_MARGIN:
                continue

            nm = f.get("net_margin", 0) or 0
            nm = nm / 100 if nm > 1 else nm
            if nm < cfg.MIN_NET_MARGIN:
                continue

            dr = f.get("debt_ratio", 0) or 0
            dr = dr / 100 if dr > 1 else dr
            if dr > cfg.MAX_DEBT_RATIO:
                continue

            roe = f.get("roe", 0) or 0
            roe = roe / 100 if roe > 1 else roe
            if roe < cfg.MIN_ROE:
                continue

            pyoy = f.get("profit_yoy", None)
            if pyoy is not None and not pd.isna(pyoy):
                if pyoy < cfg.MIN_PROFIT_YOY:
                    continue

            if not self._passes_profile_overlay(row, f):
                continue

            passed.append(row)

        df_pass = pd.DataFrame(passed)
        log.info(f"  财务过滤：{len(pool)} → {len(df_pass)}")
        return df_pass.reset_index(drop=True), fin_map

    # ── Layer 4+5：深度评分 ───────────────────────────────────────
    def _deep_score(self, pool: pd.DataFrame, fin_map: dict,
                    fast: bool, relaxed: bool = False) -> list:
        results = []
        total = len(pool)
        sem = Semaphore(self.cfg.MAX_WORKERS)
        filter_stats = {"no_hist": 0, "top_div": 0, "sell_phase": 0, "passed": 0}

        def score_one(row):
            code = row.get("code", "")
            name = row.get("name", "")
            with sem:
                try:
                    hist = self.client.get_daily_history(code, self.cfg.HIST_DAYS)
                    min_hist = 15 if relaxed else 20
                    if hist.empty or len(hist) < min_hist:
                        filter_stats["no_hist"] += 1
                        return None

                    fin_row  = dict(fin_map.get(code, {}))
                    fin_row["pe_ttm"] = row.get("pe_ttm", 0)
                    profit_s = [] if fast else self.client.get_quarterly_profit_series(code)
                    inst_r   = 0.0 if fast else self.client.get_institution_holding_ratio(code)

                    f_score = self.scorer.fundamental(fin_row, profit_s)
                    v_score = self.scorer.volume(hist)
                    t_score = self.scorer.technical(hist)

                    turnover = float(row.get("turnover", 3) or 3)
                    i_score  = self.scorer.institution(inst_r, turnover)

                    phase = v_score.get("phase", 0)

                    # ── 只过滤最明确的卖出阶段 ⑥⑦ ──────────────
                    if phase in ((7,) if relaxed else (6, 7)):
                        filter_stats["sell_phase"] += 1
                        return None

                    # ── 顶背驰一票否决：需K线≥60且RSI严重超买 ───
                    if (not relaxed and len(hist) >= 60
                            and t_score["detail"].get("top_divergence", False)
                            and t_score["detail"].get("rsi", 20) == 0):
                        filter_stats["top_div"] += 1
                        return None

                    w = self.cfg
                    composite = (
                        f_score["total"] * w.W_FUNDAMENTAL +
                        v_score["total"] * w.W_VOLUME +
                        t_score["total"] * w.W_TECHNICAL +
                        i_score["total"] * w.W_INSTITUTION
                    )
                    strategy_bucket = self._classify_strategy_bucket(row, f_score, v_score, t_score)
                    composite = self._apply_profile_adjustment(
                        strategy_bucket, row, f_score, v_score, t_score, i_score, composite
                    )

                    atr   = t_score["detail"].get("atr", 0)
                    price = t_score["detail"].get("price", 0)
                    if price <= 0:
                        price = float(row.get("close", 0) or 0)
                    pos = self.scorer.turtle_position(atr, price)

                    filter_stats["passed"] += 1
                    return {
                        "code":        code,
                        "name":        name,
                        "composite":   round(composite, 1),
                        "fundamental": f_score,
                        "volume":      v_score,
                        "technical":   t_score,
                        "institution": i_score,
                        "position":    pos,
                        "vol_phase":   phase,
                        "strategy_bucket": strategy_bucket,
                        "quote": {
                            "price":    price,
                            "float_mv": row.get("float_mv", 0),
                            "pe_ttm":   row.get("pe_ttm", 0),
                            "turnover": turnover,
                        }
                    }
                except Exception as e:
                    log.warning(f"  {code} 评分异常: {e}")
                    return None

        done = 0
        with ThreadPoolExecutor(max_workers=self.cfg.MAX_WORKERS) as ex:
            futures = {ex.submit(score_one, row.to_dict()): row["code"]
                       for _, row in pool.iterrows()}
            for fut in as_completed(futures):
                done += 1
                if done % 20 == 0:
                    log.info(f"  进度：{done}/{total}，已入选：{filter_stats['passed']} 只")
                r = fut.result()
                if r:
                    results.append(r)

        log.info(f"  深度评分统计：通过={filter_stats['passed']} "
                 f"K线不足={filter_stats['no_hist']} "
                 f"卖出阶段={filter_stats['sell_phase']} "
                 f"顶背驰={filter_stats['top_div']}")
        return results

    # ── 报告生成 ──────────────────────────────────────────────────
    def _save_report(self):
        if not self.results:
            return
        ts  = datetime.now().strftime("%Y%m%d_%H%M")
        out = self.cfg.OUTPUT_DIR

        rows = []
        for r in self.results:
            pos = r["position"]
            td  = r["technical"]["detail"]
            fd  = r["fundamental"]["detail"]
            rows.append({
                "代码":          r["code"],
                "名称":          r["name"],
                "综合评分":      r["composite"],
                "基本面":        r["fundamental"]["total"],
                "成交量":        r["volume"]["total"],
                "技术面":        r["technical"]["total"],
                "机构资金":      r["institution"]["total"],
                "量价阶段":      r["vol_phase"],
                "底背驰":        "★" if td.get("bot_divergence") else "",
                "均线排列分":    td.get("ma", 0),
                "RSI分":         td.get("rsi", 0),
                "流通市值(亿)":  round(r["quote"].get("float_mv", 0) / 1e8, 1),
                "PE(TTM)":       round(r["quote"].get("pe_ttm", 0), 1),
                "换手率(%)":     r["quote"].get("turnover", 0),
                "ATR":           pos.get("atr", 0),
                "建议仓位(股)":  pos.get("shares", 0),
                "建议金额(元)":  pos.get("amount", 0),
                "止损价":        pos.get("stop_loss", 0),
                "仓位比例":      f"{pos.get('position_ratio', 0)*100:.1f}%",
            })

        df = pd.DataFrame(rows)
        csv_path = out / f"选股结果_{ts}.csv"
        df.to_csv(csv_path, index=False, encoding="utf-8-sig")

        json_path = out / f"选股详情_{ts}.json"
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(self.results, f, ensure_ascii=False, indent=2, default=str)

        log.info(f"\n  报告已保存：{csv_path}")
        log.info(f"  详情文件：{json_path}")

    def _print_summary(self):
        PHASE = {
            0:"未知", 1:"量增价平▷蓄力",
            2:"量增价升★★",  3:"量平价升★★★",
            4:"量减价升·控盘", 5:"量减价平⚠",
            6:"量减价跌✗", 7:"量平价跌✗", 8:"量增价跌·底部",
        }
        print("\n" + "═" * 76)
        print(f"  A股智能选股结果  [{datetime.now().strftime('%Y-%m-%d %H:%M')}]")
        print(f"  账户: {self.cfg.ACCOUNT_SIZE/1e4:.0f}万  "
              f"单笔风险: {self.cfg.RISK_PER_TRADE*100:.0f}%  "
              f"止损: {self.cfg.STOP_LOSS_ATR}×ATR")
        print("═" * 76)
        print(f"{'#':<3} {'代码':<8} {'名称':<10} {'综合':>5} {'基本面':>5} "
              f"{'量价':>5} {'技术':>5} {'止损':>7}  {'量价阶段'}")
        print("─" * 76)
        for i, r in enumerate(self.results, 1):
            phase = PHASE.get(r["vol_phase"], "")
            stop  = r["position"].get("stop_loss", 0)
            print(f"{i:<3} {r['code']:<8} {r['name']:<10} "
                  f"{r['composite']:>5.1f} "
                  f"{r['fundamental']['total']:>5.1f} "
                  f"{r['volume']['total']:>5.1f} "
                  f"{r['technical']['total']:>5.1f} "
                  f"{stop:>7.2f}  {phase}")
        print("═" * 76)
        print("  综合评分 = 基本面×35% + 成交量×25% + 技术面×25% + 机构×15%")
        print("  ★★★=最优买入区间  ✗=卖出区间（已自动过滤）\n")


# ════════════════════════════════════════════════════════════════
#  命令行入口
# ════════════════════════════════════════════════════════════════
def main():
    parser = argparse.ArgumentParser(
        description="A股智能选股系统 v3.0 · 同花顺iFinD专业版",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例：
  python stock_screener_ths.py                          # 默认全赛道
  python stock_screener_ths.py --sectors 光模块 算力    # 指定赛道
  python stock_screener_ths.py --account 2000000        # 200万账户
  python stock_screener_ths.py --top 15 --fast          # 快速模式
  python stock_screener_ths.py --min-mv 50 --max-mv 500 # 市值筛选
        """
    )
    parser.add_argument("--sectors",  nargs="+", default=None)
    parser.add_argument("--account",  type=float, default=1_000_000)
    parser.add_argument("--top",      type=int,   default=12)
    parser.add_argument("--min-mv",   type=float, default=20,   help="最小流通市值（亿）")
    parser.add_argument("--max-mv",   type=float, default=3000, help="最大流通市值（亿）")
    parser.add_argument("--max-pe",   type=float, default=200)
    parser.add_argument("--fast",     action="store_true", help="快速模式（跳过季报和机构持仓详情）")
    parser.add_argument("--workers",  type=int,   default=5,    help="并发线程数（建议≤5）")
    args = parser.parse_args()

    cfg = Config()
    cfg.ACCOUNT_SIZE     = args.account
    cfg.TOP_N            = args.top
    cfg.MIN_FLOAT_MV_YI  = args.min_mv
    cfg.MAX_FLOAT_MV_YI  = args.max_mv
    cfg.MAX_PE           = args.max_pe
    cfg.MAX_WORKERS      = args.workers

    screener = StockScreener(cfg)
    results  = screener.run(sectors=args.sectors, fast=args.fast)

    if not results:
        print("\n⚠ 未找到满足条件的股票，建议：")
        print("  1. 检查同花顺账号密码是否正确")
        print("  2. 确认网络可访问同花顺服务器")
        print("  3. 放宽赛道条件（--sectors 光模块）")
        print("  4. 降低流通市值下限（--min-mv 10）")


if __name__ == "__main__":
    main()
