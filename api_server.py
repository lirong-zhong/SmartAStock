#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股智能选股系统 · Web API 服务器
Flask REST API — 供前端调用
"""

import sys
import os
import json
import time
import threading
import uuid
import logging
import math
from datetime import datetime
from pathlib import Path

from flask import Flask, request, jsonify, send_from_directory
from flask_cors import CORS

# ── 加入 stock_screener_ths 模块路径 ──────────────────────────────
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# ── 日志 ─────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("api_server.log", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger(__name__)

# ── Flask 应用 ────────────────────────────────────────────────────
app = Flask(__name__, static_folder="static", static_url_path="")
CORS(app)  # 允许跨域，前端本地开发使用

# ── 任务状态存储（内存，生产环境建议改用 Redis）───────────────────
tasks: dict[str, dict] = {}
tasks_lock = threading.Lock()


# ════════════════════════════════════════════════════════════════
#  工具函数
# ════════════════════════════════════════════════════════════════

def build_config(params: dict):
    from stock_screener_ths import Config
    cfg = Config()
    profile = (params.get("profile") or "").strip().lower()
    cfg.PROFILE         = profile or "default"
    cfg.ACCOUNT_SIZE    = float(params.get("account", 1_000_000))
    cfg.TOP_N           = int(params.get("top", 12))
    cfg.MIN_FLOAT_MV_YI = float(params.get("min_mv", 20))
    cfg.MAX_FLOAT_MV_YI = float(params.get("max_mv", 3000))
    cfg.MAX_PE          = float(params.get("max_pe", 200))
    cfg.MAX_WORKERS     = int(params.get("workers", 5))
    cfg.RISK_PER_TRADE  = float(params.get("risk_per_trade", 0.01))
    if profile == "cji":
        cfg.HIST_DAYS = 180
        cfg.MIN_FLOAT_MV_YI = float(params.get("min_mv", 50))
        cfg.MAX_FLOAT_MV_YI = float(params.get("max_mv", 3000))
        cfg.MAX_PE = float(params.get("max_pe", 180))
        cfg.TOP_N = int(params.get("top", 20))
        cfg.MAX_WORKERS = int(params.get("workers", 3))
        cfg.MIN_GROSS_MARGIN = 0.15
        cfg.MIN_NET_MARGIN = 0.05
        cfg.MIN_ROE = 0.08
        cfg.MAX_DEBT_RATIO = 0.70
        cfg.MIN_PROFIT_YOY = 0.00
    return cfg


def serialize_results(results: list) -> list:
    """将 Screener 结果序列化为 JSON 可序列化格式。"""
    def clean_json_value(value):
        if isinstance(value, dict):
            return {k: clean_json_value(v) for k, v in value.items()}
        if isinstance(value, list):
            return [clean_json_value(v) for v in value]
        if isinstance(value, tuple):
            return [clean_json_value(v) for v in value]
        if isinstance(value, float):
            if math.isnan(value) or math.isinf(value):
                return None
            return value
        try:
            import numpy as _np
            if isinstance(value, (_np.floating,)):
                v = float(value)
                if math.isnan(v) or math.isinf(v):
                    return None
                return v
            if isinstance(value, (_np.integer,)):
                return int(value)
            if value is _np.nan:
                return None
        except Exception:
            pass
        return value

    out = []
    PHASE_LABELS = {
        0: "未知",
        1: "①量增价平·蓄力",
        2: "②量增价升★★",
        3: "③量平价升★★★",
        4: "④量减价升·控盘",
        5: "⑤量减价平⚠",
        6: "⑥量减价跌✗",
        7: "⑦量平价跌✗",
        8: "⑧量增价跌·底部",
    }
    for r in results:
        pos  = r.get("position", {})
        td   = r.get("technical", {}).get("detail", {})
        fd   = r.get("fundamental", {}).get("detail", {})
        vd   = r.get("volume", {}).get("detail", {})
        inst = r.get("institution", {}).get("detail", {})
        phase = r.get("vol_phase", 0)
        quote = r.get("quote", {})
        code = r.get("code", "")
        name = r.get("name", "")
        price = td.get("price", 0)
        float_mv_yi = round(quote.get("float_mv", 0) / 1e8, 1)
        pe_ttm = round(quote.get("pe_ttm", 0), 1)
        turnover = quote.get("turnover", 0)

        reasons = []
        if r.get("composite", 0) >= 75:
            reasons.append("综合评分高，属于优先关注标的")
        if phase in (2, 3, 4):
            reasons.append(f"量价阶段处于{PHASE_LABELS.get(phase, '有利区间')}，资金与价格配合较好")
        if bool(td.get("bot_divergence", False)):
            reasons.append("出现底背驰，技术面存在修复和转强信号")
        if td.get("above_ma60", 0) > 0:
            reasons.append("股价位于中期均线之上，趋势结构相对完整")
        if turnover and 2 <= turnover <= 8:
            reasons.append("换手率处于相对健康区间，筹码交换较充分")
        if fd.get("gross_margin", 0) >= 70 or fd.get("gm", 0) >= 70:
            reasons.append("毛利率评分较好，盈利质量相对占优")
        if fd.get("growth", 0) >= 70:
            reasons.append("利润增速评分较好，成长性信号偏强")
        if inst.get("inst_ratio", 0) >= 0.08:
            reasons.append("机构持仓占比不低，具备一定机构参与度")
        if not reasons:
            reasons.append("赛道命中且综合打分靠前，进入候选池")

        detail_report = {
            "headline": f"{code} {name} 入选说明",
            "summary": "；".join(reasons[:4]),
            "sections": [
                {
                    "title": "基本信息",
                    "items": [
                        f"股票代码：{code}",
                        f"股票名称：{name}",
                        f"当前价格：{price:.2f}" if price else "当前价格：--",
                        f"流通市值：{float_mv_yi} 亿" if float_mv_yi else "流通市值：--",
                        f"PE(TTM)：{pe_ttm}" if pe_ttm > 0 else "PE(TTM)：--",
                        f"换手率：{turnover:.2f}%" if turnover else "换手率：--",
                    ]
                },
                {
                    "title": "为什么选它",
                    "items": reasons
                },
                {
                    "title": "四维评分",
                    "items": [
                        f"综合评分：{r.get('composite', 0)} / 100",
                        f"基本面：{r.get('fundamental', {}).get('total', 0)}",
                        f"量价：{r.get('volume', {}).get('total', 0)}",
                        f"技术面：{r.get('technical', {}).get('total', 0)}",
                        f"机构资金：{r.get('institution', {}).get('total', 0)}",
                    ]
                },
                {
                    "title": "技术观察",
                    "items": [
                        f"量价阶段：{PHASE_LABELS.get(phase, '未知')}",
                        f"均线结构分：{td.get('ma', 0)}",
                        f"MACD分：{td.get('macd', 0)}",
                        f"RSI分：{td.get('rsi', 0)}",
                        f"MA60之上：{'是' if td.get('above_ma60', 0) > 0 else '否'}",
                        f"底背驰：{'是' if bool(td.get('bot_divergence', False)) else '否'}",
                        f"顶背驰：{'是' if bool(td.get('top_divergence', False)) else '否'}",
                        f"ATR：{td.get('atr', 0)}",
                    ]
                },
                {
                    "title": "基本面观察",
                    "items": [
                        f"利润增速分：{fd.get('growth', 0)}",
                        f"毛利率分：{fd.get('gm', 0)}",
                        f"ROE分：{fd.get('roe', 0)}",
                        f"负债率分：{fd.get('debt', 0)}",
                        f"营收增速分：{fd.get('rev', 0)}",
                        f"估值分：{fd.get('pe', 0)}",
                    ]
                },
                {
                    "title": "仓位建议",
                    "items": [
                        f"建议股数：{pos.get('shares', 0)}",
                        f"建议金额：{pos.get('amount', 0)} 元",
                        f"止损价：{pos.get('stop_loss', 0)}",
                        f"仓位比例：{round(pos.get('position_ratio', 0) * 100, 1)}%",
                    ]
                }
            ]
        }
        out.append(clean_json_value({
            "code":          code,
            "name":          name,
            "composite":     r.get("composite", 0),
            "scores": {
                "fundamental": r.get("fundamental", {}).get("total", 0),
                "volume":      r.get("volume", {}).get("total", 0),
                "technical":   r.get("technical", {}).get("total", 0),
                "institution": r.get("institution", {}).get("total", 0),
            },
            "vol_phase":     phase,
            "vol_phase_label": PHASE_LABELS.get(phase, "未知"),
            "bot_divergence":  bool(td.get("bot_divergence", False)),
            "top_divergence":  bool(td.get("top_divergence", False)),
            "ma_score":      td.get("ma", 0),
            "rsi_score":     td.get("rsi", 0),
            "macd_score":    td.get("macd", 0),
            "above_ma60":    td.get("above_ma60", 0) > 0,
            "atr":           pos.get("atr", td.get("atr", 0)),
            "price":         price,
            "float_mv_yi":   float_mv_yi,
            "pe_ttm":        pe_ttm,
            "turnover":      turnover,
            "position": {
                "shares":         pos.get("shares", 0),
                "amount":         pos.get("amount", 0),
                "stop_loss":      pos.get("stop_loss", 0),
                "position_ratio": pos.get("position_ratio", 0),
            },
            "fundamental_detail": {
                "gross_margin": fd.get("gross_margin", 0),
                "net_margin":   fd.get("net_margin", 0),
                "roe":          fd.get("roe", 0),
                "debt_ratio":   fd.get("debt_ratio", 0),
                "profit_yoy":   fd.get("profit_yoy", 0),
            },
            "inst_ratio":    inst.get("inst_ratio", 0),
            "strategy_bucket": r.get("strategy_bucket", "balanced"),
            "reason_summary": "?".join(reasons[:3]),
            "detail_report": detail_report,
        }))
    return out


# ════════════════════════════════════════════════════════════════
#  API 路由
# ════════════════════════════════════════════════════════════════

@app.route("/")
def index():
    """返回前端 HTML（如果 static/index.html 存在）。"""
    static_dir = Path(__file__).parent / "static"
    if (static_dir / "index.html").exists():
        return send_from_directory(str(static_dir), "index.html")
    return jsonify({"status": "ok", "message": "A股智能选股API已启动"})


@app.route("/api/health", methods=["GET"])
def health():
    return jsonify({
        "status": "ok",
        "time": datetime.now().isoformat(),
        "version": "3.0"
    })


@app.route("/api/sectors", methods=["GET"])
def get_default_sectors():
    """返回默认赛道列表。"""
    from stock_screener_ths import Config
    return jsonify({
        "sectors": Config.TARGET_SECTORS,
        "all_sectors": [
            "光模块", "液冷散热", "人形机器人", "机器视觉",
            "商业航天", "低空经济", "北斗导航", "第三代半导体",
            "算力", "AI应用", "新能源汽车", "储能",
            "创新药", "医疗器械", "军工电子", "消费电子",
            "半导体", "芯片", "工业自动化", "智能电网",
        ]
    })


@app.route("/api/screen", methods=["POST"])
def start_screen():
    """
    启动一次选股任务（异步）。
    返回 task_id，客户端轮询 /api/task/<task_id> 获取进度和结果。

    请求体（JSON）：
    {
        "username":      "your_ifind_account",
        "password":      "your_ifind_password",
        "sectors":       ["光模块", "算力"],   // 可选
        "account":       1000000,
        "top":           12,
        "min_mv":        20,
        "max_mv":        3000,
        "max_pe":        200,
        "fast":          false,
        "workers":       5,
        "risk_per_trade": 0.01
    }
    """
    body = request.get_json(force=True, silent=True) or {}

    username = body.get("username", "").strip()
    password = body.get("password", "").strip()
    if not username or not password:
        return jsonify({"error": "username 和 password 不能为空"}), 400

    sectors  = body.get("sectors") or None  # None → 使用默认赛道
    fast     = bool(body.get("fast", False))

    # 写入账号到模块级变量（screener 内部 login() 读取）
    import stock_screener_ths as _ths
    _ths.THS_USERNAME = username
    _ths.THS_PASSWORD = password

    task_id = str(uuid.uuid4())
    task = {
        "id":         task_id,
        "status":     "pending",   # pending / running / done / error
        "created_at": datetime.now().isoformat(),
        "finished_at": None,
        "progress":   [],
        "results":    None,
        "error":      None,
        "params": {
            "sectors": sectors,
            "fast":    fast,
            **{k: body.get(k) for k in
               ("account","top","min_mv","max_mv","max_pe","workers","risk_per_trade")
               if body.get(k) is not None}
        }
    }

    with tasks_lock:
        tasks[task_id] = task

    # 后台线程执行筛选
    thread = threading.Thread(
        target=_run_screen_task,
        args=(task_id, sectors, fast, body),
        daemon=True,
    )
    thread.start()

    return jsonify({"task_id": task_id, "status": "pending"}), 202


def _run_screen_task(task_id: str, sectors, fast: bool, body: dict):
    """后台运行筛选任务，将进度写入 tasks 字典。"""

    def log_progress(msg: str):
        with tasks_lock:
            tasks[task_id]["progress"].append({
                "time": datetime.now().strftime("%H:%M:%S"),
                "msg":  msg,
            })
        log.info(f"[{task_id[:8]}] {msg}")

    try:
        with tasks_lock:
            tasks[task_id]["status"] = "running"

        from stock_screener_ths import Config, StockScreener
        cfg = build_config(body)

        # 重定向 log 到进度列表
        import stock_screener_ths as _ths
        original_handlers = _ths.log.handlers[:]

        class ProgressHandler(logging.Handler):
            def emit(self, record):
                log_progress(record.getMessage())

        ph = ProgressHandler()
        _ths.log.addHandler(ph)

        log_progress("初始化选股引擎...")
        screener = StockScreener(cfg)

        log_progress(f"开始筛选，赛道: {sectors or cfg.TARGET_SECTORS}")
        results = screener.run(sectors=sectors, fast=fast)

        _ths.log.removeHandler(ph)

        with tasks_lock:
            tasks[task_id]["status"]      = "done"
            tasks[task_id]["finished_at"] = datetime.now().isoformat()
            tasks[task_id]["results"]     = serialize_results(results)

        log_progress(f"筛选完成，共 {len(results)} 只")

    except Exception as e:
        log.exception(f"任务 {task_id} 异常")
        with tasks_lock:
            tasks[task_id]["status"]      = "error"
            tasks[task_id]["finished_at"] = datetime.now().isoformat()
            tasks[task_id]["error"]       = str(e)


@app.route("/api/task/<task_id>", methods=["GET"])
def get_task(task_id: str):
    """轮询任务进度 / 获取结果。"""
    with tasks_lock:
        task = tasks.get(task_id)
    if not task:
        return jsonify({"error": "task not found"}), 404

    # 默认只返回最后20条进度，避免响应过大
    since = int(request.args.get("since", 0))
    progress_slice = task["progress"][since:]

    return jsonify({
        "id":          task["id"],
        "status":      task["status"],
        "created_at":  task["created_at"],
        "finished_at": task["finished_at"],
        "progress":    progress_slice,
        "progress_total": len(task["progress"]),
        "results":     task["results"],
        "error":       task["error"],
        "params":      task["params"],
    })


@app.route("/api/task/<task_id>", methods=["DELETE"])
def cancel_task(task_id: str):
    """删除任务记录（不能中断正在运行的线程，仅清除状态）。"""
    with tasks_lock:
        if task_id in tasks:
            del tasks[task_id]
            return jsonify({"deleted": True})
    return jsonify({"error": "task not found"}), 404


@app.route("/api/tasks", methods=["GET"])
def list_tasks():
    """返回所有任务概要（不含详细结果）。"""
    with tasks_lock:
        summary = [
            {
                "id":          t["id"],
                "status":      t["status"],
                "created_at":  t["created_at"],
                "finished_at": t["finished_at"],
                "result_count": len(t["results"]) if t["results"] else 0,
                "params":      t["params"],
            }
            for t in tasks.values()
        ]
    summary.sort(key=lambda x: x["created_at"], reverse=True)
    return jsonify({"tasks": summary})


@app.route("/api/output_files", methods=["GET"])
def list_output_files():
    """列出 output_ths 目录下的输出文件。"""
    out_dir = Path("./output_ths")
    if not out_dir.exists():
        return jsonify({"files": []})
    files = sorted(out_dir.iterdir(), key=lambda f: f.stat().st_mtime, reverse=True)
    return jsonify({
        "files": [
            {
                "name":  f.name,
                "size":  f.stat().st_size,
                "mtime": datetime.fromtimestamp(f.stat().st_mtime).isoformat(),
            }
            for f in files if f.is_file()
        ]
    })


@app.route("/api/output_files/<filename>", methods=["GET"])
def download_output_file(filename: str):
    """下载 output_ths 目录下的文件。"""
    out_dir = Path("./output_ths").resolve()
    return send_from_directory(str(out_dir), filename, as_attachment=True)


# ════════════════════════════════════════════════════════════════
#  启动
# ════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="A股选股系统 Web API")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8888)
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()

    # 启动前检查依赖
    try:
        import flask
        import flask_cors
        log.info(f"flask {flask.__version__} OK")
    except ImportError as e:
        print(f"[ERROR] 缺少依赖: {e}")
        print("请运行: python -m pip install flask flask-cors")
        input("按回车退出...")
        sys.exit(1)

    print(f"""
╔══════════════════════════════════════════════════════════════╗
║       A股智能选股系统 v3.0 · Web API Server                  ║
╠══════════════════════════════════════════════════════════════╣
║  前端地址:  http://localhost:{args.port}                         ║
║  健康检查:  http://localhost:{args.port}/api/health              ║
╚══════════════════════════════════════════════════════════════╝
    """)

    try:
        app.run(host=args.host, port=args.port, debug=args.debug, threaded=True)
    except Exception as e:
        print(f"[ERROR] 启动失败: {e}")
        input("按回车退出...")
