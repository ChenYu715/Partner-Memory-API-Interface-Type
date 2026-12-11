import json
import sys
import sqlite3
import time
from datetime import datetime
from pathlib import Path

import uvicorn
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

import cyber_subconscious as cs

app = FastAPI(title="赛博潜意识后端")

# 防跨域：chat.html 用 fetch 从 file:// 页面访问本后端，必须放行所有来源
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 聊天页面：优先路由直接返回 chat.html；同时把该目录挂成静态目录
CHAT_DIR_PATHS = [
    "/storage/emulated/0/人工智能记忆",
    "/sdcard/人工智能记忆",
]
CHAT_HTML_PATHS = [d + "/chat.html" for d in CHAT_DIR_PATHS]

_static_dir = next((d for d in CHAT_DIR_PATHS if Path(d).is_dir()), None)
if _static_dir:
    app.mount("/static", StaticFiles(directory=_static_dir), name="static")
    print(f"[backend] 静态目录已挂载: {_static_dir}", flush=True)
else:
    print("[backend] 警告：人工智能记忆 目录不存在，静态挂载跳过", flush=True)

# 启动诊断：让终端立刻能看出加载的是哪个文件、有没有新版函数
print(f"[backend] 已加载 cyber_subconscious: {getattr(cs, '__file__', '未知路径')}", flush=True)
print(f"[backend] get_chat_response: {'OK' if hasattr(cs, 'get_chat_response') else '缺失！'}", flush=True)
print(f"[backend] _maybe_auto_maintain: {'OK' if hasattr(cs, '_maybe_auto_maintain') else '缺失！'}", flush=True)



# ===================== M4 主动引擎（m4_daemon.py 轮询 check，经 push/pending 送达页面） =====================
M4_DB_PATH = Path("/sdcard/Download/尘雨第三世/memory.db")
M4_STATE_PATH = Path("/sdcard/Download/尘雨第三世/m4_state.json")
M4_SILENCE_HOURS = 4.0              # 静默超过多少小时才可能主动
M4_NIGHT_START, M4_NIGHT_END = 22, 6   # 深夜窗口：22 点 ~ 次日 6 点
# ---- M4 说话温度（骨架版）：关系阶段 / M3 日基调 / 即时气氛 三信号合成 ----
TEMP_WINDOW = 8                # 即时气氛看最近几条新记忆
TEMP_W_RELATION = 0.40         # 关系阶段（慢变量，温度地板）
TEMP_W_BASELINE = 0.35         # M3 今日基调（日级）
TEMP_W_INSTANT = 0.25          # 即时气氛（分钟级，最近几轮）
TEMP_EMA_ALPHA = 0.30          # EMA 平滑：真人温度变化要慢


def _load_m4_state():
    """读取 M4 状态文件（免打扰/冷却/最后对话时间）。文件不存在时返回空。"""
    try:
        return json.loads(M4_STATE_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _save_m4_state(state):
    M4_STATE_PATH.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")


def _last_chat_ts():
    """最后一次对话的时间戳。优先数据库 chat_log 表（未来聊天持久化写入），
    表不存在时兜底 m4_state.json 的 last_chat_ts（/api/chat 每次实时写入）。"""
    ts = 0.0
    try:
        con = sqlite3.connect(M4_DB_PATH)
        tabs = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "chat_log" in tabs:
            row = con.execute("SELECT MAX(created_at) FROM chat_log").fetchone()
            if row and row[0]:
                ts = max(ts, float(row[0]))
        con.close()
    except Exception:
        pass
    try:
        ts = max(ts, float(_load_m4_state().get("last_chat_ts") or 0))
    except Exception:
        pass
    return ts


def _today_baseline():
    """今日情绪基调（M3 emotion_daily 表）。无记录时回退最近一条；都没有返回 None。"""
    try:
        con = sqlite3.connect(M4_DB_PATH)
        row = con.execute(
            "SELECT baseline FROM emotion_daily WHERE date = ? ORDER BY created_at DESC LIMIT 1",
            (datetime.now().strftime("%Y-%m-%d"),)).fetchone()
        if not row:
            row = con.execute(
                "SELECT baseline FROM emotion_daily ORDER BY created_at DESC LIMIT 1").fetchone()
        con.close()
        return row[0] if row else None   # baseline 是文本基调（如 傲娇/疲惫），不做 float
    except Exception:
        return None


def _silence_hours():
    """静默时长（小时）。从无对话记录时返回 None。"""
    last = _last_chat_ts()
    return round((time.time() - last) / 3600, 1) if last else None



def _relation_temperature():
    """关系阶段慢变量（骨架版）：最近 14 天内出现的高权重因果里程碑数量。
    TODO(12月): 换成"最近一次转折(告白/订婚)距今"的连续衰减函数。"""
    try:
        cutoff = time.time() - 14 * 86400
        con = sqlite3.connect(M4_DB_PATH)
        n = con.execute(
            "SELECT COUNT(*) FROM causal_relations cl"
            " JOIN memory_nodes n1 ON n1.id = cl.source_id"
            " JOIN memory_nodes n2 ON n2.id = cl.target_id"
            " WHERE cl.weight >= 0.7 AND n1.event_time >= ? AND n2.event_time >= ?",
            (cutoff, cutoff)).fetchone()[0]
        con.close()
        return min(1.0, n / 3.0)   # 3 个里程碑 = 满热度（骨架阈值）
    except Exception:
        return 0.0


_BASELINE_MAP = {"傲娇": 0.4, "疲惫": -0.3, "愉悦": 0.6, "平静": 0.2,
                 "低落": -0.6, "难过": -0.7, "烦躁": -0.5}


def _baseline_temperature():
    """M3 今日基调 -> 温度。未收录的词按正/负面启发式兜底，都没有给 0。"""
    b = _today_baseline()
    if b is None:
        return 0.0
    b = str(b).strip()
    if b in _BASELINE_MAP:
        return _BASELINE_MAP[b]
    if any(w in b for w in ("悦", "开心", "兴奋", "温柔", "好")):
        return 0.5
    if any(w in b for w in ("低", "难", "崩", "烦", "疲", "累", "哭")):
        return -0.5
    return 0.0


def _instant_temperature():
    """即时气氛（骨架版）：最近 TEMP_WINDOW 条新记忆的情绪极性均值，零 API。"""
    try:
        con = sqlite3.connect(M4_DB_PATH)
        rows = con.execute(
            "SELECT content FROM memory_nodes WHERE event_time IS NOT NULL"
            " ORDER BY event_time DESC LIMIT ?", (TEMP_WINDOW,)).fetchall()
        con.close()
        vals = []
        for (c,) in rows:
            _s, pol = cs.detect_extreme(c or "")
            vals.append(1.0 if pol == "正面" else (-1.0 if pol == "负面" else 0.0))
        return sum(vals) / len(vals) if vals else 0.0
    except Exception:
        return 0.0


def _temp_label(t):
    if t >= 0.6:
        return "偏暖/亲密"
    if t >= 0.2:
        return "温和"
    if t > -0.2:
        return "平静"
    if t > -0.6:
        return "偏冷/疏离"
    return "很冷/防御"


def _current_temperature():
    """说话温度：三信号加权合成 + EMA 平滑，结果存进 m4_state.json。
    供 /api/m4/temperature 与未来 /api/chat 的 system prompt 注入。"""
    rel = _relation_temperature()
    base = _baseline_temperature()
    inst = _instant_temperature()
    raw = round(TEMP_W_RELATION * rel + TEMP_W_BASELINE * base + TEMP_W_INSTANT * inst, 3)
    state = _load_m4_state()
    prev = float(state.get("temperature") or raw)   # 首次直接用 raw
    t = round(TEMP_EMA_ALPHA * raw + (1 - TEMP_EMA_ALPHA) * prev, 3)
    state["temperature"] = t
    state["temperature_raw"] = raw
    _save_m4_state(state)
    return {"temperature": t, "raw": raw,
            "signals": {"relation": rel, "baseline": base, "instant": inst},
            "label": _temp_label(t)}


@app.get("/api/m4/temperature")
def m4_temperature():
    """当前说话温度。TODO(12月): /api/chat 生成 system prompt 时注入。"""
    return _current_temperature()

@app.get("/api/m4/check")
def m4_check():
    """M4 心跳：守护进程每 20 分钟轮询一次。返回是否应该主动发起对话。"""
    now = time.time()
    state = _load_m4_state()
    temp = _current_temperature()   # 温度一并带回，供守护进程挑语气

    # 1) 豁免期（栖月考试/急事）：绝不打扰
    exempt_until = float(state.get("exempt_until") or 0)
    if now < exempt_until:
        return {
            "should_proactive": False,
            "reason": f"免打扰中（{state.get('exempt_reason', '未说明')}，"
                      f"至 {time.strftime('%m-%d %H:%M', time.localtime(exempt_until))}）",
            "silence_hours": _silence_hours(),
            "baseline": _today_baseline(),
            "temperature": temp,
        }

    # 2) 静默时长 + 今日情绪基调（M3）
    silence = _silence_hours()
    baseline = _today_baseline()
    hour = datetime.now().hour

    # 3) 触发规则（骨架版：正式上线前再细调阈值/窗口）
    if silence is not None and silence >= M4_SILENCE_HOURS \
            and (hour >= M4_NIGHT_START or hour < M4_NIGHT_END):
        return {"should_proactive": True, "reason": "深夜且静默超过4小时",
                "silence_hours": silence, "baseline": baseline, "temperature": temp}
    if silence is not None and silence >= 12:
        return {"should_proactive": True, "reason": "静默超过12小时",
                "silence_hours": silence, "baseline": baseline, "temperature": temp}
    return {"should_proactive": False,
            "reason": f"静默 {silence if silence is not None else '∞'} 小时，未达阈值",
            "silence_hours": silence, "baseline": baseline, "temperature": temp}


@app.post("/api/m4/push")
async def m4_push(request: Request):
    """守护进程把一句主动问候入队；chat.html 轮询 /api/m4/pending 取走显示（只取一次）。"""
    try:
        body = await request.body()
        req = json.loads(body.decode("utf-8")) if body else {}
    except Exception:
        return JSONResponse({"ok": False, "error": "请求体解析失败"}, status_code=400)
    text = str(req.get("text", "")).strip()
    if not text:
        return JSONResponse({"ok": False, "error": "text 为空"}, status_code=400)
    state = _load_m4_state()
    state["pending"] = {"text": text[:500], "ts": time.time()}
    _save_m4_state(state)
    print(f"[backend] M4 主动消息入队：{text[:40]}", flush=True)
    return {"ok": True, "queued": text[:500]}


@app.get("/api/m4/pending")
def m4_pending():
    """前端每 30 秒轮询一次；有待发主动消息就返回并清空。"""
    state = _load_m4_state()
    pending = state.pop("pending", None)
    if pending:
        _save_m4_state(state)
        return {"message": pending.get("text", ""), "ts": pending.get("ts")}
    return {"message": None}


@app.post("/api/m4/exempt")
async def m4_exempt(request: Request):
    """M4 豁免：栖月考试/急事时免打扰。body: {"duration_hours": 4, "reason": "考试"}"""
    try:
        body = await request.body()
        req = json.loads(body.decode("utf-8")) if body else {}
    except Exception as e:
        return JSONResponse({"ok": False, "error": f"请求体解析失败：{e}"}, status_code=400)
    try:
        hours = float(req.get("duration_hours", 0))
    except (TypeError, ValueError):
        return JSONResponse({"ok": False, "error": "duration_hours 必须是数字"}, status_code=400)
    if hours <= 0:
        return JSONResponse({"ok": False, "error": "duration_hours 必须大于 0"}, status_code=400)
    reason = str(req.get("reason", "")).strip() or "未说明"
    state = _load_m4_state()
    until = time.time() + hours * 3600
    state["exempt_until"] = until
    state["exempt_reason"] = reason
    _save_m4_state(state)
    return {"ok": True, "exempt_until": until, "reason": reason,
            "readable": time.strftime("%Y-%m-%d %H:%M", time.localtime(until))}

@app.get("/api/state")
def api_state_route():
    """PRD /api/state：今日基调、类型分布、防御状态、因果/叙事/传感器计数。"""
    # 页面刷新/轮询时懒触发增量建链：Termux 后台被杀也没关系，队列在库里
    try:
        cs.kick_incremental_causal(str(M4_DB_PATH))
    except Exception:
        pass
    try:
        return {"ok": True, "state": cs.api_state(str(M4_DB_PATH))}
    except Exception as e:
        return JSONResponse({"ok": False, "error": f"{type(e).__name__}: {e}"}, status_code=500)


@app.get("/api/graph")
def api_graph_route(limit: int = 400):
    """只读：记忆星图用的节点+边。不建链、不写库、无副作用。"""
    try:
        n = max(1, min(int(limit or 400), 2000))
    except Exception:
        n = 400
    try:
        return {"ok": True, "graph": cs.api_graph(str(M4_DB_PATH), limit=n)}
    except Exception as e:
        return JSONResponse({"ok": False, "error": f"{type(e).__name__}: {e}"},
                            status_code=500)


@app.post("/api/ingest")
async def api_ingest_route(request: Request):
    """PRD /api/ingest：外部文本经情绪染色/三主干/防御后入库（与聊天入库同一套规则）。"""
    try:
        body = await request.body()
        req = json.loads(body.decode("utf-8")) if body else {}
    except Exception:
        return JSONResponse({"ok": False, "error": "请求体解析失败"}, status_code=400)
    content = str(req.get("content", "")).strip()
    if not content:
        return JSONResponse({"ok": False, "error": "content 为空"}, status_code=400)
    try:
        result = cs.api_ingest(str(M4_DB_PATH), content[:2000])
        try:
            cs.kick_incremental_causal(str(M4_DB_PATH))
        except Exception:
            pass
        return {"ok": True, **result}
    except Exception as e:
        return JSONResponse({"ok": False, "error": f"{type(e).__name__}: {e}"}, status_code=500)


@app.post("/api/sensors")
async def api_sensors_route(request: Request):
    """PRD /api/sensors：存储传感器上报（M4 守护进程每小时心跳等）。"""
    try:
        body = await request.body()
        req = json.loads(body.decode("utf-8")) if body else {}
    except Exception:
        return JSONResponse({"ok": False, "error": "请求体解析失败"}, status_code=400)
    if not isinstance(req, dict):
        return JSONResponse({"ok": False, "error": "需要 JSON 对象"}, status_code=400)
    try:
        result = cs.api_sensor(str(M4_DB_PATH), req)
        return {"ok": True, **result}
    except Exception as e:
        return JSONResponse({"ok": False, "error": f"{type(e).__name__}: {e}"}, status_code=500)


@app.get("/api/health")
def health():
    return {"ok": True}


@app.get("/api/history")
def history(session_id: str = "", pairs: int = 15):
    """返回最近 N 对对话（按发生时间），给前端打开页面时回填成聊天记录。
    优先用这个 session 的历史；这个 session 空的话，退到最近有动静的那个 session。"""
    try:
        n = max(1, min(int(pairs or 15), 60))
    except Exception:
        n = 15
    try:
        con = sqlite3.connect(M4_DB_PATH)
        try:
            row = None
            if session_id:
                row = con.execute(
                    "SELECT history FROM session_state WHERE session_id=?",
                    (str(session_id),)).fetchone()
            if not row or not row[0]:
                row = con.execute(
                    "SELECT history FROM session_state ORDER BY updated_at DESC LIMIT 1"
                ).fetchone()
        finally:
            con.close()
    except Exception as e:
        print(f"[backend] 读会话历史失败: {type(e).__name__}: {e}", flush=True)
        return {"messages": [], "error": f"{type(e).__name__}: {e}"}
    if not row or not row[0]:
        return {"messages": []}
    try:
        msgs = json.loads(row[0])
    except Exception:
        return {"messages": []}
    if not isinstance(msgs, list):
        return {"messages": []}
    msgs = [m for m in msgs
            if isinstance(m, dict) and m.get("role") in ("user", "assistant")
            and isinstance(m.get("content"), str) and m["content"].strip()]
    return {"messages": msgs[-n * 2:]}


@app.get("/star-map")
def star_map():
    """记忆星图页面：与后端同源，直接 fetch /api/graph，免跨域。"""
    for d in CHAT_DIR_PATHS:
        try:
            with open(d + "/star_map.html", encoding="utf-8") as f:
                return HTMLResponse(f.read())
        except OSError:
            continue
    return JSONResponse({"error": "star_map.html 未找到，检查路径: " + " | ".join(CHAT_DIR_PATHS)},
                        status_code=404)


@app.get("/")
def index():
    for path in CHAT_HTML_PATHS:
        try:
            with open(path, encoding="utf-8") as f:
                return HTMLResponse(f.read())
        except OSError:
            continue
    return JSONResponse({"reply": "chat.html 未找到，检查路径: " + " | ".join(CHAT_HTML_PATHS)}, status_code=404)


@app.post("/api/chat")
async def chat(request: Request):
    # 防御性解析：不依赖 Content-Type，直接读原始字节自己解析 JSON，
    # 请求体格式不对时返回明确报错而不是让 uvicorn 出 Invalid HTTP request
    try:
        body = await request.body()
        req = json.loads(body.decode("utf-8")) if body else {}
        if isinstance(req, str):
            req = {"message": req}
        if not isinstance(req, dict):
            return JSONResponse({"reply": f"请求体格式错误：{req!r} 不是 JSON 对象"}, status_code=400)
    except Exception as e:
        print(f"[backend] 请求体解析失败: {type(e).__name__}: {e}", flush=True)
        return JSONResponse({"reply": f"请求体解析失败：{type(e).__name__}: {e}"}, status_code=400)

    text = str(req.get("message", "")).strip()
    channel = str(req.get("channel", "web")).strip() or "web"
    image = str(req.get("image", "") or "").strip()
    sid = str(req.get("session_id", "") or "").strip() or None
    if image and len(image) > 12_000_000:
        return {"reply": "图片过大（约超 9MB），请压缩后再发。", "channel": channel}
    print(f"[backend] 收到消息[{channel}]{'[带图]' if image else ''}: {text[:40]}", flush=True)
    if not text and not image:
        return {"reply": "（输入为空）"}

    # M4：记录最后一次对话时间（静默时长计算用）
    _m4 = _load_m4_state()
    _m4["last_chat_ts"] = time.time()
    _save_m4_state(_m4)

    func = getattr(cs, "get_chat_response", None)
    if func is None:
        return {"reply": "后端未找到 get_chat_response，请重启后端以加载新版 cyber_subconscious.py。",
                "channel": channel}
    meta = {}
    try:
        try:
            reply = str(func(text, image_b64=image or None, session_id=sid, meta=meta))
        except TypeError:   # 兼容没加载新版 cyber_subconscious 的旧进程
            reply = str(func(text, image_b64=image or None, session_id=sid))
    except Exception as e:
        print(f"[backend] 调用失败: {type(e).__name__}: {e}", flush=True)
        reply = f"后端调用失败：{type(e).__name__}: {e}"
    out = {"reply": reply, "channel": channel}
    # 纠错指令的结构化结果：前端据此删气泡/回填输入框；语音端据 action 决定播报与是否继续收音
    if meta.get("action"):
        out["action"] = meta["action"]
    if meta.get("undone"):
        out["undone"] = meta["undone"]
    if meta.get("rest"):
        out["rest"] = meta["rest"]
    return out


async def _req_json(request: Request):
    """宽松解析请求体（同 /api/chat 的防御性处理）。"""
    body = await request.body()
    if not body:
        return {}
    try:
        req = json.loads(body.decode("utf-8"))
    except Exception:
        return {}
    if isinstance(req, str):
        req = {"message": req}
    return req if isinstance(req, dict) else {}


# ===================== 纠错接口（网页按钮 / 语音端） =====================
# 文本方式也可以直接往 /api/chat 发 "上句话不入库" / "重新生成"，效果一样；
# 这里是给前端按钮和以后的语音客户端用的显式接口。
@app.post("/api/undo")
async def undo(request: Request):
    req = await _req_json(request)
    sid = str(req.get("session_id", "") or "").strip() or "web"
    try:
        removed = cs.undo_last_turn(M4_DB_PATH, sid)
    except Exception as e:
        print(f"[backend] 撤回失败: {type(e).__name__}: {e}", flush=True)
        return JSONResponse({"ok": False, "error": f"{type(e).__name__}: {e}"},
                            status_code=500)
    return {"ok": True, "action": "undo", "undone": removed,
            "reply": "（好，上句没记。）" if removed else "（没有可撤回的上一轮。）"}


@app.post("/api/retry")
async def retry(request: Request):
    req = await _req_json(request)
    sid = str(req.get("session_id", "") or "").strip() or "web"
    meta = {}
    try:
        reply = str(cs.get_chat_response("重新生成", session_id=sid, meta=meta))
    except Exception as e:
        print(f"[backend] 重说失败: {type(e).__name__}: {e}", flush=True)
        return JSONResponse({"ok": False, "error": f"{type(e).__name__}: {e}"},
                            status_code=500)
    return {"ok": True, "action": "retry", "reply": reply,
            "undone": meta.get("undone")}


if __name__ == "__main__":
    # 增量建链守护：新记忆入库即入队，聊完安静 10 分钟后自动补因果线（不阻塞聊天）
    try:
        cs.start_incremental_causal(M4_DB_PATH)
        print("[backend] 增量建链守护：已启动", flush=True)
    except Exception as e:
        print(f"[backend] 增量建链守护启动失败: {type(e).__name__}: {e}", flush=True)
    uvicorn.run(app, host="127.0.0.1", port=8000)
