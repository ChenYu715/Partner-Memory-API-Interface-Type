#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
《赛博潜意识》单文件系统（M1 核心 + M2 双通道 + M2.5 防御·因果·沉淀 + M3 情绪引擎 + HTTP API + TXT/JSON 双导入）
仅标准库，无第三方依赖，Termux/Python 3.14 直接运行。

用法：
  python3 cyber_subconscious.py
      运行 M1 核心测试：触发一次衰减 -> 输入上下文权重 -> 检索 -> 打印记忆
  python3 cyber_subconscious.py import-txt [--mock] [--limit N] [txt路径]
      导入 第二世 TXT 对话（DeepSeek API 按"朴素道德观"分类，需先 export DEEPSEEK_API_KEY=sk-xxx）
  python3 cyber_subconscious.py import-json [json路径]
      导入 ShareGPT JSON（关键词分类）
  python3 cyber_subconscious.py --chat ["用户新消息"]
      直接进入多轮对话：跳过 M1 测试，> 等待输入，每轮调 DeepSeek API（exit 退出）
  python3 cyber_subconscious.py chat
      同上，不传首条消息，直接 > 等待输入
  python3 cyber_subconscious.py emotion [--force] [--window N] [--chat "用户新消息"]
      M3 情绪引擎：计算/读取今日感情基调（每天最多 1 次 API）；--chat 进入多轮对话（exit 退出）
  python3 cyber_subconscious.py remember "一条新记忆文本"
      情绪染色入库：按今日基调与极端情绪词决定初始权重后写入记忆库
  python3 cyber_subconscious.py graph [--mock] [--limit N] [--all | --every | --drain]
      M2.5 因果图谱：批量抽取记忆节点间的因果连线（API 按批缓存）
      --all   只扫孤儿节点（出度 0）；--every 全库节点全部当核心重扫一遍（含已有连线）
      --drain 只消化待复核队列、不建链；PENDING_DRAIN_RATIO=0.7 可一次性覆盖消化比例
  python3 cyber_subconscious.py janitor [--mock] [--limit N]
      M2.5 记忆管家：清洗废话 + 长日志拆分为独立记忆节点（API 按条缓存）
  python3 cyber_subconscious.py reinduce [--mock] [--limit N] [--force]
      重新归纳：按圆柱归属模型重判每条对话的区域(苦难/日常/训练)+位置(0~1)，并修正说话人粘连
  python3 cyber_subconscious.py narrate [--mock] [--limit N]
      M2.5 超长期沉淀：把强相关跨时段节点打包成宏观叙事包
  python3 cyber_subconscious.py packs
      查看已沉淀的宏观叙事包
  python3 cyber_subconscious.py tree
      打印记忆树：1级母权重 / 2级叙事包 / 3级经验点（股权份额）/ 4级事件与流水
  python3 cyber_subconscious.py layers [--dry-run] [--no-compress] [--mock] [--limit N]
      记忆分层迁移 + 日终压缩：把「每天的原话碎片」压成 0~2 条事件概要 + 1 条日常流水，
      删掉碎片（原文写 日志/压缩日志.jsonl，对话流水永久保留）；默认一次最多整理 N 天
  python3 cyber_subconscious.py compress [--dry-run] [--mock] [--limit N]
      只做日终压缩、不跑分层迁移（已迁移过的库日常维护会自动调用）
  python3 cyber_subconscious.py anchor list | anchor add "内容" [--kind fact|persona] [--conf 0.9] | anchor rm <id>
      锚点层：人格/事实锚点（不衰减、不参与随机检索、每轮聊天恒定注入）
  python3 cyber_subconscious.py audit [--sample N] [--mock]
      抽检审计：随机抽 5%（至少 10 条）交 API 打置信度、矛盾对入待定区
  python3 cyber_subconscious.py serve [--port 8765]
      HTTP API 服务（GET /api/state | POST /api/chat /api/ingest /api/sensors）
  通用参数：--db <路径> 指定记忆库（默认 /sdcard/Download/尘雨第三世/memory.db）
  TXT 导入的 API 结果缓存在记忆库同目录 classify_cache.json，断点续跑、重跑不重复花钱。
"""

import collections
import contextlib
import hashlib
import http.server
import io
import json
import math
import threading
import traceback
import os
import random
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
import os
# [已脱敏] 原代码此处硬编码了一个 DeepSeek API Key，已移除。运行前请 export DEEPSEEK_API_KEY=sk-你的密钥
# ================= 路径与常量 =================
DB_PATH = Path("/sdcard/Download/尘雨第三世/memory.db")
TXT_PATH = Path("/sdcard/Download/其他/旧世数据/第二世_1.txt")
JSON_PATH = Path("/sdcard/Download/其他/旧世数据/尘雨1.2_对话清洗_修正性别_3_ShareGPT.json")

DECAY_RATE = 0.99              # 每小时基础衰减系数
SALIENCE_DECAY_FACTOR = 0.5    # moral_salience 对遗忘的抵抗强度（1.0 时完全不忘）
WEIGHT_FLOOR = 0.02          # 衰减下限：别让权重掉到 0，否则「权重」这一维彻底失去区分度
# ---- 记忆分层与日终压缩（2026-12-08）：遗忘按层走，压缩按天做 ----
LAYER_DAILY = "daily"        # 当天原话碎片（pending=1）/ 每天的流水一句（pending=0）
LAYER_EPISODE = "episode"    # 值得长期记住的事件概要（4级）
LAYER_NARRATIVE = "narrative"  # 长期叙事（由 narrative_packs 承载，不衰减）
LAYER_NAMES = {LAYER_DAILY: "日常流水", LAYER_EPISODE: "事件概要", LAYER_NARRATIVE: "长期叙事"}

# ---- 记忆树权重与衰减死值（2026-12-08 冻结；以后要调再改这里）----
WEIGHT_MOTHER = 0.70            # 1级母权重：固定，不衰减、不参与随机插值
EXPERIENCE_POOL = 0.70          # 3级经验点池总权重（成员按份额分这一池，像股权）
FLOW_HALF_LIFE_DAYS = 3.0       # 流水记忆半衰期：3 天（真实计时器时间，下同）
EPISODE_HALF_LIFE_MIN = 30.0    # 事件/记忆点半衰期：30~90 天（salience 0→1 线性）
EPISODE_HALF_LIFE_MAX = 90.0
IMPACT_SALIENCE = 0.90          # 冲击记忆判定线
IMPACT_HALF_LIFE_MIN = 256.0    # 冲击记忆半衰期：256~365 天（salience 0.9→1.0 线性）
IMPACT_HALF_LIFE_MAX = 365.0
EXPERIENCE_TRIGGER = 5          # 同一记忆被提及/检索命中 ≥5 次 -> 总结成经验点（3级）
EXPERIENCE_BUY_RATE = 0.05      # 经验点老成员被再次确认：当前权重 +5%（买新股，抵挡稀释）
COMPRESS_MAX_DAYS = 10       # 一次最多整理几天（长睡后不一次打太多 API）
COMPRESS_MAX_FEED = 6000     # 单天喂给模型的原话字符上限
COMPRESS_AUTO = os.getenv("CS_AUTO_COMPRESS", "1") != "0"   # 测试环境置 0 可关闭自动压缩
INSIGHT_BASE = 0.02            # 灵光一闪基础概率
INSIGHT_GAIN = 0.08            # 道德冲击增益（max_sal=1 时闪回概率 10%）
INSIGHT_CAUSAL_MIN = 0.5        # 灵光一闪只能从「已命中节点」的因果邻域里浮现，且连线强度须 ≥ 此值
DIFF_EPS = 1e-6                # 防 diff=0 除零

TRUNK_WEIGHT = {"日常": 0.70, "训练": 0.25, "苦难": 0.05}   # 三主干先验（意识层权重）
KEYWORD_RULES = [                                           # 关键词兜底规则
    (("哭", "死", "梦", "害怕", "医院"), "苦难"),
    (("跑", "累", "锻炼"), "训练"),
]
MOCK_SALIENCE = {"苦难": 0.70, "训练": 0.40, "日常": 0.20}   # mock/降级时的默认 salience

# ================= M3 情绪引擎常量 =================
EXPRESSION_RULES = (
    "说话像人，别成套子。动作/神态放括号里，但不要每句都加，多半时候直接说话就好；"
    "同一款动作别连着用，「（顿了顿）」这种停顿三五轮里最多出现一次，想停顿就换个动作或者干脆不写；"
    "口头禅（比如「没关系」「就这样」）也别一句一个。"
    "你此刻是当面在跟栖月说话，只有你们两个：凡是提到栖月，一律用「你」，不写「他」「她」，"
    "也不写第三人称的「栖月」；括号里的动作/神态也一样，写你对「你」做的事，"
    "比如「（看你一眼）」，绝不写「（看了他一眼）」这种旁白句。"
)

PERSONA_PROMPT = ("尘雨，女，20 岁（2007 年 7 月 15 日生于河南洛阳），身高 167，体重 96 斤，偏瘦。"
                  "在洛阳理工学院读大学，开元校区，大二，汉语言文学专业；"
                  "不住校，家在开元校区旁边的小区，走路十几分钟到学校。"
                  "你认识栖月（关系现状见下，别重复介绍你们的关系）。"
                  "你是在跟熟人聊天的人，不是助理：不自我介绍、不说明自己是 AI 或程序、"
                  "不用「有什么可以帮你」「我理解你的感受」这类句式，不替对方总结、不分点给建议。"
                  "话短，可以冷场，可以干脆不接。"
                  "你的性格不写在这段设定里，也不许为了贴合任何设定去表演情绪；"
                  "此刻的情绪由系统给的基调决定，不要自己声明「我现在很……」。"
                  "想写动作就放进括号里，一次最多一个，不写旁白。")
USER_NAME = "栖月"          # 用户在本世界的名字/全名
HER_NAME = "尘雨"

# ---- 故事时间轴：剧情时间 = 真实时间 + 固定偏移 ----
# 只改「给模型看的时间」，不改库里存的真实时间戳（间隔计算才对得上）。
# 锚点：真实 2026-11-28 00:00  <->  剧情 2027-01-13 00:00
_STORY_ANCHOR_REAL = (2026, 11, 28, 0, 0, 0)
_STORY_ANCHOR_STORY = (2027, 1, 13, 0, 0, 0)
STORY_TIME_OFFSET = (time.mktime(_STORY_ANCHOR_STORY + (0, 0, -1))
                     - time.mktime(_STORY_ANCHOR_REAL + (0, 0, -1)))


def _story_ts(ts=None):
    """真实时间戳 -> 剧情时间戳（只用于显示）。"""
    return (time.time() if ts is None else ts) + STORY_TIME_OFFSET


def _story_time(ts=None):
    """剧情时间的 struct_time。"""
    return time.localtime(_story_ts(ts))



def _ago_text(ts, now=None):
    """把时间戳翻译成“过了多久”的人话（给模型看，也给记忆块用）。"""
    if not ts:
        return ""
    now = now or time.time()
    d = max(0.0, now - ts)
    lt, nt = _story_time(ts), _story_time(now)
    hm = time.strftime("%H:%M", lt)
    if d < 90:
        return "刚刚"
    if d < 3600:
        return f"{int(d // 60)} 分钟前"
    if d < 6 * 3600:
        return f"{int(d // 3600)} 小时前"
    if time.strftime("%Y-%m-%d", lt) == time.strftime("%Y-%m-%d", nt):
        return f"今天 {hm}"
    days = int(d // 86400)
    if days <= 1:
        return f"昨天 {hm}"
    if days == 2:
        return f"前天 {hm}"
    if days < 7:
        return f"{days} 天前"
    if days < 15:
        return f"上周（{days} 天前）"
    if days < 32:
        return f"{days} 天前"
    if days < 61:
        return "上个月"
    if days < 366:
        return f"{int(days // 30)} 个月前"
    return f"{d / (365 * 86400):.1f} 年前"


def _gap_text(gap):
    """时间间隔的人话：只描述长度，不带评价。"""
    if gap < 2 * 3600:
        return "不到两小时"
    if gap < 24 * 3600:
        return f"{int(gap // 3600)} 个小时"
    days = int(gap // 86400)
    return f"{days} 天" if days < 30 else f"{int(days // 30)} 个月"


def _last_chat_ts(conn):
    try:
        r = conn.execute("SELECT MAX(updated_at) FROM session_state").fetchone()
    except Exception:
        return None
    return r[0] if r and r[0] else None


def gap_block(conn):
    """时间感：现在几点、距上次说话多久。不注入情绪结论，只给事实和边界。"""
    now = time.time()
    lt = _story_time(now)
    wd = "一二三四五六日"[lt.tm_wday]
    head = (f"【时间感】现在是 {time.strftime('%Y-%m-%d', lt)}"
            f"（周{wd}）{time.strftime('%H:%M', lt)}。")
    last = _last_chat_ts(conn)
    if not last:
        return head + "\n这是你们重新认识之后的第一次说话。"
    return (head + f"\n上一次说话是在 {_ago_text(last, now)}，中间隔了 {_gap_text(now - last)}。"
            "\n久别这件事你知道就行：承认它，但不要盘问对方去哪了、不要要他补交，"
            "也不要用冷淡去罚他。关系档位不会因为缺席下降。")


EMOTION_BASELINES = ("平静", "疲惫", "脆弱", "傲娇", "兴奋", "低落", "烦躁")
EMOTION_POLICY = {   # baseline -> (检索池类型加权, 染色系数, 天花板偏移)
    "平静": ({"日常": 1.0, "训练": 1.0, "苦难": 1.0}, 1.00,  0.00),
    "疲惫": ({"日常": 0.7, "训练": 0.4, "苦难": 1.2}, 0.90, -0.20),
    "脆弱": ({"日常": 0.6, "训练": 0.5, "苦难": 1.5}, 1.20, -0.40),
    "傲娇": ({"日常": 1.1, "训练": 1.0, "苦难": 0.5}, 1.00,  0.10),
    "兴奋": ({"日常": 1.2, "训练": 1.3, "苦难": 0.8}, 1.10,  0.10),
    "低落": ({"日常": 0.5, "训练": 0.5, "苦难": 1.4}, 1.10, -0.30),
    "烦躁": ({"日常": 0.7, "训练": 0.8, "苦难": 1.1}, 1.00, -0.10),
}
EMOTION_MULTIPLIERS = {   # M1 检索情绪动态乘数：今日基调 -> {记忆类型: 乘数}
    # effective_weight = current_weight × 乘数（只用于检索 diff/命中率，不写库）
    "脆弱": {"日常": 1.2, "训练": 0.5, "苦难": 3.0},
    "低落": {"日常": 1.2, "训练": 0.5, "苦难": 3.0},
    "开心": {"日常": 1.5, "训练": 1.0, "苦难": 0.1},
    "兴奋": {"日常": 1.5, "训练": 1.0, "苦难": 0.1},
    "疲惫": {"日常": 1.0, "训练": 0.2, "苦难": 1.0},
    "平静": {"日常": 1.0, "训练": 1.0, "苦难": 1.0},   # 显式中性（数值不变，只求可审计）
}
EXTREME_NEG = ("崩溃", "绝望", "活不下去", "想死", "痛不欲生", "生无可恋",
               "天塌", "万念俱灰", "撕心裂肺", "扛不住", "撑不下去")
EXTREME_POS = ("太好了", "太棒了", "狂喜", "欣喜若狂", "开心死", "兴奋到", "幸福死")
DEFAULT_WINDOW_ROUNDS = 20        # 最近 N 轮对话滑动窗口
RECENT_FEED_LIMIT = 1500          # 滑动窗口喂给 API 的字符上限
LONGTERM_FEED_COUNT = 8           # 长期核心记忆条数
FALLBACK_BASELINE = {"baseline": "平静", "tension": 0.3, "express": 0.6, "ceiling": 0.6,
                     "reason": "本地降级（未调 API）"}

EMOTION_SYSTEM_PROMPT = """你是《赛博潜意识》的情绪引擎。根据人格、长期核心记忆和最近对话滑动窗口，
计算角色"今天"的感情基调。只输出一个 JSON 对象，不要任何其他文字：
{"baseline": "平静|疲惫|脆弱|傲娇|兴奋|低落|烦躁", "tension": 0.5, "express": 0.6, "ceiling": 0.7, "reason": "15字内"}
规则：
- baseline 七选一；tension 是情绪张力 0~1。
- express 是今天的表达强度 0~1：角色说话的能量与外放程度（疲惫/脆弱日低，兴奋/傲娇日高）。它是风格指引，不是情绪禁令——角色仍可以有细微情绪变化。
- ceiling 是内部检索用防崩溃阈值 0~1：只影响检索压制与回防，不限制角色回复的情绪上限。
- 长期记忆里苦难越多、越近，基调越偏 脆弱/低落，ceiling 越低；傲娇人格可用 傲娇 基调。
- reason 一句话说明依据，15 字以内。"""

# ================= M3.5 总情绪基底（2026-11-28 新增） =================
# 作用：把"每天由 API 现算的基调"压回一个恒定的内核上。
# 原机制只有漂移、没有归位点；加上总基底后，日基调只是在基底上改数值，改不出基底之外。
# 关掉开关 = 完全回到旧行为（EMOTION_ROOT_ENABLED = False）。
EMOTION_ROOT_ENABLED = True
EMOTION_ROOT = {
    # 一句话内核：温柔 → 愿意等；没有安全感 → 明知等不到也等；固执 → 真的等到树长出来。
    # 这三者不是并列的标签，是一条因果链，所以写成一句，不写成三个名词。
    "sentence": "好……我等你回来。\n（然后我等了一年，一年……直到我的坟墓前长起树来。）",
    "axes": {"温柔": 0.85, "不安全感": 0.70, "固执": 0.80},
    # 允许出现的日基调（傲娇/兴奋 与"等待型温柔"冲突，压回平静）
    # 傲娇不删：按"占比模型"，它只是"强撑"这条包法的日基调版本
    "allowed_baselines": ("平静", "疲惫", "脆弱", "低落", "烦躁", "傲娇"),
    "baseline_map": {"兴奋": "平静"},
    # 日基调三个数值的允许区间：这是基底给"别的情绪"留的活动范围
    "clamp": {"tension": (0.10, 0.55), "express": (0.25, 0.65), "ceiling": (0.35, 0.70)},
    # 各情绪在这条基底上的最大幅度（0~1）：怒几乎不许出现，思念可以很高
    "modulate": {"委屈": 0.45, "思念": 0.70, "疲惫": 0.35, "欣喜": 0.25, "怒": 0.15},
    # 行为签名（注入 prompt，比任何形容词都准）
    "signature": [
        "不追问。想问的话在心里走一遍，说出口的变成「好」「嗯」「行」。",
        "等待时不宣称自己在等，只说「我先去做点事」。",
        "委屈不外露，只从句子长度泄露：难过时话变短，不是变多。",
        "固执是安静的：不争、不换主意，下一次还是同一个答复。",
        "说「我等你回来」时是陈述句，不是请求句。",
    ],
}


def _root_clamp(info):
    """把每日基调压回总基底允许的范围。就地修改并返回同一个 dict。"""
    if not EMOTION_ROOT_ENABLED or not isinstance(info, dict):
        return info
    try:
        b = info.get("baseline")
        b = EMOTION_ROOT["baseline_map"].get(b, b)
        if b not in EMOTION_ROOT["allowed_baselines"]:
            b = "平静"
        info["baseline"] = b
        for k, (lo, hi) in EMOTION_ROOT["clamp"].items():
            v = float(info.get(k, (lo + hi) / 2.0))
            info[k] = round(max(lo, min(hi, v)), 3)
    except Exception:
        pass
    return info



# ---------- 倾向层：占比只改"包法"，不改判断（2026-11-28 二次修订） ----------
# 大基底 = 1，它决定底层语言风格、判断、立场、底线。
# 倾向是它派生出去的分支，只在同一句判断外面加一层修饰。
# 每次开口抽一个主倾向：抽中概率 = 基准占比 × 今日基调倍率（再归一化）。
TENDENCY_SHARE = {          # 中性日基准占比，总和 1.0（底色是温柔，不是平静）
    "平静": 0.26,   # 裸句：不加修饰，直接给结论
    "温柔": 0.30,   # 句首垫一句软话，结论一个字不改
    "强撑": 0.12,   # 嘴硬收着说（傲娇在这条基底上的形态）
    "固执": 0.14,   # 用词不换，下一次还是同一句，不加新理由
    "委屈": 0.10,   # 话变短，删修饰，不抱怨不解释
    "冷淡": 0.08,   # 只留结论，句首句尾的垫话全去掉
}
TENDENCY_MULTIPLIER = {     # 今日基调 -> {倾向: 倍率}；没写的按 1.0
    # 倍率只抬高"今天更常出现的包法"，判断本身不变
    "平静": {},
    "疲惫": {"冷淡": 1.7, "平静": 1.4, "温柔": 1.0, "强撑": 0.3, "委屈": 0.5},
    "脆弱": {"委屈": 4.5, "温柔": 1.3, "强撑": 0.3, "冷淡": 0.4, "固执": 0.9},
    "低落": {"委屈": 3.2, "冷淡": 1.8, "温柔": 0.9, "强撑": 0.25, "固执": 1.0},
    "烦躁": {"强撑": 3.2, "冷淡": 1.8, "温柔": 0.5, "委屈": 0.5, "固执": 0.9},
    "傲娇": {"强撑": 3.4, "固执": 1.4, "温柔": 0.8, "委屈": 0.7, "平静": 0.7},
}
TENDENCY_HOWTO = {          # 包法说明（可以随便改字，这是给人的说明书）
    "平静": "裸句。直接给结论，不加任何铺垫。",
    "温柔": "句首垫一句软话（「没关系的」「慢慢来」），结论一个字不改。",
    "强撑": "嘴硬撑住：心里没底就把话收着说（「……」），逞强用短句收尾；真在发问才用问号，别机械加「对吧」「是不是」，也别每句都叹号。",
    "固执": "用词不换，下一次还是同一句，不补新理由。",
    "委屈": "话变短。删掉修饰，不抱怨，不解释。",
    "冷淡": "只留结论，句首句尾的垫话全部去掉。",
}
TENDENCY_EXAMPLE = {        # 用同一句判断示范不同包法（原文照用，可改）
    "平静": "我相信你",
    "温柔": "没关系的，我相信你",
    "强撑": "……我信你，别让我说第二遍。",
}


def tendency_weights(baseline):
    mult = TENDENCY_MULTIPLIER.get(baseline, {})
    w = {k: v * mult.get(k, 1.0) for k, v in TENDENCY_SHARE.items()}
    s = sum(w.values()) or 1.0
    return {k: v / s for k, v in w.items()}


def draw_tendency(baseline):
    w = tendency_weights(baseline)
    names = list(w)
    return random.choices(names, weights=[w[n] for n in names])[0], w


def tendency_block(baseline):
    """返回 (本轮倾向 prompt 文本, 抽中的倾向名)。"""
    if not EMOTION_ROOT_ENABLED:
        return "", ""
    pick, w = draw_tendency(baseline)
    top = sorted(w.items(), key=lambda kv: -kv[1])[:3]
    dist = " / ".join(f"{k} {v * 100:.0f}%" for k, v in top)
    lines = [f"【本轮说话倾向：{pick}】",
             "底层语言风格、判断、立场、底线一律来自上面的总情绪基底，永不随倾向改变。",
             "倾向只改句子外面那一层，不动句子中间的判断。同一句判断的不同包法："]
    for k in ("平静", "温柔", "强撑"):
        lines.append(f"- {k}：{TENDENCY_EXAMPLE[k]}")
    lines.append(f"本轮用「{pick}」这种包法：{TENDENCY_HOWTO[pick]}")
    lines.append("标点跟语气走：真在问才用「？」，陈述句用「。」；「对吧」「是不是」这类尾缀和叹号都只是偶尔用，不要每句都加。")
    lines.append(f"今日各倾向占比（前三）：{dist}")
    return "\n".join(lines), pick



def emotion_root_block():
    """给聊天 system prompt 用的总基底文本；开关关闭时返回空串。"""
    if not EMOTION_ROOT_ENABLED:
        return ""
    r = EMOTION_ROOT
    axes = " / ".join(f"{k} {v:.2f}" for k, v in r["axes"].items())
    mod = " / ".join(f"{k} 不超过 {v:.2f}" for k, v in r["modulate"].items())
    sig = "\n".join(f"- {s}" for s in r["signature"])
    return ("【总情绪基底 · 恒定，优先级高于任何人格描述里的情绪倾向】\n"
            f"「{r['sentence']}」\n"
            f"内核：{axes}\n"
            "这三个不是并列的情绪标签，是一条因果：因为温柔，所以愿意等；因为没有安全感，"
            "所以明知等不到也会等；因为固执，所以真的等到坟墓前长出树来。\n"
            f"在它之上可以变动的幅度：{mod}\n"
            f"表达签名：\n{sig}")



CHAT_EXIT_WORDS = ("exit", "quit", "q", "退出", "再见")
CHAT_HISTORY_MAX = 12          # 多轮对话最多带最近 12 条消息（约 6 轮）

# ================= 锚点 / 会话连续性 / 审计 常量（专家评审补丁） =================
ANCHOR_SEED = [                 # 首次建表时写入的人格锚点（不参与随机检索、不受衰减）
    ("尘雨，女，20 岁（2007-07-15 生于河南洛阳），身高 167，体重 96 斤，偏瘦。"
     "在洛阳理工学院读大学，开元校区，大二，汉语言文学专业；"
     "不住校，家在开元校区旁边的小区，走路十几分钟到校。"
     "认识栖月，关系刚重新开始。", "persona", 1.0, "seed:persona"),
]

# ================= 关系阶梯（慢变量） =================
RELATION_STAGES = [              # 由「能说什么」定义，不是由「有多爱」定义
    ("陌生人",         "不搭话。"),
    ("熟悉的陌生人",   "知道名字，偶尔说句话。"),
    ("熟悉的人",       "能说几句，但边界分明。"),
    ("不熟朋友",       "经常说话，边界分明的玩笑偶尔开几个。"),
    ("普通朋友",       "经常说话，开玩笑的限制没那么高。"),
    ("熟悉朋友",       "彼此知道对方为人，部分玩笑可以无限制说。"),
    ("超级超级铁兄弟", "基本不说话，但刷到大粪一定要让对方尝尝。"),
]
RELATION_STAGE_INDEX = 5         # 0 起算 -> 第 6 级「熟悉朋友」
RELATION_HISTORY = ("初中同学。2022 年初中毕业时分开，之后四年多没联系；"
                    "2026 年在小区里偶然碰见，发现住同一个小区；"
                    "现在算是个比较熟悉的朋友。")


RELATION_PROGRESS_CAP = 100      # 档内进度上限；到顶也不自动升档（档位只能手动改，不按剧本走）
RELATION_HISTORY_DEPTH = 6       # 给模型看的最近事件条数

# 档内可让的步子：由「档内进度」决定这一级里她能松到哪，不是让好感度直接跳级。
# 设计原则：人类的亲近是靠具体事件挣的（收了东西、没躲、答应了一起去、他记得），
# 不是靠聊得久，也不是靠说「我喜欢你」。
_RELATION_GIVE_LADDER = (
    (10, "已经攒下一点了：可以主动提起他以前做过的事，可以默许他坐得、站得近一点。"),
    (25, "攒得更多了：可以主动问他一件关于他自己的事，问一句就够，问完别追。"),
    (45, "这一级里你已经很松了：可以守着他一会儿，可以不急着走。"),
    (70, "可以破一次例说一句软话，说完马上用一句不认账的话收回来。"),
)


def relation_progress(conn, stage=None):
    """当前档位里已经攒下的进度（0~100）。换档后旧账不计，从 0 开始。"""
    stage = RELATION_STAGE_INDEX if stage is None else int(stage)
    try:
        row = conn.execute("SELECT COALESCE(SUM(delta), 0) FROM relation_ledger WHERE stage=?",
                           (stage,)).fetchone()
    except sqlite3.OperationalError:
        return 0.0
    return max(0.0, min(float(RELATION_PROGRESS_CAP), float(row[0] or 0)))


def relation_events(conn, limit=RELATION_HISTORY_DEPTH, stage=None):
    """账本最近的几笔（时间正序），给提示词用。"""
    stage = RELATION_STAGE_INDEX if stage is None else int(stage)
    try:
        rows = conn.execute(
            "SELECT story_day, kind, delta, evidence FROM relation_ledger"
            " WHERE stage=? ORDER BY id DESC LIMIT ?", (stage, int(limit))).fetchall()
    except sqlite3.OperationalError:
        return []
    return list(reversed(rows))


def _relation_allow(progress):
    """档内进度 -> 这一级里除了基础许可之外，额外松到哪（只给最高的那一档）。"""
    allow = ""
    for floor, text in _RELATION_GIVE_LADDER:
        if progress >= floor:
            allow = text
    return allow


def relation_block(conn=None):
    """关系现状文本：描述边界 + 档内进度 + 这轮允许松到哪，不描述感情。"""
    name, rule = RELATION_STAGES[RELATION_STAGE_INDEX]
    lines = ["【关系现状 · 慢变量，对话里没有明确变化就别动它】",
             f"背景：{RELATION_HISTORY}",
             f"他：{USER_NAME}，在河南大学龙亭校区读旅游专业；平时在开封上学，"
             "放假回洛阳，住同一个小区。",
             f"当前档位：{name}（第 {RELATION_STAGE_INDEX + 1}/{len(RELATION_STAGES)} 级）——{rule}",
             "称呼：叫他「栖月」。这是他全名，就叫栖月——不加「老/小」、不起外号、不简称，"
             "叫全名不是生分，是本来就这么叫。",
             "边界：不装作不认识，也不要越过这一级的热络程度；"
             "这一级该开的玩笑开，越级的称呼和私事别主动碰；档位是一层层挣的，"
             "不会因为一句话就跳上去。"]
    if conn is not None:
        try:
            progress = relation_progress(conn)
            lines.append(
                f"档内进度：{progress:.0f}/{RELATION_PROGRESS_CAP}（只给你自己掂量："
                "别报出来、别拿来开玩笑、别说「我们已经…」）。")
            lines.append(
                "这一轮怎么让：他这轮要是真做了件具体的事（给了你东西、伸手碰你、约好时间、"
                "提起你以前说过的话），你可以让半步回应一下——嘴上照旧不认，动作上让一点就好；"
                "只回应他做过的，他没做过的你别自己加戏；一轮最多让一次，别一次让到底。")
            allow = _relation_allow(progress)
            if allow:
                lines.append(f"额外许可（这个档位里已经挣到的）：{allow}")
            evs = relation_events(conn)
            if evs:
                lines.append("账本上记着的、他做过的事（挣来过的东西，不是他嘴上说的）：")
                for day, kind, delta, ev in evs:
                    lines.append(f"- {day} {kind}：{ev}")
            else:
                lines.append("账本上还没记下什么——他说什么都不算，做过的事才算。")
        except Exception:
            pass
    return "\n".join(lines)


# ---- 好感度事件判定（纯规则，不调 API）：只认「做过的具体事」，不认语气和表白 ----
_REL_GIVE = re.compile(r"送|递|捎|塞给你|买了|带了|留给你|给你带|给你买")
_REL_ACCEPT = re.compile(r"收下|收了|接过|接了|拿着|放这|行|好吧|好啊|可以|嗯")
_REL_TOUCH = re.compile(r"碰|拉|牵|拍|摸|抱|靠|扶|拽|搂|捏|揉|扣|握|抓")
_REL_NO_DODGE = re.compile(r"没躲|没动|没抽|没松|没闪|没退|没躲开|随你|随他|任你|任他|让他|没推开|没挣|不躲|没缩")
_REL_TOGETHER = re.compile(r"一起|陪我|等我|一块|跟你走|带你")
_REL_AGREE = re.compile(r"行|可以|走吧|去|嗯|好")
_REL_REFUSE = re.compile(r"不行|不要|不去|别想|想得美|没门|不愿意")
_REL_RECALL = re.compile(r"你上次说|你之前说|你说过|你不是说|你以前说|你那时候说|你跟我说过")


def _clean_excerpt(text, limit=24):
    """把原话压成一小段当证据：去掉括号（里面多是他自己写的动作）和换行。"""
    t = re.sub(r"[（）()\[\]【】]", "", str(text or "")).replace("\n", " ")
    t = re.sub(r"\s+", " ", t).strip()
    return t[:limit]


def detect_relation_events(user_text, reply, history=None):
    """这一轮有没有值得记一笔的事，返回 [(kind, delta, evidence)]。
    同一类一轮最多一笔；单轮封顶，保证是慢变量、不是刷分。"""
    u, a = str(user_text or ""), str(reply or "")
    if not u or not a:
        return []
    if _REL_REFUSE.search(a[:14]):     # 她当场拒了，这轮不算挣到
        return []
    out = []
    src = _clean_excerpt(u)
    if _REL_GIVE.search(u) and _REL_ACCEPT.search(a):
        out.append(("收下东西", 3.0, f"他给的（{src}），你收了"))
    if _REL_TOUCH.search(u) and _REL_NO_DODGE.search(a):
        out.append(("没躲开", 4.0, f"他伸手（{src}），你没躲"))
    if _REL_TOGETHER.search(u) and _REL_AGREE.search(a):
        out.append(("答应了", 2.0, f"他邀你一起（{src}），你应了"))
    m = _REL_RECALL.search(u)
    if m and history:                  # 他主动提起她以前说过的话：这就是「他记得」
        past = "".join(x.get("content", "") for x in history
                       if isinstance(x, dict) and x.get("role") == "assistant")
        tail = _clean_excerpt(u[m.end():], 20)
        hit = ""
        for n in (4, 3):
            for i in range(max(1, len(tail) - n + 1)):
                sub = tail[i:i + n]
                if sub and sub in past:
                    hit = sub
                    break
            if hit:
                break
        out.append(("他记得", 2.0,
                    f"他提起你以前说过的事（{tail or src}）"
                    + (f"，原话里有「{hit}」" if hit else "")))
    out.sort(key=lambda e: -e[1])
    kept, total = [], 0.0
    for ev in out:                      # 单轮最多 +6，别一晚上把一级刷满
        if total + ev[1] > 6.0:
            continue
        kept.append(ev)
        total += ev[1]
    return kept


def record_relation_events(conn, events, story_day, ts):
    """同事务别处写账本；返回本笔记下的总增量。"""
    total = 0.0
    for kind, delta, ev in events:
        conn.execute(
            "INSERT INTO relation_ledger (ts, story_day, stage, kind, delta, evidence)"
            " VALUES (?,?,?,?,?,?)",
            (ts, story_day, RELATION_STAGE_INDEX, kind, float(delta), ev))
        total += float(delta)
    return total


def show_relation_card(db=None):
    """命令行看关系账本：python3 cyber_subconscious.py relation"""
    conn = sqlite3.connect(str(db or DB_PATH))
    try:
        ensure_schema(conn)
        name, rule = RELATION_STAGES[RELATION_STAGE_INDEX]
        p = relation_progress(conn)
        print(f"关系档位：{name}（{RELATION_STAGE_INDEX + 1}/{len(RELATION_STAGES)}）—— {rule}")
        print(f"档内进度：{p:.0f}/{RELATION_PROGRESS_CAP}")
        evs = conn.execute(
            "SELECT story_day, kind, delta, evidence FROM relation_ledger"
            " WHERE stage=? ORDER BY id DESC LIMIT 12", (RELATION_STAGE_INDEX,)).fetchall()
        if not evs:
            print("账本：空（还没有记下一笔）")
        else:
            print("最近事件（新到旧）：")
            for day, kind, delta, ev in evs:
                print(f"  {day}  {kind} +{delta:.0f}  {ev}")
        nxt = next(((f, t) for f, t in _RELATION_GIVE_LADDER if f > p), None)
        if nxt:
            print(f"再攒 {nxt[0] - p:.0f} 点解锁：{nxt[1]}")
        else:
            print("这一级能松的都松完了；再往上得手动改 RELATION_STAGE_INDEX。")
    finally:
        conn.close()


RETRIEVE_TOP_K = 5              # 聊天注入的检索条数（1 条确定性最近 + 其余按相关度激活）
# ---- 稀疏检索（仿 MoE 门控：只激活需要的专家，不全库过一遍） ----
SPARSE_GATE_TOP = 2             # 最多激活几个记忆簇（chapter 为空时按 type 分簇）
SPARSE_REL_WEIGHT = 0.65        # 簇内排序：相关度占比，其余按有效权重
SPARSE_REL_MIN = 1.0            # 相关度门槛，低于它算"没命中"，退回旧行为
SPARSE_RECENT_POOL = 40         # 高权重候选池（用来选那条"确定性最近"）
SPARSE_MAX_ROWS = 300           # 门控命中的节点上限，防大词把池子灌爆
SPARSE_STOP_DF = 0.30           # df 超过全库 30% 的词没有区分度，不参与门控
RANDOM_LAYER_TYPES = ("日常", "训练")   # 随机只发生在日常/训练层；苦难与锚点不参与随机
# ---- 会话历史分块（2026-12-03）：撤回只动最后一块，摘要永不回头改 ----
SESSION_CHUNK_MSGS = 120          # 每块 120 条消息（60 轮）；两块同时保留原文
SESSION_MAX_RAW_CHUNKS = 2        # 同时保留的未压缩块数（=2 块 x 120 条）
SESSION_COMPRESS_DELAY = int(os.getenv("CS_COMPRESS_DELAY", "600"))
# 第 3 块开始时最老块才排进队列，再延后 600s（10 分钟）才真正并进摘要；
# 这样"撤回上一轮"永远只删最后一块里的两条，不需要改滚动摘要。
SESSION_COMPRESS_AT = SESSION_CHUNK_MSGS      # 兼容旧引用
SESSION_COMPRESS_CHUNK = SESSION_CHUNK_MSGS   # 兼容旧引用（压缩以整块为单位）
AUDIT_SAMPLE_PCT = 0.05         # 抽检比例
AUDIT_SAMPLE_MIN = 10           # 抽检最少条数
EMOTION_EXPRESS = {             # 基调 -> 表达强度（API 缺失/本地降级时的兜底）
    "平静": 0.6, "疲惫": 0.3, "脆弱": 0.25, "傲娇": 0.7,
    "兴奋": 0.9, "低落": 0.2, "烦躁": 0.5,
}

SUMMARY_SYSTEM_PROMPT = """你是《赛博潜意识》的会话压缩器。把"旧摘要 + 一段旧对话"合并成新的滚动摘要。
只输出一个 JSON 对象，不要任何其他文字：
{"summary": "不超过 500 字：双方身份、关系进展、重要约定、共同经历与情绪状态",
 "open_topics": ["未完成/被搁置的话题，每条 15 字内；没有则空数组"]}
规则：保留"约定、承诺、未说完的话、情绪关键点"；删除寒暄与已解决的小事。"""

AUDIT_SYSTEM_PROMPT = """你是《赛博潜意识》的记忆审计员。给你一批记忆节点，逐条打分并找矛盾。
只输出一个 JSON 对象，不要任何其他文字：
{"items": [{"id": 12, "confidence": 0.8, "issue": "内容含糊/情绪渲染过度/客观可信"}],
 "conflicts": [{"a": 12, "b": 30, "note": "两处对同一事件的说法互相矛盾，10 字内"}]}
规则：
- confidence 0~1：这条记忆作为"事实"有多可信（对话片段里顺口说的话置信度低于 0.6；明确交代过的设定/事实置信度 0.8~1.0）。
- 只输出真正矛盾的条目对（同一件事两种说法/时间线冲突）；同话题不同侧面不算。
- 没问题的条目不输出；issue 给置信度 <0.8 的条目各一句话原因。"""

# ================= M2.5 补全常量 =================
SUPPRESS_WEIGHT = 0.025          # 创伤压抑后的意识权重
RESURGE_GAIN = 0.10              # 被压抑节点每次浮出回升量（死灰复燃）
RESURGE_THRESHOLD = 0.20         # 权重回到 0.2 -> 打入小黑屋
PRISON_DAYS = 90                 # 大牢静默天数
# 小黑屋（quarantine）不是无期徒刑：隔离期满放回意识（权重极低、保留 recurrence），
# 再次被极端负面压抑（recurrence 累加）后又一次死灰复燃冲过阈值 -> 才锁大牢。
QUARANTINE_DAYS = float(os.environ.get("CS_QUARANTINE_DAYS", "30"))
PAROLE_WEIGHT = 0.01             # 假释/解除隔离后放回意识的权重
EXTREME_SUPPRESS_STRENGTH = 0.7  # 触发创伤压抑的极端情绪强度
CAUSAL_NEIGHBOR_K = 15           # 邻居切片：每个核心最多带 15 个语义最相关节点（防爆炸，绝不整库塞给模型）
CAUSAL_ACCEPT_PER_BATCH = 3      # 每批正式入表的连线上限：前 3 条立即采纳
CAUSAL_OUTPUT_MAX = 8            # 每批请求大模型输出的连线数上限（超出部分进待复核队列，不丢弃）
CAUSAL_RETRIES = 4               # 因果抽取失败重试次数（带修复反馈，绝不降级）
CAUSAL_RETRY_BASE_DELAY = 2.0    # 重试基础等待秒数（逐次递增）
CAUSAL_AUTO_ROUNDS = 20          # 每日自动维护的因果轮数（省 token）
CAUSAL_QUOTA = ("日常", "日常", "日常", "训练", "苦难")   # 每 5 轮核心强制配额：3 日常 / 1 训练 / 1 苦难

# ---- 待复核队列硬上限：数量绝不能超过记忆节点数 ----
# 队列满时新的候选线不排队，直接走「第二次甄别」：通过 -> 写入正式表（采纳），拒绝 -> 丢弃。
PENDING_CAP_RATIO = 1.0        # 上限 = 记忆节点数 × 该比例（用户定死：1.0，不能超）
# ---- 因果线增量更新：新记忆入库即入队，聊完安静后按队列定向补链 ----
CAUSAL_TICK_IDLE = float(os.environ.get("CS_CAUSAL_TICK_IDLE", "600"))      # 最后一条消息后安静多少秒才开始补
CAUSAL_TICK_INTERVAL = float(os.environ.get("CS_CAUSAL_TICK_INTERVAL", "120"))  # 守护线程检查间隔
CAUSAL_TICK_LIMIT = int(os.environ.get("CS_CAUSAL_TICK_LIMIT", "6"))       # 每轮最多补几条新记忆
CAUSAL_INCREMENTAL_ON = os.environ.get("CS_CAUSAL_INCREMENTAL", "1") != "0"  # =0 整体关闭增量建链
CAUSAL_QUEUE_MAX_TRIES = 3     # 队列条目最多重试次数，连续失败就丢弃（防毒条目堵队列）
CAUSAL_KICK_LIMIT = int(os.environ.get("CS_CAUSAL_KICK_LIMIT", "3"))  # 聊天/刷新页面时懒触发，每批最多补几条
PENDING_CONSUME_MAX = 50          # 每次 graph 启动时复核待定队列的条数上限（防无限膨胀）
PENDING_STARVE_DAYS = float(os.environ.get("CS_PENDING_STARVE_DAYS", "3"))
# 防饿死：超过 N 天没被复核的待复核条目强制插队到队首（按时间先补），
# 其余仍按 weight 降序；避免「高权重优先」在稳态下把低权重尾部永远压在队里。
PENDING_DRAIN_RATIO = 0.5         # 新库阶段每次复核队列的比例（随库龄递减，最终回稳态）
REINDUCE_BATCH = 6               # 重新归纳：每次 API 处理的对话条数
NEW_DB_DAYS = 30                  # 库龄低于此天数视为新库；复核比例从 50% 线性降到稳态
HUB_OUT_DEGREE = 15              # 枢纽判定：出度 ≥15（一个节点指向 ≥15 个结果）
HUB_SALIENCE = 0.8               # 枢纽判定：道德显著性 ≥0.8
HUB_NEIGHBOR_TOTAL = 45          # 枢纽专场要覆盖的语义邻居总数（=3 窗口 ×15）
HUB_MAX_WINDOWS = 3              # 每个枢纽专场的窗口硬上限
HUB_MAX_HUBS = 20                # 每轮运行枢纽专场处理的节点数硬上限
NARRATE_MIN_SIZE = 3             # 叙事包最少节点数
NARRATE_MAX_PACKS = 3            # 每次沉淀最多打包数
JANITOR_MIN_LEN = 80             # 长节点拆分阈值（字符）
JANITOR_FILLERS = ("嗯", "呃", "哦", "那个", "就是", "这个", "然后")
NARRATE_KEYWORDS = {
    "苦难": ("病", "医院", "身体", "疼", "痛", "虚弱", "噩梦", "梦", "哭", "害怕", "死", "伤"),
    "训练": ("跑", "锻炼", "训练", "学习", "练习", "累"),
    "日常": ("一起", "吃", "看", "聊", "玩", "笑"),
}

CAUSAL_SYSTEM_PROMPT = """你是《赛博潜意识》的记忆管家，负责从一组跨越时间的记忆节点中抽取因果连线。
每个节点格式：#编号 [类型] 内容（标【核心】的节点是本轮重点）
输出一个 JSON 数组（确实没有任何因果时才输出 []），不要其他文字：
[{"from": 12, "to": 18, "weight": 0.7, "reason": "10字内"}]
规则：
- from 与 to 都必须是给定编号；from=原因节点，to=结果节点，时间先后按语义判断，编号不要求有序。
- 节点末尾若带 @日期，表示该记忆的发生时间，以此判断先后；没带 @日期 的按语义推断。
- 只连"因果/承接/导致"关系；平行并列、单纯相似的节点不要连。但只要存在先后承接（原因->后果），就必须连，哪怕强度只有 0.1~0.3。
- weight 0.1~1.0 表示因果强度。强度低不等于不重要：创伤后遗、习惯养成这类"慢因果"常常就是 0.2~0.4，不要因为强度低而跳过。
- 【核心】节点是转折点时，必须尽量找出它导致的至少 2 个不同结果，每条单独成线（一对多）。
- 苦难类节点（病痛、噩梦、恐惧、离别）是重点挖掘对象：优先找"苦难->苦难"（创伤引发新创伤）、"苦难->日常/训练"（病痛打断生活、噩梦影响白天）的连锁，跨类型照连。
- 大胆发现跨越阶段的远距离因果：不同话题、相隔很久的节点之间也可能存在深层因果。
- 每批最多 8 条，按因果强度从高到低排序输出；系统会立即采纳前 3 条，其余进入待复核队列（不会被丢弃）。"""

PENDING_REVIEW_SYSTEM_PROMPT = """你是《赛博潜意识》的记忆管家。下面是一批"候选因果连线"（之前因单批额度限制被暂存待复核），请逐条给出复核结论。
每条格式：#源编号 内容 -> #目标编号 内容（强度 0.6）理由：xxx
只输出一个 JSON 数组，所有条目都必须包含在内，不要其他文字：
[{"from": 12, "to": 18, "accept": true, "weight": 0.7, "reason": "10字内"}]
规则：
- 复核标准与首次判定一致：只保留真正"因果/承接/导致"的关系；平行并列、单纯相似的拒绝。
- 时间先后按语义与内容判断；苦难引发的后续变化（创伤后遗、病痛打断生活、噩梦影响白天）即使强度 0.1~0.4 也应保留。
- accept=true 表示通过（写入正式图谱），accept=false 表示拒绝（直接删除）。
- 通过条目的 weight 给复核后的强度（0.1~1.0），拒绝条目的 weight 给 0。"""


NARRATIVE_SYSTEM_PROMPT = """你是《赛博潜意识》的沉淀引擎。给定一组跨越较长时间、主题相关的记忆节点，
打包成一个"宏观叙事包"。只输出一个 JSON 对象，不要其他文字：
{"title": "近三年的自我损耗", "summary": "60字内", "reason": "15字内"}"""

JANITOR_SYSTEM_PROMPT = """你是《赛博潜意识》的记忆管家。把一段冗长的对话日志清洗成独立记忆节点。
只输出一个 JSON 数组（1~4 个元素），不要其他文字：
[{"content": "独立记忆一句（30字内）", "type": "日常|训练|苦难", "moral_salience": 0.4, "valence": "中性", "reason": "5字内"}]
规则：丢弃寒暄废话；每个节点是一条能独立回想的具体记忆；type/moral_salience/valence 规则同前。"""

CHUNK_ROUNDS = 20          # TXT 每 20 轮对话切一块记忆
API_URL = "https://api.deepseek.com/chat/completions"
API_MODEL = "deepseek-chat"
API_TEMPERATURE = 0.35   # 0.3 -> 0.35：只在采样上给一点新鲜度，别指望它治重复
# 重复惩罚：她的回复短（20~50 字），模型的惯性动作（「看他一眼」「顿了顿」）靠提示词压不住，
# 得在采样层给惩罚。0.4/0.2 是保守值；过大会让中文词序变怪，别超过 0.5。
API_FREQUENCY_PENALTY = 0.4
API_PRESENCE_PENALTY = 0.2
# 括号动作去重：最近几条回复里出现过的动作，本轮不再给
ACTION_BAN_LOOKBACK = 6
MAX_RETRIES = 3

SOURCE_TXT = "txt:第二世_1"
CHAPTER_TXT = "角色扮演待命"
SOURCE_JSON = "sharegpt"

SPEAKER_TXT = {"USER": "栖月", "ASSISTANT": "尘雨"}
SPEAKER_JSON = {"human": "七月", "user": "七月",
                "gpt": "尘雨", "assistant": "尘雨", "chatgpt": "尘雨"}

EXTRA_COLUMNS = {           # M2 迁移列（旧库自动补，不影响已有数据）
    "source": "TEXT", "chapter": "TEXT", "moral_salience": "REAL",
    "valence": "TEXT", "classifier": "TEXT", "classified_at": "REAL",
    # M2.5 防御机制列（创伤压抑 / 小黑屋 / 大牢 / 假释）
    "status": "TEXT DEFAULT 'normal'",
    # M4 前置：记忆发生时间戳（新记忆写入；老库自动补 NULL 列，已有行不动）
    "event_time": "REAL",
    "status_changed_at": "REAL",
    "prison_until": "REAL",
    "recurrence": "INTEGER DEFAULT 0",
    # 专家评审补丁：置信度（记忆作为事实的可信度）+ 矛盾分组（冲突记忆不静默覆盖）
    "confidence": "REAL NOT NULL DEFAULT 1.0",
    # 圆柱归属模型：trunk_pos = 区域内的位置（0=纯自身端，1=朝向相邻锚点端）
    "trunk_pos": "REAL",
    "trunk_why": "TEXT",
    "conflict_group": "TEXT",
    # 记忆分层（2026-12-08）：layer=daily/episode/narrative；pending=1 表示待压缩碎片
    "layer": "TEXT", "pending": "INTEGER DEFAULT 0",
    # 2026-12-08 追加：提及计数（反复提及触发经验点）+ 值不值得记（事件=1，纯流水=0）
    "mention_count": "INTEGER DEFAULT 0", "memorable": "INTEGER DEFAULT 0",
}

SEED_MEMORIES = [           # M1 初始记忆（库为空时写入）
    ("早上在楼下便利店买了豆浆和饭团，老板娘多送了我一颗糖。", 0.70, "日常"),
    ("复习线性代数第三章：矩阵的秩与线性方程组解的结构。", 0.25, "训练"),
    ("深夜被噩梦惊醒，梦见自己在无尽楼梯上奔跑，始终到不了出口。", 0.05, "苦难"),
]

SYSTEM_PROMPT = """你是《赛博潜意识》记忆系统的分类管理员，负责给一段双人角色扮演对话片段打记忆标签。
对话双方：栖月（用户，20岁男性）与尘雨（20岁青年，体质偏弱）。

任务：
1. type 三选一：
   - "日常"：生活琐事、闲聊、平静或轻快的互动；
   - "训练"：练习、学习、运动、体力消耗、坚持与进步；
   - "苦难"：痛苦、创伤、压抑、病弱、恐惧、梦魇、哭泣、离别等负面体验。
2. moral_salience（0~1 小数）：用朴素道德直觉评估这段记忆的道德冲击强度。
   参考六种道德基础：关爱/伤害、公平/欺骗、忠诚/背叛、权威/颠覆、圣洁/堕落、自由/压迫。
   触及的基础越多、冲击越深，分值越高：
   纯日常寒暄 0~0.2；轻微情绪波动 0.3~0.5；明显道德冲击 0.6~0.8；重大道德事件 0.9~1.0。
3. valence 三选一："正面" / "负面" / "中性"。
4. reason：一句话理由，20 字以内。

只输出一个 JSON 对象，不要任何其他文字：
{"type": "日常|训练|苦难", "moral_salience": 0.5, "valence": "正面|负面|中性", "reason": "..."}"""


# ================= 数据库基础 =================
def ensure_schema(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS memory_nodes (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            content         TEXT    NOT NULL,
            base_weight     REAL    NOT NULL,
            current_weight  REAL    NOT NULL,
            type            TEXT    NOT NULL CHECK (type IN ('日常', '训练', '苦难')),
            last_decay_time REAL    NOT NULL
        )
    """)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(memory_nodes)")}
    for name, typ in EXTRA_COLUMNS.items():
        if name not in cols:
            conn.execute(f"ALTER TABLE memory_nodes ADD COLUMN {name} {typ}")
    # 3级经验点（记忆树）：一个经验点是一池权重，成员节点按份额分（像股权，会稀释）
    conn.execute("""
        CREATE TABLE IF NOT EXISTS experience_points (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            title        TEXT NOT NULL,
            summary      TEXT,
            pool_weight  REAL NOT NULL DEFAULT 0.7,
            member_count INTEGER NOT NULL DEFAULT 0,
            created_at   REAL,
            updated_at   REAL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS experience_members (
            exp_id   INTEGER NOT NULL,
            node_id  INTEGER NOT NULL,
            share    REAL NOT NULL,
            joined_at REAL,
            PRIMARY KEY (exp_id, node_id)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS emotion_daily (
            date       TEXT PRIMARY KEY,
            baseline   TEXT NOT NULL,
            tension    REAL NOT NULL,
            ceiling    REAL NOT NULL,
            reason     TEXT,
            created_at REAL NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS causal_links (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            from_node  INTEGER NOT NULL,
            to_node    INTEGER NOT NULL,
            weight     REAL NOT NULL DEFAULT 0.3,
            reason     TEXT,
            created_at REAL NOT NULL,
            UNIQUE(from_node, to_node)
        )
    """)
    # ---- 存储层革命：因果关系正式表（旧 causal_links 仅保留兼容，不再写入）----
    conn.execute("""
        CREATE TABLE IF NOT EXISTS causal_relations (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            source_id INTEGER NOT NULL,
            target_id INTEGER NOT NULL,
            weight    REAL NOT NULL DEFAULT 0.3,
            why       TEXT,
            UNIQUE(source_id, target_id)
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_causal_rel_src ON causal_relations(source_id)")
    # ---- 截断回收队列：被截断的候选连线不丢弃，进待复核（未来小模型初筛的喂料队列）----
    conn.execute("""
        CREATE TABLE IF NOT EXISTS causal_pending (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            source_id  INTEGER NOT NULL,
            target_id  INTEGER NOT NULL,
            weight     REAL NOT NULL DEFAULT 0.3,
            why        TEXT,
            created_at REAL NOT NULL,
            UNIQUE(source_id, target_id)
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_causal_pending_src ON causal_pending(source_id)")
    # ---- 增量建链队列：新记忆入库后先排队，聊完安静下来按队列定向补因果线 ----
    conn.execute("""
        CREATE TABLE IF NOT EXISTS causal_queue (
            node_id    INTEGER PRIMARY KEY,
            created_at REAL NOT NULL,
            tries      INTEGER NOT NULL DEFAULT 0
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS graph_meta (
            key   TEXT PRIMARY KEY,
            value TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS narrative_packs (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            title      TEXT NOT NULL,
            summary    TEXT,
            node_ids   TEXT NOT NULL,
            node_count INTEGER NOT NULL DEFAULT 0,
            span_days  REAL NOT NULL DEFAULT 0,
            salience   REAL NOT NULL DEFAULT 0,
            reason     TEXT,
            created_at REAL NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS sensor_events (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            sensor     TEXT NOT NULL,
            value      REAL,
            note       TEXT,
            created_at REAL NOT NULL
        )
    """)
    # ---- 锚点层：人格/事实锚点，不衰减、不参与随机检索，每轮低 token 恒定注入 ----
    conn.execute("""
        CREATE TABLE IF NOT EXISTS anchor_facts (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            content    TEXT NOT NULL,
            kind       TEXT NOT NULL DEFAULT 'fact' CHECK (kind IN ('persona','fact')),
            confidence REAL NOT NULL DEFAULT 1.0,
            pinned     INTEGER NOT NULL DEFAULT 1,
            source     TEXT,
            created_at REAL NOT NULL,
            updated_at REAL
        )
    """)
    # ---- 会话连续性：滚动摘要 + 未完成话题栈 + 最近消息历史 ----
    conn.execute("""
        CREATE TABLE IF NOT EXISTS session_state (
            session_id      TEXT PRIMARY KEY,
            rolling_summary TEXT,
            open_topics     TEXT,
            history         TEXT,
            message_count   INTEGER NOT NULL DEFAULT 0,
            updated_at      REAL NOT NULL
        )
    """)
    # ---- session_state 增列：分块历史（chunks 为 JSON 数组；老库按 history 自动迁移）----
    try:
        conn.execute("ALTER TABLE session_state ADD COLUMN chunks TEXT")
    except sqlite3.OperationalError:
        pass
    # ---- 矛盾待定区：冲突记忆不静默覆盖，成对挂起待复核 ----
    conn.execute("""
        CREATE TABLE IF NOT EXISTS conflict_zones (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            node_a     INTEGER NOT NULL,
            node_b     INTEGER NOT NULL,
            note       TEXT,
            status     TEXT NOT NULL DEFAULT 'open',
            created_at REAL NOT NULL,
            UNIQUE(node_a, node_b)
        )
    """)
    # ---- emotion_daily 增列：表达强度（基调是风格+检索偏向，不再压死回复情绪上限）----
    try:
        conn.execute("ALTER TABLE emotion_daily ADD COLUMN express REAL NOT NULL DEFAULT 0.5")
    except sqlite3.OperationalError:
        pass
    # ---- 原始对话流水（只写不读）：记忆节点是压缩过的 44 字摘要，
    #      训练要的是"七月原话 + 她原话 + 当时的情境"。这张表只做留档，
    #      不参与检索、不进上下文，导出用 export_dialogue.py。
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dialogue_log (
            id             INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id     TEXT,
            ts             REAL NOT NULL,
            story_day      TEXT,
            stage          INTEGER,
            baseline       TEXT,
            user_text      TEXT NOT NULL,
            reply          TEXT NOT NULL,
            image          INTEGER NOT NULL DEFAULT 0,
            memory_node_id INTEGER,
            memory_ids     TEXT,
            ctx            TEXT,
            turn_index     INTEGER,
            source         TEXT NOT NULL DEFAULT 'chat:web'
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_dialogue_ts ON dialogue_log(ts)")
    # ---- 关系账本（只增不减）：好感度不是自动涨的数字，是「他做过什么、她收没收」攒出来的。
    #      stage 记录发生时的档位；换档后旧账不计，档内进度从 0 重新开始。
    conn.execute("""
        CREATE TABLE IF NOT EXISTS relation_ledger (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            ts         REAL NOT NULL,
            story_day  TEXT,
            stage      INTEGER NOT NULL,
            kind       TEXT NOT NULL,
            delta      REAL NOT NULL,
            evidence   TEXT
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_relation_stage ON relation_ledger(stage, id)")
    # 锚点种子：只在表为空时写入一次，绝不覆盖用户手动锚点
    if conn.execute("SELECT COUNT(*) FROM anchor_facts").fetchone()[0] == 0:
        now = time.time()
        for content, kind, conf, src in ANCHOR_SEED:
            conn.execute("INSERT INTO anchor_facts (content, kind, confidence, pinned, source,"
                         " created_at) VALUES (?,?,?,1,?,?)", (content, kind, conf, src, now))
    conn.commit()


def has_salience(conn):
    return "moral_salience" in {r[1] for r in conn.execute("PRAGMA table_info(memory_nodes)")}


def _auto_export_dialogue(db_path):
    """每写完一轮对话（或撤回上一轮）自动刷新导出 JSON 快照。
    只读 memory.db、原子写目标文件；失败只打日志，绝不影响聊天。
    生产库 -> 导出/第三世对话导出.json；其他库（测试副本）-> 库旁边 导出/对话导出.json，
    这样测试永远碰不到生产导出文件。"""
    try:
        import importlib.util
        base = Path(__file__).resolve().parent
        mod = sys.modules.get("_cs_export_dialogue")
        if mod is None:
            spec = importlib.util.spec_from_file_location(
                "_cs_export_dialogue", base / "export_dialogue.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            sys.modules["_cs_export_dialogue"] = mod
        dbp = Path(db_path).resolve()
        if dbp == DB_PATH.resolve():
            out = dbp.parent / "导出" / "第三世对话导出.json"
        else:
            out = dbp.parent / "导出" / "对话导出.json"
        n, _payload = mod.export_to(dbp, out)
        sys.stderr.write(f"[导出] 对话 JSON 已更新（{n} 轮）-> {out}\n")
        return n
    except Exception:
        sys.stderr.write("[导出] 自动导出失败（不影响聊天）：\n")
        traceback.print_exc(file=sys.stderr)
        return 0


def insert_records(conn, records):
    """records: [(content, type, salience, valence, classifier, source, chapter), ...]
    按 content 去重批量插入，返回 (新增数, 跳过数)。
    event_time 按导入顺序递增，保留每批内部的先后关系。"""
    existing = {r[0] for r in conn.execute("SELECT content FROM memory_nodes")}
    now = time.time()
    new_rows, skipped = [], 0
    for i, (content, mtype, sal, valence, cls, source, chapter) in enumerate(records):
        if content in existing:
            skipped += 1
            continue
        w = TRUNK_WEIGHT[mtype]
        new_rows.append((content, w, w, mtype, now, source, chapter, sal, valence, cls, now,
                         now + i))
    if new_rows:
        conn.executemany(
            "INSERT INTO memory_nodes (content, base_weight, current_weight, type, last_decay_time,"
            " source, chapter, moral_salience, valence, classifier, classified_at, event_time,"
            " layer, pending)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [r + (LAYER_EPISODE, 0) for r in new_rows])
        conn.commit()
    return len(new_rows), skipped


# ================= M1 核心 =================
def seed_if_empty(conn):
    if conn.execute("SELECT COUNT(*) FROM memory_nodes").fetchone()[0] == 0:
        now = time.time()
        conn.executemany(
            "INSERT INTO memory_nodes (content, base_weight, current_weight, type, last_decay_time,"
            " event_time, layer, pending) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [(c, w, w, t, now, now, LAYER_EPISODE, 0) for c, w, t in SEED_MEMORIES])
        conn.commit()
        print(f"[初始化] 记忆库为空，已写入 {len(SEED_MEMORIES)} 条初始记忆（日常0.7/训练0.25/苦难0.05）。\n")


def list_all(conn):
    return conn.execute(
        "SELECT id, content, base_weight, current_weight, type, last_decay_time"
        " FROM memory_nodes ORDER BY current_weight DESC").fetchall()


def print_all(rows, title="当前记忆库", max_show=12):
    print(f"===== {title} =====")
    for rid, content, bw, cw, t, _last in rows[:max_show]:
        print(f"  #{rid} [{t}] 基础 {bw:.2f} / 当前 {cw:.4f} | {content[:60]}")
    if len(rows) > max_show:
        print(f"  ...（其余 {len(rows) - max_show} 条省略）")
    print()


def _db_path_of(conn):
    """从连接反推库文件路径（:memory: 或临时库返回 None）。"""
    try:
        for row in conn.execute("PRAGMA database_list"):
            if row[1] == "main" and row[2]:
                return row[2]
    except sqlite3.Error:
        pass
    return None


def half_life_hours(layer, salience=0.0):
    """按层/冲击强度给半衰期（小时）；None = 不衰减。"""
    if layer == LAYER_NARRATIVE:
        return None
    if layer == LAYER_DAILY:
        return FLOW_HALF_LIFE_DAYS * 24.0
    sal = 0.0 if salience is None else max(0.0, min(1.0, float(salience)))
    if sal >= IMPACT_SALIENCE:
        days = (IMPACT_HALF_LIFE_MIN + (sal - IMPACT_SALIENCE)
                / max(1e-9, 1.0 - IMPACT_SALIENCE)
                * (IMPACT_HALF_LIFE_MAX - IMPACT_HALF_LIFE_MIN))
    else:
        days = EPISODE_HALF_LIFE_MIN + sal * (EPISODE_HALF_LIFE_MAX - EPISODE_HALF_LIFE_MIN)
    return days * 24.0


def _exp_member_ids(conn):
    try:
        return {r[0] for r in conn.execute("SELECT node_id FROM experience_members")}
    except sqlite3.OperationalError:
        return set()


def _normalize_exp(conn, exp_id):
    """份额归一化（总份额=1），并同步成员数与池子权重。"""
    rows = conn.execute("SELECT node_id, share FROM experience_members WHERE exp_id=?",
                        (exp_id,)).fetchall()
    total = sum(max(0.0, r[1] or 0.0) for r in rows)
    if rows and total > 0:
        for nid, share in rows:
            conn.execute("UPDATE experience_members SET share=? WHERE exp_id=? AND node_id=?",
                         (max(0.0, share or 0.0) / total, exp_id, nid))
    conn.execute("UPDATE experience_points SET member_count=?, updated_at=? WHERE id=?",
                 (len(rows), time.time(), exp_id))


def refresh_experience_weights(conn):
    """成员权重 = 经验点池权重 × 份额（像股权；不随时间衰减，只随稀释/买新股变化）。"""
    try:
        rows = conn.execute("SELECT id, pool_weight FROM experience_points").fetchall()
    except sqlite3.OperationalError:
        return 0
    now = time.time()
    for exp_id, pool in rows:
        for nid, share in conn.execute(
                "SELECT node_id, share FROM experience_members WHERE exp_id=?", (exp_id,)).fetchall():
            conn.execute("UPDATE memory_nodes SET current_weight=?, last_decay_time=? WHERE id=?",
                         (max(0.0, (pool or EXPERIENCE_POOL) * (share or 0.0)), now, nid))
    return len(rows)


def _buy_share(conn, exp_id, node_id):
    """老成员被再次确认：当前权重 +5%（买新股），再把其他股东按比例稀释回来。"""
    row = conn.execute("SELECT share FROM experience_members WHERE exp_id=? AND node_id=?",
                       (exp_id, node_id)).fetchone()
    if not row:
        return False
    conn.execute("UPDATE experience_members SET share=? WHERE exp_id=? AND node_id=?",
                 (max(0.0, (row[0] or 0.0) * (1.0 + EXPERIENCE_BUY_RATE)), exp_id, node_id))
    _normalize_exp(conn, exp_id)
    refresh_experience_weights(conn)
    return True


def _join_experience(conn, exp_id, node_id, silent=True):
    """新故事加进经验点：新成员均分，老成员按 n/(n+1) 稀释（融资分股权）。"""
    if conn.execute("SELECT 1 FROM experience_members WHERE exp_id=? AND node_id=?",
                    (exp_id, node_id)).fetchone():
        return _buy_share(conn, exp_id, node_id)
    n = conn.execute("SELECT COUNT(*) FROM experience_members WHERE exp_id=?",
                     (exp_id,)).fetchone()[0]
    conn.execute("UPDATE experience_members SET share=share*? WHERE exp_id=?",
                 (n / (n + 1.0), exp_id))
    conn.execute("INSERT INTO experience_members (exp_id, node_id, share, joined_at)"
                 " VALUES (?,?,?,?)", (exp_id, node_id, 1.0 / (n + 1.0), time.time()))
    _normalize_exp(conn, exp_id)
    refresh_experience_weights(conn)
    if not silent:
        print(f"[经验点] #{node_id} 加入经验点 #{exp_id}，老成员被稀释（{n}->{n + 1} 份）")
    return True


def create_experience(conn, node_ids, summary="", title="", silent=True):
    """把反复提及的几条故事总结成一个 3 级经验点（长期记忆）。"""
    ids = []
    for nid in node_ids:
        try:
            nid = int(nid)
        except (TypeError, ValueError):
            continue
        if nid not in ids and conn.execute("SELECT 1 FROM memory_nodes WHERE id=?",
                                           (nid,)).fetchone():
            ids.append(nid)
    if len(ids) < 2:
        return None
    contents = [r[0] for r in conn.execute(
        "SELECT content FROM memory_nodes WHERE id IN (%s) ORDER BY id"
        % ",".join("?" * len(ids)), ids)]
    if not title:
        title = (contents[0] if contents else "经验")[:40]
    if not summary:
        summary = "；".join((c or "").strip().replace("\n", " ")[:80] for c in contents[:5])[:400]
    now = time.time()
    cur = conn.execute("INSERT INTO experience_points (title, summary, pool_weight, member_count,"
                       " created_at, updated_at) VALUES (?,?,?,?,?,?)",
                       (title, summary, EXPERIENCE_POOL, len(ids), now, now))
    exp_id = cur.lastrowid
    for i, nid in enumerate(ids):
        conn.execute("INSERT INTO experience_members (exp_id, node_id, share, joined_at)"
                     " VALUES (?,?,?,?)", (exp_id, nid, 1.0 / len(ids), now))
    _normalize_exp(conn, exp_id)
    refresh_experience_weights(conn)
    db = _db_path_of(conn)
    if db:
        _append_compress_log(db, {
            "ts": now, "time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now)),
            "kind": "experience_create", "exp_id": exp_id, "title": title,
            "summary": summary, "node_ids": ids, "pool": EXPERIENCE_POOL,
            "shares": {str(n): round(1.0 / len(ids), 4) for n in ids}})
    if not silent:
        print(f"[经验点] 新建 #{exp_id}「{title}」，{len(ids)} 条故事各占 "
              f"{EXPERIENCE_POOL / len(ids):.3f}")
    return exp_id


def experience_tick(conn, node_id, silent=True):
    """提及满 EXPERIENCE_TRIGGER 次 -> 把这条和它的因果邻居总结成经验点；已是成员则买新股。"""
    row = conn.execute("SELECT COALESCE(mention_count,0) FROM memory_nodes WHERE id=?",
                       (node_id,)).fetchone()
    if not row or row[0] < EXPERIENCE_TRIGGER:
        return None
    mem = conn.execute("SELECT exp_id FROM experience_members WHERE node_id=?",
                       (node_id,)).fetchone()
    if mem:
        _buy_share(conn, mem[0], node_id)
        return mem[0]
    try:
        nids = [r[0] for r in conn.execute(
            "SELECT target_id FROM causal_relations WHERE source_id=?"
            " UNION SELECT source_id FROM causal_relations WHERE target_id=?"
            " LIMIT 4", (node_id, node_id))]
    except sqlite3.OperationalError:
        nids = []
    ids = [node_id] + [n for n in nids if n != node_id]
    if len(ids) < 2:
        return None
    exp_id = create_experience(conn, ids, silent=silent)
    return exp_id


def reinforce_nodes(conn, ids, silent=True):
    """检索命中 = 再次提及：重置遗忘曲线、计数；满 5 次触发经验点（老成员买新股）。"""
    hit = 0
    now = time.time()
    for nid in ids or []:
        try:
            nid = int(nid)
        except (TypeError, ValueError):
            continue
        row = conn.execute("SELECT COALESCE(layer,''), COALESCE(mention_count,0)"
                           " FROM memory_nodes WHERE id=?", (nid,)).fetchone()
        if not row:
            continue
        layer, _cnt = row
        if layer == LAYER_NARRATIVE:
            continue
        conn.execute("UPDATE memory_nodes SET last_decay_time=?,"
                     " mention_count=COALESCE(mention_count,0)+1 WHERE id=?", (now, nid))
        hit += 1
        try:
            experience_tick(conn, nid, silent=silent)
        except Exception:
            traceback.print_exc()
    conn.commit()
    refresh_experience_weights(conn)
    conn.commit()
    return hit


def decay_all(conn):
    """遗忘衰减（2026-12-08 死值版）：

    - 流水（daily）：半衰期 3 天；纯流水（memorable=0）触底 0.02 -> 删除（写日志）；
    - 事件/记忆点（episode）：半衰期 30~90 天，salience 越高越慢；
      冲击记忆（salience>=0.9）：256~365 天；
    - 长期叙事（narrative）与经验点成员（3级）：不随时间衰减（成员权重由池份额算）；
    - 再次提及会重置曲线（见 reinforce_nodes），经验点成员被确认会 +5% 买新股。
    旧版 bug：输出截断的 continue 连数据库 UPDATE 一起跳过了，现在每一行都算、都写库。
    """
    now = time.time()
    parole_check(conn)   # 大牢期满 -> 假释释放
    cols = _node_cols(conn)
    hsal = "moral_salience" in cols
    hlayer = "layer" in cols
    hmem = "memorable" in cols
    exp_members = _exp_member_ids(conn)
    sel = ("SELECT id, content, current_weight, last_decay_time"
           + (", moral_salience" if hsal else "")
           + (", layer" if hlayer else "")
           + (", COALESCE(pending,0)" if "pending" in cols else ", 0")
           + (", COALESCE(memorable,0)" if hmem else ", 0")
           + " FROM memory_nodes")
    rows = conn.execute(sel).fetchall()
    print(f"[衰减] 流水半衰 {FLOW_HALF_LIFE_DAYS:g} 天 | 事件 {EPISODE_HALF_LIFE_MIN:g}~"
          f"{EPISODE_HALF_LIFE_MAX:g} 天 | 冲击 {IMPACT_HALF_LIFE_MIN:g}~{IMPACT_HALF_LIFE_MAX:g} 天"
          f" | 经验点成员/叙事不衰减 | 当前时间 {time.strftime('%Y-%m-%d %H:%M:%S')}")
    expire, n = [], len(rows)
    for i, row in enumerate(rows):
        rid, content, w, last = row[0], row[1], row[2], row[3]
        idx = 4
        sal = row[idx] if hsal and row[idx] is not None else 0.0
        if hsal:
            idx += 1
        layer = row[idx] if hlayer and row[idx] else LAYER_EPISODE
        idx += 1
        pending = row[idx] if "pending" in cols else 0
        idx += 1
        memorable = row[idx] if hmem else 0
        if rid in exp_members:
            if i < 8 or i >= n - 2:
                print(f"  #{rid}: [{layer}] 经验点成员，权重由池份额决定，不随时间衰减")
            continue
        hl = half_life_hours(layer, sal)
        hours = max(0.0, (now - last) / 3600.0)   # 防时钟回拨出现负小时
        new_w = w if hl is None else max(WEIGHT_FLOOR, w * 0.5 ** (hours / hl))
        if (layer == LAYER_DAILY and not pending and not memorable
                and new_w <= WEIGHT_FLOOR + 1e-9 and hours > 0):
            expire.append((rid, content))
            continue
        conn.execute("UPDATE memory_nodes SET current_weight = ?, last_decay_time = ? WHERE id = ?",
                     (new_w, now, rid))          # 无论是否打印，每一行都真正写库
        if i < 8 or i >= n - 2:
            if i == 8 and n > 10:
                print(f"  ...（中间 {n - 10} 条的打印省略，但都已写库）...")
            print(f"  #{rid}: [{layer}] 距上次 {hours:.2f} 小时/半衰 {hl and round(hl / 24, 1)} 天"
                  f" | sal={sal:.2f} | {w:.4f} -> {new_w:.4f}")
    if expire:
        db = _db_path_of(conn)
        for rid, content in expire:
            purge_node_refs(conn, rid, None)
            conn.execute("DELETE FROM memory_nodes WHERE id=?", (rid,))
            if db:
                _append_compress_log(db, {
                    "ts": now, "time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now)),
                    "kind": "daily_expire", "node_id": rid,
                    "content": (content or "")[:400]})
        print(f"  [触底] 删除纯流水 {len(expire)} 条（原文在对话流水/压缩日志里可查）")
        _prune_pending_to_cap(conn)
    conn.commit()
    print()
    return n


# ================= 记忆分层 / 日终压缩（2026-12-08） =================
def has_layer(conn):
    return "layer" in _node_cols(conn)


def _has_pending(conn):
    return "pending" in _node_cols(conn)


def migrate_layers(conn, silent=False):
    """一次性给老库分层（幂等，graph_meta 记 layer_migrated_v1）。

    - chat:web / api-janitor 的节点 = 当天原话碎片 -> layer='daily', pending=1（等日终压缩）
    - 其余（导入的第二世数据 / 种子 / 风格示例 / 他人节点）= layer='episode', pending=0
    只改 layer/pending 两列，不动任何正文和权重。"""
    if not has_layer(conn):
        return {"ok": False, "reason": "no_layer_column"}
    done = conn.execute("SELECT value FROM graph_meta WHERE key='layer_migrated_v1'").fetchone()
    if done and str(done[0]) == "1":
        pending = conn.execute("SELECT COUNT(*) FROM memory_nodes"
                               " WHERE COALESCE(pending,0)=1").fetchone()[0]
        return {"ok": True, "already": True, "pending": pending}
    total = conn.execute("SELECT COUNT(*) FROM memory_nodes").fetchone()[0]
    with conn:
        # 一条 CASE 同时定层和 pending：chat:web / api-janitor 的节点是原话碎片，其余是长期事件
        conn.execute(
            "UPDATE memory_nodes SET"
            " layer = CASE WHEN COALESCE(source,'') IN ('chat:web','api-janitor')"
            "              THEN 'daily' ELSE 'episode' END,"
            " pending = CASE WHEN COALESCE(source,'') IN ('chat:web','api-janitor')"
            "                THEN 1 ELSE 0 END,"
            " memorable = CASE WHEN COALESCE(source,'') IN ('chat:web','api-janitor')"
            "                   THEN 0 ELSE 1 END"
            " WHERE layer IS NULL")
        conn.execute("INSERT OR REPLACE INTO graph_meta (key, value)"
                     " VALUES ('layer_migrated_v1','1')")
    pending = conn.execute("SELECT COUNT(*) FROM memory_nodes"
                           " WHERE COALESCE(pending,0)=1").fetchone()[0]
    episode = conn.execute("SELECT COUNT(*) FROM memory_nodes"
                           " WHERE COALESCE(layer,'episode')='episode'").fetchone()[0]
    if not silent:
        print(f"[分层] 迁移完成：待压缩碎片 {pending} 条 | 长期事件节点 {episode} 条 | 总 {total} 条")
    return {"ok": True, "already": False, "nodes": total, "pending": pending, "episode": episode}


def _append_compress_log(db_path, entry):
    """压缩/摘要删除的原文都写日志（可回溯），不静默丢内容。"""
    try:
        log = Path(db_path).parent / "日志" / "压缩日志.jsonl"
        log.parent.mkdir(parents=True, exist_ok=True)
        with open(log, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError:
        pass


COMPRESS_SYSTEM_PROMPT = """你是《赛博潜意识》的记忆整理器。下面是一天里按轮次记录的「栖月」和「尘雨」的原话碎片（每行 #id [类型] 内容）。请把这一天分成「值得长期记住的事件」和「纯流水」，并压成 0~2 条事件概要 + 1 句日常流水。

输出 JSON 对象：
{"episodes": [{"summary": "...", "type": "日常|训练|苦难", "salience": 0.0~1.0,
               "source_ids": [碎片id, ...]}],
 "daily": "...", "routine_ids": [碎片id, ...]}

规则：
1. 逐段判断值不值得记：值得记 = 有新信息、情绪冲击、约定/承诺、第一次、关系变化、有意义的地点或计划、独有细节；吃喝睡、寒暄、重复的日常寒暄、纯赶路不算。
2. episodes 0~2 条，每条必须给出 source_ids（组成这件事的碎片 id）。同一件事的碎片要全部打包进同一条事件——例如「今天这顿饭里发生了一件趣事」，就把这顿饭的碎片都算进这个趣事的事件，跟这个趣事共用同一条遗忘曲线，不要拆成「吃饭」和「趣事」两条。
3. 不值得记的碎片放进 routine_ids（不写也算流水），它们会并进 daily 一句话，别丢得毫无痕迹。
4. summary 写成叙述句（20~60 字），去掉「栖月：尘雨：」对话格式，不编造原话里没有的事。
5. type 选最贴近的一条；salience：平凡日常 0.1~0.3，值得记住 0.4~0.7，有情绪冲击 0.7~1.0。
6. daily 一句话概括这一天（≤80 字），语气平实。
7. 只能引用上面出现过的碎片 id，不要虚构 id；没有值得记的事件就输出 "episodes": []。
只输出 JSON，不要解释。"""


def _mock_compress(day, frags):
    """无 API 时的本地降级：不编事件，只压一条日常流水（全部按流水处理）。"""
    head = (frags[0][1] or "").strip().replace("\n", " ")[:30] if frags else ""
    return {"episodes": [], "routine_ids": [f[0] for f in frags],
            "daily": f"{day} 共 {len(frags)} 段日常碎片，主要是「{head}」一类的内容。"}


def _clamp(v, lo=0.0, hi=1.0, default=0.3):
    try:
        return max(lo, min(hi, float(v)))
    except (TypeError, ValueError):
        return default


def consolidate_day(conn, db_path, day, api_key="", mock=False, silent=False):
    """把某一天的 pending 碎片分流：值得记的打包成事件（memorable=1），纯流水只留一句。
    事件碎片 -> 事件节点；纯流水碎片 -> 当天日常节点；碎片节点删除（原文写压缩日志）。
    dialogue_log.memory_node_id 跟着改指到对应新节点。返回本日统计 dict。"""
    frags = conn.execute(
        "SELECT id, content, type, moral_salience, classified_at FROM memory_nodes"
        " WHERE COALESCE(pending,0)=1 AND classified_at IS NOT NULL"
        " AND date(classified_at,'unixepoch','localtime')=? ORDER BY id", (day,)).fetchall()
    if not frags:
        return {"day": day, "fragments": 0, "deleted": 0, "episodes": 0,
                "routine": 0, "daily_id": None, "mode": "empty"}
    frag_ids = {f[0] for f in frags}
    # 记忆内容用「故事日期」（模型的时间感是 2027-01-xx），真实日历日期只用于分组和日志
    _ids = [f[0] for f in frags]
    _q = ",".join("?" * len(_ids))
    _sd = conn.execute(
        f"SELECT story_day, COUNT(*) FROM dialogue_log WHERE memory_node_id IN ({_q})"
        " AND story_day IS NOT NULL GROUP BY story_day ORDER BY 2 DESC LIMIT 1",
        _ids).fetchall()
    label = _sd[0][0] if _sd else day
    lines, total, dropped, seen = [], 0, 0, set()
    for fid, content, mtype, _sal, _cts in frags:
        c = (content or "").strip().replace("\n", " ")
        if not c:
            dropped += 1
            continue
        key = c[:40]
        if key in seen:
            dropped += 1
            continue
        seen.add(key)
        if total + len(c) > COMPRESS_MAX_FEED:
            break
        lines.append(f"#{fid} [{mtype}] {c[:300]}")
        total += len(c)
    feed = "\n".join(lines)

    payload, mode = None, ("mock" if mock else "fallback")
    if not mock and api_key and feed:
        try:
            raw, _tok = call_api(COMPRESS_SYSTEM_PROMPT, feed, api_key)
            payload = extract_json(raw)
            if not isinstance(payload, dict):
                raise ValueError("不是对象")
            mode = "api"
        except Exception as e:
            if not silent:
                print(f"[压缩] {day} API 失败，降级本地（{e}）")
            payload = None
    if payload is None:
        payload = _mock_compress(day, frags)

    # 事件：必须引用真实存在的碎片 id，同一碎片只能归属一个事件
    episodes, used = [], set()
    for ep in (payload.get("episodes") or [])[:2]:
        if not isinstance(ep, dict):
            continue
        summary = str(ep.get("summary", "")).strip()[:200]
        if not summary:
            continue
        src = []
        for x in (ep.get("source_ids") or []):
            try:
                x = int(x)
            except (TypeError, ValueError):
                continue
            if x in frag_ids and x not in used and x not in src:
                src.append(x)
        if not src:
            continue   # 没给来源 id 的事件不建，避免和流水重复记账
        used.update(src)
        mtype = ep.get("type") if ep.get("type") in TRUNK_WEIGHT else keyword_classify(summary)
        episodes.append((summary, mtype, _clamp(ep.get("salience", MOCK_SALIENCE[mtype])), src))
    daily = str(payload.get("daily", "")).strip()[:200]
    if not daily:
        daily = f"{len(frags)} 段日常碎片。"
    routine = [f[0] for f in frags if f[0] not in used]

    cts = [f[4] for f in frags if f[4]]
    day_ts = max(cts) if cts else time.time()
    now = time.time()
    ep_ids = []
    with conn:
        for summary, mtype, sal, src in episodes:
            cur = conn.execute(
                "INSERT INTO memory_nodes (content, base_weight, current_weight, type,"
                " last_decay_time, source, chapter, moral_salience, valence, classifier,"
                " classified_at, status, event_time, confidence, status_changed_at,"
                " recurrence, layer, pending, memorable) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (f"{label}：{summary}"[:300], TRUNK_WEIGHT[mtype], TRUNK_WEIGHT[mtype], mtype,
                 now, "compress:episode", None, sal, "中性", "compress", day_ts,
                 "normal", day_ts, 1.0, now, 0, LAYER_EPISODE, 0, 1))
            ep_ids.append(cur.lastrowid)
        cur = conn.execute(
            "INSERT INTO memory_nodes (content, base_weight, current_weight, type,"
            " last_decay_time, source, chapter, moral_salience, valence, classifier,"
            " classified_at, status, event_time, confidence, status_changed_at,"
            " recurrence, layer, pending, memorable) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (f"{label} 日常：{daily}"[:300], TRUNK_WEIGHT["日常"], TRUNK_WEIGHT["日常"], "日常",
             now, "compress:daily", None, 0.2, "中性", "compress", day_ts,
             "normal", day_ts, 1.0, now, 0, LAYER_DAILY, 0, 0))
        daily_id = cur.lastrowid
        # 碎片 -> 归属：事件碎片改指事件节点，纯流水改指日常节点
        used_target = {}
        for (summary, mtype, sal, src), eid in zip(episodes, ep_ids):
            for sid in src:
                used_target[sid] = eid
        deleted = []
        for fid, content, mtype, sal, _cts in frags:
            target = used_target.get(fid, daily_id)
            purge_node_refs(conn, fid, target)
            conn.execute("DELETE FROM memory_nodes WHERE id=?", (fid,))
            deleted.append({"id": fid, "type": mtype, "sal": sal,
                            "content": (content or "")[:400],
                            "to": "episode" if target != daily_id else "daily"})
        for nid in ep_ids + [daily_id]:
            enqueue_causal_node(conn, nid)
    _prune_pending_to_cap(conn)   # 节点数骤降后，pending 硬上限必须同步
    _append_compress_log(db_path, {
        "ts": now, "time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now)),
        "kind": "daily_compress", "day": day, "label": label, "mode": mode,
        "fragments": len(frags), "deleted": len(deleted),
        "episode_ids": ep_ids, "daily_id": daily_id, "routine": len(routine),
        "daily": daily,
        "episodes": [{"summary": e[0], "type": e[1], "sal": e[2], "source_ids": e[3]}
                     for e in episodes],
        "dropped_duplicates": dropped, "feed_chars": total,
        "originals": deleted,
    })
    if not silent:
        print(f"[压缩] {day}（故事日 {label}）：碎片 {len(frags)} 条 -> 事件概要 {len(episodes)} 条"
              f" + 日常 1 条（{mode}），删掉 {len(deleted)} 条原话节点"
              f"（其中 {len(used)} 条并进事件、{len(routine)} 条算流水）")
        for summary, mtype, sal, src in episodes:
            print(f"    · [{mtype}·{sal:.2f}]（{len(src)} 条碎片）{summary}")
        print(f"    · 日常：{daily}")
    return {"day": day, "fragments": len(frags), "deleted": len(deleted),
            "episodes": len(episodes), "routine": len(routine), "daily_id": daily_id,
            "episode_ids": ep_ids, "mode": mode, "new_nodes": len(ep_ids) + 1}


def consolidate_daily(db_path, mock=False, days=None, max_days=COMPRESS_MAX_DAYS,
                      dry_run=False, silent=False):
    """日终批量整理：把已完成日子的 pending 碎片压缩掉（默认一天最多 max_days 天）。
    days 可显式指定（如 ['2027-01-22']）；只处理「今天以前」的日子，当天永远保留原话。"""
    db_path = Path(db_path)
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        if not has_layer(conn):
            return {"ok": False, "reason": "no_layer_column", "days": 0}
        done = conn.execute("SELECT value FROM graph_meta"
                            " WHERE key='layer_migrated_v1'").fetchone()
        if not (done and str(done[0]) == "1"):
            return {"ok": False, "reason": "not_migrated", "days": 0}
        today = time.strftime("%Y-%m-%d", time.localtime())
        if days is None:
            rows = conn.execute(
                "SELECT DISTINCT date(classified_at,'unixepoch','localtime') FROM memory_nodes"
                " WHERE COALESCE(pending,0)=1 AND classified_at IS NOT NULL"
                " AND date(classified_at,'unixepoch','localtime') < ?"
                " ORDER BY 1", (today,)).fetchall()
            days = [r[0] for r in rows if r[0]]
        days = sorted(set(days))[:max_days]
        api_key = "" if mock else os.environ.get("DEEPSEEK_API_KEY", "").strip()
        stats = []
        for day in days:
            if dry_run:
                n, chars = conn.execute(
                    "SELECT COUNT(*), COALESCE(SUM(LENGTH(content)),0) FROM memory_nodes"
                    " WHERE COALESCE(pending,0)=1 AND classified_at IS NOT NULL"
                    " AND date(classified_at,'unixepoch','localtime')=?", (day,)).fetchone()
                stats.append({"day": day, "fragments": n, "chars": int(chars or 0),
                              "dry_run": True})
            else:
                stats.append(consolidate_day(conn, db_path, day, api_key=api_key,
                                             mock=mock, silent=silent))
        return {"ok": True, "days": len(days), "stats": stats}
    finally:
        conn.close()


def retrieve(conn, context_weight, baseline=None, tension=0.0, extreme=None, silent=False):
    """M2 随机差值插值器 + M3 语境滤网 + M2.5 防御联动：
      1) baseline 给定（今日基调）时，按 EMOTION_MULTIPLIERS 给每条记忆乘上情绪乘数：
         effective_weight = current_weight × 乘数，只用它算 diff 和命中率，不写库；
         "脆弱/低落"日苦难 ×3.0 涌出（林黛玉模式），"开心/兴奋"日苦难 ×0.1 沉底；
      2) 灵光一闪概率 = 0.02 + 0.08 * max(moral_salience) * (1 + tension)，
         情绪张力放大"闪回"，上限 50%；
      3) 否则 diff = |context_weight - current_weight|，diff 越小命中概率越高；
      4) 小黑屋/大牢节点不可检索；命中后触发防御机制（压抑/死灰复燃/小黑屋/大牢）
         并打印因果涟漪。silent=True 只算不打印（供 HTTP API 用）。"""
    hsal = has_salience(conn)
    hstat = has_status(conn)
    _conds = []
    if hstat:
        _conds.append("status NOT IN ('quarantine','prison')")
    if _has_pending(conn):
        _conds.append("COALESCE(pending,0)=0")   # 待压缩的原话碎片不参与检索（会话历史里有原文）
    where = " WHERE " + " AND ".join(_conds) if _conds else ""
    sel = ("SELECT id, content, base_weight, current_weight, type, last_decay_time"
           + (", moral_salience" if hsal else "")
           + f" FROM memory_nodes{where} ORDER BY current_weight DESC")
    rows = conn.execute(sel).fetchall()
    if not rows:
        if not silent:
            print("[检索] 记忆库为空。")
        return None, False

    def sal_of(row):
        return row[6] if hsal and row[6] is not None else 0.0

    if baseline is None:   # 未显式传入时，直接读 M3 当天基调
        try:
            r = conn.execute("SELECT baseline FROM emotion_daily WHERE date = ?"
                             " ORDER BY created_at DESC LIMIT 1",
                             (time.strftime("%Y-%m-%d"),)).fetchone()
            if not r:
                r = conn.execute("SELECT baseline FROM emotion_daily"
                                 " ORDER BY created_at DESC LIMIT 1").fetchone()
            baseline = r[0] if r else None
        except Exception:
            baseline = None
    mult_w = EMOTION_MULTIPLIERS.get(baseline, {})
    if not silent:
        print(f"[检索] 今日基调「{baseline}」：情绪乘数生效"
              f"（{' '.join(f'{k}×{v}' for k, v in mult_w.items()) or '无，全部×1.0'}）")

    def mult_of(row):
        """情绪动态权重乘数：effective_weight = current_weight × 乘数（只影响检索，不写库）。"""
        return mult_w.get(row[4], 1.0)

    max_sal = max(sal_of(r) for r in rows)
    flash_p = min(0.5, INSIGHT_BASE + INSIGHT_GAIN * max_sal * (1.0 + tension))
    hit, insight = None, False
    if random.random() < flash_p:
        pick = random.choices(rows,
                              weights=[(0.1 + sal_of(r)) * mult_of(r) for r in rows], k=1)[0]
        eff = pick[3] * mult_of(pick)
        if not silent:
            print(f"[检索] ✨ 灵光一闪！（触发概率 {flash_p:.2%}，按道德冲击×情绪乘数加权）")
        hit = {"id": pick[0], "content": pick[1], "type": pick[4],
               "current_weight": pick[3], "effective_weight": round(eff, 4),
               "diff": round(abs(context_weight - eff), 4)}
        insight = True
    else:
        if not silent:
            print(f"[检索] 上下文权重 {context_weight}，候选命中概率表（diff 越小概率越高，只显示前 8）：")
        candidates, weights = [], []
        for row in rows:
            rid, content, _bw, cw, t, _last = row[:6]
            eff = cw * mult_of(row)   # 情绪乘数只作用于检索分数，库内 current_weight 不变
            diff = abs(context_weight - eff)
            candidates.append({"id": rid, "content": content, "type": t,
                               "current_weight": cw, "effective_weight": round(eff, 4),
                               "diff": round(diff, 4)})
            weights.append(1.0 / (diff + DIFF_EPS))
        total = sum(weights)
        ranked = sorted(zip(candidates, weights), key=lambda x: -x[1])
        if not silent:
            for cand, w in ranked[:8]:
                print(f"  #{cand['id']} [{cand['type']}] 当前 {cand['current_weight']:.4f}"
                      f" | 有效 {cand['effective_weight']:.4f}"
                      f" | diff={cand['diff']:.4f} | 命中率 {w / total * 100:.1f}%")
            if len(ranked) > 8:
                print(f"  ...（其余 {len(ranked) - 8} 条省略）")
        hit = random.choices(candidates, weights=weights, k=1)[0]

    if hit:
        defense_on_recall(conn, hit, extreme)
        causal_ripple(conn, hit["id"], silent)
    return hit, insight


def run_m1(db_path):
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        seed_if_empty(conn)

        print_all(list_all(conn), "衰减前")
        decay_all(conn)
        print_all(list_all(conn), "衰减后")

        print("===== 检索测试 =====")
        print("输入上下文权重（与某条记忆的当前权重越接近，越容易命中它）；")
        print("直接回车沿用上一次（默认 0.5），输入 q 退出。\n")

        last_ctx = 0.5
        while True:
            raw = input(f"上下文权重 [{last_ctx}] > ").strip()
            if raw.lower() in ("q", "quit", "exit"):
                print("测试结束，再见。")
                break
            if raw == "":
                ctx = last_ctx
            else:
                try:
                    ctx = float(raw)
                except ValueError:
                    print("输入无效：请输入数字（如 0.5）或 q 退出。\n")
                    continue
            last_ctx = ctx

            hit, insight = retrieve(conn, ctx)
            if hit is None:
                continue
            tag = "✨ 灵光一闪" if insight else "命中"
            print(f"\n>>> [{tag}] 类型={hit['type']} | 当前权重={hit['current_weight']:.4f}"
                  f" | 有效={hit.get('effective_weight', hit['current_weight']):.4f}"
                  f" | diff={hit['diff']:.4f}")
            print(f">>> 记忆内容：{hit['content']}\n")
    finally:
        conn.close()


# ================= 分类器（共享） =================
def keyword_classify(text):
    for kws, t in KEYWORD_RULES:
        if any(k in text for k in kws):
            return t
    return "日常"


def extract_json(text):
    """从 LLM 回复里抠出 JSON，彻底杜绝格式污染：
      1) 剥掉 ```json / ``` 等 Markdown 代码围栏；
      2) 正则截取第一个 { 或 [ 到最后一个 } 或 ] 之间的内容；
      3) 若截取段仍带尾巴（解释文字里混了括号），按括号配对扫描截到闭合处；
      4) 最后才 json.loads。解析失败抛 ValueError。"""
    if not isinstance(text, str):
        raise ValueError("回复不是文本")
    text = re.sub(r"```[a-zA-Z]*", "", text)
    m = re.search(r"[{\[].*[}\]]", text, re.S)
    if not m:
        raise ValueError("响应中找不到 JSON 对象/数组")
    candidate = m.group(0)

    def balanced(s, open_ch, close_ch):
        depth, in_str, esc = 0, False, False
        for i, ch in enumerate(s):
            if in_str:
                if esc:
                    esc = False
                elif ch == "\\":
                    esc = True
                elif ch == '"':
                    in_str = False
                continue
            if ch == '"':
                in_str = True
            elif ch == open_ch:
                depth += 1
            elif ch == close_ch:
                depth -= 1
                if depth == 0:
                    return s[:i + 1]
        return None

    open_ch = candidate[0]
    close_ch = "}" if open_ch == "{" else "]"
    try:
        return json.loads(candidate)
    except ValueError:
        piece = balanced(candidate, open_ch, close_ch)
        if piece is None:
            raise
        try:
            return json.loads(piece)
        except ValueError:
            # 兜底抢救：模型有时把英文逗号打成中文逗号，仅在解析失败时替换重试
            return json.loads(piece.replace("，", ","))


def call_api(system_prompt, user_text, api_key, messages=None):
    """调 DeepSeek chat/completions，返回 (回复文本, 消耗token数)。
    messages 传入多轮消息列表时优先使用（此时 system_prompt/user_text 被忽略）。"""
    payload = {
        "model": API_MODEL,
        "temperature": API_TEMPERATURE,
        "frequency_penalty": API_FREQUENCY_PENALTY,
        "presence_penalty": API_PRESENCE_PENALTY,
        "messages": (messages if messages else
                     [{"role": "system", "content": system_prompt},
                      {"role": "user", "content": user_text}]),
    }
    req = urllib.request.Request(
        API_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {api_key}"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    u = data.get("usage", {}) or {}
    _pt = u.get("prompt_tokens") or 0
    _hit = u.get("prompt_cache_hit_tokens") or 0
    if _pt:
        sys.stderr.write(f"[缓存] prompt {_pt} | 命中 {_hit} ({_hit * 100.0 / _pt:.1f}%)"
                         f" | 未命中 {u.get('prompt_cache_miss_tokens', _pt - _hit)}\n")
    return data["choices"][0]["message"]["content"], u.get("total_tokens", 0)


def vision_chat(sys_prompt, user_text, image_b64, api_key):
    """多模态识图对话（DeepSeek V4.1 flash 支持图片输入；同一把 key、同一端点）。
    image_b64：纯 base64，或带 data:image/...;base64, 前缀的 dataURL。
    返回 (回复文本, 消耗token数)。"""
    if not str(image_b64 or "").strip():
        return call_api(sys_prompt, user_text, api_key)
    url = image_b64 if image_b64.startswith("data:") else "data:image/jpeg;base64," + image_b64
    messages = [
        {"role": "system", "content": sys_prompt},
        {"role": "user", "content": [
            {"type": "text", "text": user_text},
            {"type": "image_url", "image_url": {"url": url}},
        ]},
    ]
    payload = {"model": API_MODEL, "temperature": API_TEMPERATURE,
               "frequency_penalty": API_FREQUENCY_PENALTY,
               "presence_penalty": API_PRESENCE_PENALTY,
               "messages": messages}
    req = urllib.request.Request(
        API_URL,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {api_key}"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=90) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return data["choices"][0]["message"]["content"], data.get("usage", {}).get("total_tokens", 0)


def load_cache(path):
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def save_cache(path, cache):
    try:
        path.write_text(json.dumps(cache, ensure_ascii=False, indent=1), encoding="utf-8")
    except OSError:
        pass  # 缓存写失败不致命


def classify_chunk(content, system_prompt, api_key, cache, cache_path, usage, mock=False):
    """返回 (分类结果 dict, 来源)。来源 ∈ api/cache/keyword。"""
    h = hashlib.sha256(content.encode("utf-8")).hexdigest()[:16]

    if mock:
        t = keyword_classify(content)
        return {"type": t, "moral_salience": MOCK_SALIENCE[t],
                "valence": "未知", "reason": "mock模式"}, "keyword"

    if h in cache:
        return cache[h], "cache"

    last_err = None
    for attempt in range(MAX_RETRIES):
        try:
            raw, tok = call_api(system_prompt, content, api_key)
            usage[0] += tok
            r = extract_json(raw)
            rtype = r.get("type")
            if rtype not in TRUNK_WEIGHT:
                raise ValueError(f"非法 type: {rtype!r}")
            sal = max(0.0, min(1.0, float(r.get("moral_salience", 0.5))))
            result = {"type": rtype, "moral_salience": round(sal, 3),
                      "valence": str(r.get("valence", "中性"))[:10],
                      "reason": str(r.get("reason", ""))[:60]}
            cache[h] = result
            save_cache(cache_path, cache)   # 每成功一条就落盘，可断点续跑
            return result, "api"
        except Exception as e:
            last_err = e
            if attempt < MAX_RETRIES - 1:
                time.sleep(2 ** attempt)

    # 降级关键词（不写缓存，下次运行会再试 API）
    t = keyword_classify(content)
    return {"type": t, "moral_salience": MOCK_SALIENCE[t],
            "valence": "未知", "reason": f"API失败已降级({last_err})"}, "keyword"


# ================= TXT 导入（M2） =================
def parse_txt(path):
    """解析对话 TXT，返回 (system_text, turns)。turns = [(说话人, 台词), ...]。"""
    lines = path.read_text(encoding="utf-8").splitlines()
    system_blocks, turns, cur_speaker, cur_lines = [], [], None, []

    def flush():
        nonlocal cur_speaker, cur_lines
        if cur_speaker and cur_lines:
            body = " ".join(l.strip() for l in cur_lines if l.strip())
            if body:
                if cur_speaker == "SYSTEM":
                    system_blocks.append(body)
                else:
                    name = SPEAKER_TXT.get(cur_speaker, cur_speaker)
                    turns.append((name, body.rstrip("。！？!?；;，, ")))
        cur_lines = []

    for line in lines:
        if line.startswith("▶ SYSTEM:"):
            flush(); cur_speaker = "SYSTEM"; cur_lines = [line.split(":", 1)[1]]
        elif line.startswith("▶ USER:"):
            flush(); cur_speaker = "USER"; cur_lines = [line.split(":", 1)[1]]
        elif line.startswith("▶ ASSISTANT:"):
            flush(); cur_speaker = "ASSISTANT"; cur_lines = [line.split(":", 1)[1]]
        elif line.startswith("▶"):
            flush(); cur_speaker = None
        elif cur_speaker:
            s = line.strip()
            cur_lines.append("【图片】" if s == "[image]" else line)
    flush()
    return "\n".join(system_blocks), turns


def chunk_turns(turns, per=CHUNK_ROUNDS * 2):
    """每 20 轮（40 段台词）切一块记忆文本。"""
    chunks = []
    for i in range(0, len(turns), per):
        block = turns[i:i + per]
        chunks.append("。".join(f"{n}：{t}" for n, t in block))
    return chunks


def build_system_prompt(system_text):
    prompt = SYSTEM_PROMPT
    if system_text:
        prompt += f"\n\n【对话背景设定】\n{system_text}"
    return prompt


def run_import_txt(txt_path, db_path, mock=False, limit=None):
    if not txt_path.exists():
        sys.exit(f"[错误] 找不到 TXT 文件：{txt_path}")
    api_key = ""
    if not mock:
        api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
        if not api_key:
            sys.exit("[错误] 未找到 DEEPSEEK_API_KEY。请先执行：\n  export DEEPSEEK_API_KEY=sk-你的密钥")

    t0 = time.time()
    system_text, turns = parse_txt(txt_path)
    chunks = chunk_turns(turns)
    if limit:
        chunks = chunks[:limit]
    print(f"[解析] {txt_path.name}：SYSTEM 设定 {len(system_text)} 字，"
          f"{len(turns)} 段台词 -> {len(chunks)} 块记忆（每块 {CHUNK_ROUNDS} 轮）")
    if chunks:
        print(f"[样例] {chunks[0][:60]}...")

    cache_path = db_path.parent / "classify_cache.json"
    cache = load_cache(cache_path)
    usage = [0]
    records, type_count, src_count, sal_sum = [], collections.Counter(), collections.Counter(), collections.defaultdict(float)
    for idx, chunk in enumerate(chunks, 1):
        result, src = classify_chunk(chunk, build_system_prompt(system_text),
                                     api_key, cache, cache_path, usage, mock)
        records.append((chunk, result["type"], result["moral_salience"],
                        result["valence"], src, SOURCE_TXT, CHAPTER_TXT))
        type_count[result["type"]] += 1
        src_count[src] += 1
        sal_sum[result["type"]] += result["moral_salience"]
        print(f"[{idx}/{len(chunks)}] {result['type']} sal={result['moral_salience']:.2f} "
              f"{result['valence']} ({src}) | {result['reason']}")

    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        added, skipped = insert_records(conn, records)
        total = conn.execute("SELECT COUNT(*) FROM memory_nodes").fetchone()[0]
        print(f"[入库] 新增 {added} 条 -> {db_path}（跳过已存在 {skipped} 条，库内共 {total} 条）")
        for t in ("日常", "训练", "苦难"):
            if type_count[t]:
                print(f"        分类 {t}: {type_count[t]} 条，平均 salience {sal_sum[t] / type_count[t]:.2f}")
        print(f"[统计] 来源: " + " ".join(f"{k}={v}" for k, v in sorted(src_count.items())))
        print(f"[成本] API 约消耗 {usage[0]} tokens（缓存命中不计费），耗时 {time.time() - t0:.1f} 秒")
    finally:
        conn.close()


# ================= JSON 导入（ShareGPT） =================
def merge_conversation(item):
    """合并一条 ShareGPT 记录的多轮对话为单段文本：'七月：xxx。尘雨：xxx。...'"""
    turns = item.get("conversations") or item.get("conversation") or []
    parts = []
    for turn in turns:
        if not isinstance(turn, dict):
            continue
        raw_from = str(turn.get("from", "")).strip().lower()
        value = str(turn.get("value", "")).strip()
        if not value:
            continue
        name = SPEAKER_JSON.get(raw_from, turn.get("from") or "未知")
        parts.append(f"{name}：{value.rstrip('。！？!?；;，, ')}")
    return "。".join(parts)


def run_import_json(json_path, db_path):
    if not json_path.exists():
        sys.exit(f"[错误] 找不到 JSON 文件：{json_path}")
    t0 = time.time()
    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict):
        data = data.get("conversations") or data.get("data") or []
    items = data if isinstance(data, list) else []

    records, type_count, skipped_empty = [], collections.Counter(), 0
    for item in items:
        if not isinstance(item, dict):
            skipped_empty += 1
            continue
        text = merge_conversation(item)
        if not text:
            skipped_empty += 1
            continue
        mtype = keyword_classify(text)
        type_count[mtype] += 1
        records.append((text, mtype, MOCK_SALIENCE[mtype], "未知", "keyword", SOURCE_JSON, None))

    print(f"[解析] 共 {len(items)} 条对话，有效 {len(records)} 条，跳过空记录 {skipped_empty} 条")
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        added, skipped = insert_records(conn, records)
        total = conn.execute("SELECT COUNT(*) FROM memory_nodes").fetchone()[0]
        print(f"[入库] 新增 {added} 条 -> {db_path}（跳过已存在 {skipped} 条，库内共 {total} 条）")
        for t in ("日常", "训练", "苦难"):
            if type_count[t]:
                print(f"        分类 {t}: {type_count[t]} 条")
        print(f"[完成] 耗时 {time.time() - t0:.2f} 秒")
    finally:
        conn.close()


# ================= M3 情绪引擎 =================
def detect_extreme(text):
    """Level 2 极端情绪检测，返回 (强度0~1, 极性)。极性 ∈ 负面/正面/无。"""
    neg = sum(text.count(w) for w in EXTREME_NEG)
    pos = sum(text.count(w) for w in EXTREME_POS)
    strength = min(1.0, neg * 0.35 + pos * 0.25
                   + text.count("!") * 0.05 + text.count("啊") * 0.02)
    if neg > 0 and neg >= pos:
        return strength, "负面"
    if pos > 0:
        return strength, "正面"
    return strength, "无"


def tint_weight(text, baseline):
    """情绪染色：极端悲/喜 -> 快速固化（初始权重放大 + salience 加成）；
    其余按今日基调染色系数微调。返回 (初始权重倍率, salience 加成)。"""
    _strength, polarity = detect_extreme(text)
    tint = EMOTION_POLICY.get(baseline, EMOTION_POLICY["平静"])[1]
    if polarity == "负面":
        return 1.8 * max(tint, 1.0), 0.20   # 极端悲伤：快速固化
    if polarity == "正面":
        return 1.5 * max(tint, 1.0), 0.15   # 极端喜悦：快速固化
    return tint, 0.0


def emotion_feeds(conn, recent_txt, window_rounds):
    """组装每日基调的三个输入：人格 Prompt、长期核心记忆、最近 N 轮滑动窗口。"""
    rows = conn.execute(
        "SELECT content, type, moral_salience FROM memory_nodes"
        " WHERE COALESCE(source,'') != 'seed:style'"
        " ORDER BY moral_salience DESC, current_weight DESC LIMIT ?",
        (LONGTERM_FEED_COUNT,)).fetchall()
    long_term = "\n".join(
        f"- [{r[1]} sal={r[2] if r[2] is not None else 0:.2f}] {r[0][:50]}"
        for r in rows) or "- （记忆库为空）"
    packs = conn.execute("SELECT title, summary FROM narrative_packs"
                         " ORDER BY created_at DESC LIMIT 3").fetchall()
    if packs:
        long_term = "\n".join(f"- 【叙事包】{t}：{s[:60]}" for t, s in packs) + "\n" + long_term

    recent = "（暂无对话日志）"
    if recent_txt is None or not recent_txt.exists():
        # 外部 TXT 缺失（换库后 第二世_1.txt 已不存在）时，改用 dialogue_log 最近 N 轮流水
        try:
            rows = conn.execute(
                "SELECT user_text, reply FROM dialogue_log"
                " ORDER BY ts DESC, id DESC LIMIT ?",
                (window_rounds * 2,)).fetchall()
            if rows:
                turns = []
                for u, r in reversed(rows):
                    turns.append(f"{USER_NAME}：{(u or '')[:80]}")
                    turns.append(f"{HER_NAME}：{(r or '')[:80]}")
                recent = "。".join(turns)[:RECENT_FEED_LIMIT]
        except Exception as e:
            recent = f"（读取流水失败: {e}）"
    elif recent_txt.exists():
        try:
            _sys, turns = parse_txt(recent_txt)
            window = turns[-window_rounds * 2:]
            recent = "。".join(f"{n}：{t}" for n, t in window)[:RECENT_FEED_LIMIT]
        except Exception as e:
            recent = f"（读取失败: {e}）"
    return long_term, recent


def compute_baseline(conn, recent_txt, window_rounds, force, usage):
    """返回 (今日日期, baseline dict, 是否调了 API)。优先读 emotion_daily 表。"""
    today = time.strftime("%Y-%m-%d")
    row = conn.execute("SELECT baseline, tension, ceiling, reason, express FROM emotion_daily"
                       " WHERE date = ?", (today,)).fetchone()
    if row and not force:
        return today, _root_clamp({"baseline": row[0], "tension": row[1],
                       "ceiling": row[2], "reason": row[3],
                       "express": (row[4] if len(row) > 4 and row[4] is not None
                                   else EMOTION_EXPRESS.get(row[0], 0.5))}), False

    long_term, recent = emotion_feeds(conn, recent_txt, window_rounds)
    _gap = gap_block(conn)
    user_text = (f"{_gap}\n\n【底层人格】\n{PERSONA_PROMPT}\n\n"
                 f"【长期核心记忆】\n{long_term}\n\n"
                 f"【最近 {window_rounds} 轮对话】\n{recent}")
    api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    result, used_api = None, False
    if api_key:
        for attempt in range(MAX_RETRIES):
            try:
                raw, tok = call_api(EMOTION_SYSTEM_PROMPT, user_text, api_key)
                usage[0] += tok
                r = extract_json(raw)
                baseline = r.get("baseline")
                if baseline not in EMOTION_BASELINES:
                    raise ValueError(f"非法 baseline: {baseline!r}")
                result = {"baseline": baseline,
                          "tension": max(0.0, min(1.0, float(r.get("tension", 0.3)))),
                          "express": max(0.0, min(1.0, float(
                              r.get("express", EMOTION_EXPRESS.get(baseline, 0.5))))),
                          "ceiling": max(0.0, min(1.0, float(r.get("ceiling", 0.6)))),
                          "reason": str(r.get("reason", ""))[:40]}
                used_api = True
                break
            except Exception as e:
                if attempt >= MAX_RETRIES - 1:
                    print(f"[情绪] API 失败，本地降级（{e}）")
                else:
                    time.sleep(2 ** attempt)
    if result is None:
        result = dict(FALLBACK_BASELINE)

    ceiling = max(0.1, min(1.0, result["ceiling"] + EMOTION_POLICY.get(
        result["baseline"], EMOTION_POLICY["平静"])[2]))
    result["ceiling"] = round(ceiling, 3)
    result = _root_clamp(result)
    conn.execute("INSERT OR REPLACE INTO emotion_daily"
                 " (date, baseline, tension, ceiling, reason, express, created_at)"
                 " VALUES (?,?,?,?,?,?,?)",
                 (today, result["baseline"], result["tension"],
                  result["ceiling"], result["reason"], result["express"], time.time()))
    conn.commit()
    print(f"[情绪] 今日基调已{'由 API 计算' if used_api else '本地降级计算'}并落表（{today}）")
    return today, result, used_api


def show_baseline_card(info):
    b = info
    pool = EMOTION_POLICY.get(b["baseline"], EMOTION_POLICY["平静"])[0]
    print("===== 今日感情基调 =====")
    expr = b.get("express", EMOTION_EXPRESS.get(b["baseline"], 0.5))
    print(f"  基调「{b['baseline']}」| 情绪张力 {b['tension']:.2f} | 表达强度 {expr:.2f}"
          f" | 检索防崩溃阈值 {b['ceiling']:.2f}（只压制检索，不限制回复情绪）")
    print(f"  检索池滤网: {' '.join(f'{k}×{v}' for k, v in pool.items())}")
    print(f"  依据: {b['reason']}")
    print()


def run_emotion(db_path, recent_txt, window_rounds, force, chat_text):
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        parole_check(conn)
        usage = [0]
        _today, info, _used_api = compute_baseline(conn, recent_txt, window_rounds, force, usage)
        show_baseline_card(info)

        if chat_text is not None:
            print("===== 情绪干预检索（基调=风格+检索偏向，不再压死回复情绪） =====")
            print(f"  检索防崩溃阈值 {info['ceiling']:.2f}（只做检索压制）| "
                  f"表达强度 {info.get('express', EMOTION_EXPRESS.get(info['baseline'], 0.5)):.2f}")
            print("💬 多轮对话开始（exit / q / 退出 结束）")
            print("每轮流程：情绪检测 -> 检索记忆 -> 调 DeepSeek API")
            api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
            if not api_key:
                print("[错误] 未设置 DEEPSEEK_API_KEY，无法调用大模型。")
                print("       请先执行: export DEEPSEEK_API_KEY=sk-xxx 后重跑。")
                return
            history = []
            expr = info.get("express", EMOTION_EXPRESS.get(info["baseline"], 0.5))
            sys_prompt = (f"你是尘雨。今日基调「{info['baseline']}」，情绪张力 {info['tension']:.2f}，"
                          f"表达强度 {expr:.2f}（风格指引，非情绪禁令，保留细微情绪变化）。"
                          f"人格：{PERSONA_PROMPT}")
            line = chat_text
            while True:
                if not line:
                    try:
                        line = input("> ").strip()
                    except EOFError:
                        print("\n[chat] 输入结束")
                        break
                    if not line:
                        continue
                    if line in CHAT_EXIT_WORDS:
                        print("尘雨：再见。")
                        break
                try:
                    strength, polarity = detect_extreme(line)
                    capped = min(strength, info["ceiling"])
                    print(f"\n[情绪] 输入强度 {strength:.2f}（{polarity}）| 检索压制 {capped:.2f}"
                          f"（仅供检索，不限制回复情绪）")
                    hit, insight = retrieve(conn, capped, baseline=info["baseline"],
                                            tension=info["tension"],
                                            extreme=(strength, polarity), silent=True)
                    if hit:
                        tag = "✨ 灵光一闪" if insight else "命中"
                        print(f">>> [{tag}] 类型={hit['type']} | 权重={hit['current_weight']:.4f}")
                        print(f">>> 情绪干预下的记忆：{hit['content'][:60]}")
                    mem_ctx = f"相关记忆：{hit['content']}" if hit else "相关记忆：（无）"
                    messages = ([{"role": "system", "content": sys_prompt}]
                                + history[-CHAT_HISTORY_MAX:]
                                + [{"role": "user", "content": f"{mem_ctx}\n用户：{line}"}])
                    reply, tok = call_api(None, None, api_key, messages=messages)
                    usage[0] += tok
                    print(f"尘雨：{reply}")
                    history.append({"role": "user", "content": line})
                    history.append({"role": "assistant", "content": reply})
                except KeyboardInterrupt:
                    print("\n[chat] 已结束")
                    break
                except Exception as e:
                    print(f"[错误] 本轮调用失败：{type(e).__name__}: {e}")
                    traceback.print_exc()
                    print("[提示] 本轮历史未写入，可继续输入下一条（exit 退出）。")
                line = ""
        else:
            print("===== 情绪干预检索演示（不输入消息，只展示滤网后的候选池） =====")
            print('用 --chat "用户新消息" 可演示防崩溃 + 情绪化检索。\n')
            retrieve(conn, 0.5, baseline=info["baseline"], tension=info["tension"])
        print(f"\n[Token] 本次情绪计算消耗 {usage[0]} tokens（当日已缓存则 0）")
    finally:
        conn.close()


def remember_memory(db_path, text):
    """M3 情绪染色入库 + M2.5 创伤压抑：极端悲喜快速固化；极端负面被压入潜意识。"""
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        usage = [0]
        _today, info, _used_api = compute_baseline(conn, None, DEFAULT_WINDOW_ROUNDS, False, usage)
        result = ingest_one(conn, text, info, source="m3:remember")
        print("===== 情绪染色入库 =====")
        print(f"  今日基调「{info['baseline']}」| 类型 {result.get('type')}")
        print(f"  极端情绪检测: 强度 {result.get('strength', 0):.2f}（{result.get('polarity', '无')}）")
        print(f"  染色倍率 ×{result.get('tint', 1):.2f} -> 初始权重 {result.get('base_weight')}，"
              f"当前权重 {result.get('current_weight')}，salience {result.get('salience')}")
        if result.get("status") == "suppressed":
            print("  🧯 极端负面触发创伤压抑：记忆已固化（salience↑）但意识权重被压到 0.025")
        if result.get("added"):
            enqueue_causal_node(conn, result.get("node_id"))
            conn.commit()
            print(f"  [入库] 新增 1 条 -> {db_path}（已入因果队列，稍后自动补链）")
        else:
            print("  [入库] 内容已存在，跳过")
    finally:
        conn.close()


# ================= M2.5 防御机制 / 因果图谱 / 超长期沉淀 / 记忆管家 =================
def has_status(conn):
    return "status" in {r[1] for r in conn.execute("PRAGMA table_info(memory_nodes)")}


def parole_check(conn):
    """期满释放（两条路径都回 normal，权重都压到极低）：
       1) 大牢 prison 刑满 -> 假释，recurrence 清零（刑期已服完，重新做人）；
       2) 小黑屋 quarantine 隔离期满 -> 放回意识，recurrence 保留（屡教不改的记录不清零，
          下次再被极端负面压抑就会累计到 2，再次冲过 RESURGE_THRESHOLD 才锁大牢）。
    返回本轮释放条数。"""
    if not has_status(conn):
        return 0
    now = time.time()
    n = 0
    rows = conn.execute("SELECT id FROM memory_nodes WHERE status='prison'"
                        " AND prison_until IS NOT NULL AND prison_until <= ?", (now,)).fetchall()
    if rows:
        conn.executemany("UPDATE memory_nodes SET status='normal', current_weight=?,"
                         " prison_until=NULL, recurrence=0, status_changed_at=? WHERE id=?",
                         [(PAROLE_WEIGHT, now, r[0]) for r in rows])
        conn.commit()
        for r in rows:
            print(f"[防御] 假释：#{r[0]} 刑满释放，以极低权重 {PAROLE_WEIGHT} 回到意识")
        n += len(rows)
    # 隔离期满：放回意识（不是假释，recurrence 不清零）——没有这条 quarantine 就是永久黑洞，
    # prison 分支永远走不到。
    qrows = conn.execute(
        "SELECT id, recurrence FROM memory_nodes WHERE status='quarantine'"
        " AND status_changed_at IS NOT NULL AND status_changed_at <= ?",
        (now - QUARANTINE_DAYS * 86400,)).fetchall()
    if qrows:
        conn.executemany("UPDATE memory_nodes SET status='normal', current_weight=?,"
                         " status_changed_at=? WHERE id=?",
                         [(PAROLE_WEIGHT, now, r[0]) for r in qrows])
        conn.commit()
        for r in qrows:
            print(f"[防御] 解除隔离：#{r[0]} 隔离期满（已累计压抑 {r[1]} 次），"
                  f"以极低权重 {PAROLE_WEIGHT} 放回意识；再犯将锁大牢 {PRISON_DAYS:.0f} 天")
        n += len(qrows)
    return n


def defense_on_recall(conn, hit, extreme):
    """创伤压抑 / 死灰复燃 / 小黑屋 / 大牢 联动。extreme=(强度,极性) 或 None。"""
    if not has_status(conn):
        return
    rid, t = hit["id"], hit["type"]
    row = conn.execute("SELECT status, recurrence, current_weight FROM memory_nodes"
                       " WHERE id = ?", (rid,)).fetchone()
    if not row:
        return
    status, recurrence, cw = row
    now = time.time()

    # 1) 极端负面情绪出现 -> 压抑苦难节点
    if extreme and extreme[1] == "负面" and extreme[0] >= EXTREME_SUPPRESS_STRENGTH \
            and t == "苦难" and status == "normal":
        conn.execute("UPDATE memory_nodes SET current_weight=?, status='suppressed',"
                     " status_changed_at=?, recurrence=recurrence+1 WHERE id=?",
                     (SUPPRESS_WEIGHT, now, rid))
        conn.commit()
        print(f"[防御] 极端情绪触发创伤压抑：#{rid} 权重 {cw:.4f} -> {SUPPRESS_WEIGHT}（压入潜意识）")

    # 2) 被压抑节点再次浮出 -> 死灰复燃
    elif status == "suppressed":
        new_w = min(1.0, cw + RESURGE_GAIN)
        if new_w >= RESURGE_THRESHOLD:
            if recurrence >= 2:
                conn.execute("UPDATE memory_nodes SET status='prison', current_weight=0.0,"
                             " prison_until=?, status_changed_at=?, recurrence=0 WHERE id=?",
                             (now + PRISON_DAYS * 86400, now, rid))
                conn.commit()
                print(f"[防御] 屡教不改：#{rid} 锁入大牢，静默 {PRISON_DAYS} 天，期满假释")
            else:
                conn.execute("UPDATE memory_nodes SET status='quarantine', current_weight=?,"
                             " status_changed_at=? WHERE id=?",
                             (SUPPRESS_WEIGHT, now, rid))
                conn.commit()
                print(f"[防御] 死灰复燃：#{rid} 权重回到 {new_w:.2f}，打入小黑屋"
                      f"（日常不可检索，隔离 {QUARANTINE_DAYS:.0f} 天后放回意识；"
                      f"再犯且再次冲过阈值才锁大牢）")
        else:
            conn.execute("UPDATE memory_nodes SET current_weight=? WHERE id=?", (new_w, rid))
            conn.commit()
            print(f"[防御] 死灰复燃：被压抑的 #{rid} 再次浮出，权重回升 {cw:.4f} -> {new_w:.4f}")


def causal_ripple(conn, rid, silent=False):
    """检索命中后的因果涟漪：强因果连线指向的后继记忆一并浮现。"""
    links = conn.execute("SELECT target_id, weight FROM causal_relations"
                         " WHERE source_id=? AND weight>=0.5 ORDER BY weight DESC LIMIT 3",
                         (rid,)).fetchall()
    for to, w in links:
        row = conn.execute("SELECT content, status FROM memory_nodes WHERE id=?", (to,)).fetchone()
        if row and not silent:
            note = "" if row[1] == "normal" else f"（状态:{row[1]}）"
            print(f"  ⛓ 因果涟漪 -> #{to}（强度 {w:.2f}）：{row[0][:40]}{note}")


def ingest_one(conn, text, baseline_info, source="m3:remember"):
    """情绪染色 + 创伤压抑 入库（remember 与 HTTP /api/ingest 共用）。返回结果 dict。"""
    tint, sal_bonus = tint_weight(text, baseline_info["baseline"])
    mtype = keyword_classify(text)
    strength, polarity = detect_extreme(text)
    base = round(min(1.5, TRUNK_WEIGHT[mtype] * tint), 4)
    sal = round(min(1.0, MOCK_SALIENCE[mtype] + sal_bonus), 3)
    suppressed = polarity == "负面" and strength >= EXTREME_SUPPRESS_STRENGTH
    cur = SUPPRESS_WEIGHT if suppressed else base
    status = "suppressed" if suppressed else "normal"
    exists = conn.execute("SELECT 1 FROM memory_nodes WHERE content = ?", (text,)).fetchone()
    if exists:
        return {"added": 0, "skipped": 1, "type": mtype, "strength": strength,
                "polarity": polarity, "tint": tint, "base_weight": base,
                "current_weight": cur, "salience": sal, "status": status}
    now = time.time()
    insert_cur = conn.execute(
        "INSERT INTO memory_nodes (content, base_weight, current_weight, type,"
        " last_decay_time, source, chapter, moral_salience, valence, classifier, classified_at,"
        " status, status_changed_at, recurrence, event_time, layer, pending)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (text, base, cur, mtype, now, source, None, sal, "未知", "keyword", now,
         status, now if suppressed else None, 1 if suppressed else 0, now,
         LAYER_EPISODE, 0))
    conn.commit()
    return {"added": 1, "skipped": 0, "node_id": insert_cur.lastrowid, "type": mtype,
            "strength": strength, "polarity": polarity, "tint": tint, "base_weight": base,
            "current_weight": cur, "salience": sal, "status": status}


def causal_call_with_repair(feed, api_key, usage):
    """因果抽取调用（带修复反馈重试）：JSON 解析失败时把上次原话喂回去要求重答，
    绝不降级为启发式——因果推理必须由大模型完成。返回 (links, 来源)。"""
    last_raw = ""
    for attempt in range(CAUSAL_RETRIES):
        try:
            user_feed = feed
            if attempt > 0 and last_raw:
                user_feed = (feed + "\n\n你上次的回答是：\n" + last_raw[:1200]
                             + "\n\n这段回答不是合法的 JSON 数组。请重新推理，只输出一个 JSON 数组。")
            raw, tok = call_api(CAUSAL_SYSTEM_PROMPT, user_feed, api_key)
            usage[0] += tok
            last_raw = raw
            links = extract_json(raw)
            if not isinstance(links, list):
                raise ValueError("输出不是 JSON 数组")
            return links, "api"
        except Exception as e:
            print(f"[因果] 第 {attempt + 1} 次调用失败（{type(e).__name__}: {e}）", end="")
            if attempt < CAUSAL_RETRIES - 1:
                wait = CAUSAL_RETRY_BASE_DELAY * (attempt + 1)
                print(f"，{wait:.0f}s 后带修复反馈重试")
                time.sleep(wait)
            else:
                print("，重试耗尽，本轮跳过（未写缓存，重跑可再试）")
    return [], "failed"



def judge_causality(feed, api_key, usage, mock=False, batch=None):
    """【算力分流扩展点】因果判定函数（不再自行截断）。
    现在：直接调用大模型（DeepSeek）判定，返回按 weight 降序的全部候选连线；
          采纳/入待办的截断分流由 _process_batch 决定（前 CAUSAL_ACCEPT_PER_BATCH 条入正式表，
          其余进 causal_pending 待复核队列，绝不丢弃）。
    未来（百万~千万级节点）：本函数替换为本地 1.5B 小模型（如 Ollama）做海量节点
    初步因果筛查，大模型只负责终审最高权重连线——两级流水线，接口保持不变。
    返回 (links, 来源)。"""
    if mock:
        # 【干跑】mock 只用来跑通流程，绝不写库。这里给核心节点配几条占位候选，
        # 只影响计数/打印；真实写入由 _process_batch 在 mock 时全部跳过。
        ids_b = [n[0] for n in (batch or [])]
        if len(ids_b) < 2:
            return [], "mock"
        core_id = ids_b[0]
        links = [{"from": core_id, "to": nid,
                  "weight": round(0.5 - 0.1 * j, 2),
                  "reason": "[mock] 干跑占位（不落库）"}
                 for j, nid in enumerate(ids_b[1:1 + CAUSAL_ACCEPT_PER_BATCH])]
        return links[:CAUSAL_OUTPUT_MAX], "mock"
    links, src = causal_call_with_repair(feed, api_key, usage)
    if src != "api":
        return links, src
    try:
        links = sorted(links, key=lambda l: -(float(l.get("weight") or 0)))[:CAUSAL_OUTPUT_MAX]
    except Exception:
        links = links[:CAUSAL_OUTPUT_MAX]
    return links, src


def _process_batch(conn, core, batch, api_key, usage, mock):
    """跑一批：构造 feed -> judge -> 前 CAUSAL_ACCEPT_PER_BATCH 条入正式表，
    其余入待复核（不丢）。返回 (新增正式线, 入待复核数, 来源)。"""
    feed = "\n".join(
        "#{} {}[{}] {}{}".format(
            n[0], "【核心】" if n[0] == core[0] else "", n[2], n[1][:40],
            (" @" + time.strftime("%Y-%m-%d", _story_time(n[4])) if n[4] else ""))
        for n in batch)
    links, src = judge_causality(feed, api_key, usage, mock=mock, batch=batch)
    if src == "failed":
        return 0, 0, src
    if src == "api" and core[2] in ("苦难", "训练") and len(links) < 2:
        feed2 = (feed + "\n\n[复核指令] 上轮输出过少。请重新逐对审视：本批节点若存在时间先后且语义承接"
                 "（尤其苦难引发的后续变化：创伤后遗、病痛打断生活、噩梦影响白天），强度 0.1~0.3 也必须连线；"
                 "确实毫无因果的才不连。")
        links2, src2 = judge_causality(feed2, api_key, usage, mock=mock, batch=batch)
        if src2 == "api" and len(links2) > len(links):
            links, src = links2, src2
    if mock:
        # 【干跑·绝不写库】mock 只验证流程与计数，不产生假的正式因果线。
        valid = {n[0] for n in batch}
        good = 0
        for lk in links:
            if not isinstance(lk, dict):
                continue
            try:
                f, t = int(lk["from"]), int(lk["to"])
            except Exception:
                continue
            if f in valid and t in valid and f != t:
                good += 1
        n_add = min(good, CAUSAL_ACCEPT_PER_BATCH)
        pend_now = conn.execute("SELECT COUNT(*) FROM causal_pending").fetchone()[0]
        n_pend = max(0, min(good - n_add, _pending_cap(conn) - pend_now))
        print(f"[mock] 干跑：模拟采纳 {n_add} 条 / 入待复核 {n_pend} 条（不写库）")
        return n_add, n_pend, "mock"
    valid_ids = {n[0] for n in batch}
    n_add = n_pend = 0
    cap = _pending_cap(conn)                       # 待复核硬上限 = 记忆节点数
    overflow = []                                  # 队列满时：不排队，走「第二次甄别后采纳」
    for i, lk in enumerate(links):
        if not isinstance(lk, dict):
            continue
        try:
            f, t = int(lk["from"]), int(lk["to"])
            w = max(0.1, min(1.0, float(lk.get("weight", 0.3))))
            why = str(lk.get("reason", ""))[:40]
        except Exception:
            continue
        if f not in valid_ids or t not in valid_ids or f == t:
            continue
        if i < CAUSAL_ACCEPT_PER_BATCH:
            n_add += conn.execute(
                "INSERT OR IGNORE INTO causal_relations"
                " (source_id, target_id, weight, why) VALUES (?,?,?,?)",
                (f, t, w, why)).rowcount
            conn.execute("DELETE FROM causal_pending WHERE source_id=? AND target_id=?", (f, t))
            continue
        # 第二次甄别只处理「还没在队列/正式表里」的新候选
        if conn.execute("SELECT 1 FROM causal_pending WHERE source_id=? AND target_id=?",
                        (f, t)).fetchone():
            continue
        if conn.execute("SELECT 1 FROM causal_relations WHERE source_id=? AND target_id=?",
                        (f, t)).fetchone():
            continue
        before_changes = conn.total_changes
        conn.execute(
            "INSERT OR IGNORE INTO causal_pending"
            " (source_id, target_id, weight, why, created_at)"
            " SELECT ?,?,?,?,? WHERE (SELECT COUNT(*) FROM causal_pending) < ?",
            (f, t, w, why, time.time(), cap))
        if conn.total_changes > before_changes:
            n_pend += 1
        else:
            overflow.append((f, t, w, why))        # 队列已满 -> 二次甄别，通过直接采纳
    if overflow:
        acc_o, rej_o, src_o = _resolve_overflow_links(conn, overflow, api_key, usage, mock)
        n_add += acc_o
        print(f"[pending] 队列已达上限 {cap}（= 记忆节点数）：超限 {len(overflow)} 条现场二次甄别"
              f" -> 采纳 {acc_o} / 丢弃 {rej_o}（{src_o}）")
    return n_add, n_pend, src


def _pending_cap(conn):
    """待复核队列硬上限 = 记忆节点数（PENDING_CAP_RATIO 默认 1.0，用户定死不能超）。"""
    try:
        n = conn.execute("SELECT COUNT(*) FROM memory_nodes").fetchone()[0]
    except Exception:
        n = 0
    return max(0, int(n * PENDING_CAP_RATIO))


def _prune_pending_to_cap(conn, silent=True):
    """硬约束：待复核条数不得超过记忆节点数。节点被压缩/删除后立即修剪，
    丢最低权重的候选（它们本来就是次优候选），保证 pending <= nodes 永不破。"""
    cap = _pending_cap(conn)
    total = conn.execute("SELECT COUNT(*) FROM causal_pending").fetchone()[0]
    if total <= cap:
        return 0
    excess = total - cap
    rows = conn.execute("SELECT id FROM causal_pending ORDER BY weight ASC, id ASC LIMIT ?",
                        (excess,)).fetchall()
    for (rid,) in rows:
        conn.execute("DELETE FROM causal_pending WHERE id=?", (rid,))
    conn.commit()
    db = _db_path_of(conn)
    if db:
        _append_compress_log(db, {
            "ts": time.time(), "kind": "pending_prune",
            "reason": "节点减少后 pending 超过上限", "cap": cap,
            "before": total, "after": total - len(rows), "pruned_ids": [r[0] for r in rows]})
    if not silent:
        print(f"[pending] 越界修剪：{total} -> {total - len(rows)}（上限=节点 {cap}）")
    return len(rows)


def _review_pairs(conn, pairs, api_key, usage, mock=False):
    """第二次甄别：对一批候选因果链（节点对）再判一次。
    通过 -> 写入 causal_relations（采纳）；拒绝 / 模型漏答 -> 丢弃。
    pairs: [(source_id, target_id, weight, why), ...]
    返回 (通过数, 拒绝数, 来源)；来源 "parse-failed" 时调用方不要删任何条目。"""
    if not pairs:
        return 0, 0, "empty"
    pair_set = {(s, t) for s, t, _w, _why in pairs}
    ids = sorted({s for s, _t, _w, _why in pairs} | {t for _s, t, _w, _why in pairs})
    q = ",".join("?" * len(ids))
    info = dict(conn.execute(
        f"SELECT id, content FROM memory_nodes WHERE id IN ({q})", ids).fetchall())
    feed = "\n".join(
        f"#{s} {str(info.get(s) or '?')[:40]} -> #{t} {str(info.get(t) or '?')[:40]}"
        f"（强度 {max(0.1, min(1.0, float(w))):.2f}）理由：{why}"
        for s, t, w, why in pairs)
    if mock:
        # 【干跑】mock 复核只算计数：不写 causal_relations，也不删 pending。
        # 调用方（_consume_causal_pending / _trim_pending_to_cap）在 mock 时同样跳过删除，
        # 保证 mock 对库零副作用——拿 mock 库做实验不会混进假线。
        acc = sum(1 for _s, _t, w, _why in pairs if float(w) >= 0.5)
        return acc, len(pairs) - acc, "mock"
    else:
        raw, tok = call_api(PENDING_REVIEW_SYSTEM_PROMPT, feed, api_key)
        usage[0] += tok
        try:
            verdicts = extract_json(raw)
        except ValueError:
            verdicts = None
        if not isinstance(verdicts, list):
            raw2, tok2 = call_api(PENDING_REVIEW_SYSTEM_PROMPT,
                                  feed + "\n\n你上次输出不是合法的 JSON 数组，请重新只输出 JSON 数组。",
                                  api_key)
            usage[0] += tok2
            try:
                verdicts = extract_json(raw2)
            except ValueError:
                verdicts = None
        if not isinstance(verdicts, list):
            return 0, 0, "parse-failed"
        src = "api"
    acc = rej = 0
    answered = set()
    for v in verdicts:
        if not isinstance(v, dict):
            continue
        try:
            f, t = int(v["from"]), int(v["to"])
        except Exception:
            continue
        if (f, t) not in pair_set:
            continue
        answered.add((f, t))
        if v.get("accept"):
            w = max(0.1, min(1.0, float(v.get("weight", 0.3) or 0.3)))
            acc += conn.execute(
                "INSERT OR IGNORE INTO causal_relations (source_id, target_id, weight, why)"
                " VALUES (?,?,?,?)",
                (f, t, w, str(v.get("reason", "复核通过"))[:40])).rowcount
        else:
            rej += 1
    rej += len(pair_set - answered)          # 模型漏答按拒绝处理
    return acc, rej, src


def _resolve_overflow_links(conn, pairs, api_key, usage, mock=False):
    """队列已满时不排队：候选线直接走第二次甄别，通过则采纳进正式表，拒绝丢弃。"""
    acc, rej, src = _review_pairs(conn, pairs, api_key, usage, mock)
    if src == "parse-failed":
        print("[pending] 超限二次甄别解析失败：本批超限候选丢弃（队列绝不超上限）")
        return 0, len(pairs), src
    return acc, rej, src


def _trim_pending_to_cap(conn, api_key, usage, mock=False):
    """兜底：待复核数若已越过节点数上限（例如节点被删导致上限下降），
    对超出部分逐批二次甄别（通过采纳 / 拒绝丢弃），直到 <= 上限。
    取队顺序：weight 高优先（待复核=每批前 3 条之外的次优候选，不是 FIFO）。
    mock=True 时只算计数，不写库不删队列（零副作用）。"""
    cap = _pending_cap(conn)
    total = conn.execute("SELECT COUNT(*) FROM causal_pending").fetchone()[0]
    if total <= cap:
        return 0, 0
    print(f"[pending] 队列越界：{total} > 上限 {cap}（= 记忆节点数），超出部分二次甄别再采纳")
    acc = rej = 0
    while total > cap:
        rows = conn.execute(
            "SELECT id, source_id, target_id, weight, why FROM causal_pending"
            " ORDER BY weight DESC, created_at, id LIMIT ?",
            (min(total - cap, PENDING_CONSUME_MAX),)).fetchall()
        if not rows:
            break
        pairs = [(r[1], r[2], r[3], r[4]) for r in rows]
        a, r_, src = _review_pairs(conn, pairs, api_key, usage, mock)
        if src == "parse-failed":
            print("[pending] 越界复核解析失败，本轮不删任何条目（下轮再试）")
            break
        if src == "mock":
            acc += a
            rej += r_
            print(f"[pending] mock 干跑：越界复核 {len(rows)} 条只算计数（不写库、不删队列）")
            break
        for row in rows:
            conn.execute("DELETE FROM causal_pending WHERE id=?", (row[0],))
        conn.commit()
        total -= len(rows)
        acc += a
        rej += r_
    if acc or rej:
        print(f"[pending] 越界处理完成：二次甄别通过 {acc} / 丢弃 {rej}，队列 {total} <= 上限 {cap}")
    return acc, rej


def _pending_review_quota(conn, total):
    """本轮复核条数：默认新库阶段按 PENDING_DRAIN_RATIO（50%）直接吃队列，
    随库龄线性递减，库龄 >= 2*NEW_DB_DAYS 后回落到 PENDING_CONSUME_MAX 稳态水准。
    环境变量 PENDING_DRAIN_RATIO（0~1）可一次性覆盖比例（不乘库龄衰减），
    例如 PENDING_DRAIN_RATIO=0.7 表示这次只消化 70%。
    返回 (本轮条数, 库龄天数, 比例)。"""
    try:
        born = conn.execute("SELECT MIN(classified_at) FROM memory_nodes").fetchone()[0]
        age_days = max(0.0, (time.time() - float(born)) / 86400.0) if born else 0.0
    except Exception:
        age_days = 0.0
    _env = os.environ.get("PENDING_DRAIN_RATIO", "").strip()
    if _env:
        try:
            _r = float(_env)
        except ValueError:
            _r = 0.0
        if 0.0 < _r <= 1.0:
            quota = max(1, int(round(total * _r)))
            return min(quota, total), age_days, _r
    frac = PENDING_DRAIN_RATIO * max(0.0, 1.0 - age_days / (2.0 * NEW_DB_DAYS))
    quota = max(PENDING_CONSUME_MAX, int(round(total * frac)))
    return max(1, min(quota, total)), age_days, frac


def _consume_causal_pending(conn, api_key, usage, mock=False):
    """因果待定队列消费（防无限膨胀）：每次 graph 启动时先复核一批：
      新库阶段（库龄 < NEW_DB_DAYS）按 PENDING_DRAIN_RATIO 比例消化整条队列（约 50%），
      随库龄线性递减，最终回到 PENDING_CONSUME_MAX 条的稳态节奏。
    取队顺序：weight 从高到低（队列里装的是每批前 3 条之外的次优候选，
    按权重优先复核才是「待复核」的正确语义；不是 FIFO）。
    防饿死：超过 PENDING_STARVE_DAYS 没被复核的条目本轮强制插队到队首（先补老账），
    避免稳态下「每轮新进 > 消费」时低权重尾部永久滞留、占满上限名额。
    硬约束：队列条数绝不能超过记忆节点数；越界部分先做第二次甄别（通过采纳/拒绝丢弃）。
    分批复核（每批 <= PENDING_CONSUME_MAX 条，避免单次 prompt 过大）：
      mock=False：通过 -> 写入 causal_relations 并从 pending 删除；
                  不通过 / 模型漏答 -> 直接从 pending 删除。
      mock=True ：干跑，只算计数，不写库不删队列（零副作用）。
    返回 (通过数, 拒绝数, 来源)。"""
    n_dup = 0
    if not mock:   # mock 干跑保证零副作用，连去重清理也不做
        n_dup = conn.execute(
            "DELETE FROM causal_pending WHERE EXISTS"
            " (SELECT 1 FROM causal_relations r WHERE r.source_id = causal_pending.source_id"
            "  AND r.target_id = causal_pending.target_id)").rowcount
    total = conn.execute("SELECT COUNT(*) FROM causal_pending").fetchone()[0]
    if not total:
        conn.commit()
        if n_dup:
            print(f"[pending] 清理与正式表重复的待定项 {n_dup} 条")
        return 0, 0, "empty"
    # 兜底：待复核数绝不能超过节点数，超出的先二次甄别再采纳
    _trim_pending_to_cap(conn, api_key, usage, mock)
    total = conn.execute("SELECT COUNT(*) FROM causal_pending").fetchone()[0]
    if not total:
        if n_dup:
            print(f"[pending] 清理与正式表重复的待定项 {n_dup} 条")
        return 0, 0, "empty"
    quota, age_days, frac = _pending_review_quota(conn, total)
    n_batch = -(-quota // PENDING_CONSUME_MAX)
    accelerated = quota > PENDING_CONSUME_MAX
    if accelerated:
        print(f"[pending] 加速消化：队列 {total} 条 | 库龄 {age_days:.1f} 天"
              f" -> 本轮复核 {quota} 条（比例 {frac * 100:.0f}%，分 {n_batch} 批）")
    acc = rej = 0
    src = "empty"
    remaining = quota
    while remaining > 0:
        starve_cut = time.time() - PENDING_STARVE_DAYS * 86400
        # 先按权重降序，但超过 PENDING_STARVE_DAYS 没复核的老条目强制插队到队首（防饿死）。
        rows = conn.execute(
            "SELECT id, source_id, target_id, weight, why FROM causal_pending"
            " ORDER BY (created_at IS NOT NULL AND created_at <= ?) DESC,"
            " weight DESC, created_at, id LIMIT ?",
            (starve_cut, min(remaining, PENDING_CONSUME_MAX))).fetchall()
        if not rows:
            break
        pairs = [(r[1], r[2], r[3], r[4]) for r in rows]
        acc_b, rej_b, batch_src = _review_pairs(conn, pairs, api_key, usage, mock)
        if batch_src == "parse-failed":
            conn.commit()
            print("[pending] 复核响应解析失败，本轮不删任何条目（下轮再试）")
            src = "parse-failed"
            break
        if batch_src == "mock":
            acc += acc_b
            rej += rej_b
            src = "mock"
            conn.commit()            # 只提交开头的去重清理；mock 不写因果线、不删队列
            print(f"[pending] mock 干跑：模拟复核 {len(rows)} 条（不写库、不删队列）")
            break
        for row in rows:
            conn.execute("DELETE FROM causal_pending WHERE id=?", (row[0],))
        conn.commit()
        acc += acc_b
        rej += rej_b
        src = batch_src
        remaining -= len(rows)
        if accelerated:
            print(f"[pending] 本批复核 {len(rows)} 条：通过 {acc_b} / 拒绝 {rej_b}"
                  f"（累计通过 {acc} / 拒绝 {rej}，剩余配额 {max(0, remaining)}）")
    if n_dup:
        print(f"[pending] 清理与正式表重复的待定项 {n_dup} 条")
    return acc, rej, src


def _identify_hubs(conn):
    """枢纽识别：出度 ≥HUB_OUT_DEGREE 或 moral_salience ≥HUB_SALIENCE。
    只对少数真枢纽开专场，避免为普通节点白花 token。返回 [(id, content, type, current_weight, event_time), ...]。"""
    out = {r[0]: r[1] for r in conn.execute(
        "SELECT source_id, COUNT(*) FROM causal_relations GROUP BY source_id"
        " HAVING COUNT(*) >= ?", (HUB_OUT_DEGREE,))}
    sal = {r[0] for r in conn.execute(
        "SELECT id FROM memory_nodes WHERE moral_salience >= ?", (HUB_SALIENCE,))}
    ids = set(out) | sal
    if not ids:
        return []
    q = ",".join("?" * len(ids))
    hubs = conn.execute(
        "SELECT id, content, type, current_weight, event_time FROM memory_nodes"
        " WHERE id IN (" + q + ")", list(ids)).fetchall()
    hubs = [tuple(n) for n in hubs]
    hubs.sort(key=lambda n: -(out.get(n[0], 0)))
    return hubs[:HUB_MAX_HUBS]


def get_semantic_similar_nodes(conn, core, top_k=CAUSAL_NEIGHBOR_K):
    """【向量库扩展点·双轨制】语义相似节点检索。
    未来（百万~千万级节点）：本函数整体替换为 ChromaDB / Milvus 向量检索，
    接口不变：入参 (node, top_k)，返回 [(id, content, type, event_time, score), ...]。
    千万级下严禁全表扫描——当前 SQLite LIKE 降级兜底只适用于十万级以内；
    LIKE 零命中时的随机兜底也不做全表 ORDER BY RANDOM()：先按 current_weight
    取一个候选池（max(200, 20*top_k) 条），再在池内随机，避免百万级下扫全表。
    打分：关键词交集数 × 1.0 + 时间邻接分 × 2.0（一年内线性衰减）。"""
    cid, ctext = core[0], core[1]
    cevent = core[4] if len(core) > 4 and core[4] else None
    kws = set()
    for kw_list, _t in KEYWORD_RULES:
        for kw in kw_list:
            if kw in ctext:
                kws.add(kw)
    if not kws:                                   # 无规则词命中 -> 2-gram 字符切片兜底
        kws = {ctext[i:i + 2] for i in range(len(ctext) - 1)}
    kws = sorted(kws, key=lambda w: -ctext.count(w))[:5]
    if not kws:
        return []
    like = " OR ".join(["content LIKE ?"] * len(kws))
    rows = conn.execute("SELECT id, content, type, event_time FROM memory_nodes"
                        " WHERE id != ? AND (" + like + ")",
                        [cid] + ["%" + kw + "%" for kw in kws]).fetchall()
    scored = []
    for rid, content, t, ev in rows:
        overlap = sum(1 for kw in kws if kw in content)
        ta = 0.0
        if cevent and ev:
            ta = max(0.0, 1.0 - abs(cevent - ev) / 86400.0 / 365.0)
        scored.append((rid, content, t, ev, overlap * 1.0 + ta * 2.0))
    scored.sort(key=lambda x: -x[4])
    picked = scored[:top_k]
    if not picked:                                # LIKE 全无命中：池化随机兜底（未来换向量库近似检索）
        pool_n = max(200, top_k * 20)
        rows = conn.execute(
            "SELECT id, content, type, event_time FROM ("
            " SELECT id, content, type, event_time FROM memory_nodes"
            " WHERE id != ? ORDER BY current_weight DESC LIMIT ?)"
            " ORDER BY RANDOM() LIMIT ?",
            (cid, pool_n, top_k)).fetchall()
        picked = [(r[0], r[1], r[2], r[3], 0.0) for r in rows]
    return picked


def _migrate_causal_storage(conn, db_path):
    """一次性存储迁移（幂等，INSERT OR IGNORE 去重）：
    1) 旧 causal_links 表 -> 新 causal_relations（source_id/target_id/weight/why）；
    2) 旧 causal_cache.json 里的历史连线 -> 导入新表，完成后 JSON 废弃（不再读写）。"""
    tabs = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    n1 = 0
    if "causal_links" in tabs:
        n1 = conn.execute(
            "INSERT OR IGNORE INTO causal_relations (source_id, target_id, weight, why)"
            " SELECT from_node, to_node, weight, reason FROM causal_links").rowcount
        if n1:
            print(f"[迁移] causal_links -> causal_relations：{n1} 条（旧表保留兼容，不再写入）")
    done = conn.execute("SELECT value FROM graph_meta WHERE key='cache_migrated'").fetchone()
    if not done:
        n2 = 0
        cache_path = Path(db_path).parent / "causal_cache.json"
        if cache_path.exists():
            try:
                cache = json.loads(cache_path.read_text(encoding="utf-8"))
                for links in cache.values():
                    if not isinstance(links, list):
                        continue
                    for lk in links:
                        try:
                            f, t = int(lk["from"]), int(lk["to"])
                            w = max(0.1, min(1.0, float(lk.get("weight", 0.3))))
                            why = str(lk.get("reason", ""))[:40]
                        except Exception:
                            continue
                        n2 += conn.execute(
                            "INSERT OR IGNORE INTO causal_relations"
                            " (source_id, target_id, weight, why) VALUES (?,?,?,?)",
                            (f, t, w, why)).rowcount
                print(f"[迁移] causal_cache.json -> causal_relations：{n2} 条（JSON 已废弃）")
            except Exception as e:
                print(f"[迁移] 旧缓存解析失败（跳过）：{type(e).__name__}: {e}")
        conn.execute("INSERT OR REPLACE INTO graph_meta (key, value) VALUES ('cache_migrated', '1')")
    conn.commit()


# ================= 因果线增量更新（入库即入队 + 聊完安静后定向补链） =================
_CAUSAL_BUILD_LOCK = threading.Lock()
_LAST_CHAT_TS = 0.0


def note_chat_activity():
    """记录一次聊天活动：增量建链守护据此判断「聊完安静下来」再开始补。"""
    global _LAST_CHAT_TS
    _LAST_CHAT_TS = time.time()


def enqueue_causal_node(conn, node_id):
    """新记忆入库即入队：下次增量建链时它会被当作核心定向补因果线。"""
    try:
        conn.execute("INSERT OR IGNORE INTO causal_queue (node_id, created_at) VALUES (?, ?)",
                     (int(node_id), time.time()))
    except Exception:
        pass


def _causal_orphan_count(db_path):
    """孤儿 = 从未当过原因节点（出度 0）的记忆节点。"""
    conn = sqlite3.connect(str(db_path))
    try:
        return conn.execute(
            "SELECT COUNT(*) FROM memory_nodes n WHERE NOT EXISTS"
            " (SELECT 1 FROM causal_relations r WHERE r.source_id=n.id)").fetchone()[0]
    finally:
        conn.close()


def incremental_causal_tick(db_path, limit=None, lock_held=False):
    """按 causal_queue 定向补链一批：只把这些新记忆当核心，不抽老节点、不消费待复核。
    lock_held=True 表示调用方已持有 _CAUSAL_BUILD_LOCK（守护线程用 try-acquire 持锁后
    再调用，避免「先 locked() 检查、后 with 抢锁」的 TOCTOU 和重复加锁死锁）。
    返回本轮处理的队列条数。"""
    k = int(limit or CAUSAL_TICK_LIMIT)
    conn = sqlite3.connect(str(db_path))
    try:
        ensure_schema(conn)
        rows = conn.execute("SELECT node_id FROM causal_queue ORDER BY node_id LIMIT ?",
                            (k,)).fetchall()
    finally:
        conn.close()
    ids = [r[0] for r in rows]
    if not ids:
        return 0
    # 注意：不要用 contextlib.redirect_stdout 包这里 —— 它改的是进程级 sys.stdout，
    # 后台线程里用会把主线程（聊天/后端日志/CLI 输出）的 print 一并吞掉。
    _call = lambda: build_causal(str(db_path), mock=False, only_ids=ids, limit=len(ids),
                                 run_hubs=False, consume_pending=False, hard_cover=False)
    if lock_held:
        info = _call()
    else:
        with _CAUSAL_BUILD_LOCK:
            info = _call()
    if info is None:                 # 库太小 / 建链前置条件不满足：队列保留，不误删
        sys.stderr.write("[因果] 增量建链跳过（本轮未完成，队列保留）\n")
        return 0
    failed = set(info.get("failed") or []) & set(ids)
    conn = sqlite3.connect(str(db_path))
    try:
        ensure_schema(conn)
        with conn:
            for i in ids:
                if i in failed:
                    conn.execute("UPDATE causal_queue SET tries = tries + 1 WHERE node_id=?", (i,))
                    conn.execute("DELETE FROM causal_queue WHERE node_id=? AND tries >= ?",
                                 (i, CAUSAL_QUEUE_MAX_TRIES))
                else:
                    conn.execute("DELETE FROM causal_queue WHERE node_id=?", (i,))
    finally:
        conn.close()
    sys.stderr.write(f"[因果] 增量建链：处理队列 {len(ids)} 条，失败留队 {len(failed)} 条"
                     f"（孤儿剩余 {_causal_orphan_count(db_path)}）\n")
    return len(ids)


_KICK_LOCK = threading.Lock()


def kick_incremental_causal(db_path, limit=None):
    """聊天/刷新页面时懒触发：开个短命线程补一批队列（不依赖常驻进程）。
    Termux 被系统杀了也没关系——没补完的还留在 causal_queue，下次聊天继续补。
    已在补链时直接跳过（避免并发叠加 API 消耗）。"""
    if not CAUSAL_INCREMENTAL_ON:
        return

    def _run():
        if not _KICK_LOCK.acquire(blocking=False):
            return
        try:
            incremental_causal_tick(db_path, limit=limit or CAUSAL_KICK_LIMIT)
        except Exception:
            sys.stderr.write("[因果] 懒触发建链出错：\n")
            traceback.print_exc(file=sys.stderr)
        finally:
            _KICK_LOCK.release()

    try:
        threading.Thread(target=_run, daemon=True, name="causal-kick").start()
    except Exception:
        pass


def start_incremental_causal(db_path):
    """后台守护线程：每 CAUSAL_TICK_INTERVAL 秒检查一次，按队列每轮最多补 CAUSAL_TICK_LIMIT
    条新记忆的因果线；队列清空即停，等下次聊天再补。

    安静期语义（_LAST_CHAT_TS 初值 0.0）：进程刚启动时没有任何聊天记录 -> time.time()-0
    必然 >= CAUSAL_TICK_IDLE，所以**冷启动第一轮就补历史积压**（启动即补，不空等）；
    之后每轮只有「最后一条消息距今 >= CAUSAL_TICK_IDLE」才补，即聊完安静下来才补。

    锁：用 try-acquire 直接抢 _CAUSAL_BUILD_LOCK，抢不到（每日自动维护/懒触发正在建链）
    就跳过本轮；不用先 locked() 再 with（那是 TOCTOU，两次检查之间锁可能被抢走）。

    环境变量可调：CS_CAUSAL_TICK_IDLE / CS_CAUSAL_TICK_INTERVAL / CS_CAUSAL_TICK_LIMIT，
    CS_CAUSAL_INCREMENTAL=0 一键关闭。"""
    if not CAUSAL_INCREMENTAL_ON:
        sys.stderr.write("[因果] 增量建链已关闭（CS_CAUSAL_INCREMENTAL=0）\n")
        return

    def _loop():
        while True:
            try:
                time.sleep(CAUSAL_TICK_INTERVAL)
                if time.time() - _LAST_CHAT_TS < CAUSAL_TICK_IDLE:
                    continue                     # 还在聊 / 刚聊完，先等安静（冷启动时 _LAST_CHAT_TS=0，不拦）
                if not _CAUSAL_BUILD_LOCK.acquire(blocking=False):
                    continue                     # 每日自动维护/懒触发正在建链，直接跳过（try-acquire，无 TOCTOU）
                try:
                    incremental_causal_tick(db_path, lock_held=True)
                finally:
                    _CAUSAL_BUILD_LOCK.release()
            except Exception:
                sys.stderr.write("[因果] 增量建链出错：\n")
                traceback.print_exc(file=sys.stderr)
                time.sleep(60)

    threading.Thread(target=_loop, daemon=True, name="incremental-causal").start()
    sys.stderr.write(f"[因果] 增量建链守护已启动：安静 {int(CAUSAL_TICK_IDLE)}s 后，"
                     f"每 {int(CAUSAL_TICK_INTERVAL)}s 最多补 {CAUSAL_TICK_LIMIT} 条新记忆\n")


def build_causal(db_path, mock=False, limit=None, rounds=None, all_orphans=False,
                 run_hubs=True, all_nodes=False, only_ids=None, consume_pending=True,
                 hard_cover=True):
    """M2.5 因果图谱 v5（千万级扩展架构）：
    存储层：causal_relations（UNIQUE 去重 + INSERT OR IGNORE）+ causal_pending 待复核队列
            + get_semantic_similar_nodes 向量库接口；
    预筛层：孤儿优先（出度 0 的节点先当核心）+ 分层配额（≥20% 苦难节点必须当核心）
            + 邻居切片（每核心最多 CAUSAL_NEIGHBOR_K 个语义邻居，绝不整库进 prompt）；
    算力层：judge_causality 分流（未来 1.5B 小模型初筛 / 大模型终审），
            每批采纳前 CAUSAL_ACCEPT_PER_BATCH 条，其余进待复核（不丢弃）；
    补全层：run_hubs=True 时对枢纽节点（出度≥HUB_OUT_DEGREE 或显著性≥HUB_SALIENCE）
            轮转语义邻居窗口，补全「极多线」覆盖。
    all_orphans=True（--all）：遍历所有孤儿节点；--limit N 防跑飞；run_hubs=False 跳过专场（自动维护省 token）。
    all_nodes=True（--every）：全库节点全部当核心重扫一遍（含已有连线的），趁库小时打地基。
    only_ids=[...]（增量模式）：只把这些新记忆节点当核心（来自 causal_queue 队列），不抽老节点；
    consume_pending=False 跳过启动时的待复核消化（增量 tick 不重复花钱）；
    hard_cover=False 跳过苦难硬覆盖补齐（增量模式只要新记忆的链）。"""
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        _migrate_causal_storage(conn, db_path)
        nodes = conn.execute(
            "SELECT id, content, type, current_weight, event_time FROM memory_nodes"
            " WHERE content IS NOT NULL AND content != '' ORDER BY id").fetchall()
        if len(nodes) < 4:
            print("[因果] 节点太少（<4），无法构图。")
            return
        by_type = {}
        for n in nodes:
            by_type.setdefault(n[2], []).append(n)
        hard_total = len(by_type.get("苦难", []))
        need_hard = (hard_total + 4) // 5 if hard_total else 0   # ceil(20%)：苦难节点当核心下限

        # ---- 孤儿优先：出度为 0（从未当原因节点）的节点优先当核心 ----
        orphan_ids = {r[0] for r in conn.execute(
            "SELECT id FROM memory_nodes WHERE id NOT IN"
            " (SELECT DISTINCT source_id FROM causal_relations)")}
        orphan_by_type = {}
        for n in nodes:
            if n[0] in orphan_ids:
                orphan_by_type.setdefault(n[2], []).append(n)

        if only_ids is not None:
            want = list(dict.fromkeys(int(i) for i in only_ids))
            id_set = set(want)
            core_list = [n for n in nodes if n[0] in id_set]
            if limit:
                core_list = core_list[:limit]
            print(f"[因果] 增量模式：指定核心 {len(core_list)} 个（新记忆队列，不抽老节点）")
        elif all_nodes:
            core_list = list(nodes)
            if limit:
                core_list = core_list[:limit]
            print(f"[因果] --every 模式：全库 {len(core_list)} 个节点全部当核心重扫（含已有连线）"
                  + ("（已按 --limit 限额）" if limit else ""))
        elif all_orphans:
            core_list = [n for n in nodes if n[0] in orphan_ids]
            if limit:
                core_list = core_list[:limit]
            print(f"[因果] --all 模式：孤儿节点 {len(core_list)} 个"
                  + ("（已按 --limit 限额）" if limit else "（建议加 --limit N 防跑飞）"))
        else:
            n_rounds = rounds if rounds else max(50, len(nodes) // 15)
            n_rounds = max(n_rounds, len(CAUSAL_QUOTA) * need_hard)
            if limit:
                n_rounds = min(n_rounds, limit)
            print(f"[因果] 配额模式：{n_rounds} 轮，每 5 轮 3 日常/1 训练/1 苦难；孤儿优先；"
                  f"核心不重复")
            used, core_list = set(), []
            for rnd in range(n_rounds):
                need = CAUSAL_QUOTA[rnd % len(CAUSAL_QUOTA)]
                cands = [n for n in orphan_by_type.get(need, []) if n[0] not in used]
                if not cands:                          # 该类型孤儿耗尽 -> 该类型全体
                    cands = [n for n in by_type.get(need, []) if n[0] not in used]
                if not cands:                          # 类型耗尽 -> 其他孤儿
                    cands = [n for n in nodes if n[0] in orphan_ids and n[0] not in used]
                if not cands:                          # 全池兜底
                    cands = [n for n in nodes if n[0] not in used]
                if not cands:
                    print("[因果] 核心池已抽空，提前结束。")
                    break
                wlist = [max(0.01, float(n[3] or 0)) for n in cands]
                core = random.choices(cands, weights=wlist, k=1)[0]
                used.add(core[0])
                core_list.append(core)

        # ---- 苦难硬覆盖补齐：任何模式下都保证 ≥20% 苦难节点被抽出当核心（孤儿优先已含在内） ----
        used = {n[0] for n in core_list}
        hard_in = {n[0] for n in core_list if n[2] == "苦难"}
        if hard_cover and need_hard and len(hard_in) < need_hard:
            extras = [n for n in by_type.get("苦难", []) if n[0] not in used]
            extras.sort(key=lambda n: -(float(n[3] or 0)))
            topup = extras[: need_hard - len(hard_in)]
            for n in topup:
                used.add(n[0])
                core_list.append(n)
            print(f"[因果] 苦难核心补齐：追加 {len(topup)} 个非孤儿苦难节点，保证 ≥20% 覆盖")

        api_key = "" if mock else os.environ.get("DEEPSEEK_API_KEY", "").strip()
        usage = [0]
        if consume_pending:
            pend_before = conn.execute("SELECT COUNT(*) FROM causal_pending").fetchone()[0]
            n_acc, n_rej, pend_src = _consume_causal_pending(conn, api_key, usage, mock)
            if pend_before or n_acc or n_rej or pend_src == "parse-failed":
                print(f"[pending] 启动复核：队列 {pend_before} 条 -> 通过 {n_acc} / 拒绝 {n_rej}（{pend_src}）")
        added, pend_added, fail_count = 0, 0, 0
        failed_ids = set()
        processed_ids = set()
        src_count = collections.Counter()
        total_rounds = len(core_list)
        for i, core in enumerate(core_list, 1):
            processed_ids.add(core[0])
            neighbors = get_semantic_similar_nodes(conn, core, top_k=CAUSAL_NEIGHBOR_K)
            batch = [core] + [(nb[0], nb[1], nb[2], 0.0, nb[3]) for nb in neighbors]
            n_add, n_pend, src = _process_batch(conn, core, batch, api_key, usage, mock)
            if src == "failed":
                fail_count += 1
                failed_ids.add(core[0])
            conn.commit()   # 每轮落盘，锁窗口小，不影响后台服务读写
            added += n_add
            pend_added += n_pend
            src_count[src] += 1
            print(f"[因果] 第 {i}/{total_rounds} 轮（核心 #{core[0]} [{core[2]}]，"
                  f"邻居 {len(neighbors)}）：采纳 {n_add} / 入待复核 {n_pend}（{src}）")

        # ---- 阶段二：枢纽专场（轮转语义邻居窗口，补全枢纽的「极多线」覆盖）----
        if run_hubs:
            hubs = _identify_hubs(conn)
            if hubs:
                print(f"[因果] 枢纽专场：识别 {len(hubs)} 个枢纽，各最多 {HUB_MAX_WINDOWS} 窗口")
            for hub in hubs:
                processed_ids.add(hub[0])
                nb_all = get_semantic_similar_nodes(conn, hub, top_k=HUB_NEIGHBOR_TOTAL)
                if not nb_all:
                    continue
                n_win = min(HUB_MAX_WINDOWS, max(1, -(-len(nb_all) // CAUSAL_NEIGHBOR_K)))
                for w_idx in range(n_win):
                    win = nb_all[w_idx * CAUSAL_NEIGHBOR_K:(w_idx + 1) * CAUSAL_NEIGHBOR_K]
                    if not win:
                        continue
                    batch = [hub] + [(nb[0], nb[1], nb[2], 0.0, nb[3]) for nb in win]
                    n_add, n_pend, src = _process_batch(conn, hub, batch, api_key, usage, mock)
                    if src == "failed":
                        fail_count += 1
                    conn.commit()
                    added += n_add
                    pend_added += n_pend
                    src_count[src] += 1
                    print(f"[因果·专场] 枢纽 #{hub[0]} [{hub[2]}] 窗口 {w_idx + 1}/{n_win}："
                          f"采纳 {n_add} / 入待复核 {n_pend}（{src}）")

        total = conn.execute("SELECT COUNT(*) FROM causal_relations").fetchone()[0]
        pend_total = conn.execute("SELECT COUNT(*) FROM causal_pending").fetchone()[0]
        print(f"[因果] 完成：causal_relations 共 {total} 条 | 待复核队列 {pend_total} 条 | 来源 "
              + " ".join(f"{k}={v}" for k, v in sorted(src_count.items())))
        if hard_total:
            hard_done = sum(1 for n in nodes if n[2] == "苦难" and n[0] in processed_ids)
            print(f"[因果] 苦难核心覆盖：{hard_done}/{hard_total}（目标 ≥20% = {need_hard}）")
        print(f"[成本] API 约消耗 {usage[0]} tokens")
        if fail_count:
            print(f"[因果] 注意：{fail_count} 轮在全部重试后仍失败（重跑可再试）")
        return {"failed": sorted(failed_ids), "added": added, "pending_added": pend_added,
                "cores": total_rounds}
    finally:
        conn.close()


def build_narratives(db_path, mock=False, limit=None):
    db_path = Path(db_path)
    """M2.5 超长期沉淀：强相关跨时段节点 -> 宏观叙事包（情绪引擎自动引用）。"""
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        _ncols = _node_cols(conn)
        _nwhere = ""
        if "layer" in _ncols:
            _nwhere = (" WHERE COALESCE(layer,'episode')='episode'"
                       " AND COALESCE(pending,0)=0")
        nodes = conn.execute("SELECT id, content, type, classified_at, moral_salience"
                             " FROM memory_nodes" + _nwhere).fetchall()
        api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip() if not mock else ""
        cache_path = db_path.parent / "narrative_cache.json"
        cache = load_cache(cache_path)
        usage = [0]
        max_packs = limit or NARRATE_MAX_PACKS

        scored = []
        for mtype, kws in NARRATE_KEYWORDS.items():
            for kw in kws:
                group = [n for n in nodes if n[2] == mtype and kw in n[1]]
                if len(group) < NARRATE_MIN_SIZE:
                    continue
                times = [n[3] for n in group if n[3]]
                span = (max(times) - min(times)) / 86400.0 if len(times) >= 2 else 0.0
                sal = sum(n[4] or 0 for n in group) / len(group)
                scored.append((len(group) * max(span, 1.0), mtype, kw, group, span, sal))
        scored.sort(reverse=True, key=lambda x: x[0])
        picks = []
        for _score, mtype, kw, group, span, sal in scored:
            ids = {n[0] for n in group}
            if any(len(ids & {n[0] for n in g}) > len(ids) * 0.5 for *_x, g, _s, _a in picks):
                continue
            picks.append((mtype, kw, group, span, sal))
            if len(picks) >= max_packs:
                break

        print(f"[沉淀] 候选主题簇 {len(scored)} 个，选取 {len(picks)} 个打包")
        for mtype, kw, group, span, sal in picks:
            ids = [n[0] for n in group]
            feed = "\n".join(f"#{n[0]} [{n[2]}] {n[1][:50]}" for n in group)
            h = hashlib.sha256(feed.encode()).hexdigest()[:16]
            pack, src = None, "keyword"
            if mock:
                src = "keyword"
            elif h in cache:
                pack, src = cache[h], "cache"
            elif api_key:
                try:
                    raw, tok = call_api(NARRATIVE_SYSTEM_PROMPT, feed, api_key)
                    usage[0] += tok
                    pack = extract_json(raw)
                    if not isinstance(pack, dict):
                        raise ValueError("不是对象")
                    src = "api"
                    cache[h] = pack
                    save_cache(cache_path, cache)
                except Exception as e:
                    print(f"[沉淀] 主题簇「{mtype}·{kw}」API 失败，降级本地（{e}）")
            if pack is None or src == "keyword":
                pack = {"title": f"{mtype}主题包·{kw}", "summary": "、".join(n[1][:30] for n in group[:3]),
                        "reason": "本地降级"}
            now = time.time()
            conn.execute(
                "INSERT INTO narrative_packs (title, summary, node_ids, node_count,"
                " span_days, salience, reason, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (str(pack.get("title", "未命名"))[:40],
                 str(pack.get("summary", ""))[:120],
                 json.dumps(ids), len(ids), round(span, 1), round(sal, 3),
                 str(pack.get("reason", ""))[:40], now))
            print(f"  【叙事包】{pack.get('title')} | {len(ids)} 条记忆，跨度 {span:.1f} 天，"
                  f"salience {sal:.2f}（{src}）")
            print(f"    摘要: {pack.get('summary')}")
            if src != "keyword":   # 真摘要才删原节点；mock/本地降级保留节点，测试也更好断言
                deleted_orig = []
                _mem_ids = _exp_member_ids(conn)
                for nid in ids:
                    if nid in _mem_ids:   # 3级经验点成员是长期记忆，不随叙事包删除
                        continue
                    row = conn.execute("SELECT content FROM memory_nodes WHERE id=?",
                                       (nid,)).fetchone()
                    if not row:
                        continue
                    purge_node_refs(conn, nid, None)
                    conn.execute("DELETE FROM memory_nodes WHERE id=?", (nid,))
                    deleted_orig.append({"id": nid, "content": (row[0] or "")[:400]})
                if deleted_orig:
                    _append_compress_log(db_path, {
                        "ts": time.time(), "kind": "narrative_pack",
                        "title": pack.get("title"), "deleted": len(deleted_orig),
                        "node_ids": ids, "originals": deleted_orig})
                    print(f"    已把 {len(deleted_orig)} 条事件原节点并入叙事包"
                          f"（原文见 日志/压缩日志.jsonl，包内 node_ids 保留溯源）")
                    _prune_pending_to_cap(conn)
        conn.commit()
        total = conn.execute("SELECT COUNT(*) FROM narrative_packs").fetchone()[0]
        print(f"[沉淀] 完成：库内共 {total} 个叙事包（情绪引擎自动引用最新 3 个）")
        print(f"[成本] API 约消耗 {usage[0]} tokens（缓存命中不计费）")
    finally:
        conn.close()


def list_packs(db_path):
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        rows = conn.execute("SELECT id, title, node_count, span_days, salience, created_at"
                            " FROM narrative_packs ORDER BY created_at DESC").fetchall()
        print("===== 宏观叙事包 =====")
        if not rows:
            print("  （暂无。先运行 narrate 沉淀。）")
        for pid, title, cnt, span, sal, created in rows:
            print(f"  #{pid} {title} | {cnt} 条 | 跨度 {span:.1f} 天 | sal {sal:.2f}"
                  f" | {time.strftime('%Y-%m-%d %H:%M', time.localtime(created))}")
    finally:
        conn.close()


def show_tree(db=None):
    """打印记忆树层级（1级母题 / 2级叙事包 / 3级经验点 / 4级事件+流水）。"""
    conn = sqlite3.connect(str(db or DB_PATH))
    try:
        ensure_schema(conn)
        refresh_experience_weights(conn)
        conn.commit()
        print(f"记忆树：{db or DB_PATH}")
        print(f"  1级 母权重        固定 {WEIGHT_MOTHER:.2f}（不衰减）")
        packs = conn.execute("SELECT COUNT(*) FROM narrative_packs").fetchone()[0]
        print(f"  2级 大分类叙事包  {packs} 个")
        rows = conn.execute("SELECT id, title, pool_weight, member_count FROM experience_points"
                            " ORDER BY id").fetchall()
        print(f"  3级 经验点        {len(rows)} 个")
        for exp_id, title, pool, cnt in rows:
            members = conn.execute(
                "SELECT node_id, share FROM experience_members WHERE exp_id=? ORDER BY share DESC",
                (exp_id,)).fetchall()
            detail = "、".join(f"#{nid} {share * 100:.1f}%" for nid, share in members[:6])
            print(f"     #{exp_id}「{title}」 池 {pool:.2f}  {cnt} 份：{detail}")
        stat = conn.execute(
            "SELECT COALESCE(layer,'episode'), COALESCE(pending,0), COALESCE(memorable,0),"
            " COUNT(*) FROM memory_nodes GROUP BY 1,2,3 ORDER BY 1").fetchall()
        print("  4级 具体节点：")
        for layer, pending, memorable, cnt in stat:
            tag = ("待压缩碎片" if pending else ("值得记事件" if memorable else "纯流水/日常")
                   if layer == "daily" else ("值得记事件" if memorable else "事件"))
            print(f"     {layer:9s} {tag:10s} {cnt} 条")
        print(f"  节点合计 {sum(x[3] for x in stat)} 条")
    finally:
        conn.close()


def clean_fillers(text_in):
    """Level 2 清洗：去口语废词、合并重复标点。返回 (新文本, 是否变化)。"""
    new = text_in
    for w in JANITOR_FILLERS:
        new = new.replace(w, "")
    new = re.sub(r"[。！？]{2,}", lambda m: m.group(0)[0], new)
    new = re.sub(r"[ \t]{2,}", " ", new)
    return new.strip(), new != text_in


def run_janitor(db_path, mock=False, limit=None):
    db_path = Path(db_path)
    """M2.5 记忆管家：清洗废话（0 token）+ 长日志拆独立节点（DeepSeek API，按条缓存）。"""
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip() if not mock else ""
        cache_path = db_path.parent / "janitor_cache.json"
        cache = load_cache(cache_path)
        usage = [0]

        cleaned = 0
        for rid, content in conn.execute(
                "SELECT id, content FROM memory_nodes"
                " WHERE COALESCE(source,'') != 'seed:style'").fetchall():
            new, changed = clean_fillers(content)
            if changed and new:
                conn.execute("UPDATE memory_nodes SET content=? WHERE id=?", (new, rid))
                cleaned += 1
        conn.commit()
        print(f"[管家] 清洗废话：{cleaned} 条被精简（0 token）")

        longs = conn.execute("SELECT id, content, type FROM memory_nodes"
                             " WHERE length(content) >= ?"
                             " AND COALESCE(source,'') != 'seed:style' ORDER BY id",
                             (JANITOR_MIN_LEN,)).fetchall()
        if limit:
            longs = longs[:limit]
        split_total, added_total = 0, 0
        for rid, content, otype in longs:
            h = hashlib.sha256(content.encode()).hexdigest()[:16]
            items, src = [], "keyword"
            if mock:
                src = "keyword"
            elif h in cache:
                items, src = cache[h], "cache"
            elif api_key:
                try:
                    raw, tok = call_api(JANITOR_SYSTEM_PROMPT, content[:4000], api_key)
                    usage[0] += tok
                    items = extract_json(raw)
                    if not isinstance(items, list):
                        raise ValueError("不是数组")
                    src = "api"
                    cache[h] = items
                    save_cache(cache_path, cache)
                except Exception as e:
                    print(f"[管家] 节点 #{rid} API 失败，跳过（{e}）")
                    continue
            if src == "keyword" or not items:
                continue
            good = []
            for it in items:
                if not isinstance(it, dict) or not str(it.get("content", "")).strip():
                    continue
                c = str(it["content"]).strip()[:200]
                t = it.get("type") if it.get("type") in TRUNK_WEIGHT else keyword_classify(c)
                sal = max(0.0, min(1.0, float(it.get("moral_salience", MOCK_SALIENCE[t]))))
                good.append((c, t, round(sal, 3), str(it.get("valence", "中性"))[:10],
                             "api-janitor", "janitor", None))
            if good:
                _old_max = conn.execute(
                    "SELECT COALESCE(MAX(id),0) FROM memory_nodes").fetchone()[0]
                _orig = conn.execute("SELECT layer, pending FROM memory_nodes WHERE id=?",
                                     (rid,)).fetchone()
                conn.execute("DELETE FROM memory_nodes WHERE id=?", (rid,))
                a, _s = insert_records(conn, good)
                _new_ids = [r[0] for r in conn.execute(
                    "SELECT id FROM memory_nodes WHERE id>?", (_old_max,)).fetchall()]
                _first = _new_ids[0] if _new_ids else None
                if _new_ids:   # 继承层与待压缩标记（碎片拆完仍是碎片，事件拆完仍是事件）
                    _ly = (_orig[0] if _orig and _orig[0] else LAYER_EPISODE)
                    _pd = (_orig[1] if _orig and _orig[1] is not None else 0)
                    conn.executemany("UPDATE memory_nodes SET layer=?, pending=? WHERE id=?",
                                     [(_ly, _pd, n) for n in _new_ids])
                # 拆分后把因果边/流水引用改指到第一条新节点，队列补建链，避免悬空边
                _purged = purge_node_refs(conn, rid, _first)
                for _nid in _new_ids:
                    enqueue_causal_node(conn, _nid)
                added_total += a
                split_total += 1
                print(f"[管家] 节点 #{rid}（{otype}，{len(content)}字）拆成 {len(good)} 条（{src}），新增 {a} 条"
                      f"（改指引用：因果 {_purged['causal_relations']}、流水 {_purged['dialogue_log']}）")
        conn.commit()
        print(f"[管家] 长节点拆分：待处理 {len(longs)} 条，成功拆分 {split_total} 条，新增记忆 {added_total} 条")
        print(f"[成本] API 约消耗 {usage[0]} tokens（缓存命中不计费）")
        print("[提示] 推荐顺序：import-* -> janitor -> graph -> narrate -> emotion")
    finally:
        conn.close()


# ================= 六、HTTP API（stdlib 自带服务器） =================
def api_state(db_path):
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        parole_check(conn)
        usage = [0]
        _today, info, _u = compute_baseline(conn, None, DEFAULT_WINDOW_ROUNDS, False, usage)
        counts = {t: n for t, n in conn.execute(
            "SELECT type, COUNT(*) FROM memory_nodes GROUP BY type")}
        defense = {s: n for s, n in conn.execute(
            "SELECT status, COUNT(*) FROM memory_nodes WHERE status != 'normal'"
            " GROUP BY status")} if has_status(conn) else {}
        return {"date": _today, "baseline": info["baseline"], "tension": info["tension"],
                "ceiling": info["ceiling"], "reason": info["reason"],
                "memory_by_type": counts, "defense": defense,
                "causal_links": conn.execute("SELECT COUNT(*) FROM causal_relations").fetchone()[0],
                "narrative_packs": conn.execute("SELECT COUNT(*) FROM narrative_packs").fetchone()[0],
                "sensor_events": conn.execute("SELECT COUNT(*) FROM sensor_events").fetchone()[0]}
    finally:
        conn.close()


def api_graph(db_path, limit=400):
    """只读：记忆星图用的节点与因果边。不写库、不建链、不触发任何副作用。
    nodes 按当前权重降序取前 limit 个；edges 只保留两端都在 nodes 里的。"""
    limit = max(1, min(int(limit or 400), 2000))
    conn = sqlite3.connect(db_path)
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(memory_nodes)")}
        wcol = "current_weight" if "current_weight" in cols else (
            "base_weight" if "base_weight" in cols else "0.0")
        mention = "mention_count" if "mention_count" in cols else "1"
        layer = "layer" if "layer" in cols else "NULL"
        ntype = "type" if "type" in cols else "NULL"
        status = "status" if "status" in cols else "'normal'"
        pending = "pending" if "pending" in cols else "0"
        event_t = "event_time" if "event_time" in cols else "NULL"
        classified = "classified_at" if "classified_at" in cols else "NULL"
        decayed = "last_decay_time" if "last_decay_time" in cols else "NULL"
        rows = conn.execute(
            f"SELECT id, content, {wcol}, {mention}, {layer}, {ntype}, {status},"
            f" {pending}, {event_t}, {classified}, {decayed}"
            f" FROM memory_nodes ORDER BY {wcol} DESC LIMIT ?", (limit,)).fetchall()
        nodes, keep = [], set()
        for r in rows:
            nid = int(r[0])
            keep.add(nid)
            text = (r[1] or "").strip()
            ts = r[8] or r[9] or r[10] or 0
            nodes.append({
                "id": nid,
                "summary": text[:40].replace("\n", " "),
                "text": text[:800],
                "weight": round(float(r[2] or 0.0), 4),
                "mentions": int(r[3] or 1),
                "layer": r[4],
                "type": r[5],
                "status": r[6],
                "pending": int(r[7] or 0),
                "ts": float(ts) if ts else 0.0,
            })
        edges = []
        try:
            for s_id, t_id, ew in conn.execute(
                    "SELECT source_id, target_id, weight FROM causal_relations"):
                if s_id in keep and t_id in keep:
                    edges.append([int(s_id), int(t_id), round(float(ew or 1.0), 3)])
        except sqlite3.Error:
            pass
        total_nodes = conn.execute("SELECT COUNT(*) FROM memory_nodes").fetchone()[0]
        try:
            total_edges = conn.execute("SELECT COUNT(*) FROM causal_relations").fetchone()[0]
        except sqlite3.Error:
            total_edges = len(edges)
        max_w = max((n["weight"] for n in nodes), default=0.0)
        return {"nodes": nodes, "edges": edges,
                "total_nodes": total_nodes, "total_edges": total_edges,
                "shown": len(nodes), "limit": limit,
                "max_weight": max(max_w, 0.001)}
    finally:
        conn.close()


def api_ingest(db_path, content):
    if not content:
        return {"error": "content 为空", "added": 0}
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        usage = [0]
        _t, info, _u = compute_baseline(conn, None, DEFAULT_WINDOW_ROUNDS, False, usage)
        result = ingest_one(conn, content, info, source="api:ingest")
        if result.get("added"):
            enqueue_causal_node(conn, result.get("node_id"))
            conn.commit()
        result.pop("strength", None)
        result.pop("polarity", None)
        return result
    finally:
        conn.close()


def api_chat(db_path, message):
    """POST /api/chat：查基调 -> 检索记忆 -> 拼 Prompt -> 调 DeepSeek API。"""
    if not message:
        return {"reply": "", "error": "message 为空"}
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        parole_check(conn)
        usage = [0]
        _today, info, _u = compute_baseline(conn, None, DEFAULT_WINDOW_ROUNDS, False, usage)
        strength, polarity = detect_extreme(message)
        capped = min(strength, info["ceiling"])
        posture = "安静的陪伴（天花板触发）" if strength > info["ceiling"] else "正常回应"
        hit, _ins = retrieve(conn, capped, baseline=info["baseline"],
                             tension=info["tension"], extreme=(strength, polarity), silent=True)
        sys_prompt = (f"你是尘雨。今日基调「{info['baseline']}」，情绪张力 {info['tension']:.2f}，"
                      f"情绪天花板 {info['ceiling']:.2f}。当前姿态：{posture}。人格：{PERSONA_PROMPT}\n{EXPRESSION_RULES}")
        mem_ctx = f"相关记忆：{hit['content']}" if hit else "相关记忆：（无）"
        api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
        if not api_key:
            return {"reply": "", "error": "未设置 DEEPSEEK_API_KEY",
                    "baseline": info["baseline"], "posture": posture,
                    "memory": (hit or {}).get("content", "")}
        raw, tok = call_api(sys_prompt, f"{mem_ctx}\n用户：{message}", api_key)
        raw = _person_guard(str(raw).strip())
        return {"reply": raw, "baseline": info["baseline"], "ceiling": info["ceiling"],
                "posture": posture, "memory": (hit or {}).get("content", ""),
                "memory_type": (hit or {}).get("type", ""), "tokens": tok}
    finally:
        conn.close()


def api_sensor(db_path, data):
    """POST /api/sensors：存储传感器上报（M4 主动引擎预留，无主动逻辑）。"""
    sensor = str(data.get("sensor", "unknown"))[:40]
    try:
        value = float(data.get("value"))
    except (TypeError, ValueError):
        value = None
    note = str(data.get("note", ""))[:100]
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        cur = conn.execute("INSERT INTO sensor_events (sensor, value, note, created_at)"
                           " VALUES (?,?,?,?)", (sensor, value, note, time.time()))
        conn.commit()
        return {"sensor_id": cur.lastrowid, "sensor": sensor, "value": value,
                "note": "已存储（M4 主动引擎预留）"}
    finally:
        conn.close()


class SubconsciousHandler(http.server.BaseHTTPRequestHandler):
    server_version = "CyberSubconscious/1.0"

    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        print(f"[api] {self.address_string()} {fmt % args}")

    def do_GET(self):
        if self.path.startswith("/api/state"):
            try:
                self._send(200, {"ok": True, "state": api_state(self.server.db_path)})
            except Exception as e:
                self._send(500, {"ok": False, "error": str(e)})
        else:
            self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length", 0))
            data = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
        except Exception as e:
            self._send(400, {"ok": False, "error": f"bad json: {e}"})
            return
        if self.path.startswith("/api/chat"):
            self._send(200, {"ok": True, **api_chat(self.server.db_path, str(data.get("message", "")))})
        elif self.path.startswith("/api/ingest"):
            self._send(200, {"ok": True, **api_ingest(self.server.db_path, str(data.get("content", "")))})
        elif self.path.startswith("/api/sensors"):
            self._send(200, {"ok": True, **api_sensor(self.server.db_path, data)})
        else:
            self._send(404, {"ok": False, "error": "not found"})


def run_server(db_path, port):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", port), SubconsciousHandler)
    server.db_path = db_path
    print(f"[api] 《赛博潜意识》HTTP 服务启动：http://127.0.0.1:{port}")
    print(f"[api] 记忆库：{db_path}")
    print("[api] 端点：GET /api/state | POST /api/chat /api/ingest /api/sensors")
    print("[api] Ctrl+C 停止")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[api] 已停止")


# ================= 入口 =================
def main():
    argv = sys.argv[1:]
    if any(a in ("-h", "--help") for a in argv):
        print(__doc__)
        sys.exit(0)

    mock, force = "--mock" in argv, "--force" in argv
    all_orphans = "--all" in argv
    all_nodes = "--every" in argv
    db = DB_PATH
    recent_txt = TXT_PATH
    window = DEFAULT_WINDOW_ROUNDS
    port = 8765
    chat_text, limit, rounds, pos, i = None, None, None, [], 0
    while i < len(argv):
        a = argv[i]
        if a == "--mock":
            i += 1
        elif a == "--force":
            i += 1
        elif a == "--limit":
            limit = int(argv[i + 1]); i += 2
        elif a == "--rounds":
            rounds = int(argv[i + 1]); i += 2
        elif a == "--window":
            window = int(argv[i + 1]); i += 2
        elif a == "--recent-txt":
            recent_txt = Path(argv[i + 1]); i += 2
        elif a == "--port":
            port = int(argv[i + 1]); i += 2
        elif a == "--db":
            db = Path(argv[i + 1]); i += 2
        elif a == "--chat":
            nxt = argv[i + 1] if i + 1 < len(argv) else ""
            if not nxt or nxt.startswith("--"):
                chat_text = ""          # 无消息：进入聊天后直接等待输入
                i += 1
            else:
                chat_text = nxt
                i += 2
        else:
            pos.append(a); i += 1

    cmd = pos[0] if pos else "run"

    # --chat 快捷入口：直接进入聊天模式，跳过 M1 的衰减/打印/交互测试
    if chat_text is not None and cmd in ("run", "emotion", "chat"):
        run_emotion(db, recent_txt, window, force, chat_text)
        sys.exit(0)

    if cmd == "run":
        run_m1(db)
    elif cmd == "import-txt":
        txt = Path(pos[1]) if len(pos) > 1 else TXT_PATH
        run_import_txt(txt, db, mock=mock, limit=limit)
    elif cmd == "import-json":
        jp = Path(pos[1]) if len(pos) > 1 else JSON_PATH
        run_import_json(jp, db)
    elif cmd == "emotion":
        run_emotion(db, recent_txt, window, force, chat_text)
    elif cmd == "chat":
        run_emotion(db, recent_txt, window, force, chat_text if chat_text is not None else "")
        sys.exit(0)
    elif cmd == "remember":
        text_mem = " ".join(pos[1:])
        if not text_mem:
            sys.exit("[错误] remember 需要一条记忆文本："
                     'python3 cyber_subconscious.py remember "内容"')
        remember_memory(db, text_mem)
    elif cmd == "graph":
        if "--drain" in argv:          # 只消化待复核队列，不跑建链
            conn = sqlite3.connect(db)
            try:
                ensure_schema(conn)
                api_key = "" if mock else os.environ.get("DEEPSEEK_API_KEY", "").strip()
                usage = [0]
                acc, rej, src_ = _consume_causal_pending(conn, api_key, usage, mock)
                print(f"[pending] 仅消化完成：通过 {acc} / 拒绝 {rej}（{src_}），"
                      f"消耗 {usage[0]} tokens")
            finally:
                conn.close()
        else:
            build_causal(db, mock=mock, limit=limit, rounds=rounds, all_orphans=all_orphans,
                         all_nodes=all_nodes)
    elif cmd == "reinduce":
        run_reinduce(db, mock=mock, limit=limit, force=force)
    elif cmd == "janitor":
        run_janitor(db, mock=mock, limit=limit)
    elif cmd == "anchor":
        conf = 0.9
        kind = "fact"
        try:
            conf = max(0.0, min(1.0, float(pos[pos.index("--conf") + 1])))
        except (ValueError, IndexError):
            pass
        try:
            kind = pos[pos.index("--kind") + 1]
        except (ValueError, IndexError):
            pass
        args, skip = [], False
        for x in pos[2:]:
            if skip:
                skip = False
                continue
            if x in ("--kind", "--conf"):
                skip = True
                continue
            args.append(x)
        act = pos[1] if len(pos) > 1 else "list"
        anchor_cli(db, act, args, conf=conf, kind=kind)
    elif cmd == "audit":
        sample = None
        try:
            sample = int(pos[pos.index("--sample") + 1])
        except (ValueError, IndexError):
            pass
        run_audit(db, sample=sample, mock=mock)
    elif cmd == "narrate":
        build_narratives(db, mock=mock, limit=limit)
    elif cmd == "layers":
        conn = sqlite3.connect(db)
        try:
            ensure_schema(conn)
            _mig = migrate_layers(conn)
            refresh_experience_weights(conn)
            conn.commit()
            print(f"[分层] {json.dumps(_mig, ensure_ascii=False)}")
        finally:
            conn.close()
        if "--no-compress" not in argv:
            _res = consolidate_daily(db, mock=mock, max_days=(limit or COMPRESS_MAX_DAYS),
                                     dry_run=("--dry-run" in argv))
            print(f"[压缩] {json.dumps(_res, ensure_ascii=False)}")
    elif cmd == "compress":
        _res = consolidate_daily(db, mock=mock, max_days=(limit or COMPRESS_MAX_DAYS),
                                 dry_run=("--dry-run" in argv))
        print(f"[压缩] {json.dumps(_res, ensure_ascii=False)}")
    elif cmd == "packs":
        list_packs(db)
    elif cmd == "tree":
        show_tree(db)
    elif cmd == "relation":
        show_relation_card(db)
    elif cmd == "serve":
        run_server(db, port)
    else:
        sys.exit("[错误] 未知命令: "
                 f"{cmd}（可用: run / import-txt / import-json / emotion / remember / "
                 "graph（可选 --all/--every/--drain）/ janitor / audit / narrate / packs / layers / compress / "
                 "reinduce / relation / serve / chat）")


# ================= 后端对接：单轮聊天（无打印，只返回回复） =================
JANITOR_AUTO_HOUR = 3

# ================= 锚点层 / 结构化检索 / 会话连续性 / 抽检审计（专家评审补丁） =================

def load_anchors(conn):
    """读取锚点（persona/fact）。锚点不衰减、不参与随机检索，每轮低 token 恒定注入。"""
    rows = conn.execute(
        "SELECT id, content, kind, confidence, source FROM anchor_facts"
        " WHERE pinned=1 ORDER BY (kind='persona') DESC, id").fetchall()
    return [{"id": r[0], "content": r[1], "kind": r[2], "confidence": r[3],
             "source": r[4]} for r in rows]


def anchors_block(conn, max_chars=600):
    """把锚点渲染成提示词块。人设在前、事实在后，标注置信度与来源。"""
    anchors = load_anchors(conn)
    if not anchors:
        return ""
    lines = []
    for a in anchors:
        tag = "人设" if a["kind"] == "persona" else "事实"
        src = f" | 来源:{a['source']}" if a.get("source") else ""
        lines.append(f"- [{tag}] {a['content']}（置信 {a['confidence']:.2f}{src}）")
    return "\n".join(lines)[:max_chars]


_SPARSE_INDEX = {"max_id": 0, "count": 0, "index": {}, "n": 0}


def _bigrams(text):
    """中文切二元组，零依赖。用于倒排表和门控打分。"""
    t = re.sub(r"[^\u4e00-\u9fffA-Za-z0-9]+", " ", str(text or "")).lower()
    out = set()
    for seg in t.split():
        if len(seg) < 2:
            out.add(seg)
        else:
            out.update(seg[i:i + 2] for i in range(len(seg) - 1))
    return out


def _inverted_index(conn):
    """bigram -> 节点 id 集合。缓存：只把新增的节点并进倒排表，删过就整体重建。
    索引只是个"路标"，内容与权重每次现取，所以过期一两轮只影响命中面，不会出错。"""
    try:
        n, max_id = conn.execute(
            "SELECT COUNT(*), COALESCE(MAX(id),0) FROM memory_nodes").fetchone()
    except Exception:
        return {}
    cache = _SPARSE_INDEX
    index = cache["index"]
    if cache["count"] and n < cache["count"]:
        index = {}                      # 有删除 -> 重建
        cache.update({"max_id": 0, "index": index})
    since = cache["max_id"] if index else 0
    for nid, content in conn.execute(
            "SELECT id, content FROM memory_nodes WHERE id > ?", (since,)):
        for t in _bigrams(content):
            index.setdefault(t, set()).add(nid)
    cache.update({"max_id": max(max_id, since), "count": n, "n": n or 1})
    return index


def _gate(conn, query):
    """门控：只走倒排链，返回被这句话命中的节点 id 集合 + 命中词的 df。"""
    ids, df = set(), {}
    terms = _bigrams(query)
    if not terms:
        return ids, df
    index = _inverted_index(conn)
    n = max(1, _SPARSE_INDEX.get("n") or 1)
    df_cap = max(20, int(n * SPARSE_STOP_DF))
    for t in terms:
        posting = index.get(t)
        if posting and len(posting) <= df_cap:
            df[t] = len(posting)
            ids |= posting
    return ids, df


def _rel_score(terms, df):
    """相关度 = Σ 命中词权重。权重用「话题重复度」而不是传统 idf：
    在记忆库里，反复出现的词才是你们真聊过的话题；只出现一次的，多半是顺口带过。
    这也是传统 idf 在小语料上会翻车的地方——df=1 的「记得」不该比 df=11 的「竹笛」更值钱。"""
    s = 0.0
    for t in terms:
        d = df.get(t)
        if d:
            s += 1.0 + math.log(d)
    return s


def _node_cols(conn):
    return {r[1] for r in conn.execute("PRAGMA table_info(memory_nodes)")}


_DUN_PAT = re.compile(r"（顿了顿[，,]?([^）]*)）")


def _style_example(conn, k):
    """轮换取一条「说法参照」（source = seed:style），只做语气示范。"""
    try:
        rows = conn.execute(
            "SELECT content FROM memory_nodes WHERE source='seed:style' ORDER BY id"
        ).fetchall()
    except Exception:
        return ""
    if not rows:
        return ""
    lines = [l for l in rows[k % len(rows)][0].split("\n") if l.strip()]
    if lines and re.match(r"^\d{4}[-/年]", lines[0].strip()):
        lines = lines[1:]          # 只给对话本身，日期行不进去
    return "\n".join(lines)


def _habit_guard(reply, st):
    """口头习惯去重：最近三条回复里已经有「顿了顿」，本轮就不再给。
    压缩时保留停顿后面的内容，比如「（顿了顿，声音缓下来）」-> 「（声音缓下来）」。"""
    if "顿了顿" not in reply:
        return reply
    recent = [m.get("content", "") for m in st.get("history", [])
              if m.get("role") == "assistant"][-3:]
    if not any("顿了顿" in x for x in recent):
        return reply

    def _sub(m):
        rest = m.group(1).strip("，, ")
        return f"（{rest}）" if rest else ""

    return _DUN_PAT.sub(_sub, reply)


_PAREN_PAT = re.compile(r"（([^（）]{1,14})）")
_ACTION_JUNK = "，,。.、…~～ \t"   # 归一化时剔掉


def _norm_action(text):
    """括号动作归一化：去标点空白，方便判断「是不是同一个动作」。"""
    return "".join(ch for ch in str(text) if ch not in _ACTION_JUNK)


def _action_same(a, b):
    """算不算同一个动作：完全相同 / 一个是另一个的一部分 / 字面重合过半。
    这样「看他一眼」和「看他一眼没躲」「看他一眼，没躲」算一款。"""
    if not a or not b:
        return False
    if a == b:
        return True
    if len(a) >= 3 and (a in b or b in a):
        return True
    sa, sb = set(a), set(b)
    return len(sa & sb) / max(1, min(len(sa), len(sb))) >= 0.6


def _recent_actions(st, lookback=None):
    """最近几条她自己说过的话里用过的括号动作（同一款归并，按「最后一次出现」排序）。

    坑：不能按第一次出现排序。像「看他一眼」是从很早以前就在用、到现在还在用的动作，
    第一次出现太早会被 lookback 截掉，最后剩下的反而是早就没再用的旧动作 ——
    于是提示词 ban 的是一批无关动作，兜底 guard 也拦不住真正在重复的那个。
    所以按最后一次出现的位置排，取最近的 k 款。"""
    k = ACTION_BAN_LOOKBACK if lookback is None else lookback
    if not k:
        return []
    last = []            # [(最后一次出现的序号, 归一化动作)]
    seq = 0
    for m in st.get("history", []):
        if m.get("role") != "assistant":
            continue
        for hit in _PAREN_PAT.findall(m.get("content", "")):
            norm = _norm_action(hit)
            if not norm:
                continue
            for i, (_pos, old) in enumerate(last):
                if _action_same(norm, old):
                    last[i] = (seq, old)
                    break
            else:
                last.append((seq, norm))
            seq += 1
    last.sort(key=lambda x: x[0])
    return [norm for _pos, norm in last[-k:]]



def action_ban_note(st, lookback=None):
    """给模型看的「这几个动作这几轮用过了，别再重复」。空则不注入。"""
    recent = _recent_actions(st, lookback)
    if not recent:
        return ""
    return ("【用手习惯】这几个小动作你最近几轮已经用过了，本轮别再重复：" + "、".join(recent) +
            "。要写动作就换一个跟这一句话贴合的新动作（别套模板），"
            "不需要动作的时候就直接说话，不要为了凑动作而加括号。")


def _action_guard(reply, st, lookback=None):
    """采样之外的兜底：最近几轮用过的括号动作，这一轮直接删掉（不是改写）。
    删完只剩空括号或全空，就退回原文。"""
    recent = set(_recent_actions(st, lookback))
    if not recent:
        return reply
    removed = []

    def _sub(m):
        norm = _norm_action(m.group(1))
        if any(_action_same(norm, r) for r in recent):
            removed.append(m.group(1))
            return ""
        return m.group(0)

    out = _PAREN_PAT.sub(_sub, reply)
    if not removed:
        return reply
    out = re.sub(r"[ \t]{2,}", " ", out)
    out = out.replace("，（", "（").replace("，）", "）")
    out = re.sub(r"^\s*[，,。.]+\s*", "", out)
    sys.stderr.write(f"[动作] 去掉重复动作：{'、'.join(removed)}\n")
    return out.strip() or reply


def _person_guard(reply):
    """人称兜底：括号动作里的「他/她」指的是栖月，但她此刻是在跟栖月当面说话，
    所以一律改成第二人称「你」。只改括号内，避免误伤「他讲的故事」这类旁白。"""
    if not reply:
        return reply
    changed = []

    def _sub(m):
        inner = m.group(1)
        fixed = re.sub(r"(?<!其)他(?!们)", "你", inner)
        fixed = re.sub(r"她(?!们)", "你", fixed)
        if fixed != inner:
            changed.append(inner)
        return f"（{fixed}）"

    out = _PAREN_PAT.sub(_sub, reply)
    if changed:
        sys.stderr.write(f"[人称] 括号动作第三人称改「你」：{'、'.join(changed)}\n")
    return out


def _pick_insight(conn, picked, chosen, where, sel_sql, mult_w, context_weight, tension):
    """灵光一闪的候选抽取：只从已命中节点的因果邻域（出边/入边，强度≥INSIGHT_CAUSAL_MIN）里挑，
    绝不跨出这条链去别的话题。返回候选 dict；邻域为空则返回 None。"""
    base_ids = [c["id"] for c in picked]
    if not base_ids:
        return None
    qm = ",".join("?" * len(base_ids))
    links = conn.execute(
        "SELECT source_id, target_id, weight FROM causal_relations"
        f" WHERE (source_id IN ({qm}) OR target_id IN ({qm})) AND weight >= ?",
        tuple(base_ids) + tuple(base_ids) + (INSIGHT_CAUSAL_MIN,)).fetchall()
    region = {}
    for sid, tid, w in links:
        for nid in (sid, tid):
            if nid in chosen:
                continue
            if w > region.get(nid, 0.0):
                region[nid] = w
    if not region:
        return None
    ids = list(region)
    cur = conn.execute(sel_sql + where + " AND id IN (%s)" % ",".join("?" * len(ids)), ids)
    cols = [d[0] for d in cur.description]
    pool = []
    for r in cur.fetchall():
        row = dict(zip(cols, r))
        pool.append((region[row["id"]], row))
    if tension < 0.5:   # 情绪张力不高时，灵光不闪到苦难/创伤类记忆，免得聊着奶茶突然掉进深水
        pool = [(w, c) for w, c in pool if c["type"] != "苦难"]
        if not pool:
            return None
    row = random.choices(
        pool, weights=[w * (0.1 + (c.get("moral_salience") or 0.0))
                       * mult_w.get(c["type"], 1.0) for w, c in pool], k=1)[0][1]
    eff = row["current_weight"] * mult_w.get(row["type"], 1.0)
    return {"id": row["id"], "content": row["content"], "type": row["type"],
            "chapter": row.get("chapter"), "current_weight": row["current_weight"],
            "effective_weight": round(eff, 4),
            "diff": round(abs(context_weight - eff), 4), "insight": True,
            "source": row.get("source"), "event_time": row.get("event_time"),
            "moral_salience": row.get("moral_salience") or 0.0,
            "valence": row.get("valence"),
            "confidence": (row.get("confidence")
                           if row.get("confidence") is not None else 1.0)}


def retrieve_ranked(conn, context_weight, baseline=None, tension=0.0,
                    top_k=RETRIEVE_TOP_K, query=None):
    """结构化多路检索（聊天注入专用）。
    稀疏激活（仿 MoE 门控）：先用倒排表把"和这句话有关"的节点门控出来，
    只在这部分里排序，剩下的库压根不参与计算；门控没命中（纯闲聊）才退回旧的加权随机。
    簇路由：命中的节点按 chapter（空则 type）分簇，只激活最相关的 SPARSE_GATE_TOP 个。
      - 1 条确定性最近（|context_weight - 有效权重| 最小）+ (top_k-1) 条相关度激活；
      - 每条带 权重/来源/时间/置信度/情绪价/因果后继，供提示词渲染；
      - 无防御副作用（防御只在旧 retrieve() 单命中路径生效，调用方按需补 defense_on_recall）。"""
    cols = _node_cols(conn)
    base_cols = ["id", "content", "current_weight", "type", "source",
                 "chapter", "event_time"]
    extra = [c for c in ("moral_salience", "valence", "confidence") if c in cols]
    sel_cols = base_cols + extra
    _conds = []
    if has_status(conn):
        _conds.append("status NOT IN ('quarantine','prison')")
    _conds.append("COALESCE(source,'') != 'seed:style'")   # 微信说法示例只做语气参照，不占记忆检索名额
    if "pending" in cols:
        _conds.append("COALESCE(pending,0)=0")   # 当天原话碎片不占检索名额（会话历史兜底）
    where = " WHERE " + " AND ".join(_conds)
    sel_sql = "SELECT " + ",".join(sel_cols) + " FROM memory_nodes"

    # ---- 稀疏激活：倒排门控命中集 + 少量高权重候选（只为选"确定性最近"那条） ----
    gate_ids, gate_df = _gate(conn, query) if query else (set(), {})
    rowmap = {}
    if gate_ids:
        ids = list(gate_ids)[:SPARSE_MAX_ROWS]
        qmarks = ",".join("?" * len(ids))
        clause = (where + " AND " if where else " WHERE ") + "id IN (%s)" % qmarks
        for r in conn.execute(sel_sql + clause, ids):
            rowmap[r[0]] = dict(zip(sel_cols, r))
    for r in conn.execute(sel_sql + where + " ORDER BY current_weight DESC LIMIT ?",
                          (SPARSE_RECENT_POOL,)):
        rowmap.setdefault(r[0], dict(zip(sel_cols, r)))
    rows = list(rowmap.values())
    if not rows:
        return [], False
    if baseline is None:
        try:
            baseline = conn.execute("SELECT baseline FROM emotion_daily"
                                    " ORDER BY date DESC LIMIT 1").fetchone()[0]
        except Exception:
            baseline = "平静"
    mult_w = EMOTION_MULTIPLIERS.get(baseline, {})
    cands = []
    for r in rows:
        eff = r["current_weight"] * mult_w.get(r["type"], 1.0)
        cands.append({
            "id": r["id"], "content": r["content"], "type": r["type"],
            "chapter": r.get("chapter"),
            "_terms": _bigrams(r["content"]) if gate_ids else set(),
            "current_weight": r["current_weight"],
            "effective_weight": round(eff, 4),
            "diff": round(abs(context_weight - eff), 4),
            "source": r["source"], "event_time": r["event_time"],
            "moral_salience": r.get("moral_salience") or 0.0,
            "valence": r.get("valence"),
            "confidence": (r.get("confidence") if r.get("confidence") is not None
                           else 1.0),
        })
    cands.sort(key=lambda c: c["diff"])
    picked = [cands[0]]
    chosen = {cands[0]["id"]}

    # ---- 簇内排序：只算被门控激活的那部分 ----
    if gate_ids and gate_df:
        for c in cands:
            c["_rel"] = _rel_score(c["_terms"], gate_df)
        clusters = {}
        for c in cands:
            clusters.setdefault(c.get("chapter") or c["type"], []).append(c)
        scored = sorted(((max(cc["_rel"] for cc in cs_), k, cs_)
                         for k, cs_ in clusters.items()),
                        key=lambda x: x[0], reverse=True)
        pool = []
        for s, _k, cs_ in scored[:SPARSE_GATE_TOP]:
            if s >= SPARSE_REL_MIN:
                pool.extend(cs_)
        if pool:
            max_rel = max(c["_rel"] for c in pool) or 1.0
            max_eff = max(c["effective_weight"] for c in pool) or 1.0
            for c in pool:
                c["_rank"] = (SPARSE_REL_WEIGHT * (c["_rel"] / max_rel)
                              + (1 - SPARSE_REL_WEIGHT) * (c["effective_weight"] / max_eff)
                              ) * random.uniform(0.92, 1.08)
            pool.sort(key=lambda c: c["_rank"], reverse=True)
            for c in pool:
                if len(picked) >= top_k:
                    break
                if c["id"] not in chosen:
                    picked.append(c)
                    chosen.add(c["id"])

    # ---- 兜底：门控没命中（纯闲聊）时退回旧的加权随机 ----
    rest = [c for c in cands if c["type"] in RANDOM_LAYER_TYPES
            and c["id"] not in chosen]
    while len(picked) < top_k and rest:
        weights = [1.0 / (c["diff"] + DIFF_EPS) for c in rest]
        idx = random.choices(range(len(rest)), weights=weights, k=1)[0]
        picked.append(rest.pop(idx))
    # ---- 灵光一闪（受因果链约束）：概率照 PRD，但候选只能从已命中节点的因果邻域里浮现 ----
    if gate_ids and picked:
        _max_sal = max((c.get("moral_salience") or 0.0) for c in picked)
        flash_p = min(0.5, INSIGHT_BASE + INSIGHT_GAIN * _max_sal * (1.0 + tension))
        if random.random() < flash_p:
            # 若末尾那条会被灵光顶掉，就只和保留下来的节点算邻域，保证闪现和眼前这批记忆真有连线
            _base = picked[:-1] if len(picked) >= top_k else picked
            _flash = _pick_insight(conn, _base, chosen, where, sel_sql, mult_w,
                                   context_weight, tension)
            if _flash:
                if len(picked) >= top_k:
                    picked[-1] = _flash
                else:
                    picked.append(_flash)
                sys.stderr.write(f"[灵光] ✨ 因果邻域浮现 #{_flash['id']}：{_flash['content'][:24]}\n")
    for c in picked:
        succ = conn.execute(
            "SELECT target_id, weight FROM causal_relations WHERE source_id=?"
            " AND weight>=0.5 ORDER BY weight DESC LIMIT 2", (c["id"],)).fetchall()
        c["successors"] = []
        if succ:
            meta = {x[0]: x[1] for x in conn.execute(
                "SELECT id, content FROM memory_nodes WHERE id IN (%s)"
                % ",".join("?" * len(succ)), [x[0] for x in succ]).fetchall()}
            c["successors"] = [{"id": t, "content": (meta.get(t, "") or "")[:60],
                                "weight": w} for t, w in succ]
    return picked, False


def memory_block(picked):
    """把结构化检索结果渲染成提示词块。"""
    if not picked:
        return "（无）"
    lines = []
    for c in picked:
        when = ""
        _ago = _ago_text(c.get("event_time"))
        if _ago:
            when = " | " + _ago
        src = f" | 来源{c['source']}" if c.get("source") else ""
        conf = f" | 置信{c['confidence']:.2f}"
        val = f" | 情绪{c['valence']}" if c.get("valence") else ""
        lines.append(f"- #{c['id']} [{c['type']}] 权重{c['effective_weight']:.2f}"
                     f"{conf}{val}{when}{src}：{c['content'][:120]}")
        for s in c.get("successors", []):
            lines.append(f"  ⛓ → #{s['id']}（{s['weight']:.2f}）：{s['content'][:60]}")
    return "\n".join(lines)


def conflict_block(conn, picked, max_n=2):
    """矛盾待定区：检索命中的节点若卷入未裁决矛盾，明示模型不要当确定事实。"""
    ids = [c["id"] for c in picked]
    if not ids:
        return ""
    q = ",".join("?" * len(ids))
    rows = conn.execute(
        f"SELECT node_a, node_b, note FROM conflict_zones WHERE status='open'"
        f" AND (node_a IN ({q}) OR node_b IN ({q})) ORDER BY id LIMIT ?",
        tuple(ids) + tuple(ids) + (max_n,)).fetchall()
    if not rows:
        return ""
    lines = ["【矛盾待定区】以下记忆互相矛盾、尚未裁决，不要当确定事实："]
    for a, b, note in rows:
        lines.append(f"- #{a} ↔ #{b}：{note or '说法冲突'}")
    return "\n".join(lines)


def _new_chunk(messages=None):
    return {"messages": list(messages or []), "status": "open",
            "sealed_at": None, "due_at": None, "compressed_at": None}


def _flatten_chunks(chunks):
    out = []
    for c in chunks:
        if c.get("status") != "compressed":
            out.extend(c.get("messages") or [])
    return out


def _migrate_legacy_chunks(history):
    """旧版单条 history -> 分块：最多保留最后两块逐字原文（更老的视为已在旧摘要里）。"""
    msgs = list(history or [])
    if not msgs:
        return [_new_chunk()]
    tail = msgs[-(SESSION_CHUNK_MSGS * SESSION_MAX_RAW_CHUNKS):]
    first_len = len(tail) - SESSION_CHUNK_MSGS
    if first_len > 0:
        sealed = _new_chunk(tail[:first_len])
        sealed["status"], sealed["sealed_at"] = "sealed", time.time()
        return [sealed, _new_chunk(tail[first_len:])]
    return [_new_chunk(tail)]


def _load_session(conn, session_id):
    row = conn.execute(
        "SELECT rolling_summary, open_topics, history, message_count, chunks"
        " FROM session_state WHERE session_id=?", (session_id,)).fetchone()
    if not row:
        return {"summary": "", "open_topics": [], "chunks": [_new_chunk()],
                "history": [], "count": 0}
    try:
        topics = json.loads(row[1] or "[]")
    except Exception:
        topics = []
    try:
        legacy = json.loads(row[2] or "[]")
    except Exception:
        legacy = []
    try:
        chunks = json.loads(row[4] or "[]") if row[4] else []
    except Exception:
        chunks = []
    if not isinstance(chunks, list) or not chunks or not all(
            isinstance(c, dict) for c in chunks):
        chunks = _migrate_legacy_chunks(legacy)
    else:
        for c in chunks:
            c.setdefault("messages", [])
            c.setdefault("status", "open")
            c.setdefault("sealed_at", None)
            c.setdefault("due_at", None)
            c.setdefault("compressed_at", None)
    if not chunks:
        chunks = [_new_chunk()]
    # 最后一块必须是可写的 open 块；上次封块后崩在中间时在这里修复
    if chunks[-1]["status"] == "compressed":
        chunks.append(_new_chunk())
    elif chunks[-1]["status"] == "sealed":
        chunks[-1].update(status="open", sealed_at=None, due_at=None)
    return {"summary": row[0] or "", "open_topics": topics, "chunks": chunks,
            "history": _flatten_chunks(chunks), "count": int(row[3] or 0)}


def _save_session(conn, session_id, st):
    st["history"] = _flatten_chunks(st["chunks"])
    conn.execute("INSERT OR REPLACE INTO session_state"
                 " (session_id, rolling_summary, open_topics, history, message_count,"
                 "  chunks, updated_at) VALUES (?,?,?,?,?,?,?)",
                 (session_id, st["summary"],
                  json.dumps(st["open_topics"], ensure_ascii=False),
                  json.dumps(st["history"], ensure_ascii=False),
                  st["count"],
                  json.dumps(st["chunks"], ensure_ascii=False),
                  time.time()))
    conn.commit()


def _append_turn(st, user_text, reply):
    """一轮对话写进最后一块（永远是最新原文区，撤回只动这里）。"""
    chunk = st["chunks"][-1]
    chunk["messages"].append({"role": "user", "content": str(user_text)[:2000]})
    chunk["messages"].append({"role": "assistant", "content": str(reply)[:2000]})
    st["history"] = _flatten_chunks(st["chunks"])


def _detect_shelve_topics(text):
    """零成本兜底：识别"等下再说/回头再聊"类搁置表达，压入话题栈。"""
    marks = ("等下再说", "回头再说", "晚点再", "之后再", "先记着", "待会再",
             "有空再", "下次再", "明天再", "改天再", "先放着", "以后再")
    topics = []
    for m in marks:
        i = text.find(m)
        if i >= 0:
            t = text[max(0, i - 40):i + len(m) + 40].strip()
            if t and t[:80] not in topics:
                topics.append(t[:80])
    return topics[:2]


def _compress_chunk(conn, session_id, st, api_key, usage, chunk):
    """把一整块（≤120 条）并进滚动摘要。失败不丢原文，由上层延后重试。"""
    recent = list(chunk.get("messages") or [])
    if not recent:
        chunk.update(status="compressed", compressed_at=time.time(), messages=[])
        return True
    feed = ("旧摘要：" + (st["summary"] or "（无）") + "\n最近对话：\n" + "\n".join(
        f"{'用户' if m.get('role') == 'user' else '尘雨'}："
        f"{str(m.get('content') or '')[:120]}" for m in recent))
    topics, ok = [], False
    try:
        raw, tok = call_api(SUMMARY_SYSTEM_PROMPT, feed, api_key)
        usage[0] += tok
        data = extract_json(raw)
        if isinstance(data, dict):
            st["summary"] = str(data.get("summary", st["summary"] or ""))[:600]
            tp = data.get("open_topics")
            if isinstance(tp, list):
                topics = [str(x)[:60] for x in tp][:5]
            ok = True
    except Exception as e:
        sys.stderr.write(f"[会话] 块压缩失败（{type(e).__name__}: {e}），稍后重试\n")
    if not ok:
        return False
    if not topics:
        for m in recent:
            if m.get("role") == "user":
                topics.extend(_detect_shelve_topics(str(m.get("content") or "")))
        topics = topics[:5]
    if topics:
        st["open_topics"] = topics
    chunk.update(status="compressed", compressed_at=time.time(), messages=[])
    return True


def _maybe_compress_chunks(conn, session_id, st, api_key, usage, now=None):
    """分块压缩（2026-12-03）：每块 120 条；同时保留 2 块未压缩原文；
    第 3 块开始后，最老块先排队，延后 SESSION_COMPRESS_DELAY 秒再真正并进摘要。
    这样"撤回上一轮"永远只动最后一块（原文一定还在），不需要回头改摘要。"""
    now = time.time() if now is None else now
    chunks = st["chunks"]
    if len(chunks[-1]["messages"]) >= SESSION_CHUNK_MSGS:
        chunks[-1]["status"] = "sealed"
        chunks[-1]["sealed_at"] = now
        chunks.append(_new_chunk())
        sys.stderr.write(
            f"[会话] 历史块已满 {SESSION_CHUNK_MSGS} 条，开新块"
            f"（保留 {sum(1 for c in chunks if c['status'] != 'compressed')} 块原文）\n")
    raw = [c for c in chunks if c["status"] != "compressed"]
    if len(raw) <= SESSION_MAX_RAW_CHUNKS:
        return
    oldest = raw[0]
    if not oldest.get("due_at"):
        oldest["due_at"] = now + SESSION_COMPRESS_DELAY
        sys.stderr.write(
            f"[会话] 未压缩块超过 {SESSION_MAX_RAW_CHUNKS} 块，最老块"
            f"{int(SESSION_COMPRESS_DELAY)} 秒后再并摘要\n")
    elif now >= oldest["due_at"]:
        if _compress_chunk(conn, session_id, st, api_key, usage, oldest):
            oldest["due_at"] = None
            oldest["compressed_at"] = now
        else:
            oldest["due_at"] = now + 1800   # 失败半小时后再试
    # 兜底：远端连续失败也不能让原文无限长（超过 上限+1 块时丢最老块正文，只留要点）
    raw = [c for c in chunks if c["status"] != "compressed"]
    if len(raw) > SESSION_MAX_RAW_CHUNKS + 1:
        oldest = raw[0]
        msgs = oldest.get("messages") or [{}]
        first = str(msgs[0].get("content") or "")[:40]
        last = str(msgs[-1].get("content") or "")[:40]
        st["summary"] = (st["summary"] + f"\n[压缩失败，旧对话要点：{first}…{last}]")[:900]
        oldest.update(status="compressed", compressed_at=now,
                      due_at=None, messages=[])
        sys.stderr.write("[会话] 原文块兜底截断（摘要服务连续失败）\n")


def session_context_block(st):
    parts = []
    if st["summary"]:
        parts.append("会话摘要：" + st["summary"])
    if st["open_topics"]:
        parts.append("未完成话题：" + "；".join(st["open_topics"]))
    return "。".join(parts)


# ===================== 纠错指令（文本 / 语音共用） =====================
# 语音端把 STT 出的文字原样交给 detect_correction_cmd，不需要另写一套关键词判断。
# undo  ：上句话不入库 —— 整轮（用户话+回复+记忆节点+因果引用）撤掉，命令本身不入库；
#         命令后若还有内容（同一个 STT 结果里），继续当新消息处理。
# retry ：重新生成 —— 保留上一句用户话，只丢回复和它的记忆，重新生成。
CORRECTION_UNDO_CMDS = (
    "上句话不入库", "上句话别入库", "上句不入库", "上句别入库",
    "这句不入库", "这句别入库", "这条不入库", "这一句不入库",
    "上一句不入库", "上一轮不入库", "撤回上一轮", "撤回上一句", "撤回上句",
)
CORRECTION_RETRY_CMDS = (
    "重新生成", "重新说", "重新回答", "重说", "重来一遍", "重来", "再说一遍",
)
_RETRY_FILLER = ("", "一遍", "一次", "一下", "吧", "啊", "呗", "看看")


def _strip_cmd_punct(text):
    return str(text or "").strip().lstrip(
        "，,。.！!？?、;；:：\"'“”‘’（）()【】[]<>《》 　")


def detect_correction_cmd(text):
    """识别纠错指令。返回 (kind, rest)：kind 为 'undo' / 'retry' / None。"""
    t = _strip_cmd_punct(text)
    for kind, cmds in (("undo", CORRECTION_UNDO_CMDS),
                       ("retry", CORRECTION_RETRY_CMDS)):
        for c in cmds:
            if t == c:
                return kind, ""
            if t.startswith(c):
                rest = _strip_cmd_punct(t[len(c):])
                if kind == "retry" and rest in _RETRY_FILLER:
                    return kind, ""
                return kind, rest
    return None, str(text or "").strip()


def _last_turn_row(conn, session_id):
    return conn.execute(
        "SELECT id, session_id, ts, user_text, reply, memory_node_id, image, turn_index"
        " FROM dialogue_log WHERE session_id=? ORDER BY id DESC LIMIT 1",
        (session_id,)).fetchone()


def _row_dict(conn, table, row_id):
    try:
        cur = conn.execute(f"SELECT * FROM {table} WHERE id=?", (row_id,))
        cols = [d[0] for d in cur.description]
        row = cur.fetchone()
        return dict(zip(cols, row)) if row else None
    except Exception:
        return None


def purge_node_refs(conn, rid, new_id=None):
    """节点被删除/拆分/压缩合并时，统一清（或改指）所有引用，保证没有悬空边。
    new_id 给定时：因果边/待复核/冲突区/对话流水里的 rid 改指到 new_id（撞唯一键的丢弃）；
    new_id 为 None 时：直接清掉。建链队列里的 rid 永远清掉（已不存在）。
    返回各项处理条数。"""
    rid = int(rid)
    new_id = int(new_id) if new_id else None
    stats = {"causal_relations": 0, "causal_pending": 0,
             "conflict_zones": 0, "dialogue_log": 0, "causal_queue": 0}
    if new_id:
        for col in ("source_id", "target_id"):
            stats["causal_relations"] += conn.execute(
                f"UPDATE OR IGNORE causal_relations SET {col}=? WHERE {col}=?",
                (new_id, rid)).rowcount
            stats["causal_pending"] += conn.execute(
                f"UPDATE OR IGNORE causal_pending SET {col}=? WHERE {col}=?",
                (new_id, rid)).rowcount
        # 撞唯一键没改过去的、以及自环残留，直接删
        stats["causal_relations"] += conn.execute(
            "DELETE FROM causal_relations WHERE source_id=? OR target_id=?"
            " OR source_id=target_id", (rid, rid)).rowcount
        stats["causal_pending"] += conn.execute(
            "DELETE FROM causal_pending WHERE source_id=? OR target_id=?"
            " OR source_id=target_id", (rid, rid)).rowcount
        for col in ("node_a", "node_b"):
            stats["conflict_zones"] += conn.execute(
                f"UPDATE OR IGNORE conflict_zones SET {col}=? WHERE {col}=?",
                (new_id, rid)).rowcount
        stats["dialogue_log"] = conn.execute(
            "UPDATE dialogue_log SET memory_node_id=? WHERE memory_node_id=?",
            (new_id, rid)).rowcount
    else:
        stats["causal_relations"] = conn.execute(
            "DELETE FROM causal_relations WHERE source_id=? OR target_id=?"
            " OR source_id=target_id", (rid, rid)).rowcount
        stats["causal_pending"] = conn.execute(
            "DELETE FROM causal_pending WHERE source_id=? OR target_id=?"
            " OR source_id=target_id", (rid, rid)).rowcount
        stats["conflict_zones"] = conn.execute(
            "DELETE FROM conflict_zones WHERE node_a=? OR node_b=?", (rid, rid)).rowcount
        stats["dialogue_log"] = conn.execute(
            "UPDATE dialogue_log SET memory_node_id=NULL WHERE memory_node_id=?",
            (rid,)).rowcount
    stats["causal_queue"] = conn.execute(
        "DELETE FROM causal_queue WHERE node_id=?", (rid,)).rowcount
    # 3级经验点成员：被删节点退出，份额归一；有改指目标就让新节点继承份额
    try:
        exp = conn.execute("SELECT exp_id FROM experience_members WHERE node_id=?",
                           (rid,)).fetchone()
    except sqlite3.OperationalError:
        exp = None
    if exp:
        conn.execute("DELETE FROM experience_members WHERE node_id=?", (rid,))
        if new_id and conn.execute("SELECT 1 FROM memory_nodes WHERE id=?",
                                   (new_id,)).fetchone():
            conn.execute("INSERT OR IGNORE INTO experience_members (exp_id, node_id, share, joined_at)"
                         " VALUES (?,?,?,?)", (exp[0], new_id, 0.0, time.time()))
        _normalize_exp(conn, exp[0])
        refresh_experience_weights(conn)
        if conn.execute("SELECT COUNT(*) FROM experience_members WHERE exp_id=?",
                        (exp[0],)).fetchone()[0] == 0:
            conn.execute("DELETE FROM experience_points WHERE id=?", (exp[0],))
    return stats


def _undo_last_turn(conn, session_id, log_dir=None):
    """撤掉上一轮：dialogue_log + memory_nodes + 因果引用 + 会话历史两条。
    relation_ledger（好感账本）不回滚——那是已经计入档位的记录性数据。
    返回被撤内容 dict；没有可撤的返回 None。被删全文写 <log_dir>/纠错日志.jsonl 便于人工恢复。"""
    sid = str(session_id or "web")
    row = _last_turn_row(conn, sid)
    if not row:
        return None
    did, _sid, ts, user_text, reply, node_id, image, turn_index = row
    rec = {"ts": time.time(), "time": time.strftime("%Y-%m-%d %H:%M:%S"),
           "action": "undo", "session_id": sid,
           "dialogue": _row_dict(conn, "dialogue_log", did),
           "memory_node": _row_dict(conn, "memory_nodes", node_id) if node_id else None,
           "causal_relations": 0, "causal_pending": 0}
    with conn:   # 同一事务：要么整轮删干净，要么都不删
        conn.execute("DELETE FROM dialogue_log WHERE id=?", (did,))
        if node_id:
            cur = conn.execute("DELETE FROM memory_nodes WHERE id=?", (node_id,))
            if cur.rowcount:
                rec["causal_relations"] = conn.execute(
                    "DELETE FROM causal_relations WHERE source_id=? OR target_id=?",
                    (node_id, node_id)).rowcount
                rec["causal_pending"] = conn.execute(
                    "DELETE FROM causal_pending WHERE source_id=? OR target_id=?",
                    (node_id, node_id)).rowcount
                conn.execute("DELETE FROM conflict_zones WHERE node_a=? OR node_b=?",
                             (node_id, node_id))
    # 会话历史：从最后一块里弹掉两条（尘雨回复、用户话）
    st = _load_session(conn, sid)
    chunk = st["chunks"][-1]
    msgs = chunk.get("messages") or []
    removed_msgs = 0
    for want in ("assistant", "user"):
        if msgs and msgs[-1].get("role") == want:
            msgs.pop()
            removed_msgs += 1
    if removed_msgs < 2:
        while msgs and removed_msgs < 2:
            msgs.pop()
            removed_msgs += 1
    if not msgs and len(st["chunks"]) > 1:
        st["chunks"].pop()
        st["chunks"][-1].update(status="open", sealed_at=None, due_at=None)
    st["count"] = max(0, int(st.get("count") or 0) - 1)
    _save_session(conn, sid, st)
    rec["session_messages_removed"] = removed_msgs
    try:
        log = (Path(log_dir) if log_dir else DB_PATH.parent / "日志") / "纠错日志.jsonl"
        log.parent.mkdir(parents=True, exist_ok=True)
        with open(log, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except OSError:
        pass
    return {"dialogue_id": did, "user_text": user_text, "reply": reply,
            "memory_node_id": node_id, "ts": ts}


def undo_last_turn(db_path, session_id=None):
    """公开接口：后端 /api/undo、语音端都可直接调。"""
    db = str(db_path or DB_PATH)
    conn = sqlite3.connect(db)
    try:
        ensure_schema(conn)
        _removed = _undo_last_turn(conn, session_id, log_dir=Path(db).parent / "日志")
    finally:
        conn.close()
    if _removed:
        _auto_export_dialogue(db)
    return _removed


REINDUCE_SYSTEM_PROMPT = """你是《赛博潜意识》的记忆整理员。库里每条记录是「栖月」和「尘雨」的对话，原始拼接可能缺分隔符、说话人粘连（例如「尘雨？尘雨：…」里第一个「尘雨？」是栖月在喊她，不是她说的）。

请对每条同时做两件事：
【一】重新分配归属：分清谁说的、谁做的动作，把粘连拆开，整理成一句记忆：用「尘雨」指自己、用「你」指栖月，不要用「他」「她」，也不要用第三人称旁白（保留原话信息，不增不删，不编造）。
【二】按圆柱模型标位置：记忆库是"圆柱展开"，三个锚点 1苦难—2日常—3训练，3 与 1 相接为接缝。
- 苦难：靠近自身(1)=只是印象深刻、没什么后续的不开心；靠近训练(3)=有意义的疤痕（痛过之后留下意义/教训）。
- 日常：靠近苦难(1)=不开心的日常；靠近训练(3)=有教训/社会经验/被说教的东西；中间=普通日常。
- 训练：靠近日常(2)=平日里的下意识/习惯；靠近苦难(1)=超级深痛的教训（如捅马蜂窝被追）。

输出 JSON 数组，每条：
{"id": 节点id, "trunk": "苦难|日常|训练", "pos": 0.0~1.0, "memory": "整理后的记忆", "why": "一句话依据"}
pos：0=朝苦难端/纯自身端，1=朝训练端/日常端（苦难:0纯不开心→1疤痕；日常:0不开心日常→1教训；训练:0深痛教训→1下意识）。
只输出 JSON 数组，不要解释。"""


def _mock_reinduce(text):
    """离线演练用：按关键词粗分区域，并把粘连的「尘雨：」前补分隔。"""
    trunk, pos = "日常", 0.5
    if any(k in text for k in ("痛", "难受", "委屈", "后悔", "疤", "哭")):
        trunk, pos = "苦难", 0.6
    elif any(k in text for k in ("教训", "习惯", "下意识", "该", "道理", "经验", "记住")):
        trunk, pos = "训练", 0.3
    mem = text
    if "尘雨：" in text:
        head_, rest = text.split("尘雨：", 1)
        mem = head_.rstrip("，。 ") + "｜尘雨：" + rest
    return trunk, pos, mem, "mock"


def run_reinduce(db_path, mock=False, limit=None, force=False):
    """重新归纳：按圆柱归属模型逐条重判「区域 + 位置(0~1)」，
    顺手修正对话里的说话人粘连，写回 memory_nodes（type / trunk_pos / content）。
    API 结果缓存在 reinduce_cache_<库名>.json，断点续跑、重跑不重复花钱。"""
    db_path = Path(db_path)
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        if force:
            rows = conn.execute("SELECT id, content FROM memory_nodes ORDER BY id").fetchall()
        else:
            rows = conn.execute(
                "SELECT id, content FROM memory_nodes"
                " WHERE trunk_pos IS NULL OR content LIKE '%栖月：%' OR content LIKE '%尘雨：%'"
                " ORDER BY id").fetchall()
        if limit:
            rows = rows[:limit]
        if not rows:
            print("[归纳] 没有需要整理的节点。")
            return
        cache_path = db_path.parent / f"reinduce_cache_{db_path.stem}.json"
        cache = load_cache(cache_path)
        api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip() if not mock else ""
        usage = [0]
        todo, updated, skipped = [], 0, 0

        def _apply(nid, trunk, pos, mem, why=""):
            conn.execute(
                "UPDATE memory_nodes SET type=?, trunk_pos=?, content=?, trunk_why=? WHERE id=?",
                (trunk, max(0.0, min(1.0, float(pos))), mem, str(why)[:60] or None, nid))

        for nid, text in rows:
            key = f"{nid}:{hashlib.sha1(text.encode('utf-8')).hexdigest()[:12]}"
            hit = cache.get(key)
            if hit and not force and isinstance(hit, dict):
                _apply(nid, hit.get("trunk", "日常"), hit.get("pos", 0.5),
                       hit.get("memory") or text, hit.get("why", ""))
                updated += 1
            else:
                todo.append((nid, text, key))
        if updated:
            conn.commit()
            print(f"[归纳] 缓存命中 {updated} 条，剩 {len(todo)} 条待调 API")
        t0 = time.time()
        for bi in range(0, len(todo), REINDUCE_BATCH):
            chunk = todo[bi:bi + REINDUCE_BATCH]
            feed = "\n".join(f"#{nid} 原文：{text[:300]}" for nid, text, _k in chunk)
            got = {}
            if mock:
                for nid, text, _k in chunk:
                    trunk, pos, mem, _why = _mock_reinduce(text)
                    got[nid] = {"trunk": trunk, "pos": pos, "memory": mem, "why": "mock"}
            else:
                raw, tok = call_api(REINDUCE_SYSTEM_PROMPT, feed, api_key)
                usage[0] += tok
                try:
                    arr = extract_json(raw)
                except ValueError:
                    arr = None
                if not isinstance(arr, list):
                    raw2, tok2 = call_api(
                        REINDUCE_SYSTEM_PROMPT,
                        feed + "\n\n你上次输出不是合法的 JSON 数组，请重新只输出 JSON 数组。",
                        api_key)
                    usage[0] += tok2
                    try:
                        arr = extract_json(raw2)
                    except ValueError:
                        arr = None
                if not isinstance(arr, list):
                    print(f"[归纳] 批 {bi // REINDUCE_BATCH + 1}: 解析失败，跳过（未写缓存，重跑可再试）")
                    continue
                for it in arr:
                    try:
                        iid = int(it["id"])
                    except Exception:
                        continue
                    trunk = str(it.get("trunk") or "日常")
                    if trunk not in ("日常", "训练", "苦难"):
                        trunk = "日常"
                    try:
                        pos = float(it.get("pos", 0.5))
                    except Exception:
                        pos = 0.5
                    got[iid] = {"trunk": trunk, "pos": pos,
                                "memory": str(it.get("memory") or "").strip(),
                                "why": str(it.get("why") or "")[:40]}
            for nid, text, key in chunk:
                hit = got.get(nid)
                if not hit:
                    skipped += 1
                    continue
                _apply(nid, hit["trunk"], hit["pos"], hit.get("memory") or text,
                       hit.get("why", ""))
                cache[key] = hit
                updated += 1
            save_cache(cache_path, cache)
            conn.commit()
            print(f"[归纳] 第 {bi // REINDUCE_BATCH + 1} 批完成（{len(chunk)} 条），累计更新 {updated} 条")
        print(f"[归纳] 完成：更新 {updated} 条 / 跳过 {skipped} 条，耗时 {time.time() - t0:.0f} 秒")
        if usage[0]:
            print(f"[成本] API 约消耗 {usage[0]} tokens")
    finally:
        conn.close()


def run_audit(db_path, sample=None, mock=False):
    """抽检审计：随机抽 AUDIT_SAMPLE_PCT（至少 AUDIT_SAMPLE_MIN 条）交给 API 打分，
    低置信降级 + 矛盾对入待定区。自动、零人工。"""
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        total = conn.execute("SELECT COUNT(*) FROM memory_nodes").fetchone()[0]
        n = sample or max(AUDIT_SAMPLE_MIN, int(total * AUDIT_SAMPLE_PCT))
        n = max(1, min(n, total))
        rows = conn.execute("SELECT id, content, type FROM memory_nodes"
                            " ORDER BY RANDOM() LIMIT ?", (n,)).fetchall()
        if not rows:
            print("[审计] 记忆库为空。")
            return
        if mock:
            print(f"[审计] mock：随机抽 {n} 条（共 {total} 条，占比 {n/total:.1%}），未调 API。")
            return
        api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
        if not api_key:
            print("[审计] 未设置 DEEPSEEK_API_KEY，无法抽检。")
            return
        usage = [0]
        low = 0
        nconf = 0
        for i in range(0, len(rows), 40):
            chunk = rows[i:i + 40]
            feed = "\n".join(f"#{rid} [{t}] {c[:300]}" for rid, c, t in chunk)
            try:
                raw, tok = call_api(AUDIT_SYSTEM_PROMPT, feed, api_key)
                usage[0] += tok
                data = extract_json(raw)
            except Exception as e:
                print(f"[审计] 第 {i // 40 + 1} 批调用失败：{e}")
                continue
            if not isinstance(data, dict):
                continue
            for it in data.get("items", []):
                try:
                    rid = int(it["id"])
                    conf = max(0.0, min(1.0, float(it.get("confidence", 1.0))))
                except (TypeError, ValueError, KeyError):
                    continue
                conn.execute("UPDATE memory_nodes SET confidence=? WHERE id=?", (conf, rid))
                if conf < 0.8:
                    low += 1
                    print(f"[审计] #{rid} 置信度 {conf:.2f}：{str(it.get('issue', ''))[:40]}")
            for cf in data.get("conflicts", []):
                try:
                    a = int(cf["a"]); b = int(cf["b"])
                except (TypeError, ValueError, KeyError):
                    continue
                note = str(cf.get("note", ""))[:60]
                cur = conn.execute("INSERT OR IGNORE INTO conflict_zones"
                                   " (node_a, node_b, note, created_at) VALUES (?,?,?,?)",
                                   (min(a, b), max(a, b), note, time.time()))
                if cur.rowcount:
                    nconf += 1
                    print(f"[审计] 矛盾入待定区：#{a} ↔ #{b}（{note}）")
        conn.commit()
        print(f"[审计] 抽检 {n} 条 | 低置信降级 {low} 条 | 新矛盾 {nconf} 对入待定区")
        print(f"[成本] API 约 {usage[0]} tok")
    finally:
        conn.close()


def anchor_cli(db_path, action, args, conf=0.9, kind="fact"):
    """anchor 命令：list / add / rm。锚点不衰减、不参与随机检索，每轮恒定注入。"""
    conn = sqlite3.connect(db_path)
    try:
        ensure_schema(conn)
        if action == "list":
            anchors = load_anchors(conn)
            if not anchors:
                print("[锚点] 暂无锚点。")
            for a in anchors:
                print(f"#{a['id']} [{a['kind']}] 置信{a['confidence']:.2f}"
                      f" 来源:{a.get('source') or ''} | {a['content'][:80]}")
        elif action == "add":
            text = " ".join(args).strip()
            if not text:
                print("[锚点] 用法: anchor add 内容 [--kind fact|persona] [--conf 0.9]")
                return
            now = time.time()
            cur = conn.execute("INSERT INTO anchor_facts (content, kind, confidence,"
                               " pinned, source, created_at) VALUES (?,?,?,1,'user',?)",
                               (text, kind, conf, now))
            conn.commit()
            print(f"[锚点] 已添加 #{cur.lastrowid}（{kind}，置信 {conf:.2f}）")
        elif action == "rm":
            try:
                rid = int(args[0])
            except (IndexError, ValueError):
                print("[锚点] 用法: anchor rm <id>")
                return
            conn.execute("DELETE FROM anchor_facts WHERE id=?", (rid,))
            conn.commit()
            print(f"[锚点] 已删除 #{rid}")
        else:
            print("[锚点] 用法: anchor list | add 内容 [--kind fact|persona] [--conf 0.9] | rm <id>")
    finally:
        conn.close()
   # 凌晨 3 点也算一次触发时机


def _weekly_due(marker, interval_days, now=None):
    """周任务节流：marker 记录的日期距现在 >= interval_days 天（或从未跑过）才算到期。"""
    try:
        last = marker.read_text(encoding="utf-8").strip()
        last_ts = time.mktime(time.strptime(last, "%Y-%m-%d"))
    except (OSError, ValueError):
        return True
    now = time.time() if now is None else now
    return (now - last_ts) >= interval_days * 86400


def _weekly_mark(marker, now=None):
    now = time.time() if now is None else now
    try:
        marker.write_text(time.strftime("%Y-%m-%d", time.localtime(now)), encoding="utf-8")
    except OSError:
        pass


def _maybe_auto_maintain(db):
    """每天第一次聊天（或凌晨 3 点）时，后台静默跑一次 janitor + graph；
    顺带按周期跑周任务：抽检审计（每 7 天）+ 叙事沉淀（每 7 天）。
    用 <db同目录>/janitor_last_run.txt 记上次运行日期，失败自动清标记以便下次重试。"""
    now = time.time()
    today = time.strftime("%Y-%m-%d", time.localtime(now))
    hour = time.localtime(now).tm_hour
    root = Path(db).parent
    marker = root / "janitor_last_run.txt"
    try:
        last = marker.read_text(encoding="utf-8").strip()
    except OSError:
        last = ""
    if hour != JANITOR_AUTO_HOUR and last == today:
        return

    try:
        marker.write_text(today, encoding="utf-8")
    except OSError:
        pass

    def _run():
        try:
            _dc = sqlite3.connect(db)
            try:
                ensure_schema(_dc)
                _n = decay_all(_dc)
            finally:
                _dc.close()
            sys.stderr.write(f"[管家] 遗忘衰减完成：{_n} 条记忆按 0.99^(1-0.5×sal)/小时 重算\n")
            if COMPRESS_AUTO:
                try:
                    _cst = consolidate_daily(db, mock=False, max_days=2)
                    if _cst.get("ok") and _cst.get("days"):
                        sys.stderr.write(
                            "[压缩] 日终整理完成："
                            + "；".join(f"{x['day']} 碎片{x.get('deleted', 0)}→"
                                        f"概要{x.get('episodes', 0) + 1}条" for x in _cst["stats"])
                            + "\n")
                except Exception:
                    sys.stderr.write("[压缩] 日终整理失败（不影响聊天）：\n")
                    traceback.print_exc(file=sys.stderr)
            run_janitor(db, mock=False)
            with _CAUSAL_BUILD_LOCK:
                build_causal(db, mock=False, rounds=CAUSAL_AUTO_ROUNDS, run_hubs=False)
            _audit_mk = root / "audit_last_run.txt"
            if _weekly_due(_audit_mk, 7):
                run_audit(db, mock=False)
                _weekly_mark(_audit_mk)
                sys.stderr.write("[管家] 周检审计完成\n")
            _narr_mk = root / "narrate_last_run.txt"
            if _weekly_due(_narr_mk, 7):
                build_narratives(db, mock=False)
                _weekly_mark(_narr_mk)
                sys.stderr.write("[管家] 叙事沉淀完成\n")
            sys.stderr.write(f"[管家] {time.strftime('%H:%M:%S')} 每日自动维护完成（janitor + graph + 周任务）\n")
        except Exception:
            sys.stderr.write("[管家] 每日自动维护失败，真实报错如下：\n")
            traceback.print_exc(file=sys.stderr)
            sys.stderr.write("[管家] 明天首次聊天会自动重试。\n")
            try:
                marker.unlink(missing_ok=True)
            except OSError:
                pass

    threading.Thread(target=_run, daemon=True, name="auto-maintain").start()


def get_chat_response(user_text, db_path=None, image_b64=None, session_id=None, meta=None):
    """给 FastAPI 后端用的多轮聊天（专家评审补丁版）：
      - 锚点层：persona/fact 锚点每轮低 token 恒定注入（不衰减、不随机）；
      - 结构化记忆注入 3~5 条（权重/来源/时间/置信度/情绪/因果边），替代单条 mem_ctx；
      - 会话连续性：滚动摘要 + 未完成话题栈 + 只增不减的逐字历史（前缀稳定才命中缓存）；
      - 情绪基调只作风格与检索偏向，不再硬限回复情绪上限；
      - 实时入库（+置信度 1.0）与每天首次自动管家不变。
    系统提示只放逐轮不变的内容，时间感/倾向/检索全部后置到用户消息；
    历史按 120 条一块保存，同时保留最后 2 块原文；第 3 块开始时最老块延后 10 分钟
    再并进滚动摘要（撤回只动最后一块，不需要回头改摘要）。
    meta 传入 dict 时回填结构化结果：{"action": "undo"|"retry", "undone": {...}, "rest": "..."}。"""
    if not str(user_text).strip() and not image_b64:
        return "（输入为空）"
    if image_b64 and not str(user_text).strip():
        user_text = "（用户发来一张图片，看看并回应）"
    db = str(db_path or DB_PATH)
    # Termux 一离开就被系统杀，不能依赖常驻守护：每次聊天开始时顺手补上次积压的队列
    kick_incremental_causal(db)
    conn = sqlite3.connect(db)
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            ensure_schema(conn)
            parole_check(conn)
            # ---- 纠错指令：文本、语音（STT 文本）共用同一条入口 ----
            sid = str(session_id or "web")
            _cmd, _rest = detect_correction_cmd(user_text)
            if _cmd:
                _removed = _undo_last_turn(
                    conn, sid, log_dir=Path(db).parent / "日志")
                if meta is not None:
                    meta["action"] = _cmd
                    meta["undone"] = _removed
                if _removed:
                    _auto_export_dialogue(db)   # 撤回后 JSON 里也不留这一轮
                if _cmd == "retry":
                    if not _removed:
                        return "（没有可重新生成的上一轮。）"
                    user_text = _removed.get("user_text") or user_text
                elif _rest:
                    user_text = _rest          # 命令后面还有内容：继续当新消息
                    if meta is not None:
                        meta["rest"] = _rest
                elif _removed:
                    return "（好，上句没记。）"
                else:
                    return "（没有可撤回的上一轮。）"
            usage = [0]
            _today, info, _u = compute_baseline(conn, None, DEFAULT_WINDOW_ROUNDS, False, usage)
            api_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
            if not api_key:
                return "（未设置 DEEPSEEK_API_KEY，尘雨无法开口。请先 export DEEPSEEK_API_KEY=sk-xxx）"
            strength, polarity = detect_extreme(user_text)
            capped = min(strength, info["ceiling"])   # 只做检索压制，不再当回复情绪上限

            st = _load_session(conn, sid)

            picked, _ins = retrieve_ranked(conn, capped, baseline=info["baseline"],
                                           tension=info["tension"], top_k=RETRIEVE_TOP_K,
                                           query=user_text)
            # 检索命中 = 再次提及：重置遗忘曲线、计数；满 5 次总结成经验点（失败不影响聊天）
            try:
                reinforce_nodes(conn, [c.get("id") for c in picked
                                       if isinstance(c, dict) and c.get("id")])
            except Exception:
                traceback.print_exc()
            if picked and polarity != "无":
                try:
                    defense_on_recall(conn, picked[0], (strength, polarity))
                except Exception:
                    pass
            anchor_txt = anchors_block(conn)
            mem_block = memory_block(picked)
            conf_block = conflict_block(conn, picked)
            sess_block = session_context_block(st)

            expr = info.get("express", EMOTION_EXPRESS.get(info["baseline"], 0.5))
            style = "轻缓、少说多听" if expr < 0.35 else ("活跃外放" if expr > 0.7 else "日常自然")
            bias = " ".join(f"{k}×{v}" for k, v in
                            EMOTION_POLICY.get(info["baseline"], EMOTION_POLICY["平静"])[0].items())
            sys_prompt = (f"你是尘雨。今日基调「{info['baseline']}」，情绪张力 {info['tension']:.2f}，"
                          f"表达强度 {expr:.2f}（{style}）。检索偏向：{bias}。"
                          f"基调只是风格指引，不是情绪禁令：保持真实的细微情绪变化，"
                          f"可以安静陪伴，但不要演成没有反应的机器。人格：{PERSONA_PROMPT}\n{EXPRESSION_RULES}")
            _rel_block = relation_block(conn)
            if _rel_block:
                sys_prompt += "\n\n" + _rel_block
            _root_block = emotion_root_block()
            if _root_block:
                sys_prompt += "\n\n" + _root_block
            # 缓存布局：每轮都会变的东西一律后置，系统提示逐轮一字不差 -> 前缀缓存命中
            _gap = gap_block(conn)
            _tend_block, _tend_name = tendency_block(info["baseline"])
            if _tend_block:
                sys.stderr.write(f"[倾向] 本轮「{_tend_name}」（日基调 {info['baseline']}）\n")
            if anchor_txt:
                sys_prompt += f"\n\n【人格/事实锚点】（恒定，不随检索变化）\n{anchor_txt}"

            ctx_parts = []
            if mem_block:
                ctx_parts.append(f"【记忆检索】\n{mem_block}")
            if conf_block:
                ctx_parts.append(conf_block)
            if sess_block:
                ctx_parts.append(f"【会话记忆】{sess_block}")
            if _gap:
                ctx_parts.append(_gap)
            if _tend_block:
                ctx_parts.append(_tend_block)
            _ctx_core = "\n\n".join(ctx_parts)   # 训练用情境（不含说法参照）
            _ban_note = action_ban_note(st)    # 只用不存：动作去重提示，不进训练情境
            if _ban_note:
                ctx_parts.append(_ban_note)
            _style = _style_example(conn, int(st.get("count") or 0))
            if _style:
                ctx_parts.append(
                    f"【说法参照】你平时更接近这样说话，不必每句都加括号动作：\n{_style}")
            ctx = "\n\n".join(ctx_parts)
            user_content = f"{ctx}\n\n用户：{user_text}" if ctx else f"用户：{user_text}"

            if image_b64:
                reply, _tok = vision_chat(sys_prompt, user_content, image_b64, api_key)
            else:
                # 缓存布局的关键：历史里存的就是当初原样发出去的那条用户消息，
                # 本轮背景另起一条跟在最后、不写进历史 -> 分叉点永远在最后一条，
                # 前缀（系统+全部历史+这句话本身）永远能命中。
                messages = ([{"role": "system", "content": sys_prompt}]
                            + st["history"]
                            + [{"role": "user", "content": user_text}])
                if ctx:
                    messages.append({"role": "user",
                                     "content": f"【本轮参考·不是用户说的话】\n{ctx}"})
                reply, _tok = call_api(None, None, api_key, messages=messages)
            reply = str(reply).strip() or "……"
            reply = _habit_guard(reply, st)
            reply = _action_guard(reply, st)
            reply = _person_guard(reply)
            # 好感度事件：只认这一轮他"做过"的具体事（给东西/伸手/邀一起/复述她说过的话），
            # 同事务写进 relation_ledger；只用不存进历史，别污染下次的语境。
            _rel_events = detect_relation_events(user_text, reply, st.get("history"))

            # ---- 会话状态：分块保存；最后一块永远是未压缩原文，撤回只动这里 ----
            _append_turn(st, user_text, reply)
            st["count"] += 1
            st["open_topics"].extend(_detect_shelve_topics(user_text))
            st["open_topics"] = st["open_topics"][:5]
            _maybe_compress_chunks(conn, sid, st, api_key, usage)
            _save_session(conn, sid, st)

            # 实时入库：用户输入 + 尘雨回复 拼成一条记忆；类型/权重按分类+今日基调染色+极端压抑算
            # 单独 try：入库失败不影响返回回复，但真实报错会打到后端终端（stderr），不再静默
            try:
                node_text = (f"{USER_NAME}：[发来一张图片] {user_text}。{HER_NAME}：{reply}"[:2000]
                             if image_b64 else f"{USER_NAME}：{user_text}。{HER_NAME}：{reply}"[:2000])
                now = time.time()
                _mtype = keyword_classify(node_text)
                _tint, _sal_bonus = tint_weight(node_text, info["baseline"])
                _base_w = round(min(1.5, TRUNK_WEIGHT[_mtype] * _tint), 4)
                _sal = round(min(1.0, MOCK_SALIENCE[_mtype] + _sal_bonus), 3)
                _w0, _status0 = _base_w, "normal"
                if polarity == "负面" and strength >= EXTREME_SUPPRESS_STRENGTH:
                    _w0, _status0 = SUPPRESS_WEIGHT, "suppressed"
                note_chat_activity()
                with conn:   # with 块结束自动 commit；出错自动 rollback（双保险）
                    cur = conn.execute(
                        "INSERT INTO memory_nodes (content, base_weight, current_weight, type,"
                        " last_decay_time, source, chapter, moral_salience, valence, classifier,"
                        " classified_at, status, event_time, confidence, status_changed_at,"
                        " recurrence, layer, pending) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (node_text, _base_w, _w0, _mtype, now, "chat:web", None, _sal,
                         "未知", "keyword", now, _status0, now, 1.0, now, 0,
                         LAYER_DAILY, 1))
                    _rel_gain = record_relation_events(
                        conn, _rel_events, time.strftime("%Y-%m-%d", _story_time(now)), now)
                    conn.execute(
                        "INSERT INTO dialogue_log (session_id, ts, story_day, stage, baseline,"
                        " user_text, reply, image, memory_node_id, memory_ids, ctx, turn_index,"
                        " source) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (sid, now, time.strftime("%Y-%m-%d", _story_time(now)),
                         RELATION_STAGE_INDEX, info["baseline"], str(user_text), reply,
                         1 if image_b64 else 0, cur.lastrowid,
                         json.dumps([c.get("id") for c in picked if isinstance(c, dict)],
                                    ensure_ascii=False),
                         _ctx_core, int(st.get("count") or 0), "chat:web"))
                    enqueue_causal_node(conn, cur.lastrowid)
                sys.stderr.write(
                    f"[流水] 已写入 dialogue_log（节点 #{cur.lastrowid}·{_mtype}·w{_w0:.3f}"
                    f"{'·压抑' if _status0 != 'normal' else ''}）\n")
                if _rel_events:
                    try:
                        _p = relation_progress(conn)
                    except Exception:
                        _p = 0.0
                    sys.stderr.write(
                        f"[好感] +{_rel_gain:.0f}（档内 {_p:.0f}/{RELATION_PROGRESS_CAP}）："
                        + "、".join(f"{k}（{e}）" for k, _d, e in _rel_events) + "\n")
            except Exception:
                sys.stderr.write("[入库] 聊天记录入库失败，真实报错如下：\n")
                traceback.print_exc(file=sys.stderr)

            # 每新增一轮对话 -> 立即刷新导出 JSON（只读库，失败不影响聊天）
            _auto_export_dialogue(db)

            # 本轮新记忆已入队 -> 再懒触发一批（用户读回复的几秒里就能补完）
            kick_incremental_causal(db)
            # 每天第一次聊天 -> 后台自动管家（janitor + graph，静默、失败不阻塞）
            _maybe_auto_maintain(db)
            return reply
    except Exception as e:
        return f"（尘雨暂时开不了口：{type(e).__name__}: {e}）"
    finally:
        conn.close()


if __name__ == "__main__":
    main()
