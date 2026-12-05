#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
주식 신호기 · PC용 (단일 파일)
==============================

  ▶ 실행 방법
     1) 이 파일 하나만 바탕화면에 두고 더블클릭 (또는 python 주식_신호기.py)
     2) 설치할 것 없음 · pip install 없음 · 설정 파일 없음
     3) API 키도, IP 등록도 필요 없음 — 공개 시세/뉴스만 사용합니다.

  ▶ 되는 일
     · 코스피·코스닥·S&P500·나스닥·달러/원 실시간 지수
     · 기본 10종목(국내 5 + 미국 5) 자동 스캔 → 매수 / 익절권 / 매도·이탈 / 관망
     · 투자 기간 전환: 단기(60분봉) / 중기(일봉 20·60선) / 장기(주봉 20·60주선)
         상세 화면에는 단기·중기·장기 판정 배지가 함께 나옵니다
     · ▲ 오늘의 상승종목: 코스피·코스닥(네이버 상승률 상위) + 미국(Yahoo 데이 게이너)
         한 번에 차트·뉴스 보기 / 관심종목 추가 (ETF·ETN 제외)
     · 매매 타이밍: 요일별 승률·평균 등락, 시간대별 강세 시간 (최근 6개월·60분봉)
     · 종목 검색(한글·영문·티커) → 관심종목 추가·삭제
     · 캔들차트 + 거래량 + 5/20 이평선 + 볼린저밴드 + 매수▲/매도▼/익절▼ 타점
     · 일봉 / 주봉 / 5분 / 15분 / 60분 전환
     · "왜 움직였나?" 최신 뉴스 (클릭하면 브라우저로 열림)
     · 내 포트폴리오: 매수가·수량 → 평가금액·손익·수익률·비중 자동 계산
     · [🌐 IP 웹서버 켜기] → 같은 와이파이의 휴대폰·다른 PC에서도 브라우저로 사용
         (주소 예: http://192.168.0.12:8585 , http://localhost:8585)

  ▶ 자동 업데이트 (새 기능)
     켤 때마다 GitHub 공개 저장소(uhu7186-alt/dohu-signals)의 version.json 을
     조용히 확인해서, 새 버전이 있으면 프로그램을 내려받아 문법 검사를 통과한
     뒤 스스로 교체하고 다시 시작합니다.
       · 상단 [자동 업데이트] 체크박스 — 기본 켜짐 (끄면 알림만 받습니다)
       · 상단 [⟳ 업데이트] 버튼 — 지금 바로 새 버전 확인
       · 새 버전을 찾으면 상단에 [🔄 새 버전 업데이트] 배너가 뜹니다
       · 인터넷이 없거나 서버가 안 되면 조용히 넘어갑니다 (프로그램은 그대로 실행)

  ▶ 명령줄 옵션
     python 주식_신호기.py            # 프로그램 창
     python 주식_신호기.py --web      # 창 + 웹서버 자동 켜기
     python 주식_신호기.py --web --port 9000
     python 주식_신호기.py --web-only # 창 없이 웹서버만 (서버용)

  ▶ 저장 위치
     실행 파일과 같은 폴더의 "주식_신호기_저장.json"
     (그 폴더에 쓸 수 없으면 사용자 홈의 .stock_signal_pc.json)

  ▶ 쓰는 모듈: 파이썬 기본 포함 모듈만 (tkinter, urllib, json, threading, math, datetime ...)
"""

from __future__ import annotations

import argparse
import html
import json
import math
import os
import queue
import re
import shutil
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

APP_NAME = "주식 신호기"
APP_VERSION = "2.0.0"
KST = timezone(timedelta(hours=9))
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/122.0 Safari/537.36")

# ────────────────────────────────────────────────────────────
# 기본 관심종목 · 지수 · 타임프레임
# ────────────────────────────────────────────────────────────
DEFAULT_WATCH = [
    {"symbol": "005930.KS", "name": "삼성전자", "market": "KOSPI", "currency": "KRW"},
    {"symbol": "000660.KS", "name": "SK하이닉스", "market": "KOSPI", "currency": "KRW"},
    {"symbol": "042700.KS", "name": "한미반도체", "market": "KOSPI", "currency": "KRW"},
    {"symbol": "005380.KS", "name": "현대차", "market": "KOSPI", "currency": "KRW"},
    {"symbol": "196170.KQ", "name": "알테오젠", "market": "KOSDAQ", "currency": "KRW"},
    {"symbol": "NVDA", "name": "엔비디아", "market": "NASDAQ", "currency": "USD"},
    {"symbol": "TSLA", "name": "테슬라", "market": "NASDAQ", "currency": "USD"},
    {"symbol": "AAPL", "name": "애플", "market": "NASDAQ", "currency": "USD"},
    {"symbol": "MSFT", "name": "마이크로소프트", "market": "NASDAQ", "currency": "USD"},
    {"symbol": "GOOGL", "name": "알파벳", "market": "NASDAQ", "currency": "USD"},
]
WATCH_MAX = 30

INDICES = [
    ("^KS11", "코스피", "KOSPI"),
    ("^KQ11", "코스닥", "KOSDAQ"),
    ("^GSPC", "S&P500", "US"),
    ("^IXIC", "나스닥", "US"),
    ("KRW=X", "달러/원", "FX"),
]

TF_SPEC = {
    "1d":  {"range": "1y",  "interval": "1d",  "limit": 120, "ttl": 60,  "label": "일봉"},
    "1wk": {"range": "5y",  "interval": "1wk", "limit": 104, "ttl": 600, "label": "주봉"},
    "5m":  {"range": "5d",  "interval": "5m",  "limit": 120, "ttl": 60,  "label": "5분"},
    "15m": {"range": "1mo", "interval": "15m", "limit": 120, "ttl": 60,  "label": "15분"},
    "60m": {"range": "3mo", "interval": "60m", "limit": 120, "ttl": 120, "label": "60분"},
}

PERIOD_SPEC = {
    "short": {"label": "단기", "tf": "60m", "color": "#e8590c",
              "hint": "단기(스윙·단타) — 60분봉 5/20선 · 거래량 급증 · 볼린저 반등 · RSI14"},
    "mid":   {"label": "중기", "tf": "1d", "color": "#1c6fd6",
              "hint": "중기(추세) — 일봉 20/60선 배열·크로스 · MACD · 20일 추세"},
    "long":  {"label": "장기", "tf": "1wk", "color": "#128a4b",
              "hint": "장기(장기추세) — 주봉 20/60주선 정배열 · 52주 최고/최저 위치 · 주봉 RSI"},
}
PERIOD_ORDER = ("short", "mid", "long")

EXCH_MARKET = {
    "NMS": "NASDAQ", "NGM": "NASDAQ", "NCM": "NASDAQ", "NAS": "NASDAQ",
    "NYQ": "NYSE", "NYS": "NYSE",
    "PCX": "AMEX", "ASE": "AMEX", "NYE": "NYSE",
    "KSC": "KOSPI", "KOE": "KOSDAQ",
}

# 신호 색 (매수 빨강 · 익절 초록 · 매도 파랑 · 관망 회색)
SIG_COLOR = {"buy": "#e03131", "tp": "#128a4b", "sell": "#1c6fd6", "hold": "#8a94a6"}
SIG_TEXT = {"buy": "▲ 매수", "tp": "▼ 익절권", "sell": "▼ 매도", "hold": "· 관망"}
SIG_ORDER = {"buy": 0, "tp": 1, "sell": 2, "hold": 3}


# ════════════════════════════════════════════════════════════
# 0. 자동 업데이트 (GitHub 공개 저장소의 version.json)
#    · 저장소: https://github.com/uhu7186-alt/animated-memory
#      (저장소 이름이 dohu-signals 로 바뀌어도 찾도록 두 곳 모두 시도)
#    · 새 버전이 있으면 받아서 문법 검사(compile) → 현재 .py 교체 → 다시 시작
#    · 인터넷이 없거나 실패하면 조용히 무시 (프로그램은 그대로 실행)
# ════════════════════════════════════════════════════════════
UPDATE_OWNER = "uhu7186-alt"
UPDATE_REPO = "animated-memory"          # 실제 존재하는 공개 저장소 이름
UPDATE_REPOS = ("animated-memory", "dohu-signals")  # 저장소 이름이 바뀌어도 찾을 수 있게 순서대로 시도
UPDATE_BRANCH = "main"
UPDATE_KEY = "stock"                 # version.json 안에서 이 프로그램의 항목 이름
UPDATE_TIMEOUT = 3.0                 # version.json 확인 제한 시간 (초)
UPDATE_DOWNLOAD_TIMEOUT = 25.0       # 새 버전 파일 내려받기 제한 시간 (초)
UPDATE_RAW = "https://raw.githubusercontent.com/%s/%s/%s/" % (
    UPDATE_OWNER, UPDATE_REPO, UPDATE_BRANCH)
UPDATE_MANIFEST_URL = UPDATE_RAW + "version.json"
UPDATE_LOOP_GUARD_SEC = 6 * 3600     # 같은 버전으로 자동 재시작을 반복하지 않게 하는 간격


def update_bases():
    """version.json 을 찾을 주소 목록 (첫 번째가 기본, 나머지는 저장소 이름이 바뀌었을 때의 대비)"""
    out = [UPDATE_RAW]
    for repo in UPDATE_REPOS:
        if repo == UPDATE_REPO:
            continue
        b = "https://raw.githubusercontent.com/%s/%s/%s/" % (UPDATE_OWNER, repo, UPDATE_BRANCH)
        if b not in out:
            out.append(b)
    return out


def version_tuple(v):
    """'2.0.1' / 'v2.0' → (2, 0, 1). 이상한 값은 (0, 0, 0)."""
    out = []
    for part in str(v or "").strip().lstrip("vV").split("."):
        m = re.match(r"\d+", part)
        out.append(int(m.group()) if m else 0)
    while len(out) < 3:
        out.append(0)
    return tuple(out[:4])


def is_newer(remote, current=None):
    """원격 버전이 현재보다 새 것이면 True."""
    return version_tuple(remote) > version_tuple(current or APP_VERSION)


def update_file_url(name, base=None):
    """저장소 안 파일 이름(한글 포함) → raw 주소"""
    return (base or UPDATE_RAW) + urllib.parse.quote(str(name or "").replace(" ", "%20"), safe="/.-")


def script_path():
    """지금 실행 중인 이 .py 파일의 실제 경로"""
    try:
        if getattr(sys, "frozen", False):
            return os.path.abspath(sys.executable)
    except Exception:
        pass
    try:
        return os.path.abspath(__file__)
    except Exception:
        return os.path.abspath(sys.argv[0] if sys.argv else ".")


def http_get_bytes(url, timeout=UPDATE_TIMEOUT, limit=12 * 1024 * 1024):
    """URL → (상태코드, 바이트). 실패하면 예외."""
    req = urllib.request.Request(url, headers={
        "User-Agent": UA,
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
    })
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return int(getattr(r, "status", 200) or 200), r.read(limit)


def fetch_manifest(timeout=UPDATE_TIMEOUT, base=None):
    """version.json → dict (실패하면 None). 조용히 넘어가는 게 원칙."""
    try:
        url = (base or UPDATE_RAW) + "version.json?t=%d" % int(time.time())
        _code, data = http_get_bytes(url, timeout=timeout, limit=512 * 1024)
        obj = json.loads(data.decode("utf-8-sig"))
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def check_update(current=None, timeout=UPDATE_TIMEOUT):
    """새 버전 확인 결과를 dict로 돌려준다 (GUI/테스트 공용)."""
    cur = current or APP_VERSION
    info = {"ok": False, "available": False, "current": cur, "version": "",
            "notes": "", "file": "", "url": "", "error": "", "base": ""}
    man, base = None, ""
    for b in update_bases():
        man = fetch_manifest(timeout=timeout, base=b)
        if man:
            base = b
            break
    if not man:
        info["error"] = "서버에 연결할 수 없음"
        return info
    info["ok"] = True
    info["base"] = base
    entry = man.get(UPDATE_KEY)
    if not isinstance(entry, dict):
        # 단일 앱용 매니페스트({"version":..,"file":..})도 받아 준다
        entry = man if isinstance(man.get("version"), str) else {}
    ver = str(entry.get("version") or "").strip()
    fname = str(entry.get("file") or os.path.basename(script_path())).strip()
    info["version"] = ver
    info["file"] = fname
    info["notes"] = str(entry.get("notes") or "").strip()
    info["url"] = str(entry.get("url") or "").strip() or update_file_url(fname, base)
    if ver and is_newer(ver, cur):
        info["available"] = True
    return info


def validate_python_source(text, name="<update>"):
    """문법 검사. 문제가 있으면 SyntaxError 를 던진다."""
    if not text or not text.strip():
        raise SyntaxError("내용이 비어 있음")
    compile(text, name, "exec")
    return True


def apply_update_source(text, path=None, backup=True):
    """문법 검사 → 백업 → 현재 .py 교체.  (성공여부, 메시지) 반환."""
    path = path or script_path()
    try:
        validate_python_source(text, os.path.basename(path))
    except SyntaxError as e:
        return False, "문법 검사 실패: %s" % e
    except Exception as e:
        return False, "문법 검사 실패: %s" % e
    tmp = path + ".new"
    bak = path + ".bak"
    try:
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            f.write(text if text.endswith("\n") else text + "\n")
        if backup and os.path.exists(path):
            try:
                shutil.copy2(path, bak)
            except Exception:
                pass
        os.replace(tmp, path)
        return True, "새 버전으로 교체 완료"
    except Exception as e:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception:
            pass
        # 원본이 사라졌다면 백업으로 되돌린다
        try:
            if not os.path.exists(path) and os.path.exists(bak):
                shutil.copy2(bak, path)
        except Exception:
            pass
        return False, "파일 교체 실패: %s" % e


def restart_app(argv=None):
    """지금 프로세스를 새 버전으로 다시 실행."""
    try:
        if getattr(sys, "frozen", False):
            import subprocess
            subprocess.Popen([sys.executable] + list(argv or sys.argv[1:]))
            return True
    except Exception:
        pass
    args = list(sys.argv if argv is None else argv)
    try:
        os.execv(sys.executable, [sys.executable] + args)
        return True
    except Exception:
        pass
    try:
        import subprocess
        subprocess.Popen([sys.executable] + args, close_fds=True)
        return True
    except Exception:
        return False
SIG_KO = {"buy": "매수", "tp": "익절", "sell": "매도", "hold": "관망"}

# 화면 색
C_BG = "#eef1f7"
C_CARD = "#ffffff"
C_HEAD = "#101a2e"
C_HEAD_SUB = "#8fa1c0"
C_LINE = "#dfe4ee"
C_TEXT = "#1b2434"
C_DIM = "#6b7789"
C_ACCENT = "#e03131"
C_UP = "#e03131"
C_DOWN = "#1c6fd6"
C_MA5 = "#f08c00"
C_MA20 = "#7048e8"
C_BB = "#a9b7d0"


# ════════════════════════════════════════════════════════════
# 1. 공통 유틸 (HTTP · 캐시 · 스레드 풀 · IP)
# ════════════════════════════════════════════════════════════
_CACHE = {}
_CACHE_LOCK = threading.Lock()


def cache_get(key, ttl):
    with _CACHE_LOCK:
        obj = _CACHE.get(key)
    if not obj:
        return None
    t, data = obj
    if time.time() - t <= ttl:
        return data
    return None


def cache_get_any(key):
    with _CACHE_LOCK:
        obj = _CACHE.get(key)
    return obj[1] if obj else None


def cache_put(key, data):
    with _CACHE_LOCK:
        _CACHE[key] = (time.time(), data)


def http_get(url, params=None, timeout=7.0, want_json=True):
    """공개 API 조회. 실패하면 None. (Yahoo는 query2로 한 번 더 시도)"""
    if params:
        url = url + ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
    hosts = [url]
    if "query1.finance.yahoo.com" in url:
        hosts.append(url.replace("query1.finance.yahoo.com", "query2.finance.yahoo.com"))
    headers = {"User-Agent": UA, "Accept": "application/json,text/plain,*/*",
               "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8"}
    for u in hosts:
        try:
            req = urllib.request.Request(u, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                if r.status != 200:
                    continue
                raw = r.read()
            if not want_json:
                return raw.decode("utf-8", "replace")
            return json.loads(raw.decode("utf-8", "replace"))
        except Exception:
            continue
    return None


def parallel_map(fn, items, workers=6, timeout=15.0):
    """간단한 스레드 풀. 결과는 입력 순서 유지, 실패는 None."""
    items = list(items)
    out = [None] * len(items)
    n = len(items)
    if not n:
        return out
    jobs = queue.Queue()
    for i in range(n):
        jobs.put(i)

    def work():
        while True:
            try:
                i = jobs.get_nowait()
            except queue.Empty:
                return
            try:
                out[i] = fn(items[i])
            except Exception:
                out[i] = None

    nthreads = max(1, min(workers, n))
    threads = [threading.Thread(target=work, daemon=True) for _ in range(nthreads)]
    for t in threads:
        t.start()
    end = time.time() + timeout
    for t in threads:
        t.join(max(0.1, end - time.time()))
    return out


def local_ip():
    """이 PC의 같은 와이파이(공유기) 주소. 실패하면 127.0.0.1."""
    ip = ""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
        finally:
            s.close()
    except Exception:
        ip = ""
    if not ip or ip.startswith("127."):
        try:
            for cand in socket.gethostbyname_ex(socket.gethostname())[2]:
                if not cand.startswith("127.") and ":" not in cand:
                    ip = cand
                    break
        except Exception:
            pass
    return ip or "127.0.0.1"


def _pct(a, b):
    if not b:
        return None
    try:
        return (a / b - 1.0) * 100.0
    except Exception:
        return None


def fmt_num(v, dec=2):
    if v is None:
        return "-"
    try:
        return format(float(v), ",.%df" % dec)
    except Exception:
        return "-"


def fmt_pct(v):
    if v is None:
        return "-"
    return ("%+.2f%%" % v)


def fmt_vol(v):
    try:
        v = float(v)
    except Exception:
        return "-"
    if v >= 1e8:
        return "%.1f억" % (v / 1e8)
    if v >= 1e6:
        return "%.0f만" % (v / 1e4)
    if v >= 1e4:
        return "%.1f만" % (v / 1e4)
    return "%.0f" % v


def _has_hangul(s):
    return bool(re.search(r"[가-힣]", s or ""))


# ════════════════════════════════════════════════════════════
# 2. 시세 · 차트 (Yahoo Finance 공개 차트 API)
# ════════════════════════════════════════════════════════════
def yahoo_chart(symbol, rng, interval, timeout=8.0):
    url = ("https://query1.finance.yahoo.com/v8/finance/chart/"
           + urllib.parse.quote(symbol, safe=""))
    j = http_get(url, {"range": rng, "interval": interval, "includePrePost": "false"},
                 timeout=timeout)
    if not j:
        return None
    try:
        res = j["chart"]["result"][0]
    except Exception:
        return None
    meta = res.get("meta") or {}
    q = (res.get("indicators", {}).get("quote") or [{}])[0]
    ts = res.get("timestamp") or []
    opens, highs = q.get("open") or [], q.get("high") or []
    lows, closes = q.get("low") or [], q.get("close") or []
    vols = q.get("volume") or []
    last_price = meta.get("regularMarketPrice")
    bars = []
    n = len(ts)
    for i in range(n):
        c = closes[i] if i < len(closes) else None
        o = opens[i] if i < len(opens) else None
        h = highs[i] if i < len(highs) else None
        lo = lows[i] if i < len(lows) else None
        v = vols[i] if i < len(vols) else 0
        if c is None:
            # 장중 마지막 봉은 종가가 비어 있음 → 현재가로 채움
            if i == n - 1 and last_price:
                c = float(last_price)
                o = float(o) if o is not None else c
                h = float(h) if h is not None else max(o, c)
                lo = float(lo) if lo is not None else min(o, c)
            else:
                continue
        try:
            bars.append([int(ts[i]), float(o), float(h), float(lo), float(c), float(v or 0)])
        except Exception:
            continue
    if not bars:
        return None
    # 장 마감 뒤 Yahoo가 붙이는 거래량 0 꼬리 봉 제거
    while (len(bars) > 1 and bars[-1][5] == 0
           and bars[-1][2] == bars[-1][3] and bars[-1][1] == bars[-1][4]):
        bars.pop()
    currency = (meta.get("currency") or "").upper()
    market_price = last_price if (last_price and last_price > 0) else bars[-1][4]
    prev_close = bars[-2][4] if len(bars) > 1 else bars[-1][4]
    return {
        "symbol": symbol,
        "currency": "KRW" if currency == "KRW" else ("USD" if currency == "USD" else (currency or "USD")),
        "exchange": meta.get("exchangeName") or "",
        "name_en": meta.get("longName") or meta.get("shortName") or symbol,
        "high52": meta.get("fiftyTwoWeekHigh"),
        "low52": meta.get("fiftyTwoWeekLow"),
        "market_time": meta.get("regularMarketTime"),
        "market_price": market_price,
        "market_prev": prev_close,
        "bars": bars,
    }


def get_series(symbol, tf="1d"):
    spec = TF_SPEC.get(tf) or TF_SPEC["1d"]
    key = "chart|%s|%s" % (symbol, tf)
    hit = cache_get(key, spec["ttl"])
    if hit:
        return hit
    data = yahoo_chart(symbol, spec["range"], spec["interval"])
    if data is None:
        return cache_get_any(key)          # 만료된 캐시라도 있으면 사용
    cache_put(key, data)
    return data


def _market_from_symbol(symbol):
    s = (symbol or "").upper()
    if s.endswith(".KS"):
        return "KOSPI"
    if s.endswith(".KQ"):
        return "KOSDAQ"
    return "US"


# ════════════════════════════════════════════════════════════
# 3. 지표 (5/20 이평 · RSI14 · 볼린저20,2 · MACD12,26,9 · 거래량)
# ════════════════════════════════════════════════════════════
def sma(vals, n):
    out = [None] * len(vals)
    s = 0.0
    for i, v in enumerate(vals):
        s += v
        if i >= n:
            s -= vals[i - n]
        if i >= n - 1:
            out[i] = s / n
    return out


def ema(vals, n):
    out = [None] * len(vals)
    k = 2.0 / (n + 1)
    prev = None
    run = 0.0
    for i, v in enumerate(vals):
        run += v
        if prev is None:
            if i >= n - 1:
                prev = run / n
                out[i] = prev
        else:
            prev = v * k + prev * (1 - k)
            out[i] = prev
    return out


def rsi(closes, n=14):
    out = [None] * len(closes)
    if len(closes) <= n:
        return out
    gains = 0.0
    losses = 0.0
    for i in range(1, n + 1):
        d = closes[i] - closes[i - 1]
        gains += max(d, 0.0)
        losses += max(-d, 0.0)
    ag = gains / n
    al = losses / n
    out[n] = 100.0 if al == 0 else 100.0 - 100.0 / (1 + ag / al)
    for i in range(n + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        ag = (ag * (n - 1) + max(d, 0.0)) / n
        al = (al * (n - 1) + max(-d, 0.0)) / n
        out[i] = 100.0 if al == 0 else 100.0 - 100.0 / (1 + ag / al)
    return out


def bollinger(closes, n=20, k=2.0):
    mid = sma(closes, n)
    up = [None] * len(closes)
    lo = [None] * len(closes)
    for i in range(len(closes)):
        if mid[i] is None:
            continue
        seg = closes[i - n + 1:i + 1]
        m = mid[i]
        var = sum((x - m) ** 2 for x in seg) / n
        sd = math.sqrt(var)
        up[i] = m + k * sd
        lo[i] = m - k * sd
    return up, mid, lo


def macd(closes, fast=12, slow=26, sig=9):
    ef = ema(closes, fast)
    es = ema(closes, slow)
    line = [None] * len(closes)
    for i in range(len(closes)):
        if ef[i] is not None and es[i] is not None:
            line[i] = ef[i] - es[i]
    compact = [(i, v) for i, v in enumerate(line) if v is not None]
    sigline = [None] * len(closes)
    if compact:
        vals = [v for _, v in compact]
        e = ema(vals, sig)
        for j, (i, _) in enumerate(compact):
            sigline[i] = e[j]
    hist = [None] * len(closes)
    for i in range(len(closes)):
        if line[i] is not None and sigline[i] is not None:
            hist[i] = line[i] - sigline[i]
    return line, sigline, hist


def analyze(bars, long_ctx=True):
    """봉 리스트 → 지표 + 신호(매수/익절/매도/관망) + 근거."""
    closes = [b[4] for b in bars]
    highs = [b[2] for b in bars]
    lows = [b[3] for b in bars]
    vols = [b[5] for b in bars]
    n = len(closes)
    if n < 30:
        return {"ok": False, "signal": "hold", "badges": [], "reasons": ["데이터 부족"],
                "rsi": None, "ma5": None, "ma20": None, "macd": None, "macd_sig": None,
                "bb_upper": None, "bb_mid": None, "bb_lower": None, "vol_mult": None,
                "chg5": None, "price": closes[-1] if closes else None,
                "prev_close": closes[-2] if len(closes) > 1 else None,
                "change": None, "change_pct": None, "buy_score": 0, "sell_score": 0}

    ma5 = sma(closes, 5)
    ma20 = sma(closes, 20)
    r = rsi(closes, 14)
    bbu, bbm, bbl = bollinger(closes, 20, 2.0)
    ml, msl, _ = macd(closes)

    i = n - 1
    price = closes[i]
    prev = closes[i - 1]
    chg_pct = _pct(price, prev)
    vma = sum(vols[i - 20:i]) / 20.0 if i >= 21 else None
    vol_mult = (vols[i] / vma) if (vma and vma > 0) else None

    ma5_v, ma20_v = ma5[i], ma20[i]
    rsi_v = r[i]
    bbu_v, bbl_v = bbu[i], bbl[i]
    macd_v, macd_s_v = ml[i], msl[i]

    def crossed_up(a, b):
        return (a[i - 1] is not None and b[i - 1] is not None and a[i] is not None
                and b[i] is not None and a[i - 1] <= b[i - 1] and a[i] > b[i])

    def crossed_dn(a, b):
        return (a[i - 1] is not None and b[i - 1] is not None and a[i] is not None
                and b[i] is not None and a[i - 1] >= b[i - 1] and a[i] < b[i])

    gold520 = crossed_up(ma5, ma20)
    dead520 = crossed_dn(ma5, ma20)
    macd_gold = crossed_up(ml, msl)
    macd_dead = crossed_dn(ml, msl)

    trend_up = bool(ma5_v and ma20_v and ma5_v > ma20_v and price > ma20_v)
    trend_dn = bool(ma5_v and ma20_v and ma5_v < ma20_v and price < ma20_v)

    bb_rebound = False
    if bbl_v is not None and bbl[i - 1] is not None:
        touched = (lows[i] <= bbl_v) or (lows[i - 1] <= bbl[i - 1])
        bb_rebound = touched and price > bbl_v
    bb_break_up = bool(bbu_v is not None and price >= bbu_v * 0.999)
    bb_break_dn = bool(bbl_v is not None and price < bbl_v)

    chg5 = _pct(price, closes[i - 5]) if n > 5 else None
    reversal_up = bool((chg_pct is not None and chg_pct >= 0.8) or macd_gold or bb_rebound)

    buy_score = 0.0
    sell_score = 0.0
    reasons = []
    badges = []

    if macd_gold:
        buy_score += 2
        reasons.append("MACD 골든크로스")
        badges.append({"t": "MACD 골든", "tone": "good"})
    elif macd_v is not None and macd_s_v is not None and macd_v > macd_s_v:
        buy_score += 0.5

    if gold520:
        buy_score += 1.5
        reasons.append("5·20일선 골든크로스")
        badges.append({"t": "5·20 골든", "tone": "good"})
    if bb_rebound and (rsi_v is None or rsi_v < 55):
        buy_score += 2
        reasons.append("볼린저 하단에서 반등")
        badges.append({"t": "볼린저 반등", "tone": "good"})
    elif bb_break_up:
        badges.append({"t": "볼린저 상단", "tone": "warn"})
    if rsi_v is not None and rsi_v <= 30:
        badges.append({"t": "RSI 과매도", "tone": "warn"})
        if reversal_up:
            buy_score += 2
            reasons.append("RSI %.1f 과매도 후 반등" % rsi_v)
    if trend_up:
        buy_score += 1
    if vol_mult and vol_mult >= 2:
        buy_score += 1 if vol_mult < 3 else 1.5
        reasons.append("거래량 평균 대비 %.1f배" % vol_mult)
        badges.append({"t": "거래량 %.1f배" % vol_mult, "tone": "hot" if vol_mult >= 3 else "warn"})
    if chg_pct is not None and chg_pct >= 2:
        buy_score += 0.5

    if macd_dead:
        sell_score += 2
        reasons.append("MACD 데드크로스")
        badges.append({"t": "MACD 데드", "tone": "bad"})
    if dead520:
        sell_score += 1.5
        reasons.append("5·20일선 데드크로스")
        badges.append({"t": "5·20 데드", "tone": "bad"})
    if trend_dn:
        sell_score += 2
    if bb_break_dn:
        sell_score += 1
        badges.append({"t": "볼린저 하단 이탈", "tone": "bad"})
    if rsi_v is not None and rsi_v >= 70:
        badges.append({"t": "RSI %.0f 과열" % rsi_v, "tone": "warn"})
    if rsi_v is not None and rsi_v >= 78:
        sell_score += 1

    high52 = max(highs) if (highs and long_ctx) else None
    if high52 and price >= high52 * 0.995 and n >= 60:
        badges.append({"t": "52주 신고가", "tone": "hot"})
    if not badges:
        if ma20_v:
            gap = _pct(price, ma20_v)
            badges.append({"t": "20일선 %+.1f%%" % gap, "tone": "good" if gap >= 0 else "bad"})
        elif chg5 is not None:
            badges.append({"t": "5일 %+.1f%%" % chg5, "tone": "neutral"})

    if rsi_v is not None and (rsi_v >= 70 or (bb_break_up and rsi_v >= 62)):
        signal = "tp"
        if rsi_v >= 70:
            reasons.insert(0, "RSI %.1f 과열" % rsi_v)
    elif macd_dead and trend_dn:
        signal = "sell"
    elif bb_break_dn and trend_dn:
        signal = "sell"
    elif buy_score >= 2 and (not trend_dn or reversal_up):
        signal = "buy"
    elif sell_score >= 3:
        signal = "sell"
    else:
        signal = "hold"

    if signal == "buy" and not reasons:
        reasons.append("상승 추세 · 매수 조건 충족")
    if signal == "sell" and not reasons:
        reasons.append("하락 추세 · 이탈 조건")
    if signal == "hold" and not reasons:
        if rsi_v is not None and 45 <= rsi_v <= 55:
            reasons.append("RSI %.0f 중립" % rsi_v)
        if trend_dn:
            reasons.append("20일선 아래 약세")
        elif trend_up:
            reasons.append("20일선 위 상승 흐름")
        if not reasons:
            reasons.append("추세 전환 대기")

    return {
        "ok": True, "signal": signal,
        "price": price, "prev_close": prev,
        "change": price - prev, "change_pct": chg_pct,
        "rsi": rsi_v, "ma5": ma5_v, "ma20": ma20_v,
        "macd": macd_v, "macd_sig": macd_s_v,
        "bb_upper": bbu_v, "bb_mid": bbm[i], "bb_lower": bbl_v,
        "vol_mult": vol_mult, "chg5": chg5,
        "buy_score": round(buy_score, 1), "sell_score": round(sell_score, 1),
        "badges": badges[:4], "reasons": reasons[:4],
        "trend_up": trend_up, "trend_dn": trend_dn,
    }


def analyze_mid(bars):
    """중기(추세): 일봉 5/20 + 20·60일선 배열·크로스 + MACD + RSI."""
    base = analyze(bars, long_ctx=True)
    closes = [b[4] for b in bars]
    if len(closes) < 61 or not base.get("ok"):
        return base
    ma20 = sma(closes, 20)
    ma60 = sma(closes, 60)
    i = len(closes) - 1
    if not (ma20[i] and ma60[i]):
        return base
    base["ma60"] = ma60[i]
    up = ma20[i] > ma60[i] and closes[i] > ma20[i]
    dn = ma20[i] < ma60[i] and closes[i] < ma20[i]
    cross_up = bool(ma20[i - 1] and ma60[i - 1] and ma20[i - 1] <= ma60[i - 1] and ma20[i] > ma60[i])
    cross_dn = bool(ma20[i - 1] and ma60[i - 1] and ma20[i - 1] >= ma60[i - 1] and ma20[i] < ma60[i])
    if cross_up:
        base["reasons"] = (["20·60일선 골든크로스"] + base["reasons"])[:4]
        base["badges"] = ([{"t": "20·60 골든", "tone": "good"}] + base["badges"])[:4]
        if base["signal"] == "hold":
            base["signal"] = "buy"
    if up and base["signal"] == "hold":
        base["reasons"] = (["20·60일선 정배열 상승"] + base["reasons"])[:4]
    if cross_dn or (dn and base["signal"] == "hold"):
        if base["signal"] != "tp":
            base["signal"] = "sell"
            base["reasons"] = (["20·60일선 역배열"] +
                               [r for r in base["reasons"] if r != "추세 전환 대기"])[:4]
            base["badges"] = ([{"t": "20·60 데드", "tone": "bad"}] + base["badges"])[:4]
    return base


def analyze_long(bars):
    """장기(장기추세): 주봉 20/60주선 정배열·크로스 + 52주 최고/최저 대비 위치 + 주봉 RSI."""
    closes = [b[4] for b in bars]
    highs = [b[2] for b in bars]
    lows = [b[3] for b in bars]
    n = len(closes)
    price = closes[-1]
    prev = closes[-2] if n > 1 else price
    res = {"ok": n >= 30, "signal": "hold", "price": price, "prev_close": prev,
           "change": price - prev, "change_pct": _pct(price, prev), "rsi": None,
           "ma5": None, "ma20": None, "ma60": None, "macd": None, "macd_sig": None,
           "bb_upper": None, "bb_lower": None, "vol_mult": None,
           "badges": [], "reasons": []}
    if n < 30:
        res["reasons"] = ["데이터 부족"]
        return res
    ma5 = sma(closes, 5)
    ma20 = sma(closes, 20)
    ma60 = sma(closes, 60) if n >= 60 else [None] * n
    r = rsi(closes, 14)
    ml, msl, _ = macd(closes)
    hi52 = max(highs[-52:]) if n >= 52 else max(highs)
    lo52 = min(lows[-52:]) if n >= 52 else min(lows)
    pos = ((price - lo52) / (hi52 - lo52) * 100.0) if hi52 > lo52 else 50.0
    rv = r[-1]
    res.update({"rsi": rv, "ma5": ma5[-1], "ma20": ma20[-1], "ma60": ma60[-1],
                "macd": ml[-1], "macd_sig": msl[-1], "pos52": pos,
                "high52": hi52, "low52": lo52})

    up = bool(ma20[-1] and ma60[-1] and ma20[-1] > ma60[-1] and price > ma20[-1])
    dn = bool(ma20[-1] and ma60[-1] and ma20[-1] < ma60[-1] and price < ma20[-1])
    cross_up = cross_dn = False
    if ma20[-2] is not None and ma60[-2] is not None and ma20[-1] is not None and ma60[-1] is not None:
        cross_up = ma20[-2] <= ma60[-2] and ma20[-1] > ma60[-1]
        cross_dn = ma20[-2] >= ma60[-2] and ma20[-1] < ma60[-1]

    badges, reasons = [], []
    if pos >= 90:
        badges.append({"t": "52주 상단 %.0f%%" % pos, "tone": "hot"})
    elif pos <= 20:
        badges.append({"t": "52주 하단 %.0f%%" % pos, "tone": "warn"})
    if up:
        badges.append({"t": "20·60주선 정배열", "tone": "good"})
        reasons.append("주봉 20·60주선 정배열")
    if dn:
        badges.append({"t": "20·60주선 역배열", "tone": "bad"})
        reasons.append("주봉 20·60주선 역배열")
    if cross_up:
        reasons.insert(0, "주봉 20·60선 골든크로스")
    if cross_dn:
        reasons.insert(0, "주봉 20·60선 데드크로스")
    if rv is not None:
        reasons.append("주봉 RSI %.1f" % rv)
    if not badges:
        badges.append({"t": "52주 위치 %.0f%%" % pos, "tone": "neutral"})

    if up and pos >= 95 and (rv or 0) >= 70:
        signal = "tp"
        reasons.insert(0, "52주 신고가권 · 주봉 RSI 과열")
    elif up:
        signal = "buy"
    elif dn and (cross_dn or (rv or 0) < 45):
        signal = "sell"
    elif pos <= 15 and rv is not None and rv <= 32:
        signal = "buy"
        reasons.insert(0, "52주 하단권 · 주봉 RSI 과매도")
    else:
        signal = "hold"
        if not reasons:
            reasons.append("주봉 추세 전환 대기")
    res["signal"] = signal
    res["badges"] = badges[:4]
    res["reasons"] = reasons[:4]
    return res


def analyze_period(bars, period="mid"):
    if period == "short":
        return analyze(bars, long_ctx=False)
    if period == "long":
        return analyze_long(bars)
    return analyze_mid(bars)


def period_badges(symbol):
    """상세 화면용 — 단기/중기/장기 세 가지 판정을 한 번에."""
    key = "badges|%s" % symbol
    hit = cache_get(key, 60)
    if hit:
        return hit
    out = {}
    for per in PERIOD_ORDER:
        spec = PERIOD_SPEC[per]
        data = get_series(symbol, spec["tf"])
        if not data or not data.get("bars"):
            out[per] = {"signal": "hold", "reasons": ["데이터 없음"], "label": "데이터 없음"}
            continue
        try:
            a = analyze_period(data["bars"], per)
        except Exception:
            a = {"signal": "hold", "reasons": ["계산 오류"]}
        out[per] = {"signal": a.get("signal") or "hold",
                    "reasons": (a.get("reasons") or [])[:2],
                    "rsi": a.get("rsi"), "tf": spec["tf"]}
    cache_put(key, out)
    return out


WD_KO = ("월", "화", "수", "목", "금", "토", "일")


def timing_stats(symbol, name=""):
    """요일별(최근 6개월 일봉) · 시간대별(최근 60분봉) 매매 타이밍 통계."""
    key = "timing|%s" % symbol
    hit = cache_get(key, 300)
    if hit:
        return hit
    is_kr = symbol.upper().endswith(".KS") or symbol.upper().endswith(".KQ")
    out = {"symbol": symbol, "ok": False, "weekday": [], "hours": [],
           "best_day": None, "worst_day": None, "best_hours": [], "weak_hours": [],
           "tips": [], "market": "KR" if is_kr else "US"}

    # ── 요일별 (일봉 최근 6개월 ≈ 130봉)
    daily = get_series(symbol, "1d")
    bars = ((daily or {}).get("bars") or [])[-130:]
    agg = {i: [0, 0, 0.0] for i in range(5)}      # 요일 -> [표본, 상승, 합계%]
    for i in range(1, len(bars)):
        try:
            wd = datetime.fromtimestamp(bars[i][0], KST).weekday()
        except Exception:
            continue
        if wd > 4:                                 # 토·일 제외
            continue
        chg = _pct(bars[i][4], bars[i - 1][4])
        if chg is None:
            continue
        a = agg[wd]
        a[0] += 1
        a[1] += 1 if chg > 0 else 0
        a[2] += chg
    days = []
    for wd in range(5):
        n, up, tot = agg[wd]
        if n == 0:
            continue
        days.append({"wd": wd, "label": WD_KO[wd], "n": n,
                     "win": round(up / n * 100.0, 1), "avg": round(tot / n, 3)})
    solid = [d for d in days if d["n"] >= 5] or days
    if solid:
        best = max(solid, key=lambda d: (d["win"], d["avg"]))
        worst = min(solid, key=lambda d: (d["win"], d["avg"]))
        out["best_day"] = best["label"]
        out["worst_day"] = worst["label"]
        for d in days:
            d["best"] = (d is best)
            d["worst"] = (d is worst)

    # ── 시간대별 (60분봉, 한국시간)
    intr = get_series(symbol, "60m")
    ibars = ((intr or {}).get("bars") or [])
    hagg = {}
    for b in ibars:
        try:
            hh = datetime.fromtimestamp(b[0], KST).hour
        except Exception:
            continue
        chg = _pct(b[4], b[1])                     # 봉 시가 → 종가
        if chg is None:
            continue
        a = hagg.setdefault(hh, [0, 0, 0.0])
        a[0] += 1
        a[1] += 1 if chg > 0 else 0
        a[2] += chg
    hours = []
    for hh in sorted(hagg):
        n, up, tot = hagg[hh]
        if n < 3:
            continue
        hours.append({"hour": hh, "label": "%02d시" % hh, "n": n,
                      "win": round(up / n * 100.0, 1), "avg": round(tot / n, 3)})
    hs = [h for h in hours if h["n"] >= 5] or hours
    if hs:
        bset = sorted(hs, key=lambda h: (h["win"], h["avg"]), reverse=True)[:3]
        wset = sorted(hs, key=lambda h: (h["win"], h["avg"]))[:2]
        out["best_hours"] = bset
        out["weak_hours"] = wset
        for h in hours:
            h["best"] = any(h is b for b in bset)
            h["worst"] = any(h is w for w in wset)

    if is_kr:
        out["tips"] = ["09:00~09:30 변동성 주의 · 10~11시·14:30~15:20 수급 집중"]
    else:
        out["tips"] = ["22:30 개장 직후 변동성 · 새벽 1~3시 추세 지속"]
    out["weekday"] = days
    out["hours"] = hours
    out["ok"] = bool(days or hours)
    if out["ok"]:
        cache_put(key, out)
    return out


def signal_marks(bars):
    """차트에 표시할 매수▲ / 익절▼ / 매도▼ 타점을 봉마다 계산."""
    if len(bars) < 30:
        return []
    closes = [b[4] for b in bars]
    lows = [b[3] for b in bars]
    highs = [b[2] for b in bars]
    ma5 = sma(closes, 5)
    ma20 = sma(closes, 20)
    r = rsi(closes, 14)
    bbu, bbm, bbl = bollinger(closes, 20, 2.0)
    ml, msl, _ = macd(closes)
    marks = []
    last = {"buy": -9, "tp": -9, "sell": -9}

    def add(i, kind, y):
        if i - last[kind] < 4:
            return
        last[kind] = i
        marks.append({"i": i, "kind": kind, "y": y})

    for i in range(30, len(bars)):
        # ── 매수
        buy = False
        if (ma5[i] is not None and ma20[i] is not None and ma5[i - 1] is not None
                and ma20[i - 1] is not None and ma5[i - 1] <= ma20[i - 1] and ma5[i] > ma20[i]):
            buy = True
        elif (ml[i] is not None and msl[i] is not None and ml[i - 1] is not None
              and msl[i - 1] is not None and ml[i - 1] <= msl[i - 1] and ml[i] > msl[i]):
            buy = True
        elif (bbl[i] is not None and bbl[i - 1] is not None
              and (lows[i] <= bbl[i] or lows[i - 1] <= bbl[i - 1]) and closes[i] > bbl[i]):
            buy = True
        if buy:
            add(i, "buy", lows[i])
        # ── 익절권 (RSI 70 상향 돌파)
        if (r[i] is not None and r[i - 1] is not None and r[i - 1] < 70 <= r[i]):
            add(i, "tp", highs[i])
        # ── 매도 (MACD 데드 + 20일선 아래 / 볼린저 하단 이탈 + 역배열)
        if (ml[i] is not None and msl[i] is not None and ml[i - 1] is not None
                and msl[i - 1] is not None and ml[i - 1] >= msl[i - 1] and ml[i] < msl[i]
                and ma20[i] is not None and closes[i] < ma20[i]):
            add(i, "sell", highs[i])
        elif (bbl[i] is not None and closes[i] < bbl[i] and ma5[i] is not None
              and ma20[i] is not None and ma5[i] < ma20[i]):
            add(i, "sell", highs[i])
    return marks


# ════════════════════════════════════════════════════════════
# 4. 종목 검색 (네이버 한글 자동완성 + Yahoo 검색)
# ════════════════════════════════════════════════════════════
def naver_suggest(q):
    j = http_get("https://ac.stock.naver.com/ac", {"q": q, "target": "stock"}, timeout=4.5)
    out = []
    if not j:
        return out
    for it in (j.get("items") or []):
        nation = it.get("nationCode")
        code = it.get("code") or ""
        name = it.get("name") or ""
        tcode = (it.get("typeCode") or "").upper()
        if nation == "KOR" and re.fullmatch(r"\d{6}", code):
            out.append({"symbol": code + (".KQ" if tcode == "KOSDAQ" else ".KS"),
                        "name": name,
                        "market": "KOSDAQ" if tcode == "KOSDAQ" else "KOSPI",
                        "currency": "KRW"})
        elif nation == "USA" and code:
            out.append({"symbol": code.upper(), "name": name,
                        "market": tcode if tcode in ("NASDAQ", "NYSE", "AMEX") else "US",
                        "currency": "USD"})
    return out


def yahoo_search(q):
    j = http_get("https://query1.finance.yahoo.com/v1/finance/search",
                 {"q": q, "quotesCount": 12, "newsCount": 0}, timeout=5.5)
    out = []
    if not j:
        return out
    for it in (j.get("quotes") or []):
        sym = it.get("symbol") or ""
        qt = (it.get("quoteType") or "").upper()
        ex = (it.get("exchange") or "").upper()
        if qt not in ("EQUITY", "ETF"):
            continue
        if sym.upper().endswith(".KS") or sym.upper().endswith(".KQ"):
            out.append({"symbol": sym, "name": it.get("shortname") or it.get("longname") or sym,
                        "market": "KOSPI" if sym.upper().endswith(".KS") else "KOSDAQ",
                        "currency": "KRW"})
        elif ex in EXCH_MARKET and EXCH_MARKET[ex] in ("NASDAQ", "NYSE", "AMEX") and "." not in sym:
            out.append({"symbol": sym.upper(),
                        "name": it.get("shortname") or it.get("longname") or sym,
                        "market": EXCH_MARKET[ex], "currency": "USD"})
    return out


def search_symbols(q):
    q = (q or "").strip()
    if not q:
        return []
    res = parallel_map(lambda f: f(), [lambda: naver_suggest(q), lambda: yahoo_search(q)],
                       workers=2, timeout=7)
    merged, order = {}, []
    for src in res:
        for it in (src or []):
            sym = it["symbol"].upper()
            if sym not in merged:
                merged[sym] = dict(it)
                order.append(sym)
            else:
                cur = merged[sym]
                if _has_hangul(it.get("name", "")) and not _has_hangul(cur.get("name", "")):
                    cur["name"] = it["name"]
                if cur.get("market") in (None, "", "US") and it.get("market") not in (None, "US"):
                    cur["market"] = it["market"]
    items = [merged[s] for s in order]
    up, low = q.upper(), q.lower()

    def rank(it):
        base = it["symbol"].upper().split(".")[0]
        if base == up or it["name"] == q:
            return 0
        if it["name"].lower().startswith(low):
            return 1
        return 2

    items.sort(key=rank)
    return items[:12]


# ════════════════════════════════════════════════════════════
# 5. 뉴스 (네이버 증권 · 구글 뉴스 RSS · Yahoo 뉴스)
# ════════════════════════════════════════════════════════════
def _fmt_ts(epoch):
    try:
        return datetime.fromtimestamp(int(epoch), KST).strftime("%m.%d %H:%M")
    except Exception:
        return ""


def naver_news(code):
    j = http_get("https://m.stock.naver.com/api/news/stock/" + code, {"pageSize": 12}, timeout=5.5)
    out = []
    if not isinstance(j, list):
        return out
    for grp in j:
        for it in (grp.get("items") or []):
            title = (it.get("titleFull") or it.get("title") or "").strip()
            if not title:
                continue
            dt = it.get("datetime") or ""
            when = ("%s.%s %s:%s" % (dt[4:6], dt[6:8], dt[8:10], dt[10:12])) if len(dt) >= 12 else ""
            body = re.sub(r"<[^>]+>", "", html.unescape(it.get("body") or "")).strip()
            ep = 0
            try:
                ep = datetime.strptime(dt, "%Y%m%d%H%M").replace(tzinfo=KST).timestamp()
            except Exception:
                pass
            out.append({"title": html.unescape(title),
                        "source": it.get("officeName") or "", "time": when,
                        "summary": body[:160],
                        "link": it.get("mobileNewsUrl") or "", "ts": dt, "_epoch": ep})
    out.sort(key=lambda x: x.get("ts") or "", reverse=True)
    return out


def google_news(q, gl="KR", hl="ko"):
    txt = http_get("https://news.google.com/rss/search",
                   {"q": q, "hl": hl, "gl": gl, "ceid": "%s:%s" % (gl, hl)},
                   timeout=5.5, want_json=False)
    out = []
    if not txt:
        return out
    for blk in re.findall(r"<item>(.*?)</item>", txt, re.S)[:12]:
        mt = re.search(r"<title>(.*?)</title>", blk, re.S)
        if not mt:
            continue
        mp = re.search(r"<pubDate>(.*?)</pubDate>", blk, re.S)
        ms = re.search(r"<source[^>]*>(.*?)</source>", blk, re.S)
        md = re.search(r"<description>(.*?)</description>", blk, re.S)
        mlink = re.search(r"<link>(.*?)</link>", blk, re.S)
        title = html.unescape(re.sub(r"<!\[CDATA\[|\]\]>", "", mt.group(1))).strip()
        src_name = html.unescape(ms.group(1)).strip() if ms else ""
        if src_name and title.endswith(" - " + src_name):
            title = title[:-(len(src_name) + 3)].strip()
        when, ep = "", 0
        if mp:
            try:
                dt = datetime.strptime(mp.group(1).strip(), "%a, %d %b %Y %H:%M:%S %Z")
                when = dt.astimezone(KST).strftime("%m.%d %H:%M")
                ep = dt.replace(tzinfo=timezone.utc).timestamp()
            except Exception:
                pass
        desc = ""
        if md:
            desc = re.sub(r"<[^>]+>", " ", html.unescape(re.sub(r"<!\[CDATA\[|\]\]>", "", md.group(1))))
            desc = re.sub(r"\s+", " ", desc).strip()[:160]
        out.append({"title": title, "source": src_name, "time": when, "summary": desc,
                    "link": (mlink.group(1).strip() if mlink else ""), "_epoch": ep})
    return out


def yahoo_news(symbol):
    j = http_get("https://query1.finance.yahoo.com/v1/finance/search",
                 {"q": symbol, "quotesCount": 0, "newsCount": 12}, timeout=5.5)
    out = []
    if not j:
        return out
    for it in (j.get("news") or []):
        title = (it.get("title") or "").strip()
        if not title:
            continue
        out.append({"title": title, "source": it.get("publisher") or "",
                    "time": _fmt_ts(it.get("providerPublishTime")), "summary": "",
                    "link": it.get("link") or "",
                    "_epoch": it.get("providerPublishTime") or 0})
    return out


def stock_news(symbol, name):
    """종목 뉴스: 국내는 네이버 증권 뉴스 + 구글 뉴스, 미국은 구글 뉴스 + Yahoo 뉴스."""
    key = "news|%s" % symbol
    hit = cache_get(key, 300)
    if hit:
        return hit
    is_kr = symbol.upper().endswith(".KS") or symbol.upper().endswith(".KQ")
    code = symbol.split(".")[0]
    ko_name = name if (name and _has_hangul(name)) else ""
    if ko_name:
        gq, gl, hl = '"%s" 주가' % ko_name, "KR", "ko"
    else:
        gq, gl, hl = '"%s" stock' % (name or code), "US", "en"

    jobs = [lambda: google_news(gq, gl, hl)]
    if is_kr:
        jobs.append(lambda: naver_news(code))
    else:
        jobs.append(lambda: yahoo_news(symbol))
    got = parallel_map(lambda f: f(), jobs, workers=3, timeout=9)
    items = []
    for g in got:
        items.extend(g or [])
    src = "네이버" if (is_kr and got[1]) else ("Yahoo" if (got[1] if len(got) > 1 else None) else "Google")
    if got[0] and is_kr:
        src = "네이버+Google" if got[1] else "Google"

    rel_keys = []
    if ko_name:
        rel_keys.append(ko_name)
    if not is_kr:
        try:
            series = get_series(symbol, "1d") or {}
            en = (series.get("name_en") or "").split(" ")[0].strip(",.")
        except Exception:
            en = ""
        rel_keys.extend([k for k in [en, code] if k and len(k) >= 2])

    seen, dedup = set(), []
    for x in items:
        k = re.sub(r"\s+", "", x["title"])[:60]
        if k in seen:
            continue
        seen.add(k)
        dedup.append(x)

    now = time.time()

    def sort_key(x):
        title = x["title"].lower()
        both = title + " " + (x.get("summary") or "").lower()
        if any(k.lower() in title for k in rel_keys):
            rel = 0
        elif any(k.lower() in both for k in rel_keys):
            rel = 1
        else:
            rel = 2
        ep = x.get("_epoch") or 0
        hours = (now - ep) / 3600.0 if ep else 1e6
        return (rel, hours + (0 if _has_hangul(x["title"]) else 12))

    dedup.sort(key=sort_key)
    dedup = dedup[:10]
    for x in dedup:
        x.pop("_epoch", None)
    data = {"symbol": symbol, "name": name, "source": src, "items": dedup}
    if dedup:
        cache_put(key, data)
    return data


# ════════════════════════════════════════════════════════════
# 6. 지수 · 환율 · 스캔 · 차트 · 포트폴리오
# ════════════════════════════════════════════════════════════
def usd_krw():
    hit = cache_get("fx|usdkrw", 600)
    if hit:
        return hit
    data = yahoo_chart("KRW=X", "5d", "1d")
    if not data or not data.get("bars"):
        return None
    bars = data["bars"]
    price = bars[-1][4]
    prev = bars[-2][4] if len(bars) > 1 else price
    out = {"rate": price, "change_pct": _pct(price, prev), "asof": bars[-1][0]}
    cache_put("fx|usdkrw", out)
    return out


def indices_payload():
    hit = cache_get("indices", 60)
    if hit:
        return hit

    def one(item):
        sym, label, kind = item
        data = get_series(sym, "1d")
        if not data or len(data["bars"]) < 2:
            return None
        bars = data["bars"]
        price = data.get("market_price") or bars[-1][4]
        prev = data.get("market_prev") or bars[-2][4]
        return {"symbol": sym, "name": label, "kind": kind,
                "value": price, "change_pct": _pct(price, prev)}

    out = [r for r in parallel_map(one, INDICES, workers=5) if r]
    if out:
        cache_put("indices", out)
    return out


def scan_one(w, period="mid"):
    sym = (w.get("symbol") or "").strip()
    if not sym:
        return None
    spec = PERIOD_SPEC.get(period) or PERIOD_SPEC["mid"]
    data = get_series(sym, spec["tf"])
    if not data or not data.get("bars"):
        return {"error": True, "symbol": sym, "name": w.get("name") or sym}
    a = analyze_period(data["bars"], period)
    market = w.get("market") or _market_from_symbol(sym)
    if market in (None, "", "US"):
        ex = (data.get("exchange") or "").upper()
        market = EXCH_MARKET.get(ex, market or "US")
    name = w.get("name") or data.get("name_en") or sym
    price = data.get("market_price") or a.get("price")
    prev = data.get("market_prev") or a.get("prev_close")
    return {
        "symbol": sym, "name": name, "market": market,
        "currency": w.get("currency") or data.get("currency") or "KRW",
        "price": price, "prev_close": prev,
        "change": (price - prev) if (price is not None and prev) else None,
        "change_pct": _pct(price, prev) if prev else a.get("change_pct"),
        "volume": data["bars"][-1][5],
        "rsi": a.get("rsi"), "ma5": a.get("ma5"), "ma20": a.get("ma20"),
        "macd": a.get("macd"), "macd_sig": a.get("macd_sig"),
        "bb_upper": a.get("bb_upper"), "bb_lower": a.get("bb_lower"),
        "vol_mult": a.get("vol_mult"), "chg5": a.get("chg5"),
        "signal": a.get("signal"), "badges": a.get("badges"), "reasons": a.get("reasons"),
        "high52": data.get("high52"), "low52": data.get("low52"),
        "market_time": data.get("market_time"),
        "period": period, "tf": spec["tf"],
    }


def scan_watch(watch, period="mid"):
    watch = [w for w in (watch or []) if (w or {}).get("symbol")][:WATCH_MAX]
    results = parallel_map(lambda w: scan_one(w, period), watch, workers=8, timeout=20)
    items, errors = [], []
    for w, r in zip(watch, results):
        if not r:
            errors.append({"symbol": w.get("symbol"), "msg": "응답 시간 초과"})
        elif r.get("error"):
            errors.append({"symbol": w.get("symbol"), "msg": "시세를 불러오지 못했습니다"})
        else:
            items.append(r)
    items.sort(key=lambda x: (SIG_ORDER.get(x.get("signal"), 9), -(x.get("change_pct") or 0)))
    return {"asof": int(time.time()), "items": items, "errors": errors, "period": period}


def chart_payload(symbol, tf="1d", period=None):
    if tf not in TF_SPEC:
        tf = "1d"
    data = get_series(symbol, tf)
    if not data or not data.get("bars"):
        return None
    bars = data["bars"]
    a = analyze(bars, long_ctx=(tf in ("1d", "1wk")))
    if period in PERIOD_SPEC and PERIOD_SPEC[period]["tf"] == tf:
        try:
            a = analyze_period(bars, period)      # 스캔 목록과 같은 기준으로 판정
        except Exception:
            pass
    closes = [b[4] for b in bars]
    vols = [b[5] for b in bars]
    ma5 = sma(closes, 5)
    ma20 = sma(closes, 20)
    bbu, bbm, bbl = bollinger(closes, 20, 2.0)
    vma = sma(vols, 20)
    limit = TF_SPEC[tf]["limit"]
    start = max(0, len(bars) - limit)

    def cut(arr):
        return [None if v is None else round(v, 4) for v in arr[start:]]

    marks = [m for m in signal_marks(bars) if m["i"] >= start]
    for m in marks:
        m["i"] = m["i"] - start
    price = data.get("market_price") or a.get("price")
    prev = data.get("market_prev") or a.get("prev_close")
    return {
        "symbol": symbol, "tf": tf,
        "name_en": data.get("name_en"), "exchange": data.get("exchange"),
        "currency": data.get("currency"),
        "candles": [[b[0], round(b[1], 4), round(b[2], 4), round(b[3], 4),
                     round(b[4], 4), b[5]] for b in bars[start:]],
        "ma5": cut(ma5), "ma20": cut(ma20),
        "bb_upper": cut(bbu), "bb_mid": cut(bbm), "bb_lower": cut(bbl),
        "vol_ma": cut(vma), "marks": marks,
        "price": price, "prev_close": prev,
        "change": (price - prev) if (price is not None and prev) else None,
        "change_pct": _pct(price, prev) if prev else a.get("change_pct"),
        "rsi": a.get("rsi"), "macd": a.get("macd"), "macd_sig": a.get("macd_sig"),
        "ma5_now": a.get("ma5"), "ma20_now": a.get("ma20"),
        "bb_upper_now": a.get("bb_upper"), "bb_lower_now": a.get("bb_lower"),
        "vol_mult": a.get("vol_mult"),
        "signal": a.get("signal"), "badges": a.get("badges"), "reasons": a.get("reasons"),
        "high52": data.get("high52"), "low52": data.get("low52"),
        "market_time": data.get("market_time"),
    }


def portfolio_payload(store):
    holdings = store.holdings()
    fx = usd_krw()
    rate = (fx or {}).get("rate") or 0

    quotes = {}
    if holdings:
        def fetch(h):
            data = get_series(h["symbol"], "1d")
            if not data or len(data.get("bars") or []) < 2:
                return h["symbol"], None
            bars = data["bars"]
            price = data.get("market_price") or bars[-1][4]
            prev = data.get("market_prev") or bars[-2][4]
            return h["symbol"], {"price": price, "prev": prev,
                                 "currency": data.get("currency"),
                                 "change_pct": _pct(price, prev)}
        for r in parallel_map(fetch, holdings, workers=6, timeout=15):
            if r:
                quotes[r[0]] = r[1]

    items = []
    tot_value = tot_cost = tot_day = 0.0
    krw_value = usd_value = 0.0
    errors = []
    for h in holdings:
        q = quotes.get(h["symbol"])
        cur = (h.get("currency") or (q or {}).get("currency") or "KRW").upper()
        rate_n = 1.0 if cur == "KRW" else (rate or 0)
        if not q or not rate_n:
            errors.append({"symbol": h["symbol"], "name": h.get("name"), "msg": "시세를 불러오지 못했습니다"})
            price = value = pl = pl_pct = None
            value_krw = pl_krw = day_pl = None
        else:
            price = q["price"]
            value = price * h["qty"]
            value_krw = value * rate_n
            cost = h["avg"] * h["qty"]
            pl = value - cost
            pl_krw = pl * rate_n
            pl_pct = (price / h["avg"] - 1) * 100 if h["avg"] else None
            day_pl = (price - q["prev"]) * h["qty"] * rate_n
            tot_value += value_krw
            tot_cost += cost * rate_n
            tot_day += day_pl
            if cur == "KRW":
                krw_value += value_krw
            else:
                usd_value += value
        items.append({"symbol": h["symbol"], "name": h.get("name") or h["symbol"],
                      "market": h.get("market"), "currency": cur,
                      "qty": h["qty"], "avg": h["avg"], "price": price,
                      "value": value, "value_krw": value_krw,
                      "pl": pl, "pl_krw": pl_krw, "pl_pct": pl_pct,
                      "day_pl_krw": day_pl,
                      "change_pct": (q or {}).get("change_pct"),
                      "weight": None})
    for it in items:            # 비중은 전체 평가금액이 확정된 뒤에 계산
        if it.get("value_krw") and tot_value:
            it["weight"] = it["value_krw"] / tot_value * 100
    return {
        "fx": fx, "holdings": items,
        "totals": {"value_krw": tot_value, "cost_krw": tot_cost,
                   "pl_krw": tot_value - tot_cost,
                   "pl_pct": ((tot_value / tot_cost - 1) * 100) if tot_cost else None,
                   "day_pl_krw": tot_day, "krw_value": krw_value, "usd_value": usd_value},
        "errors": errors,
    }


# ════════════════════════════════════════════════════════════
# 6-2. 오늘의 상승종목 (네이버 금융 상승률 상위 · Yahoo 데이 게이너)
# ════════════════════════════════════════════════════════════
ETF_WORDS = re.compile(r"(ETN|ETF|스팩|레버리지|인버스|선물|합성)", re.I)


def _num(v):
    try:
        return float(str(v).replace(",", "").replace("%", "").strip())
    except Exception:
        return None


def naver_gainers(market="KOSPI", limit=15, include_etf=False):
    """네이버 증권 상승률 상위(코스피/코스닥). ETF·ETN·스팩은 기본 제외."""
    sosok = 1 if str(market).upper() == "KOSDAQ" else 0
    key = "gainers|naver|%d|%d" % (sosok, 1 if include_etf else 0)
    hit = cache_get(key, 60)
    if hit:
        return hit
    url = "https://m.stock.naver.com/api/stocks/up/%s" % ("KOSDAQ" if sosok else "KOSPI")
    out = []
    for page in (1, 2):                      # ETF 걸러내면 100개로 모자랄 때가 있어 2페이지까지
        j = http_get(url, {"page": page, "pageSize": 100}, timeout=8.5)
        stocks = (j or {}).get("stocks") or []
        if not stocks:
            break
        for it in stocks:
            code = (it.get("itemCode") or "").strip()
            name = (it.get("stockName") or "").strip()
            if not re.fullmatch(r"\d{6}", code) or not name:
                continue
            end = (it.get("stockEndType") or "").lower()
            if not include_etf and (end not in ("", "stock") or ETF_WORDS.search(name)):
                continue
            pct = _num(it.get("fluctuationsRatio"))
            out.append({
                "symbol": code + (".KQ" if sosok else ".KS"),
                "name": name,
                "market": "KOSDAQ" if sosok else "KOSPI",
                "currency": "KRW",
                "country": "KR",
                "price": _num(it.get("closePrice")),
                "change_pct": pct,
                "volume": _num(it.get("accumulatedTradingVolume")),
                "volume_text": it.get("accumulatedTradingValueKrwHangeul") or "",
                "end_type": end or "stock",
                "time": (it.get("localTradedAt") or "")[:16].replace("T", " "),
            })
            if len(out) >= limit:
                break
        if len(out) >= limit:
            break
    out.sort(key=lambda x: -(x.get("change_pct") or -999))
    if out:
        cache_put(key, out)
    return out


def yahoo_gainers(limit=15):
    """Yahoo Finance 데이 게이너(미국 당일 상승률 상위)."""
    key = "gainers|us"
    hit = cache_get(key, 60)
    if hit:
        return hit
    j = http_get("https://query1.finance.yahoo.com/v1/finance/screener/predefined/saved",
                 {"scrIds": "day_gainers", "count": max(25, limit * 2)}, timeout=9)
    out = []
    try:
        quotes = j["finance"]["result"][0]["quotes"]
    except Exception:
        return out
    for it in quotes:
        sym = (it.get("symbol") or "").upper()
        name = it.get("shortName") or it.get("longName") or sym
        if not sym or "." in sym or "-" in sym:
            continue
        if (it.get("quoteType") or "").upper() not in ("EQUITY", "ETF"):
            continue
        ex = (it.get("exchange") or "").upper()
        market = EXCH_MARKET.get(ex, "US")
        out.append({
            "symbol": sym, "name": name, "market": market, "currency": "USD",
            "country": "US",
            "price": it.get("regularMarketPrice"),
            "change_pct": it.get("regularMarketChangePercent"),
            "volume": it.get("regularMarketVolume"),
            "volume_text": "",
            "end_type": "equity",
            "time": _fmt_ts(it.get("regularMarketTime")) if it.get("regularMarketTime") else "",
        })
        if len(out) >= limit:
            break
    out.sort(key=lambda x: -(x.get("change_pct") or -999))
    if out:
        cache_put(key, out)
    return out


def gainers_payload(include_etf=False):
    """국내(코스피·코스닥) + 미국 상승종목 한 번에."""
    jobs = [lambda: naver_gainers("KOSPI", 15, include_etf),
            lambda: naver_gainers("KOSDAQ", 15, include_etf),
            lambda: yahoo_gainers(15)]
    res = parallel_map(lambda f: f(), jobs, workers=3, timeout=20)
    return {"KOSPI": res[0] or [], "KOSDAQ": res[1] or [], "US": res[2] or [],
            "asof": int(time.time()), "include_etf": bool(include_etf)}


# ════════════════════════════════════════════════════════════
# 7. 저장 (관심종목 · 포트폴리오) — 설정 파일 없이 자동
# ════════════════════════════════════════════════════════════
def _default_data():
    return {"version": 1,
            "watch": [dict(w) for w in DEFAULT_WATCH],
            "portfolio": [],
            "settings": {"auto_refresh": True, "tf": "1d", "period": "mid"}}


def _pick_data_path():
    here = ""
    try:
        here = os.path.dirname(os.path.abspath(sys.argv[0] if getattr(sys, "frozen", False) else __file__))
    except Exception:
        here = os.getcwd()
    cands = []
    if here:
        cands.append(os.path.join(here, "주식_신호기_저장.json"))
    try:
        cands.append(os.path.join(os.path.expanduser("~"), ".stock_signal_pc.json"))
    except Exception:
        pass
    for c in cands:
        d = os.path.dirname(c) or "."
        if os.path.isdir(d) and os.access(d, os.W_OK):
            return c
    return "주식_신호기_저장.json"


class Store:
    """관심종목·포트폴리오를 JSON 한 파일에 저장. (GUI와 웹서버가 함께 씀)"""

    def __init__(self, path=None):
        self.path = path or _pick_data_path()
        self.lock = threading.RLock()
        self.data = _default_data()
        self.load()

    def load(self):
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                obj = json.load(f)
            if isinstance(obj, dict):
                watch = obj.get("watch")
                if isinstance(watch, list) and watch:
                    clean = []
                    for w in watch:
                        if isinstance(w, dict) and w.get("symbol"):
                            clean.append({"symbol": str(w["symbol"]).upper(),
                                          "name": w.get("name") or w["symbol"],
                                          "market": w.get("market") or _market_from_symbol(w["symbol"]),
                                          "currency": w.get("currency") or
                                                      ("KRW" if _market_from_symbol(w["symbol"]) in ("KOSPI", "KOSDAQ") else "USD")})
                    if clean:
                        self.data["watch"] = clean[:WATCH_MAX]
                port = obj.get("portfolio")
                if isinstance(port, list):
                    clean = []
                    for h in port:
                        try:
                            if not h.get("symbol"):
                                continue
                            clean.append({"symbol": str(h["symbol"]).upper(),
                                          "name": h.get("name") or h["symbol"],
                                          "market": h.get("market") or "",
                                          "currency": h.get("currency") or "KRW",
                                          "qty": float(h.get("qty") or 0),
                                          "avg": float(h.get("avg") or 0)})
                        except Exception:
                            continue
                    self.data["portfolio"] = clean
                st = obj.get("settings")
                if isinstance(st, dict):
                    self.data["settings"].update({k: st[k] for k in st
                                                  if k in ("auto_refresh", "tf", "period",
                                                           "auto_update", "update_last_try")})
        except Exception:
            pass

    def save(self, snapshot=None):
        with self.lock:
            obj = snapshot or self.data
            tmp = self.path + ".tmp"
            try:
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(obj, f, ensure_ascii=False, indent=2)
                os.replace(tmp, self.path)
                return True
            except Exception:
                try:
                    if os.path.exists(tmp):
                        os.remove(tmp)
                except Exception:
                    pass
                return False

    # ── 관심종목
    def watch(self):
        with self.lock:
            return [dict(w) for w in self.data["watch"]]

    def add_watch(self, item):
        with self.lock:
            sym = (item.get("symbol") or "").upper()
            if not sym:
                return False, "종목 코드가 없습니다"
            for w in self.data["watch"]:
                if w["symbol"].upper() == sym:
                    return False, "이미 관심종목에 있습니다: %s" % w.get("name")
            if len(self.data["watch"]) >= WATCH_MAX:
                return False, "관심종목은 %d개까지 넣을 수 있습니다" % WATCH_MAX
            self.data["watch"].append({"symbol": sym,
                                       "name": item.get("name") or sym,
                                       "market": item.get("market") or _market_from_symbol(sym),
                                       "currency": item.get("currency") or
                                                   ("KRW" if _market_from_symbol(sym) in ("KOSPI", "KOSDAQ") else "USD")})
            self.save()
            return True, "%s 추가" % (item.get("name") or sym)

    def remove_watch(self, symbol):
        with self.lock:
            before = len(self.data["watch"])
            self.data["watch"] = [w for w in self.data["watch"]
                                  if w["symbol"].upper() != (symbol or "").upper()]
            if len(self.data["watch"]) != before:
                self.save()
                return True
            return False

    def reset_watch(self):
        with self.lock:
            self.data["watch"] = [dict(w) for w in DEFAULT_WATCH]
            self.save()

    # ── 포트폴리오
    def holdings(self):
        with self.lock:
            return [dict(h) for h in self.data["portfolio"]]

    def upsert_holding(self, symbol, name, market, currency, qty, avg):
        with self.lock:
            sym = (symbol or "").upper()
            if not sym:
                return False, "종목을 선택해 주세요"
            try:
                qty = float(qty)
                avg = float(avg)
            except Exception:
                return False, "수량과 매수가를 숫자로 입력해 주세요"
            if qty <= 0 or avg <= 0:
                return False, "수량과 매수가는 0보다 커야 합니다"
            for h in self.data["portfolio"]:
                if h["symbol"].upper() == sym:
                    h.update({"name": name or h.get("name") or sym, "qty": qty, "avg": avg,
                              "market": market or h.get("market") or "",
                              "currency": currency or h.get("currency") or "KRW"})
                    self.save()
                    return True, "%s 수정" % (name or sym)
            self.data["portfolio"].append({"symbol": sym, "name": name or sym,
                                           "market": market or _market_from_symbol(sym),
                                           "currency": currency or
                                                       ("KRW" if _market_from_symbol(sym) in ("KOSPI", "KOSDAQ") else "USD"),
                                           "qty": qty, "avg": avg})
            self.save()
            return True, "%s 추가" % (name or sym)

    def remove_holding(self, symbol):
        with self.lock:
            before = len(self.data["portfolio"])
            self.data["portfolio"] = [h for h in self.data["portfolio"]
                                      if h["symbol"].upper() != (symbol or "").upper()]
            if len(self.data["portfolio"]) != before:
                self.save()
                return True
            return False

    def set_setting(self, key, value):
        with self.lock:
            self.data["settings"][key] = value
            self.save()


# ════════════════════════════════════════════════════════════
# 8. 웹 대시보드 (IP 웹서버) — 같은 와이파이의 휴대폰·PC에서 접속
# ════════════════════════════════════════════════════════════
DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>주식 신호기 · 웹</title>
<style>
  :root{
    --bg:#eef1f7; --card:#fff; --line:#dfe4ee; --text:#1b2434; --dim:#6b7789;
    --head:#101a2e; --buy:#e03131; --tp:#128a4b; --sell:#1c6fd6; --hold:#8a94a6;
    --up:#e03131; --down:#1c6fd6; --ma5:#f08c00; --ma20:#7048e8;
  }
  *{box-sizing:border-box}
  body{margin:0;background:var(--bg);color:var(--text);
       font-family:"Malgun Gothic","맑은 고딕","Apple SD Gothic Neo","Noto Sans KR",system-ui,sans-serif;
       -webkit-text-size-adjust:100%}
  header{background:var(--head);color:#fff;padding:12px 16px;display:flex;align-items:center;gap:12px;flex-wrap:wrap}
  header .t{font-size:19px;font-weight:800;letter-spacing:-.3px}
  header .s{color:#8fa1c0;font-size:12px}
  header .sp{flex:1}
  .btn{border:1px solid transparent;border-radius:9px;padding:8px 12px;font-size:13px;font-weight:700;
       cursor:pointer;background:#25324a;color:#dfe7f5}
  .btn:hover{background:#31415e}
  .btn.on{background:#2f6b4f;color:#fff}
  .btn.red{background:var(--buy);color:#fff}
  .wrap{padding:14px;max-width:1400px;margin:0 auto}
  .idx{display:grid;grid-template-columns:repeat(5,1fr);gap:10px;margin-bottom:12px}
  .idx .c{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:10px 12px}
  .idx .n{font-size:12px;color:var(--dim);font-weight:700}
  .idx .v{font-size:19px;font-weight:800;margin-top:3px}
  .idx .p{font-size:12px;font-weight:700}
  .up{color:var(--up)} .down{color:var(--down)} .flat{color:var(--dim)}
  .tabs{display:flex;gap:8px;margin-bottom:10px}
  .tab{padding:9px 16px;border-radius:10px 10px 0 0;background:#e2e7f1;color:#4a566b;font-weight:800;
       font-size:14px;cursor:pointer;border:1px solid var(--line);border-bottom:0;white-space:nowrap}
  .tab.on{background:var(--card);color:var(--text)}
  .main{display:grid;grid-template-columns:420px 1fr;gap:12px;align-items:start}
  .card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:12px}
  .row{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
  input,select{border:1px solid #c9d2e2;border-radius:9px;padding:9px 10px;font-size:14px;font-family:inherit;
               background:#fbfcff;color:var(--text);outline:none;min-width:0}
  input:focus{border-color:#5b8def;background:#fff}
  .chips{display:flex;gap:6px;flex-wrap:wrap;margin:10px 0 8px}
  .chip{border:1px solid var(--line);background:#f7f9fd;border-radius:20px;padding:6px 11px;font-size:12.5px;
        font-weight:800;color:#4a566b;cursor:pointer;white-space:nowrap}
  .chip.on{background:var(--head);color:#fff;border-color:var(--head)}
  table{width:100%;border-collapse:collapse;font-size:13.5px}
  th{font-size:11.5px;color:var(--dim);text-align:right;padding:6px 4px;border-bottom:1px solid var(--line);font-weight:700}
  th:first-child,td:first-child{text-align:left}
  td{padding:9px 4px;border-bottom:1px solid #f0f3f8;text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}
  tbody tr{cursor:pointer}
  tbody tr:hover{background:#f6f8fd}
  tbody tr.sel{background:#eaf1ff}
  .nm{font-weight:800} .code{font-size:11px;color:var(--dim);font-weight:600}
  .sig{display:inline-block;padding:3px 8px;border-radius:7px;font-size:11.5px;font-weight:800;color:#fff}
  .sig.buy{background:var(--buy)} .sig.tp{background:var(--tp)} .sig.sell{background:var(--sell)}
  .sig.hold{background:var(--hold)}
  .charthead{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:6px}
  .charthead .nm{font-size:18px} .charthead .pr{font-size:20px;font-weight:800}
  #chart{width:100%;height:330px;display:block}
  .tfs{display:flex;gap:5px}
  .tf{border:1px solid var(--line);background:#f7f9fd;border-radius:8px;padding:5px 9px;font-size:12px;
      font-weight:800;color:#4a566b;cursor:pointer}
  .tf.on{background:#dfe8ff;border-color:#9fb8f5;color:#173a7a}
  .kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(104px,1fr));gap:8px;margin-top:10px}
  .kpi{background:#f8fafd;border:1px solid var(--line);border-radius:10px;padding:7px 9px}
  .kpi .k{font-size:11px;color:var(--dim);font-weight:700}
  .kpi .v{font-size:13.5px;font-weight:800;margin-top:2px}
  .news{margin-top:12px}
  .news h4{margin:0 0 6px;font-size:13.5px}
  .news a{display:block;text-decoration:none;color:var(--text);padding:8px 6px;border-bottom:1px solid #f0f3f8;
          border-radius:6px}
  .news a:hover{background:#f6f8fd}
  .news .tt{font-size:13px;font-weight:700;line-height:1.35}
  .news .mt{font-size:11px;color:var(--dim);margin-top:3px}
  .tot{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-bottom:12px}
  .tot .c{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:12px 14px}
  .tot .k{font-size:12px;color:var(--dim);font-weight:700}
  .tot .v{font-size:21px;font-weight:800;margin-top:4px}
  .empty{color:var(--dim);font-size:13px;padding:14px 4px}
  .note{color:var(--dim);font-size:11.5px;margin-top:8px;line-height:1.5}
  .glass{position:fixed;inset:0;background:rgba(15,23,42,.45);display:none;align-items:center;justify-content:center;z-index:9}
  .glass.show{display:flex}
  .dlg{background:#fff;border-radius:14px;padding:16px;width:min(520px,92vw);max-height:76vh;overflow:auto}
  .dlg h3{margin:0 0 10px;font-size:16px}
  .pick{padding:9px 8px;border-bottom:1px solid #f0f3f8;cursor:pointer;display:flex;justify-content:space-between;gap:8px}
  .pick:hover{background:#f6f8fd}
  .pb{display:inline-block;padding:3px 9px;border-radius:8px;font-size:11.5px;font-weight:800;
      color:#fff;cursor:pointer;margin:0 5px 4px 0}
  .pb.buy{background:var(--buy)} .pb.tp{background:var(--tp)} .pb.sell{background:var(--sell)}
  .pb.hold{background:var(--hold)}
  .tdays{display:grid;grid-template-columns:repeat(5,1fr);gap:6px}
  .tday{background:#f8fafd;border:1px solid var(--line);border-radius:9px;padding:5px 3px;text-align:center}
  .tday.best{background:#eaf7ef;border-color:#7fc79b}
  .tday.worst{background:#fdeeee;border-color:#e6a6a6}
  .tday .d{font-size:11px;color:var(--dim);font-weight:800}
  .tday .w{font-size:13.5px;font-weight:800}
  .tday .a{font-size:10.5px;font-weight:700}
  #riseRows td:nth-child(2), #riseRows th:nth-child(2){text-align:left}
  #page-rise table{max-width:1020px}
  .detail-bottom{display:grid;grid-template-columns:1fr;gap:12px;margin-top:12px}
  @media (min-width:1180px){ .detail-bottom{grid-template-columns:1.15fr .85fr} }
  @media (max-width:620px){
    #page-rise table{width:100%;table-layout:fixed}
    #page-rise thead th:nth-child(1), #page-rise tbody td:nth-child(1),
    #page-rise thead th:nth-child(5), #page-rise tbody td:nth-child(5){display:none}
    #page-rise thead th:nth-child(3){width:74px}
    #page-rise thead th:nth-child(4){width:68px}
    #page-rise thead th:nth-child(6){width:64px}
    #page-rise tbody td:nth-child(2){white-space:normal}
    #riseRows .btn{padding:4px 6px !important;font-size:10.5px !important}
    th,td{padding:8px 4px;font-size:12.5px}
    .card{padding:10px}
  }
  @media (max-width:980px){
    .tab{font-size:12.5px;padding:8px 10px}
    .main{grid-template-columns:1fr}
    .idx{grid-template-columns:repeat(2,1fr)}
    #chart{height:280px}
  }
</style>
</head>
<body>
<header>
  <div>
    <div class="t">📈 주식 신호기 <span style="font-size:12px;color:#7d8fb0">웹</span></div>
    <div class="s">설치·API키·IP등록 없이 바로 · 공개 시세/뉴스</div>
  </div>
  <div class="sp"></div>
  <button class="btn" id="btnRefresh">↻ 새로고침</button>
  <button class="btn on" id="btnAuto">자동 60초</button>
</header>
<div class="wrap">
  <div class="idx" id="idx"></div>
  <div class="tabs">
    <div class="tab on" data-tab="scan">신호 스캔</div>
    <div class="tab" data-tab="rise">▲ 오늘의 상승종목</div>
    <div class="tab" data-tab="port">내 포트폴리오</div>
  </div>

  <div id="page-scan">
    <div class="row" style="margin-bottom:8px">
      <div class="chips" id="periods" style="margin:0"></div>
      <div class="note" id="periodHint" style="margin:0"></div>
    </div>
    <div class="main">
      <div class="card">
        <div class="row">
          <input id="q" placeholder="종목 검색 (한글·영문·티커)" style="flex:1">
          <button class="btn" id="btnSearch" style="background:var(--head)">검색</button>
        </div>
        <div class="chips" id="filters"></div>
        <div style="max-height:560px;overflow:auto">
          <table>
            <thead><tr><th>종목</th><th>현재가</th><th>등락</th><th>신호</th></tr></thead>
            <tbody id="rows"></tbody>
          </table>
        </div>
        <div class="note" id="scanNote"></div>
      </div>
      <div>
        <div class="card">
          <div class="charthead">
            <div>
              <div class="nm" id="cName">종목을 고르세요</div>
              <div class="code" id="cCode"></div>
            </div>
            <div class="pr" id="cPrice"></div>
            <div class="sp" style="flex:1"></div>
            <div class="tfs" id="tfs"></div>
          </div>
          <div id="badges" style="margin:2px 0 6px"></div>
          <canvas id="chart"></canvas>
          <div class="kpis" id="kpis"></div>
        </div>
        <div class="detail-bottom">
          <div class="card news">
            <h4>왜 움직였나? 최신 뉴스</h4>
            <div id="news"><div class="empty">종목을 고르면 최신 뉴스가 나옵니다.</div></div>
          </div>
          <div class="card news">
            <h4>매매 타이밍 <span class="code" id="timingSrc">요일 · 시간대</span></h4>
            <div id="timingDays" class="tdays"><div class="empty">종목을 고르면 나옵니다.</div></div>
            <div id="timingLines" style="margin-top:8px;font-size:12.5px;line-height:1.6"></div>
            <div class="note" id="timingTip"></div>
          </div>
        </div>
      </div>
    </div>
  </div>

  <div id="page-rise" style="display:none">
    <div class="card">
      <div class="row" style="margin-bottom:10px">
        <div class="chips" id="riseChips" style="margin:0"></div>
        <div style="flex:1"></div>
        <label class="note" style="margin:0;display:flex;gap:6px;align-items:center">
          <input type="checkbox" id="riseEtf" checked> ETF·ETN 제외</label>
        <button class="btn" id="riseRefresh" style="background:var(--head)">새로고침</button>
      </div>
      <div style="overflow:auto;max-height:70vh">
        <table>
          <thead><tr><th>순위</th><th>종목</th><th>현재가</th><th>등락률</th><th>거래량</th><th></th></tr></thead>
          <tbody id="riseRows"></tbody>
        </table>
      </div>
      <div class="note" id="riseNote">국내는 네이버 금융 상승률 상위 · 미국은 Yahoo 데이 게이너</div>
    </div>
  </div>

  <div id="page-port" style="display:none">
    <div class="tot" id="tot"></div>
    <div class="card">
      <div class="row" style="margin-bottom:8px">
        <input id="pName" placeholder="종목 (예: 삼성전자 / NVDA)" style="flex:2">
        <input id="pAvg" type="number" placeholder="매수가" style="flex:1">
        <input id="pQty" type="number" placeholder="수량" style="flex:1">
        <button class="btn" id="btnAdd" style="background:var(--head)">추가/수정</button>
      </div>
      <div style="overflow:auto">
        <table>
          <thead><tr><th>종목</th><th>수량</th><th>매수가</th><th>현재가</th><th>평가금액</th><th>평가손익</th><th>수익률</th><th>비중</th><th></th></tr></thead>
          <tbody id="prows"></tbody>
        </table>
      </div>
      <div class="note">평가금액·손익은 원화 환산(달러/원 적용). 관심종목은 이 브라우저가 아니라 프로그램이 저장합니다.</div>
    </div>
  </div>
</div>

<div class="glass" id="glass"><div class="dlg">
  <h3>종목 검색 결과</h3>
  <div id="picks"></div>
</div></div>

<script>
const $ = s => document.querySelector(s);
const state = {indices:[], scan:[], filter:'all', market:'all', sel:null, tf:'1d',
               auto:true, tab:'scan', port:null, marks:null,
               period:'mid', badges:null, extra:{}, rise:{}, riseMarket:'KOSPI'};
const TFS = [['1d','일봉'],['1wk','주봉'],['5m','5분'],['15m','15분'],['60m','60분']];
const SIGT = {buy:'▲ 매수', tp:'▼ 익절권', sell:'▼ 매도', hold:'· 관망'};
const FILTERS = [['all','전체'],['buy','매수신호'],['tp','익절권'],['sell','매도·이탈'],['hold','관망']];
const PERIODS = [['short','단기'],['mid','중기'],['long','장기']];
const PTF = {short:'60m', mid:'1d', long:'1wk'};
const PLABEL = {short:'단기', mid:'중기', long:'장기'};
const PHINT = {short:'단기(스윙·단타) — 60분봉 5/20선 · 거래량 급증 · 볼린저 반등 · RSI14',
               mid:'중기(추세) — 일봉 20/60선 배열·크로스 · MACD · 20일 추세',
               long:'장기(장기추세) — 주봉 20·60주선 정배열 · 52주 위치 · 주봉 RSI'};

function stockInfo(sym){
  return state.scan.find(x => x.symbol === sym) || state.extra[sym] || {};
}
function renderPeriods(){
  const el = $('#periods');
  if(!el) return;
  el.innerHTML = PERIODS.map(([k,t]) =>
    `<div class="chip ${state.period===k?'on':''}" data-p="${k}">${t}</div>`).join('');
  document.querySelectorAll('[data-p]').forEach(x => x.onclick = () => setPeriod(x.dataset.p));
  const h = $('#periodHint');
  if(h) h.textContent = PHINT[state.period] || '';
}
function setPeriod(p){
  if(!PTF[p]) return;
  state.period = p;
  state.tf = PTF[p];
  renderPeriods(); renderTFs();
  loadScan();
  if(state.sel) loadChart(state.sel);
}
function renderBadges(d){
  const el = $('#badges');
  if(!el) return;
  const W = {buy:'매수', tp:'익절', sell:'매도', hold:'관망'};
  const WL = {buy:'상승추세', tp:'과열권', sell:'하락추세', hold:'중립'};
  el.innerHTML = PERIODS.map(([k]) => {
    const it = (d && d[k]) || {};
    const sig = it.signal || 'hold';
    const word = (k==='long' ? WL : W)[sig] || sig;
    return `<span class="pb ${sig}" data-bp="${k}" title="${(it.reasons||[]).join(' · ')}">${PLABEL[k]} ${word}</span>`;
  }).join('');
  document.querySelectorAll('[data-bp]').forEach(x => x.onclick = () => setPeriod(x.dataset.bp));
}
function loadBadges(sym){
  api(`/api/badges?symbol=${encodeURIComponent(sym)}`).then(d => {
    if(sym === state.sel){ state.badges = d; renderBadges(d); }
  }).catch(()=>{});
}

function api(path, opt){
  return fetch(path, opt).then(r => r.json());
}
function fmt(v, d){
  if(v === null || v === undefined || isNaN(v)) return '-';
  d = (d === undefined) ? 2 : d;
  return Number(v).toLocaleString('ko-KR', {minimumFractionDigits:d, maximumFractionDigits:d});
}
function pct(v){ return (v === null || v === undefined || isNaN(v)) ? '-' : (v>=0?'+':'') + Number(v).toFixed(2) + '%'; }
function cls(v){ return v===null||v===undefined||isNaN(v) ? 'flat' : (v>0?'up':(v<0?'down':'flat')); }

/* ── 지수 */
function renderIndices(list){
  $('#idx').innerHTML = (list||[]).map(x => `
    <div class="c"><div class="n">${x.name}</div>
      <div class="v ${cls(x.change_pct)}">${fmt(x.value, x.kind==='FX'?2:2)}</div>
      <div class="p ${cls(x.change_pct)}">${pct(x.change_pct)}</div></div>`).join('');
}

/* ── 스캔 목록 */
function renderFilters(){
  const c = {all:state.scan.length, buy:0, tp:0, sell:0, hold:0};
  state.scan.forEach(x => { c[x.signal] = (c[x.signal]||0)+1; });
  $('#filters').innerHTML = FILTERS.map(([k,t]) =>
    `<div class="chip ${state.filter===k?'on':''}" data-f="${k}">${t} ${c[k]||0}</div>`).join('')
    + `<div class="chip ${state.market==='KR'?'on':''}" data-m="KR">국내</div>`
    + `<div class="chip ${state.market==='US'?'on':''}" data-m="US">미국</div>`;
  document.querySelectorAll('[data-f]').forEach(el => el.onclick = () => {
    state.filter = el.dataset.f; renderFilters(); renderRows();
  });
  document.querySelectorAll('[data-m]').forEach(el => el.onclick = () => {
    state.market = (state.market === el.dataset.m) ? 'all' : el.dataset.m; renderFilters(); renderRows();
  });
}
function isKR(x){ return x.market==='KOSPI'||x.market==='KOSDAQ'; }
function renderRows(){
  const rows = state.scan.filter(x =>
    (state.filter==='all' || x.signal===state.filter) &&
    (state.market==='all' || (state.market==='KR' ? isKR(x) : !isKR(x))));
  $('#rows').innerHTML = rows.map(x => `
    <tr data-s="${x.symbol}" class="${state.sel===x.symbol?'sel':''}">
      <td><div class="nm">${x.name}</div><div class="code">${x.symbol} · ${x.market||''}</div></td>
      <td>${x.currency==='USD'?'$':''}${fmt(x.price, x.currency==='USD'?2:0)}</td>
      <td class="${cls(x.change_pct)}">${pct(x.change_pct)}</td>
      <td><span class="sig ${x.signal}">${SIGT[x.signal]||x.signal}</span></td>
    </tr>`).join('') || `<tr><td colspan="4" class="empty">해당하는 종목이 없습니다.</td></tr>`;
  document.querySelectorAll('#rows tr[data-s]').forEach(tr => tr.onclick = () => selectStock(tr.dataset.s));
  $('#scanNote').textContent = `총 ${rows.length}종목 · 매수 ${state.scan.filter(x=>x.signal==='buy').length} · ` +
    `익절 ${state.scan.filter(x=>x.signal==='tp').length} · 매도 ${state.scan.filter(x=>x.signal==='sell').length}`;
}

/* ── 차트 */
function renderTFs(){
  $('#tfs').innerHTML = TFS.map(([k,t]) =>
    `<div class="tf ${state.tf===k?'on':''}" data-tf="${k}">${t}</div>`).join('');
  document.querySelectorAll('[data-tf]').forEach(el => el.onclick = () => {
    state.tf = el.dataset.tf; renderTFs();
    if(state.sel) loadChart(state.sel);
  });
}
function prepareCanvas(cv){
  const dpr = window.devicePixelRatio || 1;
  const w = cv.clientWidth || 600, h = cv.clientHeight || 330;
  cv.width = Math.round(w*dpr); cv.height = Math.round(h*dpr);
  const ctx = cv.getContext('2d');
  ctx.setTransform(dpr,0,0,dpr,0,0);
  return {ctx, w, h};
}
function drawChart(p){
  const cv = $('#chart');
  const {ctx, w, h} = prepareCanvas(cv);
  ctx.clearRect(0,0,w,h);
  const cs = p.candles || [];
  if(!cs.length) return;
  const padL = 6, padR = 58, padT = 22, padB = 20;
  const volH = Math.round((h - padT - padB) * 0.22);
  const priceH = h - padT - padB - volH - 8;
  const plotW = w - padL - padR;
  const n = Math.min(cs.length, Math.max(20, Math.floor(plotW/8)));
  const s = cs.length - n;
  const bars = cs.slice(s);
  const ma5 = (p.ma5||[]).slice(s), ma20 = (p.ma20||[]).slice(s);
  const bu = (p.bb_upper||[]).slice(s), bl = (p.bb_lower||[]).slice(s);
  let lo = Infinity, hi = -Infinity;
  bars.forEach(b => { lo = Math.min(lo, b[3]); hi = Math.max(hi, b[2]); });
  [...bu, ...bl].forEach(v => { if(v!=null){ lo=Math.min(lo,v); hi=Math.max(hi,v);} });
  const padv = (hi-lo)*0.06 || 1; lo -= padv; hi += padv;
  const Y = v => padT + (hi-v)/(hi-lo)*priceH;
  const step = plotW/n, bw = Math.max(1.5, step*0.62);
  const X = i => padL + step*i + step/2;

  // 그리드
  ctx.font = '11px "Malgun Gothic",sans-serif'; ctx.textBaseline='middle';
  for(let g=0; g<=4; g++){
    const v = lo + (hi-lo)*g/4, y = Y(v);
    ctx.strokeStyle = '#eef1f7'; ctx.beginPath(); ctx.moveTo(padL,y); ctx.lineTo(w-padR,y); ctx.stroke();
    ctx.fillStyle = '#8a94a6'; ctx.textAlign='left'; ctx.fillText(fmt(v, v>1000?0:2), w-padR+6, y);
  }
  // 볼린저 밴드
  ctx.beginPath(); let started=false;
  bu.forEach((v,i)=>{ if(v==null) return; const y=Y(v), x=X(i); if(!started){ctx.moveTo(x,y);started=true;} else ctx.lineTo(x,y); });
  for(let i=bl.length-1;i>=0;i--){ const v=bl[i]; if(v==null) continue; ctx.lineTo(X(i), Y(v)); }
  if(started){ ctx.closePath(); ctx.fillStyle='rgba(169,183,208,.14)'; ctx.fill();
    ctx.strokeStyle='#b9c4d8'; ctx.setLineDash([3,3]); ctx.stroke(); ctx.setLineDash([]); }

  // 거래량
  const vmax = Math.max(...bars.map(b=>b[5]||0), 1);
  const vbase = padT + priceH + 8 + volH;
  bars.forEach((b,i)=>{
    const up = b[4] >= b[1];
    const hh = Math.max(1, (b[5]||0)/vmax*volH);
    ctx.fillStyle = up ? 'rgba(224,49,49,.35)' : 'rgba(28,111,214,.35)';
    ctx.fillRect(X(i)-bw/2, vbase-hh, bw, hh);
  });

  // 캔들
  bars.forEach((b,i)=>{
    const up = b[4] >= b[1];
    const c = up ? '#e03131' : '#1c6fd6';
    const x = X(i);
    ctx.strokeStyle = c; ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(x, Y(b[2])); ctx.lineTo(x, Y(b[3])); ctx.stroke();
    const y1 = Y(Math.max(b[1],b[4])), y2 = Y(Math.min(b[1],b[4]));
    ctx.fillStyle = c;
    ctx.fillRect(x-bw/2, y1, bw, Math.max(1, y2-y1));
  });

  // 이동평균선
  const line = (arr, color, width) => {
    ctx.strokeStyle = color; ctx.lineWidth = width; ctx.beginPath();
    let st = false;
    arr.forEach((v,i)=>{ if(v==null) return; const x=X(i), y=Y(v);
      if(!st){ctx.moveTo(x,y);st=true;} else ctx.lineTo(x,y); });
    ctx.stroke();
  };
  line(ma5, '#f08c00', 1.4); line(ma20, '#7048e8', 1.6);

  // 타점 화살표
  (p.marks||[]).forEach(m => {
    const i = m.i - s;
    if(i < 0 || i >= n) return;
    const x = X(i);
    ctx.font = 'bold 12px sans-serif'; ctx.textAlign='center'; ctx.textBaseline='middle';
    if(m.kind === 'buy'){ ctx.fillStyle='#e03131'; ctx.fillText('▲', x, Math.min(padT+priceH+4, Y(m.y)+10)); }
    else if(m.kind === 'tp'){ ctx.fillStyle='#128a4b'; ctx.fillText('▼', x, Math.max(padT+2, Y(m.y)-12)); }
    else { ctx.fillStyle='#1c6fd6'; ctx.fillText('▼', x, Math.max(padT+2, Y(m.y)-12)); }
  });

  // 현재가 선
  if(p.price){
    const y = Y(p.price);
    ctx.strokeStyle = '#b7c2d6'; ctx.setLineDash([4,3]); ctx.beginPath();
    ctx.moveTo(padL,y); ctx.lineTo(w-padR,y); ctx.stroke(); ctx.setLineDash([]);
    ctx.fillStyle = '#1b2434'; ctx.fillRect(w-padR+2, y-8, padR-4, 16);
    ctx.fillStyle = '#fff'; ctx.textAlign='left'; ctx.font='bold 11px sans-serif';
    ctx.fillText(fmt(p.price, p.price>1000?0:2), w-padR+5, y);
  }
  // 범례 · 날짜
  ctx.font = '10.5px "Malgun Gothic",sans-serif'; ctx.textAlign='left'; ctx.textBaseline='top';
  ctx.fillStyle='#f08c00'; ctx.fillText('─ MA5', padL+2, 3);
  ctx.fillStyle='#7048e8'; ctx.fillText('─ MA20', padL+52, 3);
  ctx.fillStyle='#8a94a6'; ctx.fillText('▨ 볼린저', padL+112, 3);
  ctx.textBaseline='alphabetic'; ctx.fillStyle='#8a94a6'; ctx.textAlign='center';
  const fmtT = ts => {
    const d = new Date(ts*1000);
    const hh = String(d.getHours()).padStart(2,'0'), mm = String(d.getMinutes()).padStart(2,'0');
    const md = `${String(d.getMonth()+1).padStart(2,'0')}.${String(d.getDate()).padStart(2,'0')}`;
    if(p.tf === '1d' || p.tf === '1wk') return md;
    return `${md} ${hh}:${mm}`;
  };
  for(let k=0;k<5;k++){
    const i = Math.round((n-1)*k/4);
    if(!bars[i]) continue;
    ctx.fillText(fmtT(bars[i][0]), Math.min(w-padR-14, Math.max(padL+14, X(i))), h-4);
  }
}
function renderKpis(p){
  const r = p.rsi, vm = p.vol_mult;
  const items = [
    ['RSI(14)', r==null?'-':r.toFixed(1)],
    ['MA5', p.ma5_now?fmt(p.ma5_now, p.ma5_now>1000?0:2):'-'],
    ['MA20', p.ma20_now?fmt(p.ma20_now, p.ma20_now>1000?0:2):'-'],
    ['MACD', p.macd==null?'-':fmt(p.macd,2)],
    ['볼린저 상단', p.bb_upper_now?fmt(p.bb_upper_now,0):'-'],
    ['볼린저 하단', p.bb_lower_now?fmt(p.bb_lower_now,0):'-'],
    ['거래량 배수', vm==null?'-':vm.toFixed(1)+'배'],
  ];
  $('#kpis').innerHTML = items.map(([k,v]) =>
    `<div class="kpi"><div class="k">${k}</div><div class="v">${v}</div></div>`).join('');
}
function loadChart(sym){
  api(`/api/chart?symbol=${encodeURIComponent(sym)}&tf=${state.tf}&period=${state.period}`).then(p => {
    if(!p || p.error){ $('#cName').textContent = '차트를 불러오지 못했습니다'; return; }
    const info = stockInfo(sym);
    $('#cName').textContent = info.name || p.name_en || sym;
    $('#cCode').textContent = `${sym} · ${p.exchange||''} · ${state.tf.toUpperCase()}`;
    $('#cPrice').innerHTML = `${info.currency==='USD'?'$':''}${fmt(p.price, info.currency==='USD'?2:0)}
      <span class="${cls(p.change_pct)}" style="font-size:13px">${pct(p.change_pct)}</span>`;
    drawChart(p);
    renderKpis(p);
  });
}
function loadNews(sym){
  const info = stockInfo(sym);
  $('#news').innerHTML = '<div class="empty">뉴스를 불러오는 중…</div>';
  api(`/api/news?symbol=${encodeURIComponent(sym)}&name=${encodeURIComponent(info.name||'')}`).then(d => {
    const items = (d && d.items) || [];
    $('#news').innerHTML = items.length ? items.map(x => {
      const href = x.link || `https://www.google.com/search?q=${encodeURIComponent(x.title)}`;
      return `<a href="${href}" target="_blank" rel="noopener">
        <div class="tt">${x.title}</div>
        <div class="mt">${x.source||''} ${x.time?('· '+x.time):''}</div></a>`;
    }).join('') : '<div class="empty">최신 뉴스를 찾지 못했습니다.</div>';
  }).catch(()=>{ $('#news').innerHTML = '<div class="empty">뉴스를 불러오지 못했습니다.</div>'; });
}
function loadTiming(sym){
  const el = $('#timingDays');
  if(!el) return;
  el.innerHTML = '<div class="empty">계산 중…</div>';
  $('#timingLines').innerHTML = ''; $('#timingTip').textContent = '';
  api(`/api/timing?symbol=${encodeURIComponent(sym)}`).then(d => {
    if(!d || !d.ok){ el.innerHTML = '<div class="empty">데이터가 부족합니다.</div>'; return; }
    $('#timingSrc').textContent = '최근 6개월 일봉 · 60분봉';
    el.innerHTML = (d.weekday||[]).map(x => `
      <div class="tday ${x.best?'best':(x.worst?'worst':'')}">
        <div class="d">${x.label}</div>
        <div class="w ${x.win>=50?'up':'down'}">${Math.round(x.win)}%</div>
        <div class="a ${x.avg>0?'up':'down'}">${(x.avg>=0?'+':'')}${x.avg.toFixed(2)}%</div>
      </div>`).join('');
    const line = (t, hs) => `<div><b style="color:#6b7789">${t}</b> ` +
      (hs.length ? hs.map(h => `${h.label} ${Math.round(h.win)}%`).join(' · ') : '-') + `</div>`;
    $('#timingLines').innerHTML = line('유망 시간', d.best_hours||[]) + line('주의 시간', d.weak_hours||[]);
    $('#timingTip').textContent = (d.best_day ? `추천: ${d.best_day}요일 강세 · ${d.worst_day}요일 약세. ` : '')
      + (d.tips||[]).join('  ');
  }).catch(()=>{ el.innerHTML = '<div class="empty">불러오지 못했습니다.</div>'; });
}
function selectStock(sym){
  state.sel = sym; renderRows(); loadChart(sym); loadNews(sym); loadBadges(sym); loadTiming(sym);
}

/* ── 스캔 호출 */
function loadScan(){
  $('#scanNote').textContent = '신호를 계산하는 중…';
  api(`/api/scan?period=${state.period}`).then(d => {
    state.scan = (d && d.items) || [];
    renderFilters(); renderRows();
    if(!state.sel && state.scan.length) selectStock(state.scan[0].symbol);
    else if(state.sel){ const it = state.scan.find(x=>x.symbol===state.sel);
      if(it){ $('#cName').textContent = it.name; $('#cPrice').innerHTML =
        `<span class="${cls(it.change_pct)}">${pct(it.change_pct)}</span>`; } }
  }).catch(()=>{ $('#scanNote').textContent = '시세를 불러오지 못했습니다. 잠시 뒤 새로고침 해 주세요.'; });
}
function loadIndices(){
  api('/api/indices').then(d => { renderIndices((d && d.items) || []); });
}

/* ── 관심종목 검색/추가 */
function doSearch(){
  const q = $('#q').value.trim();
  if(!q) return;
  api(`/api/search?q=${encodeURIComponent(q)}`).then(d => {
    const items = (d && d.items) || [];
    if(!items.length){ alert('검색 결과가 없습니다.'); return; }
    $('#picks').innerHTML = items.map((x,i) =>
      `<div class="pick" data-i="${i}"><div><b>${x.name}</b><div class="code">${x.symbol} · ${x.market}</div></div>
       <div style="color:#1c6fd6;font-weight:800;font-size:12px">추가</div></div>`).join('');
    $('#picks').querySelectorAll('.pick').forEach(el => el.onclick = () => {
      const it = items[+el.dataset.i];
      fetch('/api/watch', {method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify({action:'add', ...it})}).then(r=>r.json()).then(r => {
          if(!r.ok) alert(r.msg || '추가하지 못했습니다');
          $('#glass').classList.remove('show'); $('#q').value='';
          loadScan();
        });
    });
    $('#glass').classList.add('show');
  });
}

/* ── 포트폴리오 */
function renderPortfolio(d){
  const t = (d && d.totals) || {};
  const rate = (d && d.fx && d.fx.rate) || 0;
  const cards = [
    ['총 평가금액', fmt(t.value_krw,0)+'원', ''],
    ['총 매입금액', fmt(t.cost_krw,0)+'원', ''],
    ['평가손익', (t.pl_krw>=0?'+':'')+fmt(t.pl_krw,0)+'원', cls(t.pl_krw)],
    ['수익률', pct(t.pl_pct), cls(t.pl_pct)],
    ['오늘 손익', (t.day_pl_krw>=0?'+':'')+fmt(t.day_pl_krw,0)+'원', cls(t.day_pl_krw)],
    ['달러/원', rate?fmt(rate,2)+'원':'-', ''],
  ];
  $('#tot').innerHTML = cards.map(([k,v,c]) =>
    `<div class="c"><div class="k">${k}</div><div class="v ${c}">${v}</div></div>`).join('');
  const hs = (d && d.holdings) || [];
  $('#prows').innerHTML = hs.map(h => `
    <tr>
      <td><div class="nm">${h.name}</div><div class="code">${h.symbol} · ${h.currency}</div></td>
      <td>${fmt(h.qty,0)}</td>
      <td>${fmt(h.avg, h.currency==='USD'?2:0)}</td>
      <td>${h.price==null?'-':fmt(h.price, h.currency==='USD'?2:0)}</td>
      <td>${h.value_krw==null?'-':fmt(h.value_krw,0)+'원'}</td>
      <td class="${cls(h.pl_krw)}">${h.pl_krw==null?'-':(h.pl_krw>=0?'+':'')+fmt(h.pl_krw,0)+'원'}</td>
      <td class="${cls(h.pl_pct)}">${pct(h.pl_pct)}</td>
      <td>${h.weight==null?'-':h.weight.toFixed(1)+'%'}</td>
      <td><button class="btn" style="padding:4px 8px;font-size:11px" data-del="${h.symbol}">삭제</button></td>
    </tr>`).join('') || '<tr><td colspan="9" class="empty">아직 담은 종목이 없습니다. 위에서 종목·매수가·수량을 넣어 주세요.</td></tr>';
  document.querySelectorAll('[data-del]').forEach(b => b.onclick = () => {
    if(!confirm('이 종목을 포트폴리오에서 뺄까요?')) return;
    fetch('/api/portfolio', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({action:'delete', symbol:b.dataset.del})})
      .then(r=>r.json()).then(renderPortfolio);
  });
}
function loadPortfolio(){
  $('#tot').innerHTML = '<div class="c"><div class="k">불러오는 중…</div></div>';
  api('/api/portfolio').then(renderPortfolio).catch(()=>{});
}
function pickHolding(){
  const q = $('#pName').value.trim();
  if(!q) return;
  api(`/api/search?q=${encodeURIComponent(q)}`).then(d => {
    const items = (d && d.items) || [];
    if(!items.length){ alert('종목을 찾지 못했습니다.'); return; }
    const it = items[0];
    $('#pName').value = it.name;
    $('#pName').dataset.symbol = it.symbol;
    $('#pName').dataset.market = it.market;
    $('#pName').dataset.currency = it.currency;
    $('#pName').dataset.name = it.name;
  });
}
function addHolding(){
  const box = $('#pName');
  const go = (it) => {
    const avg = parseFloat($('#pAvg').value), qty = parseFloat($('#pQty').value);
    if(!it || !it.symbol){ alert('종목을 검색해 골라 주세요 (이름 입력 후 Enter).'); return; }
    if(!(avg>0) || !(qty>0)){ alert('매수가와 수량을 넣어 주세요.'); return; }
    fetch('/api/portfolio', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({action:'upsert', symbol:it.symbol, name:it.name, market:it.market,
                            currency:it.currency, qty:qty, avg:avg})})
      .then(r=>r.json()).then(d => { renderPortfolio(d); $('#pAvg').value=''; $('#pQty').value=''; });
  };
  if(box.dataset.symbol && box.value.trim() === (box.dataset.name||'').trim()){
    go({symbol:box.dataset.symbol, name:box.dataset.name, market:box.dataset.market, currency:box.dataset.currency});
    return;
  }
  const q = box.value.trim();
  if(!q){ alert('종목을 입력해 주세요.'); return; }
  api(`/api/search?q=${encodeURIComponent(q)}`).then(d => {
    const items = (d && d.items) || [];
    if(!items.length){ alert('종목을 찾지 못했습니다.'); return; }
    box.value = items[0].name;
    box.dataset.symbol = items[0].symbol; box.dataset.market = items[0].market;
    box.dataset.currency = items[0].currency; box.dataset.name = items[0].name;
    go(items[0]);
  });
}

/* ── 탭 · 이벤트 */
function switchTab(name){
  state.tab = name;
  document.querySelectorAll('.tab').forEach(x => x.classList.toggle('on', x.dataset.tab === name));
  ['scan','rise','port'].forEach(k => {
    const el = document.getElementById('page-' + k);
    if(el) el.style.display = (k === name ? '' : 'none');
  });
  if(name === 'rise') loadRise();
  if(name === 'port') loadPortfolio();
}
function loadRise(){
  $('#riseChips').innerHTML = [['KOSPI','코스피'],['KOSDAQ','코스닥'],['US','미국']].map(([k,t]) =>
    `<div class="chip ${state.riseMarket===k?'on':''}" data-rm="${k}">${t}</div>`).join('');
  document.querySelectorAll('[data-rm]').forEach(x => x.onclick = () => {
    state.riseMarket = x.dataset.rm; loadRise();
  });
  $('#riseRows').innerHTML = '<tr><td colspan="6" class="empty">불러오는 중…</td></tr>';
  const etf = document.getElementById('riseEtf').checked ? 0 : 1;   // 체크 = 제외
  api(`/api/gainers?market=${state.riseMarket}&etf=${etf}`).then(d => {
    const rows = (d && d.items) || [];
    state.rise[state.riseMarket] = rows;
    $('#riseRows').innerHTML = rows.map((g,i) => `
      <tr data-g="${g.symbol}">
        <td>${i+1}</td>
        <td><div class="nm">${g.name}</div><div class="code">${g.symbol} · ${g.market||''}</div></td>
        <td>${g.currency==='USD'?'$':''}${fmt(g.price, g.currency==='USD'?2:0)}</td>
        <td class="${cls(g.change_pct)}">${pct(g.change_pct)}</td>
        <td>${fmt(g.volume,0)}</td>
        <td><button class="btn" style="padding:4px 9px;font-size:11px" data-gadd="${g.symbol}">+ 관심</button></td>
      </tr>`).join('') || '<tr><td colspan="6" class="empty">상승종목이 없습니다. 새로고침 해 주세요.</td></tr>';
    document.querySelectorAll('#riseRows tr[data-g]').forEach(tr => tr.onclick = (e) => {
      if(e.target.dataset.gadd) return;
      openGainer(tr.dataset.g);
    });
    document.querySelectorAll('[data-gadd]').forEach(b => b.onclick = (e) => {
      e.stopPropagation(); addWatch(b.dataset.gadd);
    });
    $('#riseNote').textContent = `${state.riseMarket} ${rows.length}종목 · ` +
      (d && d.asof ? new Date(d.asof*1000).toLocaleTimeString('ko-KR') + ' 기준' : '');
  }).catch(()=>{ $('#riseRows').innerHTML = '<tr><td colspan="6" class="empty">불러오지 못했습니다.</td></tr>'; });
}
function openGainer(sym){
  const g = (state.rise[state.riseMarket] || []).find(x => x.symbol === sym) || state.extra[sym];
  if(g) state.extra[sym] = g;
  switchTab('scan');
  selectStock(sym);
}
function addWatch(sym){
  const g = (state.rise[state.riseMarket] || []).find(x => x.symbol === sym) || state.extra[sym];
  if(!g){ alert('종목 정보를 찾지 못했습니다.'); return; }
  fetch('/api/watch', {method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({action:'add', symbol:g.symbol, name:g.name, market:g.market, currency:g.currency})})
    .then(r=>r.json()).then(r => {
      if(!r.ok) alert(r.msg || '추가하지 못했습니다');
      else { loadScan(); }
    });
}
document.querySelectorAll('.tab').forEach(el => el.onclick = () => switchTab(el.dataset.tab));
document.getElementById('riseRefresh').onclick = loadRise;
document.getElementById('riseEtf').onchange = loadRise;
$('#btnRefresh').onclick = () => { loadIndices(); loadScan(); if(state.tab==='port') loadPortfolio(); };
$('#btnAuto').onclick = () => {
  state.auto = !state.auto;
  $('#btnAuto').classList.toggle('on', state.auto);
};
$('#btnSearch').onclick = doSearch;
$('#q').addEventListener('keydown', e => { if(e.key==='Enter') doSearch(); });
$('#glass').onclick = e => { if(e.target.id==='glass') $('#glass').classList.remove('show'); };
$('#btnAdd').onclick = addHolding;
$('#pName').addEventListener('keydown', e => { if(e.key==='Enter') pickHolding(); });

/* 창 크기가 바뀌면 차트 다시 */
let rzT = null;
window.addEventListener('resize', () => {
  clearTimeout(rzT);
  rzT = setTimeout(() => { if(state.sel) loadChart(state.sel); }, 200);
});

renderTFs(); renderFilters(); renderPeriods();
state.tf = PTF[state.period];
renderTFs();
loadIndices(); loadScan();
setInterval(() => {
  if(!state.auto) return;
  loadIndices();
  if(state.tab==='scan'){ loadScan(); if(state.sel) loadChart(state.sel); }
}, 60000);
</script>
</body>
</html>
"""


def make_handler(store, on_error=None):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "StockSignalWeb/1.0"

        def log_message(self, fmt, *args):   # 콘솔 조용히
            pass

        # ── 응답 도우미
        def _send(self, code, body, ctype="application/json; charset=utf-8", extra=None):
            if isinstance(body, str):
                body = body.encode("utf-8")
            try:
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("Access-Control-Allow-Origin", "*")
                if extra:
                    for k, v in extra.items():
                        self.send_header(k, v)
                self.end_headers()
                if body:
                    self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def _json(self, obj, code=200):
            self._send(code, json.dumps(obj, ensure_ascii=False, default=str))

        def _q(self, qs, key, default=""):
            v = (qs.get(key) or [default])[0]
            return v

        # ── GET
        def do_GET(self):
            u = urllib.parse.urlparse(self.path)
            path = u.path
            qs = urllib.parse.parse_qs(u.query)
            try:
                if path in ("/", "/index.html"):
                    return self._send(200, DASHBOARD_HTML, "text/html; charset=utf-8")
                if path == "/favicon.ico":
                    return self._send(204, b"", "image/x-icon")
                if path == "/api/health":
                    return self._json({"ok": True, "app": APP_NAME, "version": APP_VERSION,
                                       "time": int(time.time())})
                if path == "/api/state":
                    return self._json({"watch": store.watch(), "version": APP_VERSION,
                                       "port": self.server.server_address[1]})
                if path == "/api/indices":
                    return self._json({"items": indices_payload()})
                if path == "/api/scan":
                    period = self._q(qs, "period", "mid")
                    if period not in PERIOD_SPEC:
                        period = "mid"
                    data = scan_watch(store.watch(), period)
                    data["periods"] = {k: {"label": v["label"], "tf": v["tf"],
                                           "hint": v["hint"]} for k, v in PERIOD_SPEC.items()}
                    return self._json(data)
                if path == "/api/badges":
                    sym = self._q(qs, "symbol").strip()
                    if not sym:
                        return self._json({"error": "symbol이 필요합니다"}, 400)
                    return self._json(period_badges(sym))
                if path == "/api/timing":
                    sym2 = self._q(qs, "symbol").strip()
                    if not sym2:
                        return self._json({"error": "symbol이 필요합니다"}, 400)
                    return self._json(timing_stats(sym2, self._q(qs, "name")))
                if path == "/api/gainers":
                    market = (self._q(qs, "market", "KOSPI") or "KOSPI").upper()
                    inc = self._q(qs, "etf", "0") in ("1", "true", "yes")
                    if market == "US":
                        items = yahoo_gainers(15)
                    elif market in ("KOSPI", "KOSDAQ"):
                        items = naver_gainers(market, 15, inc)
                    else:
                        return self._json({"error": "market은 KOSPI/KOSDAQ/US"}, 400)
                    return self._json({"items": items, "market": market,
                                       "asof": int(time.time()), "include_etf": inc})
                if path == "/api/chart":
                    sym = self._q(qs, "symbol").strip()
                    tf = self._q(qs, "tf", "1d")
                    if not sym:
                        return self._json({"error": "symbol이 필요합니다"}, 400)
                    data = chart_payload(sym, tf, self._q(qs, "period", "") or None)
                    if not data:
                        return self._json({"error": "차트 데이터를 불러오지 못했습니다"}, 502)
                    return self._json(data)
                if path == "/api/news":
                    sym = self._q(qs, "symbol").strip()
                    name = self._q(qs, "name").strip()
                    if not sym:
                        return self._json({"error": "symbol이 필요합니다"}, 400)
                    return self._json(stock_news(sym, name))
                if path == "/api/search":
                    return self._json({"items": search_symbols(self._q(qs, "q"))})
                if path == "/api/portfolio":
                    return self._json(portfolio_payload(store))
                return self._json({"error": "없는 주소입니다", "path": path}, 404)
            except Exception as e:      # noqa: 서버가 죽지 않게
                if on_error:
                    on_error(e)
                return self._json({"error": str(e)}, 500)

        # ── POST
        def do_POST(self):
            u = urllib.parse.urlparse(self.path)
            path = u.path
            try:
                n = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(n) if n else b"{}"
                body = json.loads(raw.decode("utf-8") or "{}")
            except Exception:
                return self._json({"error": "요청 형식이 잘못되었습니다"}, 400)
            try:
                if path == "/api/portfolio":
                    action = (body.get("action") or "upsert").lower()
                    if action == "delete":
                        store.remove_holding(body.get("symbol"))
                    else:
                        ok, msg = store.upsert_holding(body.get("symbol"), body.get("name"),
                                                       body.get("market"), body.get("currency"),
                                                       body.get("qty"), body.get("avg"))
                        if not ok:
                            return self._json({"ok": False, "msg": msg}, 400)
                    return self._json(portfolio_payload(store))
                if path == "/api/watch":
                    action = (body.get("action") or "add").lower()
                    if action == "remove":
                        store.remove_watch(body.get("symbol"))
                    elif action == "reset":
                        store.reset_watch()
                    else:
                        ok, msg = store.add_watch(body)
                        if not ok:
                            return self._json({"ok": False, "msg": msg}, 400)
                    return self._json({"ok": True, "watch": store.watch()})
                return self._json({"error": "없는 주소입니다", "path": path}, 404)
            except Exception as e:      # noqa
                if on_error:
                    on_error(e)
                return self._json({"error": str(e)}, 500)

        def do_OPTIONS(self):
            self._send(204, b"", extra={"Access-Control-Allow-Methods": "GET,POST,OPTIONS",
                                        "Access-Control-Allow-Headers": "Content-Type"})

    return Handler


class WebServer:
    """0.0.0.0:포트 에 뜨는 경량 웹 대시보드. 포트가 사용 중이면 다음 포트로."""

    def __init__(self, store, port=8585, host="0.0.0.0"):
        self.store = store
        self.host = host
        self.base_port = int(port)
        self.port = None
        self.httpd = None
        self.thread = None
        self.last_error = ""

    @property
    def running(self):
        return self.httpd is not None

    def start(self, tries=12):
        if self.running:
            return self.port
        handler = make_handler(self.store)
        for p in range(self.base_port, self.base_port + tries):
            try:
                httpd = ThreadingHTTPServer((self.host, p), handler)
            except OSError as e:
                self.last_error = str(e)
                continue
            httpd.daemon_threads = True
            self.httpd = httpd
            self.port = p
            self.thread = threading.Thread(target=httpd.serve_forever,
                                           kwargs={"poll_interval": 0.4}, daemon=True)
            self.thread.start()
            return p
        raise RuntimeError("포트를 열 수 없습니다 (사용 중): %s" % self.last_error)

    def stop(self):
        httpd = self.httpd
        self.httpd = None
        if httpd is not None:
            try:
                httpd.shutdown()
            except Exception:
                pass
            try:
                httpd.server_close()
            except Exception:
                pass
        self.port = None

    def urls(self):
        p = self.port or self.base_port
        return {"local": "http://localhost:%d" % p,
                "lan": "http://%s:%d" % (local_ip(), p)}


# ════════════════════════════════════════════════════════════
# 9. 화면 (tkinter)
# ════════════════════════════════════════════════════════════
try:
    import tkinter as tk
    from tkinter import ttk, messagebox
except Exception:          # tkinter가 빠진 파이썬이면 웹서버만 쓸 수 있습니다
    class _TkStub(object):
        def __init__(self, *a, **k):
            pass

        def __getattr__(self, name):
            return lambda *a, **k: None

    class _TkStubModule(object):
        Frame = Canvas = Toplevel = Button = Label = Entry = Checkbutton = Menu = _TkStub
        Tk = _TkStub

    tk = _TkStubModule()
    ttk = _TkStub()
    messagebox = _TkStub()

FONT = "Malgun Gothic"
FONT_STACK = ("Malgun Gothic", "맑은 고딕", "Apple SD Gothic Neo", "Noto Sans CJK KR",
              "NanumGothic", "Segoe UI", "Tahoma", "Helvetica")


def pick_font(root):
    global FONT
    try:
        import tkinter.font as tkfont
        fams = set(tkfont.families(root))
    except Exception:
        fams = set()
    for f in FONT_STACK:
        if f in fams:
            FONT = f
            return f
    FONT = "TkDefaultFont"
    return FONT


def _button(parent, text, command, bg="#eef2f9", fg=C_TEXT, size=10, bold=True,
            padx=12, pady=6, hover=None, **kw):
    f = (FONT, size, "bold") if bold else (FONT, size)
    b = tk.Button(parent, text=text, command=command, bg=bg, fg=fg, bd=0, relief="flat",
                  activebackground=hover or bg, activeforeground=fg, cursor="hand2",
                  font=f, padx=padx, pady=pady, highlightthickness=0, takefocus=0, **kw)
    return b


def _card(parent, bg=C_CARD):
    return tk.Frame(parent, bg=bg, highlightbackground=C_LINE, highlightthickness=1, bd=0)


class ScrollFrame(tk.Frame):
    """세로 스크롤 되는 영역 (뉴스 목록용)."""

    def __init__(self, parent, bg=C_CARD, height=150):
        super().__init__(parent, bg=bg)
        self.canvas = tk.Canvas(self, bg=bg, highlightthickness=0, height=height, bd=0)
        self.vsb = tk.Scrollbar(self, orient="vertical", command=self.canvas.yview)
        self.inner = tk.Frame(self.canvas, bg=bg)
        self.win = self.canvas.create_window((0, 0), window=self.inner, anchor="nw")
        self.canvas.configure(yscrollcommand=self.vsb.set)
        self.canvas.pack(side="left", fill="both", expand=True)
        self.vsb.pack(side="right", fill="y")
        self.inner.bind("<Configure>", self._on_inner)
        self.canvas.bind("<Configure>", self._on_canvas)
        self.canvas.bind("<Enter>", self._wheel_on)
        self.canvas.bind("<Leave>", self._wheel_off)
        self._labels = []

    def _on_inner(self, _e=None):
        self.canvas.configure(scrollregion=self.canvas.bbox("all"))
        w = max(120, self.canvas.winfo_width() - 18)
        for lb in self._labels:
            try:
                lb.configure(wraplength=w)
            except Exception:
                pass

    def _on_canvas(self, e):
        self.canvas.itemconfigure(self.win, width=e.width)
        self._on_inner()

    def _wheel_on(self, _e=None):
        self.canvas.bind_all("<MouseWheel>", self._on_wheel)
        self.canvas.bind_all("<Button-4>", self._on_wheel)
        self.canvas.bind_all("<Button-5>", self._on_wheel)

    def _wheel_off(self, _e=None):
        self.canvas.unbind_all("<MouseWheel>")
        self.canvas.unbind_all("<Button-4>")
        self.canvas.unbind_all("<Button-5>")

    def _on_wheel(self, e):
        if getattr(e, "num", None) == 4:
            d = -1
        elif getattr(e, "num", None) == 5:
            d = 1
        else:
            d = -1 if e.delta > 0 else 1
        self.canvas.yview_scroll(d, "units")

    def clear(self):
        for ch in self.inner.winfo_children():
            ch.destroy()
        self._labels = []
        self.canvas.yview_moveto(0)

    def add_label(self, text, **kw):
        lb = tk.Label(self.inner, text=text, bg=C_CARD, justify="left", anchor="w", **kw)
        self._labels.append(lb)
        return lb


class StockSignalApp:
    def __init__(self, root, store, port=8585, start_web=False, host="0.0.0.0"):
        self.root = root
        self.store = store
        self.web_host = host
        self.web_port = port
        self.web = None
        self.q = queue.Queue()
        self.scan = {}                # symbol -> scan item
        self.selected = None
        self.filter = "all"
        self.mkt = "all"
        self.period = store.data["settings"].get("period") or "mid"
        if self.period not in PERIOD_SPEC:
            self.period = "mid"
        self.tf = store.data["settings"].get("tf") or "1d"
        if self.tf not in TF_SPEC:
            self.tf = "1d"
        self.chart_data = None
        self.chart_token = 0
        self.news_token = 0
        self.scanning = False
        self.port_data = None
        self.p_symbol = None
        self.gainer_info = {}
        self.rise_market = "KOSPI"
        self.rise_data = {"KOSPI": [], "KOSDAQ": [], "US": []}
        self.rise_loading = False
        self.tab = "scan"
        self.auto_var_on = bool(store.data["settings"].get("auto_refresh", True))
        # 자동 업데이트 상태
        self.update_info = None
        self.update_applying = False
        self.update_bar_shown = False
        try:
            self.auto_update_var = tk.BooleanVar(
                value=bool(store.data["settings"].get("auto_update", True)))
        except Exception:
            self.auto_update_var = None

        pick_font(root)
        root.title("%s · PC용   (API키·IP등록 없이 바로 실행)" % APP_NAME)
        root.configure(bg=C_BG)
        # 화면 크기에 맞춰 창 크기 결정 (작은 노트북에서도 잘리지 않게)
        try:
            sw, sh = root.winfo_screenwidth(), root.winfo_screenheight()
        except Exception:
            sw, sh = 1400, 900
        win_w = min(1340, max(1060, sw - 60))
        win_h = min(920, max(680, sh - 90))
        root.geometry("%dx%d+%d+%d" % (win_w, win_h, max(0, (sw - win_w) // 2), max(0, (sh - win_h) // 3)))
        root.minsize(min(1060, win_w), min(660, win_h))

        self._style()
        self._build()
        self._paint_period()
        self.root.after(120, self._poll)
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)
        self._set_status("준비 완료 · 공개 시세로 신호를 계산합니다")

        self.refresh_all()
        self._auto_tick()
        if start_web:
            self.root.after(500, self.toggle_web)
        # 켜자마자 조용히 새 버전 확인 (인터넷 없으면 그냥 넘어감)
        self.root.after(1500, lambda: self.start_update_check(auto=True))

    # ── ttk 스타일
    def _style(self):
        st = ttk.Style(self.root)
        try:
            st.theme_use("clam")
        except Exception:
            pass
        st.configure("Treeview", background=C_CARD, fieldbackground=C_CARD, foreground=C_TEXT,
                     rowheight=31, borderwidth=0, font=(FONT, 10))
        st.configure("Treeview.Heading", background="#f2f5fb", foreground=C_DIM, relief="flat",
                     font=(FONT, 9, "bold"), padding=(4, 6))
        st.map("Treeview", background=[("selected", "#e4ecff")],
               foreground=[("selected", C_TEXT)])
        st.map("Treeview.Heading", background=[("active", "#e8eefb")])
        st.configure("Vertical.TScrollbar", background="#d8dfec", troughcolor=C_CARD,
                     borderwidth=0, arrowcolor="#8a94a6", relief="flat")

    # ════════════════════════════════════════════════ 화면 구성
    def _build(self):
        self._build_header()
        self._build_indices()
        self._build_webbar()
        self._build_updatebar()
        self._build_tabs()
        self.body = tk.Frame(self.root, bg=C_BG)
        self.body.pack(fill="both", expand=True, padx=14, pady=(4, 14))
        self.scan_page = tk.Frame(self.body, bg=C_BG)
        self.rise_page = tk.Frame(self.body, bg=C_BG)
        self.port_page = tk.Frame(self.body, bg=C_BG)
        self.scan_page.pack(fill="both", expand=True)
        self._build_scan_page()
        self._build_rise_page()
        self._build_port_page()

    def _build_header(self):
        head = tk.Frame(self.root, bg=C_HEAD)
        head.pack(fill="x")
        self.head_frame = head
        box = tk.Frame(head, bg=C_HEAD)
        box.pack(side="left", padx=(18, 0), pady=11)
        tk.Label(box, text="주식 신호기", bg=C_HEAD, fg="#ffffff",
                 font=(FONT, 18, "bold")).pack(side="left")
        tk.Label(box, text="PC", bg="#2f4468", fg="#cfe0ff",
                 font=(FONT, 9, "bold"), padx=6, pady=2).pack(side="left", padx=(8, 10))
        tk.Label(box, text="설치·API키·IP등록 없이 바로 실행 · 공개 시세/뉴스",
                 bg=C_HEAD, fg=C_HEAD_SUB, font=(FONT, 9)).pack(side="left")

        right = tk.Frame(head, bg=C_HEAD)
        right.pack(side="right", padx=14)
        self.web_btn = _button(right, "◎ IP 웹서버 켜기", self.toggle_web,
                               bg="#2b3a55", fg="#dbe6f8", size=10, padx=13, pady=7,
                               hover="#3a4d6e")
        self.web_btn.pack(side="right", padx=(6, 0))
        self.auto_btn = _button(right, "자동 60초 ●", self.toggle_auto,
                                bg="#1f6b45", fg="#e7fff1", size=10, padx=11, pady=7,
                                hover="#2a8055")
        self.auto_btn.pack(side="right", padx=6)
        self.refresh_btn = _button(right, "새로고침", self.refresh_all,
                                   bg="#e8eefb", fg=C_HEAD, size=10, padx=13, pady=7,
                                   hover="#d8e3fb")
        self.refresh_btn.pack(side="right", padx=6)
        # ── 업데이트 (수동 확인 + 자동 업데이트 설정)
        self.update_btn = _button(right, "⟳ 업데이트", self.manual_update_check,
                                  bg="#2b3a55", fg="#dbe6f8", size=10, padx=11, pady=7,
                                  hover="#3a4d6e")
        self.update_btn.pack(side="right", padx=(6, 0))
        try:
            self.auto_upd_chk = tk.Checkbutton(
                right, text="자동 업데이트", variable=self.auto_update_var,
                command=self.toggle_auto_update, bg=C_HEAD, fg="#cfe0ff",
                activebackground=C_HEAD, activeforeground="#ffffff",
                selectcolor="#2b3a55", bd=0, highlightthickness=0,
                font=(FONT, 9, "bold"), cursor="hand2")
            self.auto_upd_chk.pack(side="right", padx=(4, 6))
        except Exception:
            self.auto_upd_chk = None
        _button(right, "?", self.show_help, bg="#22304a", fg="#9fb0cc", size=10,
                padx=9, pady=7, hover="#2c3d5c").pack(side="right", padx=(0, 2))

    # ── 업데이트 배너 (새 버전을 찾았을 때만 보임)
    def _build_updatebar(self):
        bar = tk.Frame(self.root, bg="#fff6e0", highlightbackground="#f0c36d",
                       highlightthickness=1)
        inner = tk.Frame(bar, bg="#fff6e0")
        inner.pack(fill="x", padx=12, pady=7)
        self.update_lbl = tk.Label(inner, text="", bg="#fff6e0", fg="#7a4b00",
                                   font=(FONT, 9, "bold"), justify="left", anchor="w")
        self.update_lbl.pack(side="left")
        self.update_go_btn = _button(inner, "지금 업데이트", lambda: self.apply_update_now(),
                                     bg="#b45309", fg="#ffffff", size=9, padx=11, pady=4,
                                     hover="#92400e")
        self.update_go_btn.pack(side="right", padx=(6, 0))
        _button(inner, "나중에", self.hide_update_bar, bg="#f3e3c3", fg="#7a4b00",
                size=9, padx=10, pady=4, hover="#ead7ae").pack(side="right", padx=(6, 0))
        self.update_bar = bar

    # ════════════════════════════════════════════════ 업데이트 동작
    def toggle_auto_update(self):
        try:
            on = bool(self.auto_update_var.get())
        except Exception:
            on = True
        try:
            self.store.set_setting("auto_update", on)
        except Exception:
            pass
        self._set_status("자동 업데이트 %s · 켤 때마다 새 버전을 확인합니다"
                         % ("켜짐" if on else "꺼짐"))

    def manual_update_check(self):
        self.manual_checking = True
        self.start_update_check(auto=False)

    def start_update_check(self, auto=False):
        if self.update_applying:
            return
        self._set_status("새 버전을 확인하는 중…")
        if not auto and getattr(self, "update_btn", None) is not None:
            try:
                self.update_btn.configure(text="확인 중…")
            except Exception:
                pass

        def work():
            info = check_update()
            info["auto"] = bool(auto)
            self.q.put(("update_check", info))

        threading.Thread(target=work, daemon=True).start()

    def _on_update_check(self, info):
        self.update_info = info
        btn = getattr(self, "update_btn", None)
        if btn is not None:
            try:
                btn.configure(text="⟳ 업데이트")
            except Exception:
                pass
        if info.get("available"):
            self.show_update_bar(info)
            self._set_status("새 버전 v%s 가 있습니다 (지금 v%s) · 상단 버튼으로 업데이트"
                             % (info.get("version"), APP_VERSION))
            if info.get("auto") and self._auto_update_on() and not self._update_recently_tried(info):
                self._set_status("새 버전 v%s 를 자동으로 받는 중…" % info.get("version"))
                self.apply_update_now(auto=True)
            return
        if info.get("error"):
            # 켜질 때 하는 자동 확인은 실패해도 조용히 넘어간다 (프로그램은 그대로)
            if info.get("auto") and not getattr(self, "manual_checking", False):
                return
            self._set_status("업데이트 확인 실패 · 인터넷 연결을 확인해 주세요 (프로그램은 그대로 씁니다)")
        else:
            self._set_status("최신 버전입니다 (v%s)" % APP_VERSION)
        if getattr(self, "manual_checking", False):
            self.manual_checking = False
            try:
                if info.get("error"):
                    messagebox.showinfo(
                        "업데이트 확인",
                        "새 버전을 확인하지 못했습니다.\n\n"
                        "인터넷 연결을 확인한 뒤 다시 시도해 주세요.\n"
                        "(인제 연결이 없어도 프로그램은 그대로 씁니다)")
                else:
                    messagebox.showinfo(
                        "업데이트 확인",
                        "이미 최신 버전입니다.\n\n지금 버전: v%s" % APP_VERSION)
            except Exception:
                pass

    def _auto_update_on(self):
        try:
            return bool(self.auto_update_var.get())
        except Exception:
            return True

    def _update_recently_tried(self, info):
        """같은 버전으로 자동 재시작을 반복하지 않도록 최근 시도를 막는다."""
        try:
            last = self.store.data["settings"].get("update_last_try") or {}
            ver = str(last.get("version") or "")
            ts = float(last.get("ts") or 0)
        except Exception:
            return False
        return bool(ver) and ver == str(info.get("version") or "") and (time.time() - ts) < UPDATE_LOOP_GUARD_SEC

    def show_update_bar(self, info=None):
        info = info or self.update_info or {}
        ver = info.get("version") or ""
        notes = (info.get("notes") or "").strip()
        text = "🔄 새 버전 업데이트  v%s  (지금 v%s)" % (ver, APP_VERSION)
        if notes:
            text += "   ·   " + (notes if len(notes) <= 90 else notes[:88] + "…")
        try:
            self.update_lbl.configure(text=text)
        except Exception:
            pass
        if not self.update_bar_shown:
            try:
                self.update_bar.pack(fill="x", after=getattr(self, "head_frame", None))
                self.update_bar_shown = True
            except Exception:
                pass

    def hide_update_bar(self):
        try:
            self.update_bar.pack_forget()
        except Exception:
            pass
        self.update_bar_shown = False

    def apply_update_now(self, auto=False):
        info = self.update_info or {}
        if self.update_applying:
            return
        if not info.get("available"):
            self.manual_update_check()
            return
        ver = info.get("version") or ""
        if not auto:
            try:
                if not messagebox.askyesno(
                        "업데이트",
                        "새 버전 v%s 를 지금 내려받아 설치할까요?\n\n"
                        "설치 후 프로그램이 저절로 다시 시작됩니다.\n"
                        "(관심종목·포트폴리오 설정은 그대로 유지됩니다)" % ver):
                    return
            except Exception:
                pass
        self.update_applying = True
        try:
            self.store.set_setting("update_last_try", {"version": ver, "ts": time.time()})
        except Exception:
            pass
        try:
            self.update_lbl.configure(text="🔄 새 버전 v%s 내려받는 중… (잠시만 기다려 주세요)" % ver)
            self.update_go_btn.configure(state="disabled")
            self.update_btn.configure(state="disabled")
        except Exception:
            pass
        self._set_status("새 버전 v%s 내려받는 중…" % ver)

        def work():
            url = info.get("url") or update_file_url(info.get("file"), info.get("base"))
            path = script_path()
            try:
                _code, data = http_get_bytes(url, timeout=UPDATE_DOWNLOAD_TIMEOUT)
                text = data.decode("utf-8-sig")
                ok, msg = apply_update_source(text, path)
            except Exception as e:
                ok, msg = False, "내려받기 실패: %s" % e
            self.q.put(("update_done", ok, msg, ver))

        threading.Thread(target=work, daemon=True).start()

    def _on_update_done(self, ok, msg, ver=""):
        if ok:
            try:
                self.update_lbl.configure(text="✅ v%s 업데이트 완료 · 프로그램을 다시 시작합니다…" % ver)
            except Exception:
                pass
            self._set_status("v%s 업데이트 완료 · 다시 시작합니다…" % ver)
            self.root.after(900, self._restart_now)
            return
        self.update_applying = False
        try:
            self.update_go_btn.configure(state="normal")
            self.update_btn.configure(state="normal")
            self.update_lbl.configure(text="⚠ 업데이트할 수 없습니다 · %s" % msg)
        except Exception:
            pass
        self._set_status("업데이트 실패 · %s" % msg)

    def _restart_now(self):
        try:
            if self.web and self.web.running:
                self.web.stop()
        except Exception:
            pass
        restart_app(sys.argv)
        try:
            self.root.destroy()
        except Exception:
            pass

    def _build_indices(self):
        strip = tk.Frame(self.root, bg=C_BG)
        strip.pack(fill="x", padx=14, pady=(12, 6))
        self.idx = {}
        for i, (sym, label, kind) in enumerate(INDICES):
            strip.grid_columnconfigure(i, weight=1, uniform="idx")
            card = _card(strip)
            card.grid(row=0, column=i, sticky="nsew", padx=(0 if i == 0 else 8, 0))
            tk.Label(card, text=label, bg=C_CARD, fg=C_DIM,
                     font=(FONT, 9, "bold")).pack(anchor="w", padx=12, pady=(8, 0))
            val = tk.Label(card, text="—", bg=C_CARD, fg=C_TEXT, font=(FONT, 15, "bold"))
            val.pack(anchor="w", padx=12)
            chg = tk.Label(card, text=" ", bg=C_CARD, fg=C_DIM, font=(FONT, 9, "bold"))
            chg.pack(anchor="w", padx=12, pady=(0, 8))
            self.idx[sym] = (val, chg)

    def _build_webbar(self):
        self.webbar = tk.Frame(self.root, bg="#e3efff", highlightbackground="#b9d3f7",
                               highlightthickness=1)
        inner = tk.Frame(self.webbar, bg="#e3efff")
        inner.pack(fill="x", padx=12, pady=8)
        self.web_text = tk.Label(inner, text="", bg="#e3efff", fg="#12386f",
                                 font=(FONT, 9, "bold"), justify="left")
        self.web_text.pack(side="left")
        _button(inner, "주소 복사", self.copy_web_url, bg="#ffffff", fg="#12386f",
                size=9, padx=9, pady=4).pack(side="right", padx=(4, 0))
        _button(inner, "브라우저 열기", self.open_web_url, bg="#12386f", fg="#ffffff",
                size=9, padx=9, pady=4, hover="#1c4c8f").pack(side="right", padx=(4, 0))
        _button(inner, "끄기", self.toggle_web, bg="#d6e4f8", fg="#12386f",
                size=9, padx=9, pady=4).pack(side="right", padx=(4, 0))

    def _build_tabs(self):
        bar = tk.Frame(self.root, bg=C_BG)
        bar.pack(fill="x", padx=14)
        self.tabbar = bar
        self.tab_btns = {}
        for key, label in (("scan", "신호 스캔"), ("rise", "▲ 오늘의 상승종목"),
                           ("port", "내 포트폴리오")):
            b = tk.Label(bar, text=label, bg=C_BG, fg=C_DIM, font=(FONT, 11, "bold"),
                         padx=14, pady=7, cursor="hand2")
            b.pack(side="left", padx=(0, 2))
            b.bind("<Button-1>", lambda _e, k=key: self.switch_tab(k))
            self.tab_btns[key] = b
        self.status_lbl = tk.Label(bar, text="", bg=C_BG, fg=C_DIM, font=(FONT, 9))
        self.status_lbl.pack(side="right")
        self._paint_tabs()

    def _paint_tabs(self):
        cur = getattr(self, "tab", "scan")
        for k, b in self.tab_btns.items():
            if k == cur:
                b.configure(bg=C_CARD, fg=C_TEXT)
            else:
                b.configure(bg=C_BG, fg=C_DIM)

    def switch_tab(self, key):
        self.tab = key
        self._paint_tabs()
        for page in (self.scan_page, self.rise_page, self.port_page):
            page.pack_forget()
        if key == "scan":
            self.scan_page.pack(fill="both", expand=True)
        elif key == "rise":
            self.rise_page.pack(fill="both", expand=True)
            if not any(self.rise_data.values()):
                self.refresh_gainers()
        else:
            self.port_page.pack(fill="both", expand=True)
            self.refresh_portfolio()

    # ════════════════════════════════════════════════ 신호 스캔 화면
    def _build_scan_page(self):
        pbar = tk.Frame(self.scan_page, bg=C_BG)
        pbar.pack(fill="x", pady=(0, 6))
        tk.Label(pbar, text="투자 기간", bg=C_BG, fg=C_TEXT,
                 font=(FONT, 9, "bold")).pack(side="left", padx=(2, 8))
        self.period_btns = {}
        for key in PERIOD_ORDER:
            b = _button(pbar, PERIOD_SPEC[key]["label"], lambda k=key: self.set_period(k),
                        bg="#f2f5fb", fg="#4a566b", size=10, padx=16, pady=4)
            b.pack(side="left", padx=(0, 4))
            self.period_btns[key] = b
        self.period_desc = tk.Label(pbar, text="", bg=C_BG, fg=C_DIM, font=(FONT, 8))
        self.period_desc.pack(side="left", padx=(10, 0))

        pw = tk.PanedWindow(self.scan_page, orient="horizontal", sashwidth=7, bd=0,
                            bg=C_BG, sashrelief="flat", showhandle=False)
        pw.pack(fill="both", expand=True)
        self.pw = pw
        left = tk.Frame(pw, bg=C_BG)
        right = tk.Frame(pw, bg=C_BG)
        pw.add(left, minsize=340, width=430)
        pw.add(right, minsize=560)

        # ── 왼쪽: 관심종목
        card = _card(left)
        card.pack(fill="both", expand=True)
        top = tk.Frame(card, bg=C_CARD)
        top.pack(fill="x", padx=12, pady=(11, 6))
        tk.Label(top, text="관심종목", bg=C_CARD, fg=C_TEXT,
                 font=(FONT, 11, "bold")).pack(side="left")
        self.watch_count = tk.Label(top, text="", bg=C_CARD, fg=C_DIM, font=(FONT, 9))
        self.watch_count.pack(side="right")

        row = tk.Frame(card, bg=C_CARD)
        row.pack(fill="x", padx=12)
        self.search_entry = tk.Entry(row, font=(FONT, 10), bd=1, relief="solid",
                                     highlightthickness=0, bg="#fbfcff", fg=C_TEXT,
                                     insertbackground=C_TEXT)
        self.search_entry.pack(side="left", fill="x", expand=True, ipady=5)
        self.search_entry.bind("<Return>", lambda _e: self.do_search_add())
        _button(row, "검색", self.do_search_add, bg=C_HEAD, fg="#ffffff", size=10,
                padx=10, pady=5, hover="#22304a").pack(side="right", padx=(6, 0))
        tk.Label(card, text="한글 이름 · 영문 · 티커 모두 검색됩니다 (삼성전자 / NVDA)",
                 bg=C_CARD, fg=C_DIM, font=(FONT, 8)).pack(anchor="w", padx=12, pady=(3, 0))

        frow = tk.Frame(card, bg=C_CARD)
        frow.pack(fill="x", padx=12, pady=(9, 3))
        self.filter_btns = {}
        for key, label in (("all", "전체"), ("buy", "매수신호"), ("tp", "익절권"),
                           ("sell", "매도·이탈"), ("hold", "관망")):
            b = _button(frow, label, lambda k=key: self.set_filter(k), bg="#f2f5fb",
                        fg="#4a566b", size=8, padx=7, pady=3)
            b.pack(side="left", padx=(0, 3))
            self.filter_btns[key] = b
        mrow = tk.Frame(card, bg=C_CARD)
        mrow.pack(fill="x", padx=12, pady=(0, 2))
        self.mkt_btns = {}
        for key, label in (("all", "전체시장"), ("KR", "국내"), ("US", "미국")):
            b = _button(mrow, label, lambda k=key: self.set_market(k), bg="#f7f9fd",
                        fg="#6b7789", size=8, padx=7, pady=2)
            b.pack(side="left", padx=(0, 3))
            self.mkt_btns[key] = b

        tf = tk.Frame(card, bg=C_CARD)
        tf.pack(fill="both", expand=True, padx=10, pady=(4, 4))
        cols = ("name", "price", "chg", "sig")
        self.tree = ttk.Treeview(tf, columns=cols, show="headings", selectmode="browse")
        for c, t, w, a in (("name", "종목", 142, "w"), ("price", "현재가", 88, "e"),
                           ("chg", "등락", 68, "e"), ("sig", "신호", 74, "e")):
            self.tree.heading(c, text=t, anchor=a)
            self.tree.column(c, width=w, anchor=a, stretch=(c == "name"))
        vsb = ttk.Scrollbar(tf, orient="vertical", command=self.tree.yview)
        self.tree.configure(yscrollcommand=vsb.set)
        self.tree.pack(side="left", fill="both", expand=True)
        vsb.pack(side="right", fill="y")
        for k, color in SIG_COLOR.items():
            self.tree.tag_configure(k, foreground=color)
        self.tree.bind("<<TreeviewSelect>>", self._on_tree_select)
        self.tree.bind("<Delete>", lambda _e: self.delete_selected())

        brow = tk.Frame(card, bg=C_CARD)
        brow.pack(fill="x", padx=12, pady=(2, 10))
        _button(brow, "선택 삭제", self.delete_selected, bg="#fdecec", fg="#c92a2a",
                size=9, padx=9, pady=4).pack(side="left")
        _button(brow, "기본 10종목 복원", self.reset_watch, bg="#f2f5fb", fg="#4a566b",
                size=9, padx=9, pady=4).pack(side="right")

        # ── 오른쪽: 차트 + 지표 + 뉴스
        right.grid_rowconfigure(0, weight=1)
        right.grid_columnconfigure(0, weight=1)
        chart = _card(right)
        chart.grid(row=0, column=0, sticky="nsew")
        ch = tk.Frame(chart, bg=C_CARD)
        ch.pack(fill="x", padx=14, pady=(10, 2))
        self.c_name = tk.Label(ch, text="종목을 선택하세요", bg=C_CARD, fg=C_TEXT,
                               font=(FONT, 15, "bold"))
        self.c_name.pack(side="left")
        self.c_meta = tk.Label(ch, text="", bg=C_CARD, fg=C_DIM, font=(FONT, 9))
        self.c_meta.pack(side="left", padx=(8, 0), pady=(5, 0))
        self.c_badge = tk.Label(ch, text="", bg=C_CARD, fg="#ffffff", font=(FONT, 9, "bold"),
                                padx=8, pady=3)
        self.c_badge.pack(side="left", padx=(10, 0), pady=(4, 0))

        tfr = tk.Frame(ch, bg=C_CARD)
        tfr.pack(side="right")
        self.tf_btns = {}
        for key in ("1d", "1wk", "5m", "15m", "60m"):
            b = _button(tfr, TF_SPEC[key]["label"], lambda k=key: self.set_tf(k),
                        bg="#f2f5fb", fg="#4a566b", size=8, padx=8, pady=4)
            b.pack(side="left", padx=(3, 0))
            self.tf_btns[key] = b

        prow = tk.Frame(chart, bg=C_CARD)
        prow.pack(fill="x", padx=14, pady=(0, 2))
        self.c_price = tk.Label(prow, text="", bg=C_CARD, fg=C_TEXT, font=(FONT, 17, "bold"))
        self.c_price.pack(side="left")
        self.c_chg = tk.Label(prow, text="", bg=C_CARD, fg=C_DIM, font=(FONT, 10, "bold"))
        self.c_chg.pack(side="left", padx=(8, 0), pady=(4, 0))
        self.c_reason = tk.Label(prow, text="", bg=C_CARD, fg=C_DIM, font=(FONT, 9))
        self.c_reason.pack(side="left", padx=(12, 0), pady=(4, 0))

        brow2 = tk.Frame(chart, bg=C_CARD)
        brow2.pack(fill="x", padx=14, pady=(4, 4))
        self.pbadge = {}
        for key in PERIOD_ORDER:
            lb = tk.Label(brow2, text="%s -" % PERIOD_SPEC[key]["label"], bg="#f2f5fb",
                          fg=C_DIM, font=(FONT, 8, "bold"), padx=8, pady=2, cursor="hand2")
            lb.pack(side="left", padx=(0, 5))
            lb.bind("<Button-1>", lambda _e, k=key: self.set_period(k))
            self.pbadge[key] = lb
        tk.Label(brow2, text="배지를 누르면 그 기간 차트로 바뀝니다", bg=C_CARD, fg=C_DIM,
                 font=(FONT, 8)).pack(side="left", padx=(6, 0))

        self.canvas = tk.Canvas(chart, bg="#ffffff", highlightthickness=0, height=240, bd=0)
        self.canvas.pack(fill="both", expand=True, padx=10, pady=(0, 2))
        self.canvas.bind("<Configure>", self._on_canvas_resize)

        kf = tk.Frame(chart, bg="#f8fafd", highlightbackground=C_LINE, highlightthickness=1)
        kf.pack(fill="x", padx=10, pady=(2, 10))
        self.kpis = {}
        for i, (key, label) in enumerate((("rsi", "RSI(14)"), ("ma5", "MA5"), ("ma20", "MA20"),
                                          ("macd", "MACD"), ("bb", "볼린저"), ("vol", "거래량"),
                                          ("w52", "52주"))):
            kf.grid_columnconfigure(i, weight=1, uniform="kpi")
            cell = tk.Frame(kf, bg="#f8fafd")
            cell.grid(row=0, column=i, sticky="nsew", padx=4, pady=5)
            tk.Label(cell, text=label, bg="#f8fafd", fg=C_DIM,
                     font=(FONT, 8, "bold")).pack(anchor="w")
            v = tk.Label(cell, text="-", bg="#f8fafd", fg=C_TEXT, font=(FONT, 10, "bold"))
            v.pack(anchor="w")
            self.kpis[key] = v

        bottom = tk.Frame(right, bg=C_BG)
        bottom.grid(row=1, column=0, sticky="ew", pady=(10, 0))
        bottom.grid_columnconfigure(0, weight=3, uniform="btm")
        bottom.grid_columnconfigure(1, weight=2, uniform="btm")
        news = _card(bottom)
        news.grid(row=0, column=0, sticky="nsew", padx=(0, 8))
        nh = tk.Frame(news, bg=C_CARD)
        nh.pack(fill="x", padx=12, pady=(9, 2))
        tk.Label(nh, text="왜 움직였나? 최신 뉴스", bg=C_CARD, fg=C_TEXT,
                 font=(FONT, 10, "bold")).pack(side="left")
        self.news_src = tk.Label(nh, text="", bg=C_CARD, fg=C_DIM, font=(FONT, 8))
        self.news_src.pack(side="left", padx=(8, 0))
        _button(nh, "다시", self.reload_news, bg="#f2f5fb", fg="#4a566b", size=8,
                padx=7, pady=1).pack(side="right")
        self.news_scroll = ScrollFrame(news, bg=C_CARD, height=118)
        self.news_scroll.pack(fill="x", padx=8, pady=(0, 6))
        self._show_news_placeholder("종목을 고르면 최신 뉴스가 나옵니다.")

        # ── 매매 타이밍 (요일·시간대)
        timing = _card(bottom)
        timing.grid(row=0, column=1, sticky="nsew")
        th = tk.Frame(timing, bg=C_CARD)
        th.pack(fill="x", padx=12, pady=(9, 2))
        tk.Label(th, text="매매 타이밍", bg=C_CARD, fg=C_TEXT,
                 font=(FONT, 10, "bold")).pack(side="left")
        self.timing_src = tk.Label(th, text="요일 · 시간대", bg=C_CARD, fg=C_DIM,
                                   font=(FONT, 8))
        self.timing_src.pack(side="left", padx=(8, 0))
        self.timing_days = tk.Frame(timing, bg=C_CARD)
        self.timing_days.pack(fill="x", padx=10, pady=(3, 0))
        self.timing_lines = tk.Frame(timing, bg=C_CARD)
        self.timing_lines.pack(fill="x", padx=12, pady=(5, 0))
        self.timing_tip = tk.Label(timing, text="", bg=C_CARD, fg=C_DIM, font=(FONT, 8),
                                   justify="left", anchor="nw", wraplength=340)
        self.timing_tip.pack(fill="both", expand=True, padx=12, pady=(4, 8))
        self._show_timing_placeholder("종목을 고르면 요일·시간대 통계가 나옵니다.")

    # ════════════════════════════════════════════════ 오늘의 상승종목 화면
    def _build_rise_page(self):
        top = _card(self.rise_page)
        top.pack(fill="x")
        bar = tk.Frame(top, bg=C_CARD)
        bar.pack(fill="x", padx=12, pady=10)
        tk.Label(bar, text="오늘의 상승종목", bg=C_CARD, fg=C_TEXT,
                 font=(FONT, 11, "bold")).pack(side="left")
        tk.Label(bar, text="국내는 네이버 금융 상승률 상위 · 미국은 Yahoo 데이 게이너",
                 bg=C_CARD, fg=C_DIM, font=(FONT, 8)).pack(side="left", padx=(8, 0))
        self.rise_note = tk.Label(bar, text="", bg=C_CARD, fg=C_DIM, font=(FONT, 8))
        self.rise_note.pack(side="right", padx=(8, 0))

        self.rise_btns = {}
        seg = tk.Frame(bar, bg=C_CARD)
        seg.pack(side="right")
        for key, label in (("KOSPI", "코스피"), ("KOSDAQ", "코스닥"), ("US", "미국")):
            b = _button(seg, label, lambda k=key: self.set_rise_market(k), bg="#f2f5fb",
                        fg="#4a566b", size=9, padx=10, pady=4)
            b.pack(side="left", padx=(3, 0))
            self.rise_btns[key] = b
        _button(seg, "새로고침", self.refresh_gainers, bg="#e8eefb", fg=C_HEAD, size=9,
                padx=10, pady=4).pack(side="left", padx=(8, 0))
        self.rise_etf = tk.BooleanVar(value=True)
        tk.Checkbutton(seg, text="ETF·ETN 제외", variable=self.rise_etf,
                       command=self.refresh_gainers, bg=C_CARD, fg="#4a566b",
                       activebackground=C_CARD, selectcolor="#ffffff", bd=0,
                       highlightthickness=0, font=(FONT, 8, "bold"),
                       cursor="hand2").pack(side="left", padx=(8, 0))

        listcard = _card(self.rise_page)
        listcard.pack(fill="both", expand=True, pady=(10, 0))
        hdr = tk.Frame(listcard, bg="#f7f9fd")
        hdr.pack(fill="x", padx=12, pady=(10, 0))
        self._rise_grid(hdr)
        for col, text, anchor in ((0, "순위", "center"), (1, "종목", "w"), (2, "현재가", "e"),
                                  (3, "등락률", "e"), (4, "거래량", "e"), (5, "", "e")):
            tk.Label(hdr, text=text, bg="#f7f9fd", fg=C_DIM, font=(FONT, 9, "bold"),
                     anchor=anchor).grid(row=0, column=col, sticky="ew", padx=4, pady=5)
        tk.Frame(listcard, bg=C_LINE, height=1).pack(fill="x", padx=12)
        self.rise_scroll = ScrollFrame(listcard, bg=C_CARD, height=420)
        self.rise_scroll.pack(fill="both", expand=True, padx=10, pady=(4, 10))
        self._paint_rise_btns()
        self._show_rise_placeholder("상승종목을 불러오는 중…")

    def _rise_grid(self, f):
        f.grid_columnconfigure(0, minsize=42)
        f.grid_columnconfigure(1, weight=1, minsize=190)
        f.grid_columnconfigure(2, minsize=110)
        f.grid_columnconfigure(3, minsize=90)
        f.grid_columnconfigure(4, minsize=100)
        f.grid_columnconfigure(5, minsize=168)

    def _paint_rise_btns(self):
        for k, b in self.rise_btns.items():
            on = (k == self.rise_market)
            b.configure(bg=("#dfe8fb" if on else "#f2f5fb"),
                        fg=("#173a7a" if on else "#4a566b"))

    def _show_rise_placeholder(self, text):
        self.rise_scroll.clear()
        self.rise_scroll.add_label(text, fg=C_DIM, font=(FONT, 9))

    def set_rise_market(self, key):
        self.rise_market = key
        self._paint_rise_btns()
        self._render_gainers()

    def refresh_gainers(self):
        if self.rise_loading:
            return
        self.rise_loading = True
        self.rise_note.configure(text="불러오는 중…")
        # 체크 = "ETF·ETN 제외" 이므로, 체크되어 있으면 include_etf=False
        inc = (not bool(self.rise_etf.get())) if hasattr(self, "rise_etf") else False

        def work():
            try:
                d = gainers_payload(inc)
            except Exception as e:
                d = {"KOSPI": [], "KOSDAQ": [], "US": [], "error": str(e)}
            self.q.put(("gainers", d))
        threading.Thread(target=work, daemon=True).start()

    def _apply_gainers(self, d):
        self.rise_loading = False
        self.rise_data = {"KOSPI": d.get("KOSPI") or [], "KOSDAQ": d.get("KOSDAQ") or [],
                          "US": d.get("US") or []}
        n = {k: len(v) for k, v in self.rise_data.items()}
        if d.get("error"):
            self.rise_note.configure(text="불러오기 실패 · 잠시 뒤 다시")
        else:
            self.rise_note.configure(text="코스피 %d · 코스닥 %d · 미국 %d · %s 기준" % (
                n["KOSPI"], n["KOSDAQ"], n["US"], datetime.now(KST).strftime("%H:%M")))
        self._render_gainers()

    def _render_gainers(self):
        self.rise_scroll.clear()
        rows = self.rise_data.get(self.rise_market) or []
        label = {"KOSPI": "코스피", "KOSDAQ": "코스닥", "US": "미국"}.get(self.rise_market, "")
        if not rows:
            self._show_rise_placeholder("%s 상승종목이 없습니다. [새로고침]을 눌러 주세요." % label)
            return
        for i, g in enumerate(rows, 1):
            rf = tk.Frame(self.rise_scroll.inner, bg=C_CARD)
            rf.pack(fill="x")
            self._rise_grid(rf)
            rank = tk.Label(rf, text=str(i), bg=C_CARD, fg=C_DIM, font=(FONT, 10, "bold"))
            rank.grid(row=0, column=0, padx=4, pady=6, sticky="n")
            nbox = tk.Frame(rf, bg=C_CARD)
            nbox.grid(row=0, column=1, sticky="w", padx=4, pady=5)
            nm = tk.Label(nbox, text=g.get("name") or g["symbol"], bg=C_CARD, fg=C_TEXT,
                          font=(FONT, 10, "bold"), anchor="w")
            nm.pack(anchor="w")
            tk.Label(nbox, text="%s · %s" % (g["symbol"], g.get("market", "")), bg=C_CARD,
                     fg=C_DIM, font=(FONT, 8), anchor="w").pack(anchor="w")
            usd = (g.get("currency") == "USD")
            price = tk.Label(rf, text=("%s%s" % ("$" if usd else "",
                                                 fmt_num(g.get("price"), 2 if usd else 0))),
                             bg=C_CARD, fg=C_TEXT, font=(FONT, 10, "bold"))
            price.grid(row=0, column=2, sticky="e", padx=4)
            pc = g.get("change_pct")
            pct = tk.Label(rf, text=fmt_pct(pc), bg=C_CARD,
                           fg=(C_UP if (pc or 0) > 0 else (C_DOWN if (pc or 0) < 0 else C_DIM)),
                           font=(FONT, 10, "bold"))
            pct.grid(row=0, column=3, sticky="e", padx=4)
            vol = tk.Label(rf, text=fmt_vol(g.get("volume")), bg=C_CARD, fg=C_DIM,
                           font=(FONT, 9))
            vol.grid(row=0, column=4, sticky="e", padx=4)
            btns = tk.Frame(rf, bg=C_CARD)
            btns.grid(row=0, column=5, sticky="e", padx=4)
            _button(btns, "차트·뉴스", lambda gg=g: self.open_gainer(gg), bg="#eef2fb",
                    fg=C_HEAD, size=8, padx=8, pady=3).pack(side="left", padx=(0, 4))
            _button(btns, "+ 관심", lambda gg=g: self._add_watch(gg), bg="#fff0f0",
                    fg="#c92a2a", size=8, padx=8, pady=3).pack(side="left")
            for w in (rf, rank, nbox, nm, price, pct, vol):
                try:
                    w.configure(cursor="hand2")
                    w.bind("<Button-1>", lambda _e, gg=g: self.open_gainer(gg))
                except Exception:
                    pass
            tk.Frame(self.rise_scroll.inner, bg="#f1f4f9", height=1).pack(fill="x")
        self.rise_scroll._on_inner()

    def open_gainer(self, g):
        """상승종목 → 신호 스캔 탭에서 차트·뉴스 바로 보기."""
        self.gainer_info[g["symbol"]] = dict(g)
        self.switch_tab("scan")
        self._select_symbol(g["symbol"])
        self._set_status("%s(%s) · 상승률 %s · 차트/뉴스를 불러옵니다" % (
            g.get("name"), g["symbol"], fmt_pct(g.get("change_pct"))))

    # ════════════════════════════════════════════════ 포트폴리오 화면
    def _build_port_page(self):
        tot = tk.Frame(self.port_page, bg=C_BG)
        tot.pack(fill="x")
        self.ptot = {}
        for i, (key, label) in enumerate((("value", "총 평가금액"), ("cost", "총 매입금액"),
                                          ("pl", "평가손익"), ("pct", "수익률"),
                                          ("day", "오늘 손익"), ("fx", "달러/원"))):
            tot.grid_columnconfigure(i, weight=1, uniform="ptot")
            card = _card(tot)
            card.grid(row=0, column=i, sticky="nsew", padx=(0 if i == 0 else 8, 0))
            tk.Label(card, text=label, bg=C_CARD, fg=C_DIM,
                     font=(FONT, 9, "bold")).pack(anchor="w", padx=12, pady=(9, 0))
            v = tk.Label(card, text="-", bg=C_CARD, fg=C_TEXT, font=(FONT, 15, "bold"))
            v.pack(anchor="w", padx=12, pady=(0, 9))
            self.ptot[key] = v

        form = _card(self.port_page)
        form.pack(fill="x", pady=(10, 0))
        fr = tk.Frame(form, bg=C_CARD)
        fr.pack(fill="x", padx=12, pady=11)
        tk.Label(fr, text="종목", bg=C_CARD, fg=C_DIM, font=(FONT, 9, "bold")).pack(side="left")
        self.p_name = tk.Entry(fr, font=(FONT, 10), width=22, bd=1, relief="solid",
                               highlightthickness=0, bg="#fbfcff", fg=C_TEXT,
                               insertbackground=C_TEXT)
        self.p_name.pack(side="left", padx=(6, 14), ipady=4)
        self.p_name.bind("<Return>", lambda _e: self.do_search_port())
        tk.Label(fr, text="매수가", bg=C_CARD, fg=C_DIM, font=(FONT, 9, "bold")).pack(side="left")
        self.p_avg = tk.Entry(fr, font=(FONT, 10), width=12, bd=1, relief="solid",
                              highlightthickness=0, bg="#fbfcff", fg=C_TEXT,
                              insertbackground=C_TEXT)
        self.p_avg.pack(side="left", padx=(6, 14), ipady=4)
        tk.Label(fr, text="수량", bg=C_CARD, fg=C_DIM, font=(FONT, 9, "bold")).pack(side="left")
        self.p_qty = tk.Entry(fr, font=(FONT, 10), width=10, bd=1, relief="solid",
                              highlightthickness=0, bg="#fbfcff", fg=C_TEXT,
                              insertbackground=C_TEXT)
        self.p_qty.pack(side="left", padx=(6, 14), ipady=4)
        _button(fr, "검색", self.do_search_port, bg="#f2f5fb", fg="#4a566b", size=9,
                padx=9, pady=5).pack(side="left")
        _button(fr, "추가 / 수정", self.save_holding, bg=C_HEAD, fg="#ffffff", size=10,
                padx=12, pady=5, hover="#22304a").pack(side="left", padx=(6, 0))
        _button(fr, "선택 삭제", self.delete_holding, bg="#fdecec", fg="#c92a2a", size=9,
                padx=9, pady=5).pack(side="left", padx=(6, 0))
        _button(fr, "새로고침", self.refresh_portfolio, bg="#f2f5fb", fg="#4a566b",
                size=9, padx=9, pady=5).pack(side="right")
        tk.Label(form, text="종목을 고르지 않고 이름만 넣어도 가장 맞는 종목으로 찾아 드립니다. "
                            "매수가·수량은 숫자만 (예: 58000 / 30).",
                 bg=C_CARD, fg=C_DIM, font=(FONT, 8)).pack(anchor="w", padx=14, pady=(0, 9))

        tcard = _card(self.port_page)
        tcard.pack(fill="both", expand=True, pady=(10, 0))
        tf = tk.Frame(tcard, bg=C_CARD)
        tf.pack(fill="both", expand=True, padx=10, pady=10)
        cols = ("name", "mkt", "qty", "avg", "price", "value", "pl", "pct", "weight")
        self.ptree = ttk.Treeview(tf, columns=cols, show="headings", selectmode="browse")
        for c, t, w, a in (("name", "종목", 170, "w"), ("mkt", "시장", 70, "e"),
                           ("qty", "수량", 62, "e"), ("avg", "매수가", 92, "e"),
                           ("price", "현재가", 94, "e"), ("value", "평가금액", 110, "e"),
                           ("pl", "평가손익", 110, "e"), ("pct", "수익률", 78, "e"),
                           ("weight", "비중", 66, "e")):
            self.ptree.heading(c, text=t, anchor=a)
            self.ptree.column(c, width=w, anchor=a, stretch=(c == "name"))
        vsb = ttk.Scrollbar(tf, orient="vertical", command=self.ptree.yview)
        self.ptree.configure(yscrollcommand=vsb.set)
        self.ptree.pack(side="left", fill="both", expand=True)
        vsb.pack(side="right", fill="y")
        self.ptree.tag_configure("profit", foreground=C_UP)
        self.ptree.tag_configure("loss", foreground=C_DOWN)
        self.ptree.bind("<<TreeviewSelect>>", self._on_port_select)
        tk.Label(tcard, text="평가금액·손익은 원화 환산(달러/원 적용) · 비중은 평가금액 기준",
                 bg=C_CARD, fg=C_DIM, font=(FONT, 8)).pack(anchor="w", padx=12, pady=(0, 8))

    # ════════════════════════════════════════════════ 공통 동작
    def _set_status(self, text):
        try:
            self.status_lbl.configure(text=text)
        except Exception:
            pass

    def _poll(self):
        try:
            while True:
                msg = self.q.get_nowait()
                try:
                    self._handle(msg)
                except Exception as e:
                    self._set_status("처리 오류: %s" % e)
        except queue.Empty:
            pass
        self.root.after(120, self._poll)

    def _handle(self, msg):
        kind = msg[0]
        if kind == "indices":
            self._apply_indices(msg[1])
        elif kind == "scan":
            self._apply_scan(msg[1])
        elif kind == "chart":
            _, tok, sym, tf, payload = msg
            if tok == self.chart_token and sym == self.selected:
                self._apply_chart(payload)
        elif kind == "news":
            _, tok, sym, data = msg
            if tok == self.news_token and sym == self.selected:
                self._apply_news(data)
        elif kind == "badges":
            self._apply_badges(msg[1], msg[2])
        elif kind == "timing":
            self._apply_timing(msg[1], msg[2])
        elif kind == "gainers":
            self._apply_gainers(msg[1])
        elif kind == "portfolio":
            self._apply_portfolio(msg[1])
        elif kind == "search_add":
            self._show_search_dialog(msg[1], msg[2], "add")
        elif kind == "search_port":
            self._show_search_dialog(msg[1], msg[2], "port")
        elif kind == "save_resolved":
            it = msg[1]
            self._fill_port(it)
            self._save_holding_sel({"symbol": it["symbol"], "name": it.get("name"),
                                    "market": it.get("market"), "currency": it.get("currency")})
        elif kind == "update_check":
            self._on_update_check(msg[1])
        elif kind == "update_done":
            self._on_update_done(msg[1], msg[2], msg[3] if len(msg) > 3 else "")
        elif kind == "status":
            self._set_status(msg[1])
        elif kind == "toast":
            self._set_status(msg[1])

    # ── 지수
    def refresh_all(self):
        self._set_status("지수·종목 신호를 불러오는 중…")
        threading.Thread(target=lambda: self.q.put(("indices", indices_payload())),
                         daemon=True).start()
        self.refresh_scan()

    def _apply_indices(self, items):
        for it in (items or []):
            pair = self.idx.get(it["symbol"])
            if not pair:
                continue
            val, chg = pair
            dec = 2
            val.configure(text=fmt_num(it["value"], dec))
            p = it.get("change_pct")
            chg.configure(text=fmt_pct(p), fg=(C_UP if (p or 0) > 0 else (C_DOWN if (p or 0) < 0 else C_DIM)))
        if not items:
            self._set_status("지수를 불러오지 못했습니다 (인터넷 연결 확인)")

    # ── 스캔
    def refresh_scan(self):
        if self.scanning:
            return
        self.scanning = True
        watch = self.store.watch()
        period = self.period
        self._set_status("%s 기준 신호 스캔 중… (%d종목)" % (PERIOD_SPEC[period]["label"], len(watch)))

        def work():
            try:
                self.q.put(("scan", scan_watch(watch, period)))
            finally:
                self.scanning = False
        threading.Thread(target=work, daemon=True).start()

    def _apply_scan(self, payload):
        items = payload.get("items") or []
        self.scan = {x["symbol"]: x for x in items}
        self.watch_count.configure(text="%d종목" % len(self.store.watch()))
        if payload.get("errors"):
            self._set_status("일부 종목 시세 실패 (%d) · 나머지는 정상" % len(payload["errors"]))
        else:
            self._set_status("%s 신호 갱신 %s · 매수 %d · 익절 %d · 매도 %d" % (
                PERIOD_SPEC.get(payload.get("period") or self.period, PERIOD_SPEC["mid"])["label"],
                datetime.now(KST).strftime("%H:%M:%S"),
                sum(1 for x in items if x["signal"] == "buy"),
                sum(1 for x in items if x["signal"] == "tp"),
                sum(1 for x in items if x["signal"] == "sell")))
        self._render_filters()
        self._render_tree()
        if self.selected not in self.scan and self.selected not in self.gainer_info:
            self.selected = items[0]["symbol"] if items else None
        if self.selected:
            self._select_symbol(self.selected, keep_tree=True)

    def _render_filters(self):
        counts = {"all": len(self.scan), "buy": 0, "tp": 0, "sell": 0, "hold": 0}
        for x in self.scan.values():
            counts[x.get("signal")] = counts.get(x.get("signal"), 0) + 1
        labels = {"all": "전체", "buy": "매수신호", "tp": "익절권",
                  "sell": "매도·이탈", "hold": "관망"}
        for k, b in self.filter_btns.items():
            on = (self.filter == k)
            b.configure(text="%s %d" % (labels[k], counts.get(k, 0)),
                        bg=(SIG_COLOR.get(k, C_HEAD) if on else "#f2f5fb"),
                        fg=("#ffffff" if on else "#4a566b"))
        for k, b in self.mkt_btns.items():
            on = (self.mkt == k)
            b.configure(bg=("#dfe8fb" if on else "#f7f9fd"),
                        fg=("#173a7a" if on else "#6b7789"))

    def _visible_items(self):
        out = []
        for sym, x in self.scan.items():
            if self.filter != "all" and x.get("signal") != self.filter:
                continue
            is_kr = x.get("market") in ("KOSPI", "KOSDAQ")
            if self.mkt == "KR" and not is_kr:
                continue
            if self.mkt == "US" and is_kr:
                continue
            out.append(x)
        out.sort(key=lambda x: (SIG_ORDER.get(x.get("signal"), 9), -(x.get("change_pct") or 0)))
        return out

    def _render_tree(self):
        keep = self.selected
        self.tree.delete(*self.tree.get_children())
        for x in self._visible_items():
            cur = x.get("currency")
            price = fmt_num(x.get("price"), 2 if cur == "USD" else 0)
            if cur == "USD":
                price = "$" + price
            self.tree.insert("", "end", iid=x["symbol"],
                             values=(x["name"], price, fmt_pct(x.get("change_pct")),
                                     SIG_TEXT.get(x.get("signal"), x.get("signal"))),
                             tags=(x.get("signal"),))
        if keep and self.tree.exists(keep):
            self.tree.selection_set(keep)
            self.tree.see(keep)

    def set_filter(self, key):
        self.filter = key
        self._render_filters()
        self._render_tree()

    def set_market(self, key):
        self.mkt = "all" if (self.mkt == key and key != "all") else key
        self._render_filters()
        self._render_tree()

    def _on_tree_select(self, _e=None):
        sel = self.tree.selection()
        if sel:
            self._select_symbol(sel[0], keep_tree=True)

    def _info(self, symbol):
        return self.scan.get(symbol) or self.gainer_info.get(symbol) or {}

    def _select_symbol(self, symbol, keep_tree=False):
        if not symbol:
            return
        changed = (symbol != self.selected)
        self.selected = symbol
        info = self._info(symbol)
        self.c_name.configure(text=info.get("name", symbol))
        self.c_meta.configure(text="%s · %s" % (symbol, info.get("market", "")))
        sig = info.get("signal")
        if sig:
            self.c_badge.configure(text=SIG_TEXT.get(sig, sig), bg=SIG_COLOR.get(sig, C_DIM))
        cur = info.get("currency")
        price = info.get("price")
        self.c_price.configure(text=("%s%s" % ("$" if cur == "USD" else "", fmt_num(price, 2 if cur == "USD" else 0))) if price else "")
        p = info.get("change_pct")
        self.c_chg.configure(text=fmt_pct(p), fg=(C_UP if (p or 0) > 0 else (C_DOWN if (p or 0) < 0 else C_DIM)))
        reasons = info.get("reasons") or []
        self.c_reason.configure(text=(" · ".join(reasons[:2]) if reasons else ""))
        if keep_tree and self.tree.exists(symbol):
            if self.tree.selection() != (symbol,):
                self.tree.selection_set(symbol)
                self.tree.see(symbol)
        if changed or self.chart_data is None or self.chart_data.get("symbol") != symbol:
            self.load_chart(symbol)
            self.reload_news(symbol)
            self.load_period_badges(symbol)
            self.load_timing(symbol)

    def load_chart(self, symbol=None, tf=None):
        symbol = symbol or self.selected
        if not symbol:
            return
        tf = tf or self.tf
        self.chart_token += 1
        tok = self.chart_token
        self._set_status("차트 불러오는 중… %s %s" % (symbol, TF_SPEC[tf]["label"]))
        per = self.period
        threading.Thread(target=lambda: self.q.put(
            ("chart", tok, symbol, tf, chart_payload(symbol, tf, per))), daemon=True).start()

    def _apply_chart(self, p):
        if not p:
            self._set_status("차트 데이터를 불러오지 못했습니다")
            self.canvas.delete("all")
            self.canvas.create_text(max(60, self.canvas.winfo_width() // 2),
                                    max(40, self.canvas.winfo_height() // 2),
                                    text="차트 데이터를 불러오지 못했습니다",
                                    fill=C_DIM, font=(FONT, 11))
            return
        self.chart_data = p
        info = self._info(p["symbol"])
        sig = p.get("signal")
        self.c_badge.configure(text=SIG_TEXT.get(sig, sig or ""), bg=SIG_COLOR.get(sig, C_DIM))
        reasons = p.get("reasons") or []
        self.c_reason.configure(text=" · ".join(reasons[:2]))
        if p.get("change_pct") is not None:
            pc = p["change_pct"]
            self.c_chg.configure(text=fmt_pct(pc), fg=(C_UP if pc > 0 else (C_DOWN if pc < 0 else C_DIM)))
        self._apply_kpis(p)
        self._draw_chart(p)
        self._set_status("%s %s 차트 · 봉 %d개" % (info.get("name", p["symbol"]),
                                                 TF_SPEC[p["tf"]]["label"], len(p["candles"])))

    def _apply_kpis(self, p):
        def s(v, d=2):
            return fmt_num(v, d) if v is not None else "-"
        cur = (self._info(p["symbol"]) or {}).get("currency")
        d = 2 if cur == "USD" else 0
        self.kpis["rsi"].configure(text=s(p.get("rsi"), 1))
        self.kpis["ma5"].configure(text=s(p.get("ma5_now"), d))
        self.kpis["ma20"].configure(text=s(p.get("ma20_now"), d))
        self.kpis["macd"].configure(text=s(p.get("macd"), 2))
        up, lo = p.get("bb_upper_now"), p.get("bb_lower_now")
        self.kpis["bb"].configure(text=("%s / %s" % (s(up, d), s(lo, d))) if (up and lo) else "-")
        vm = p.get("vol_mult")
        self.kpis["vol"].configure(text=("%.1f배" % vm) if vm else "-")
        hi, low = p.get("high52"), p.get("low52")
        self.kpis["w52"].configure(text=("%s / %s" % (s(hi, d), s(low, d))) if (hi and low) else "-")

    def _paint_period(self):
        for k, b in self.period_btns.items():
            on = (k == self.period)
            b.configure(bg=(PERIOD_SPEC[k]["color"] if on else "#f2f5fb"),
                        fg=("#ffffff" if on else "#4a566b"))
        self.period_desc.configure(text=PERIOD_SPEC[self.period]["hint"])

    def set_period(self, key):
        if key not in PERIOD_SPEC:
            return
        changed = (key != self.period)
        self.period = key
        self.store.set_setting("period", key)
        self._paint_period()
        self.set_tf(PERIOD_SPEC[key]["tf"])     # 차트도 그 기간에 맞춤
        if changed or not self.scan:
            self.refresh_scan()
        self._set_status("%s 기준으로 신호를 다시 계산합니다" % PERIOD_SPEC[key]["label"])

    def load_period_badges(self, symbol=None):
        symbol = symbol or self.selected
        if not symbol:
            return
        threading.Thread(target=lambda: self.q.put(
            ("badges", symbol, period_badges(symbol))), daemon=True).start()

    def _apply_badges(self, symbol, data):
        if symbol != self.selected:
            return
        for k, lb in self.pbadge.items():
            it = (data or {}).get(k) or {}
            sig = it.get("signal") or "hold"
            if k == "long":
                word = {"buy": "상승추세", "tp": "과열권", "sell": "하락추세",
                        "hold": "중립"}.get(sig, sig)
            else:
                word = SIG_KO.get(sig, sig)
            lb.configure(text="%s %s" % (PERIOD_SPEC[k]["label"], word),
                         bg=SIG_COLOR.get(sig, "#f2f5fb"),
                         fg=("#ffffff" if sig else C_DIM))
            if it.get("reasons"):
                lb.configure(text="%s %s" % (PERIOD_SPEC[k]["label"], word))

    def set_tf(self, tf):
        self.tf = tf
        self.store.set_setting("tf", tf)
        for k, b in self.tf_btns.items():
            on = (k == tf)
            b.configure(bg=("#dfe8fb" if on else "#f2f5fb"),
                        fg=("#173a7a" if on else "#4a566b"))
        self.load_chart()

    # ── 뉴스
    def reload_news(self, symbol=None):
        symbol = symbol or self.selected
        if not symbol:
            return
        self.news_token += 1
        tok = self.news_token
        name = self._info(symbol).get("name") or ""
        self._show_news_placeholder("뉴스를 불러오는 중…")

        def work():
            try:
                data = stock_news(symbol, name)
            except Exception:
                data = {"items": []}
            self.q.put(("news", tok, symbol, data))
        threading.Thread(target=work, daemon=True).start()

    def _show_news_placeholder(self, text):
        self.news_scroll.clear()
        self.news_scroll.add_label(text, fg=C_DIM, font=(FONT, 9))

    def _apply_news(self, data):
        items = (data or {}).get("items") or []
        self.news_src.configure(text=(data or {}).get("source", ""))
        self.news_scroll.clear()
        if not items:
            self.news_scroll.add_label("최신 뉴스를 찾지 못했습니다.", fg=C_DIM, font=(FONT, 9))
            return
        for i, it in enumerate(items[:8]):
            rowf = tk.Frame(self.news_scroll.inner, bg=C_CARD)
            rowf.pack(fill="x", padx=2)
            title = tk.Label(rowf, text="· " + it["title"], bg=C_CARD, fg=C_TEXT,
                             font=(FONT, 9, "bold"), justify="left", anchor="w")
            title.pack(fill="x", padx=2, pady=(4, 0))
            meta = tk.Label(rowf, text="%s  %s" % (it.get("source") or "", it.get("time") or ""),
                            bg=C_CARD, fg=C_DIM, font=(FONT, 8), anchor="w")
            meta.pack(fill="x", padx=12, pady=(0, 3))
            self.news_scroll._labels.extend([title])
            link = it.get("link") or ("https://www.google.com/search?q=" +
                                      urllib.parse.quote(it["title"]))
            for w in (rowf, title, meta):
                w.configure(cursor="hand2")
                w.bind("<Button-1>", lambda _e, u=link: self._open_url(u))
            tk.Frame(rowf, bg="#f1f4f9", height=1).pack(fill="x", pady=(2, 0))
        self.news_scroll._on_inner()

    def _show_timing_placeholder(self, text):
        for w in self.timing_days.winfo_children():
            w.destroy()
        for w in self.timing_lines.winfo_children():
            w.destroy()
        self.timing_tip.configure(text=text)

    def load_timing(self, symbol=None):
        symbol = symbol or self.selected
        if not symbol:
            return
        self._show_timing_placeholder("요일·시간대 통계를 계산하는 중…")

        def work():
            try:
                d = timing_stats(symbol)
            except Exception:
                d = {"ok": False}
            self.q.put(("timing", symbol, d))
        threading.Thread(target=work, daemon=True).start()

    def _apply_timing(self, symbol, d):
        if symbol != self.selected:
            return
        for w in self.timing_days.winfo_children():
            w.destroy()
        for w in self.timing_lines.winfo_children():
            w.destroy()
        if not d or not d.get("ok"):
            self.timing_tip.configure(text="타이밍 통계를 낼 만큼 데이터가 충분하지 않습니다.")
            return
        self.timing_src.configure(text="최근 6개월 일봉 · 60분봉")
        for day in d.get("weekday") or []:
            hi = day.get("best")
            lo = day.get("worst")
            bgc = "#eaf7ef" if hi else ("#fdeeee" if lo else "#f7f9fd")
            cell = tk.Frame(self.timing_days, bg=bgc,
                            highlightbackground=("#128a4b" if hi else ("#e6a6a6" if lo else C_LINE)),
                            highlightthickness=1)
            cell.pack(side="left", expand=True, fill="both", padx=2)
            tk.Label(cell, text=day["label"], bg=bgc, fg=(C_TEXT if (hi or lo) else C_DIM),
                     font=(FONT, 8, "bold")).pack(pady=(2, 0))
            tk.Label(cell, text="%d%%" % round(day["win"]), bg=bgc,
                     fg=(C_UP if day["win"] >= 50 else C_DOWN),
                     font=(FONT, 9, "bold")).pack()
            tk.Label(cell, text="%+.2f%%" % day["avg"], bg=bgc,
                     fg=(C_UP if day["avg"] > 0 else C_DOWN),
                     font=(FONT, 7)).pack(pady=(0, 2))

        def hline(title, hours, color):
            row = tk.Frame(self.timing_lines, bg=C_CARD)
            row.pack(fill="x", pady=1)
            tk.Label(row, text=title, bg=C_CARD, fg=C_DIM, font=(FONT, 8, "bold"),
                     width=7, anchor="w").pack(side="left")
            txt = " · ".join("%s %d%%" % (h["label"], round(h["win"])) for h in hours[:3])
            tk.Label(row, text=txt or "-", bg=C_CARD, fg=color, font=(FONT, 8, "bold"),
                     anchor="w").pack(side="left")
        hline("유망 시간", d.get("best_hours") or [], C_UP)
        hline("주의 시간", d.get("weak_hours") or [], C_DOWN)
        head = ""
        if d.get("best_day"):
            head = "추천: %s요일 강세 · %s요일 약세\n" % (d["best_day"], d.get("worst_day"))
        try:
            w = self.timing_tip.winfo_width()
            self.timing_tip.configure(wraplength=(w - 10) if w > 120 else 330)
        except Exception:
            pass
        self.timing_tip.configure(text=head + "  ".join(d.get("tips") or []))

    def _open_url(self, url):
        try:
            webbrowser.open(url)
            self._set_status("브라우저로 열었습니다")
        except Exception as e:
            self._set_status("브라우저를 열지 못했습니다: %s" % e)

    # ── 관심종목 추가/삭제
    def do_search_add(self):
        q = self.search_entry.get().strip()
        if not q:
            self._set_status("종목 이름이나 티커를 입력해 주세요")
            return
        self._set_status("'%s' 검색 중…" % q)
        self.search_entry.delete(0, "end")

        def work():
            try:
                res = search_symbols(q)
            except Exception:
                res = []
            self.q.put(("search_add", q, res))
        threading.Thread(target=work, daemon=True).start()

    def _add_watch(self, item):
        ok, msg = self.store.add_watch(item)
        self._set_status(msg)
        if ok:
            self.refresh_scan()

    def delete_selected(self):
        if not self.selected:
            return
        name = (self.scan.get(self.selected) or {}).get("name") or self.selected
        self.store.remove_watch(self.selected)
        self.scan.pop(self.selected, None)
        self.selected = None
        self._render_tree()
        self._render_filters()
        self.watch_count.configure(text="%d종목" % len(self.store.watch()))
        self._set_status("%s 삭제 · 남은 %d종목" % (name, len(self.store.watch())))
        if self.scan:
            first = self._visible_items()[0]["symbol"] if self._visible_items() else list(self.scan)[0]
            self._select_symbol(first)
        else:
            self.chart_data = None
            self.canvas.delete("all")
            self.c_name.configure(text="관심종목이 없습니다")
            self.c_price.configure(text="")
            self.c_chg.configure(text="")
            self.c_badge.configure(text="", bg=C_CARD)
            self._show_news_placeholder("종목을 추가하면 뉴스가 나옵니다.")
            self._show_timing_placeholder("종목을 추가하면 타이밍 통계가 나옵니다.")

    def reset_watch(self):
        self.store.reset_watch()
        self.scan = {}
        self.selected = None
        self._set_status("기본 10종목으로 복원했습니다")
        self.refresh_scan()

    # ── 종목 검색 결과 창
    def _show_search_dialog(self, q, results, mode):
        if not results:
            self._set_status("'%s' 검색 결과가 없습니다. 티커(예: NVDA)로 다시 시도해 보세요." % q)
            return
        top = results[0]
        if (len(results) == 1 or top.get("name") == q
                or top["symbol"].split(".")[0].upper() == q.upper()):
            if mode == "add":
                self._add_watch(top)
            else:
                self._fill_port(top)
            return

        dlg = tk.Toplevel(self.root)
        dlg.title("종목 검색 결과")
        dlg.configure(bg=C_CARD)
        dlg.transient(self.root)
        dlg.geometry("460x380+%d+%d" % (self.root.winfo_rootx() + 260, self.root.winfo_rooty() + 180))
        tk.Label(dlg, text="'%s' 검색 결과 — 종목을 고르세요" % q, bg=C_CARD, fg=C_TEXT,
                 font=(FONT, 11, "bold")).pack(anchor="w", padx=14, pady=(12, 6))
        box = tk.Frame(dlg, bg=C_CARD)
        box.pack(fill="both", expand=True, padx=12)
        lb = tk.Listbox(box, font=(FONT, 10), bd=1, relief="solid", highlightthickness=0,
                        activestyle="none", selectbackground="#dfe8fb", selectforeground=C_TEXT)
        sb = tk.Scrollbar(box, orient="vertical", command=lb.yview)
        lb.configure(yscrollcommand=sb.set)
        lb.pack(side="left", fill="both", expand=True)
        sb.pack(side="right", fill="y")
        for it in results:
            lb.insert("end", "%s   %s · %s" % (it["name"], it["symbol"], it.get("market", "")))
        lb.selection_set(0)

        def choose(_e=None):
            sel = lb.curselection()
            if not sel:
                return
            it = results[sel[0]]
            if mode == "add":
                self._add_watch(it)
            else:
                self._fill_port(it)
            dlg.destroy()

        lb.bind("<Double-Button-1>", choose)
        lb.bind("<Return>", choose)
        btns = tk.Frame(dlg, bg=C_CARD)
        btns.pack(fill="x", padx=12, pady=10)
        _button(btns, "추가", choose, bg=C_HEAD, fg="#ffffff", size=10,
                padx=16, pady=6, hover="#22304a").pack(side="right")
        _button(btns, "취소", dlg.destroy, bg="#f2f5fb", fg="#4a566b", size=10,
                padx=12, pady=6).pack(side="right", padx=(0, 6))

    # ════════════════════════════════════════════════ 포트폴리오 동작
    def refresh_portfolio(self):
        self._set_status("포트폴리오 시세를 불러오는 중…")

        def work():
            try:
                self.q.put(("portfolio", portfolio_payload(self.store)))
            except Exception as e:
                self.q.put(("status", "포트폴리오 오류: %s" % e))
        threading.Thread(target=work, daemon=True).start()

    def _apply_portfolio(self, d):
        self.port_data = d
        t = d.get("totals") or {}
        cur = lambda v: ("-" if v is None else
                         ("%s원" % fmt_num(v, 0)))
        self.ptot["value"].configure(text=cur(t.get("value_krw")))
        self.ptot["cost"].configure(text=cur(t.get("cost_krw")))
        pl, pp = t.get("pl_krw"), t.get("pl_pct")
        self.ptot["pl"].configure(text=cur(pl), fg=(C_UP if (pl or 0) > 0 else (C_DOWN if (pl or 0) < 0 else C_TEXT)))
        self.ptot["pct"].configure(text=fmt_pct(pp), fg=(C_UP if (pp or 0) > 0 else (C_DOWN if (pp or 0) < 0 else C_TEXT)))
        dp = t.get("day_pl_krw")
        self.ptot["day"].configure(text=cur(dp), fg=(C_UP if (dp or 0) > 0 else (C_DOWN if (dp or 0) < 0 else C_TEXT)))
        rate = (d.get("fx") or {}).get("rate")
        self.ptot["fx"].configure(text=("%s원" % fmt_num(rate, 2)) if rate else "-")

        keep = self.p_symbol
        self.ptree.delete(*self.ptree.get_children())
        for h in d.get("holdings") or []:
            dcur = h.get("currency") == "USD"
            tag = "profit" if (h.get("pl_krw") or 0) > 0 else ("loss" if (h.get("pl_krw") or 0) < 0 else "")
            self.ptree.insert("", "end", iid=h["symbol"], tags=(tag,) if tag else (),
                              values=(h["name"], h.get("market") or h.get("currency", ""),
                                      fmt_num(h.get("qty"), 0),
                                      fmt_num(h.get("avg"), 2 if dcur else 0),
                                      ("$" + fmt_num(h.get("price"), 2)) if (dcur and h.get("price")) else fmt_num(h.get("price"), 0),
                                      fmt_num(h.get("value_krw"), 0) + "원" if h.get("value_krw") else "-",
                                      (format(h["pl_krw"], "+,.0f") + "원" if h.get("pl_krw") is not None else "-"),
                                      fmt_pct(h.get("pl_pct")),
                                      ("%.1f%%" % h["weight"]) if h.get("weight") is not None else "-"))
        if keep and self.ptree.exists(keep):
            self.ptree.selection_set(keep)
        elif self.ptree.get_children():
            first = self.ptree.get_children()[0]
            self.ptree.selection_set(first)
            self._fill_port_from_row(first)
        self._set_status("포트폴리오 %d종목 · 총 %s원" % (len(d.get("holdings") or []),
                                                     fmt_num(t.get("value_krw"), 0)))

    def _on_port_select(self, _e=None):
        sel = self.ptree.selection()
        if sel:
            self._fill_port_from_row(sel[0])

    def _fill_port_from_row(self, symbol):
        h = next((x for x in (self.store.holdings() if not self.port_data else
                              self.port_data.get("holdings") or []) if x["symbol"] == symbol), None)
        if not h:
            return
        self.p_symbol = symbol
        self.p_name.delete(0, "end")
        self.p_name.insert(0, h.get("name") or symbol)
        self.p_avg.delete(0, "end")
        self.p_avg.insert(0, ("%g" % h["avg"]))
        self.p_qty.delete(0, "end")
        self.p_qty.insert(0, ("%g" % h["qty"]))
        self._port_sel = {"symbol": symbol, "name": h.get("name"),
                          "market": h.get("market"), "currency": h.get("currency")}

    def do_search_port(self):
        q = self.p_name.get().strip()
        if not q:
            self._set_status("종목 이름을 입력해 주세요")
            return
        self._set_status("'%s' 검색 중…" % q)

        def work():
            try:
                res = search_symbols(q)
            except Exception:
                res = []
            self.q.put(("search_port", q, res))
        threading.Thread(target=work, daemon=True).start()

    def _fill_port(self, item):
        self._port_sel = dict(item)
        self.p_symbol = item["symbol"]
        self.p_name.delete(0, "end")
        self.p_name.insert(0, item.get("name") or item["symbol"])
        self._set_status("%s(%s) 선택 · 매수가와 수량을 넣고 [추가/수정]" %
                         (item.get("name"), item["symbol"]))
        self.p_avg.focus_set()

    def save_holding(self):
        name_text = self.p_name.get().strip()
        sel = getattr(self, "_port_sel", None) or {}
        if not name_text:
            self._set_status("종목 이름을 입력해 주세요")
            return
        if not (sel.get("symbol") and (sel.get("name") or "") == name_text):
            # 이름만 넣은 경우 → 검색해서 가장 맞는 종목으로 저장
            self._set_status("'%s' 종목을 확인하는 중…" % name_text)

            def work(q=name_text):
                try:
                    res = search_symbols(q)
                except Exception:
                    res = []
                if not res:
                    self.q.put(("status", "'%s' 종목을 찾지 못했습니다. 티커로 넣어 보세요." % q))
                    return
                self.q.put(("save_resolved", res[0]))
            threading.Thread(target=work, daemon=True).start()
            return
        self._save_holding_sel(sel)

    def _save_holding_sel(self, sel):
        ok, msg = self.store.upsert_holding(sel["symbol"], sel.get("name"),
                                            sel.get("market"), sel.get("currency"),
                                            self.p_qty.get().strip(), self.p_avg.get().strip())
        self._set_status(msg)
        if ok:
            self.refresh_portfolio()

    def _fill_port(self, item):
        self._port_sel = dict(item)
        self.p_symbol = item["symbol"]
        self.p_name.delete(0, "end")
        self.p_name.insert(0, item.get("name") or item["symbol"])
        self._set_status("%s(%s) 선택 · 매수가와 수량을 넣고 [추가/수정]" %
                         (item.get("name"), item["symbol"]))
        self.p_avg.focus_set()

    def delete_holding(self):
        symbol = self.p_symbol or (self.ptree.selection()[0] if self.ptree.selection() else None)
        if not symbol:
            self._set_status("삭제할 종목을 선택해 주세요")
            return
        self.store.remove_holding(symbol)
        self._set_status("포트폴리오에서 삭제했습니다")
        self.p_symbol = None
        self.p_name.delete(0, "end")
        self.p_avg.delete(0, "end")
        self.p_qty.delete(0, "end")
        self.refresh_portfolio()

    # ════════════════════════════════════════════════ 웹서버
    def toggle_web(self):
        if self.web and self.web.running:
            self.web.stop()
            self.webbar.pack_forget()
            self.web_btn.configure(text="◎ IP 웹서버 켜기", bg="#2b3a55", fg="#dbe6f8")
            self._set_status("웹서버를 껐습니다")
            return
        self.web = self.web or WebServer(self.store, self.web_port, self.web_host)
        try:
            port = self.web.start()
        except Exception as e:
            self._set_status("웹서버를 켜지 못했습니다: %s" % e)
            try:
                messagebox.showerror("웹서버 오류",
                                     "웹서버를 켜지 못했습니다.\n\n%s\n\n"
                                     "다른 프로그램이 포트를 쓰고 있다면 --port 로 다른 번호를 주세요." % e)
            except Exception:
                pass
            return
        urls = self.web.urls()
        self.web_text.configure(
            text="웹서버 켜짐 (포트 %d) — 이 PC: %s   ·   같은 와이파이: %s\n"
                 "     휴대폰·다른 PC 브라우저에서 위 주소를 열면 스캔·차트·뉴스·포트폴리오를 그대로 볼 수 있습니다."
                 % (port, urls["local"], urls["lan"]))
        self.webbar.pack(fill="x", padx=14, pady=(0, 6), before=self.tabbar)
        self.web_btn.configure(text="◎ IP 웹서버 끄기", bg="#1f6b45", fg="#e7fff1")
        self._set_status("웹서버 켜짐 · %s" % urls["lan"])
        print("[웹서버] 이 PC: %s" % urls["local"])
        print("[웹서버] 같은 와이파이: %s" % urls["lan"])

    def _web_url(self):
        if self.web and self.web.running:
            return self.web.urls()["local"]
        return "http://localhost:%d" % self.web_port

    def copy_web_url(self):
        url = self._web_url()
        try:
            self.root.clipboard_clear()
            self.root.clipboard_append(url)
            self.root.update()
            self._set_status("주소를 복사했습니다: %s" % url)
        except Exception as e:
            self._set_status("복사 실패: %s" % e)

    def open_web_url(self):
        self._open_url(self._web_url())

    # ════════════════════════════════════════════════ 자동 갱신
    def toggle_auto(self):
        on = not self.auto_var_on
        self.auto_var_on = on
        self.store.set_setting("auto_refresh", on)
        self.auto_btn.configure(text=("자동 60초 ●" if on else "자동 60초 ○"),
                                bg=("#1f6b45" if on else "#2b3a55"),
                                fg=("#e7fff1" if on else "#9fb0cc"))
        self._set_status("자동 갱신 %s" % ("켜짐 (60초)" if on else "꺼짐"))

    auto_var_on = True

    def _auto_tick(self):
        try:
            if self.auto_var_on:
                if self.tab == "port":
                    self.refresh_portfolio()
                elif self.tab == "rise":
                    self.refresh_gainers()
                else:
                    self.refresh_all()
        except Exception:
            pass
        self.root.after(60000, self._auto_tick)

    # ════════════════════════════════════════════════ 차트 그리기
    def _on_canvas_resize(self, _e=None):
        if self.chart_data:
            self._draw_chart(self.chart_data)

    def _draw_chart(self, p):
        cv = self.canvas
        cv.delete("all")
        W, H = cv.winfo_width(), cv.winfo_height()
        if W < 60 or H < 60:
            return
        cs = p.get("candles") or []
        if not cs:
            cv.create_text(W // 2, H // 2, text="차트 데이터가 없습니다", fill=C_DIM, font=(FONT, 11))
            return
        padL, padR, padT, padB = 8, 64, 28, 20
        vol_h = int((H - padT - padB) * 0.20)
        price_h = H - padT - padB - vol_h - 10
        plot_w = W - padL - padR
        n = min(len(cs), max(20, int(plot_w / 7.5)))
        s0 = len(cs) - n
        bars = cs[s0:]
        def sl(arr):
            return (arr or [])[s0:s0 + len(bars)]
        ma5, ma20 = sl(p.get("ma5")), sl(p.get("ma20"))
        bu, bl = sl(p.get("bb_upper")), sl(p.get("bb_lower"))
        hi = max(b[2] for b in bars)
        lo = min(b[3] for b in bars)
        for v in list(bu) + list(bl):
            if v is not None:
                hi = max(hi, v)
                lo = min(lo, v)
        padv = (hi - lo) * 0.06 or 1.0
        hi += padv
        lo -= padv
        price_h = max(60, price_h)

        def Y(v):
            return padT + (hi - v) / (hi - lo) * price_h

        step = plot_w / n
        bw = max(1.6, step * 0.62)

        def X(i):
            return padL + step * i + step / 2

        # 가로 그리드 + 가격 눈금
        for g in range(5):
            v = lo + (hi - lo) * g / 4
            y = Y(v)
            cv.create_line(padL, y, W - padR, y, fill="#eef1f7")
            cv.create_text(W - padR + 6, y, text=fmt_num(v, 0 if hi > 1000 else 2),
                           fill="#8a94a6", font=(FONT, 8), anchor="w")

        # 볼린저 밴드
        pts = [(X(i), Y(v)) for i, v in enumerate(bu) if v is not None]
        pts += [(X(i), Y(v)) for i, v in reversed(list(enumerate(bl))) if v is not None]
        if len(pts) > 3:
            cv.create_polygon([c for xy in pts for c in xy], fill="#dbe3f0",
                              outline="", stipple="gray50")
        for arr in (bu, bl):
            seg = [(X(i), Y(v)) for i, v in enumerate(arr) if v is not None]
            if len(seg) > 1:
                cv.create_line([c for xy in seg for c in xy], fill="#b9c4d8", dash=(3, 3))

        # 거래량
        vmax = max([b[5] for b in bars] + [1])
        vbase = padT + price_h + 10 + vol_h
        for i, b in enumerate(bars):
            up = b[4] >= b[1]
            hh = max(1, (b[5] or 0) / vmax * vol_h)
            cv.create_rectangle(X(i) - bw / 2, vbase - hh, X(i) + bw / 2, vbase,
                                fill=("#f2b8b8" if up else "#b8cdf2"), outline="")

        # 캔들
        for i, b in enumerate(bars):
            up = b[4] >= b[1]
            color = C_UP if up else C_DOWN
            x = X(i)
            cv.create_line(x, Y(b[2]), x, Y(b[3]), fill=color)
            y1, y2 = Y(max(b[1], b[4])), Y(min(b[1], b[4]))
            cv.create_rectangle(x - bw / 2, y1, x + bw / 2, max(y1 + 1, y2),
                                fill=color, outline=color)

        # 이평선
        for arr, color, wd in ((ma5, C_MA5, 1.4), (ma20, C_MA20, 1.6)):
            seg = [(X(i), Y(v)) for i, v in enumerate(arr) if v is not None]
            if len(seg) > 1:
                cv.create_line([c for xy in seg for c in xy], fill=color, width=wd)

        # 타점 화살표
        for m in (p.get("marks") or []):
            i = m["i"] - s0
            if i < 0 or i >= n:
                continue
            x = X(i)
            if m["kind"] == "buy":
                y = min(padT + price_h + 2, Y(m["y"]) + 11)
                cv.create_text(x, y, text="▲", fill=C_UP, font=(FONT, 9, "bold"))
            elif m["kind"] == "tp":
                y = max(padT + 2, Y(m["y"]) - 12)
                cv.create_text(x, y, text="▼", fill="#128a4b", font=(FONT, 9, "bold"))
            else:
                y = max(padT + 2, Y(m["y"]) - 12)
                cv.create_text(x, y, text="▼", fill=C_DOWN, font=(FONT, 9, "bold"))

        # 현재가 선
        price = p.get("price")
        if price:
            y = Y(price)
            if padT <= y <= padT + price_h:
                cv.create_line(padL, y, W - padR, y, fill="#b7c2d6", dash=(4, 3))
                cv.create_rectangle(W - padR + 2, y - 8, W - 2, y + 8, fill="#1b2434", outline="")
                cv.create_text(W - padR + 5, y, text=fmt_num(price, 0 if price > 1000 else 2),
                               fill="#ffffff", font=(FONT, 8, "bold"), anchor="w")

        # 범례
        cv.create_text(padL + 4, 6, text="━ MA5", fill=C_MA5, font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 56, 6, text="━ MA20", fill=C_MA20, font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 122, 6, text="▨ 볼린저", fill="#8a94a6", font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 186, 6, text="▲ 매수", fill=C_UP, font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 238, 6, text="▼ 매도", fill=C_DOWN, font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 290, 6, text="▼ 익절", fill="#128a4b", font=(FONT, 8, "bold"), anchor="w")

        # 시간축
        tf = p.get("tf", "1d")
        for k in range(5):
            i = int(round((n - 1) * k / 4))
            if i < 0 or i >= len(bars):
                continue
            try:
                d = datetime.fromtimestamp(bars[i][0], KST)
            except Exception:
                continue
            label = (d.strftime("%m.%d") if tf in ("1d", "1wk")
                     else d.strftime("%m.%d %H:%M"))
            x = min(W - padR - 22, max(padL + 22, X(i)))
            cv.create_text(x, H - 9, text=label, fill="#8a94a6", font=(FONT, 8))

    # ════════════════════════════════════════════════ 기타
    def show_help(self):
        dlg = tk.Toplevel(self.root)
        dlg.title("사용법 · 주식 신호기 PC")
        dlg.configure(bg=C_CARD)
        dlg.geometry("620x520+%d+%d" % (self.root.winfo_rootx() + 200, self.root.winfo_rooty() + 120))
        txt = (
            "주식 신호기 · PC용 사용법\n\n"
            "1) 실행 — 이 파일 하나만 더블클릭. 설치·API 키·IP 등록이 필요 없습니다.\n"
            "   공개 시세(Yahoo)와 공개 뉴스(네이버·구글·Yahoo)만 씁니다.\n\n"
            "2) 신호 — 5/20 이평선, RSI(14), 볼린저밴드(20,2), MACD(12,26,9),\n"
            "   거래량 배수로 매수 / 익절권 / 매도·이탈 / 관망을 판정합니다.\n"
            "   참고용 신호이며 투자 판단과 책임은 본인에게 있습니다.\n\n"
            "3) 차트 — 종목을 누르면 캔들·거래량·이평선·볼린저·타점이 나옵니다.\n"
            "   일봉/주봉/5분/15분/60분으로 바꿔 볼 수 있습니다.\n\n"
            "3-1) 투자 기간 — 위의 [단기][중기][장기]를 누르면 그 기간 기준으로 신호를\n"
            "   다시 계산합니다. 단기=60분봉(5/20선·거래량·볼린저 반등),\n"
            "   중기=일봉 20·60선 배열·크로스+MACD, 장기=주봉 20·60주선+52주 위치.\n"
            "   차트 위 배지(단기/중기/장기)를 눌러도 그 기간 차트로 바뀝니다.\n\n"
            "3-2) ▲ 오늘의 상승종목 — 코스피·코스닥 상승률 상위와 미국 데이 게이너를\n"
            "   모아 보여 줍니다. [차트·뉴스]로 바로 보고 [+ 관심]으로 담을 수 있습니다.\n"
            "   (ETF·ETN은 기본 제외)\n\n"
            "3-3) 매매 타이밍 — 종목별로 요일별 승률·평균 등락과 시간대별 강세 시간을\n"
            "   계산해 '강한 요일 / 약한 요일 / 유망 시간대'를 보여 줍니다.\n\n"
            "4) 뉴스 — '왜 움직였나?' 목록의 제목을 누르면 브라우저로 열립니다.\n\n"
            "5) 포트폴리오 — 종목·매수가·수량을 넣으면 평가금액·손익·수익률·비중을\n"
            "   자동 계산합니다. 달러 종목은 달러/원 환율로 원화 환산합니다.\n\n"
            "6) IP 웹서버 — [IP 웹서버 켜기]를 누르면 이 PC가 작은 웹사이트가 됩니다.\n"
            "   화면에 뜨는 주소(예: http://192.168.0.12:8585)를 같은 와이파이의\n"
            "   휴대폰·태블릿·다른 PC 브라우저에 넣으면 똑같이 쓸 수 있습니다.\n"
            "   끄기는 같은 버튼을 다시 누르면 됩니다.\n"
            "   · 명령줄: python 주식_신호기.py --web  (창과 함께 켜기)\n"
            "              python 주식_신호기.py --web --port 9000\n"
            "              python 주식_신호기.py --web-only  (창 없이 서버만)\n\n"
            "7) 저장 — 관심종목·포트폴리오는 이 파일과 같은 폴더의\n"
            "   '주식_신호기_저장.json' 에 자동 저장됩니다.\n"
            "   (폴더에 쓸 수 없으면 사용자 홈의 .stock_signal_pc.json)\n\n"
            "8) 자동 업데이트 — 켤 때마다 새 버전이 있는지 조용히 확인합니다.\n"
            "   새 버전이 있으면 상단에 [🔄 새 버전 업데이트] 배너가 뜨고,\n"
            "   [자동 업데이트]가 켜져 있으면 알아서 받아 설치한 뒤 다시 시작합니다.\n"
            "   [⟳ 업데이트]를 누르면 지금 바로 확인합니다.\n"
            "   (인터넷이 없으면 조용히 넘어갑니다. 설정은 폴더의 백업 파일에 남습니다)"
        )
        tk.Label(dlg, text=txt, bg=C_CARD, fg=C_TEXT, font=(FONT, 10), justify="left",
                 anchor="nw", wraplength=570).pack(fill="both", expand=True, padx=18, pady=16)
        _button(dlg, "닫기", dlg.destroy, bg=C_HEAD, fg="#ffffff", size=10,
                padx=18, pady=6, hover="#22304a").pack(pady=(0, 14))

    def on_close(self):
        try:
            if self.web and self.web.running:
                self.web.stop()
        except Exception:
            pass
        try:
            self.root.destroy()
        except Exception:
            pass


def main(argv=None):
    ap = argparse.ArgumentParser(
        description="주식 신호기 · PC용 (API키·IP등록 없이 바로 실행)")
    ap.add_argument("--web", action="store_true", help="실행과 함께 IP 웹서버를 켭니다")
    ap.add_argument("--web-only", action="store_true", help="창 없이 웹서버만 실행")
    ap.add_argument("--port", type=int, default=8585, help="웹서버 포트 (기본 8585)")
    ap.add_argument("--host", default="0.0.0.0", help="웹서버 바인딩 주소 (기본 0.0.0.0)")
    ap.add_argument("--check-update", action="store_true",
                    help="콘솔에서 새 버전만 확인하고 끝냅니다 (창 없이)")
    args, _unknown = ap.parse_known_args(argv)

    if args.check_update:
        info = check_update()
        print(json.dumps(info, ensure_ascii=False, indent=2))
        return 0 if info.get("ok") else 1

    store = Store()

    if args.web_only:
        srv = WebServer(store, args.port, args.host)
        try:
            srv.start()
        except Exception as e:
            print("웹서버를 켜지 못했습니다:", e)
            return 1
        u = srv.urls()
        print("=" * 60)
        print(" 주식 신호기 웹서버가 켜졌습니다 (API키 필요 없음)")
        print("  이 PC      : %s" % u["local"])
        print("  같은 와이파이: %s" % u["lan"])
        print("  끄기: Ctrl+C")
        print("=" * 60)
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
        srv.stop()
        return 0

    # Windows: 고해상도 화면에서 글씨 선명하게
    try:
        if sys.platform == "win32":
            import ctypes
            try:
                ctypes.windll.shcore.SetProcessDpiAwareness(1)
            except Exception:
                ctypes.windll.user32.SetProcessDPIAware()
    except Exception:
        pass

    try:
        if tk is None:
            raise RuntimeError("tkinter 없음")
        root = tk.Tk()
    except Exception as e:
        print("창을 열 수 없어 웹서버 모드로 실행합니다: %s" % e)
        argv2 = ["--web-only", "--port", str(args.port)]
        return main(argv2)

    app = StockSignalApp(root, store, port=args.port, start_web=args.web, host=args.host)
    root.mainloop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
