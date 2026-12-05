#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
업비트 자동매매 · PC용 (단일 파일 · 설치 없음)
==============================================

  ▶ 실행 방법
     1) 이 파일 하나만 바탕화면에 두고 더블클릭 (또는 python 업비트_자동매매.py)
     2) pip install 필요 없음 · 파이썬 기본 모듈만 씁니다
     3) 기본값은 **모의매매**입니다. 실제 돈이 나가지 않습니다.

  ▶ 되는 일
     · 신호 겹침 점수 0~4 : 기본 매수신호(VWMA 5/20 + 거래량 + RSI)
         + 볼린저밴드(20,2) 하단 반등 + MACD(12,26,9) 골든크로스
         + 양봉 수급 급증(20봉 평균 3배↑) → 강력(3/4) · 유망(2/4) · 주의(1/4)
     · 실시간 캔들 차트 : 캔들 + 거래량(20봉 평균선) + MA5/20 + 볼린저밴드
         + ▲매수 / ▼익절 / ▼매도 화살표와 하이라이트 띠, LIVE 2초 자동 갱신
         좌우 드래그·◀▶ 버튼으로 과거 봉 이동, 마우스휠·[+][−] 확대/축소,
         [최신] 복귀, 크로스헤어로 그 봉의 사유(RSI·거래량·볼린저·MACD) 확인
     · 단기(1분·5분·15분) / 중기(60분·4시간) / 장기(일봉) 전환,
         단기·중기·장기 판정 배지
     · 매매 타이밍 : 최근 업비트 일봉·60분봉 실데이터로 요일별 승률,
         KST 시간대별 강세 시간 계산
     · 관심 종목 직접 추가, 감시 범위(상위 18/40·내 종목만·전체 마켓)
     · 모의매매 / 실전매매(업비트 Open API 주문) · 익절·손절·데드크로스 청산
     · [◎ IP 웹서버 켜기] → 같은 와이파이의 휴대폰·다른 PC 브라우저에서
         스캔·차트·보유현황 확인  (예: http://192.168.0.12:8586)

  ▶ 명령줄 옵션
     python 업비트_자동매매.py              # 프로그램 창
     python 업비트_자동매매.py --web        # 창 + 웹서버 자동 켜기
     python 업비트_자동매매.py --web --port 9000
     python 업비트_자동매매.py --web-only   # 창 없이 웹서버만 (서버용)

  ▶ 새 버전 (자동 업데이트)
     실행하면 GitHub(uhu7186-alt/dohu-signals)의 version.json 을 3초만 조용히 확인하고,
     새 버전이 있으면 상단 [🔄 새 버전 업데이트] 버튼이 켜집니다.
     · 지금 받기 : 버튼 → [지금 업데이트] → 기존 파일을 .bak 으로 남기고 교체 → 다시 시작
     · 자동       : 설정에서 '시작할 때 자동 업데이트'를 켜면 바로 받아 둡니다
     · 확인만     : python 업비트_자동매매.py --check-update

  ▶ 저장 위치 (실행 파일과 같은 폴더, 쓸 수 없으면 사용자 홈의 .upbit_auto)
     keys.json     : [API 키]로 저장한 업비트 키 (남에게 보내지 마세요)
     settings.json : 관심 종목 · 설정 자동 저장
     state.json    : 보유 현황 · 거래 기록 자동 저장

  ▶ 실전매매를 하려면
     업비트 > Open API 관리 에서 자산조회·주문조회·주문하기 권한의 키를 만들고
     이 PC의 공인 IP를 허용 IP로 등록해야 합니다. 키는 [🔑 API 키]에서 넣습니다.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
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
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid
import webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

APP_NAME = "업비트 자동매매"
APP_VERSION = "2.0.0"
API_BASE = "https://api.upbit.com"
KST = timezone(timedelta(hours=9))
UTC = timezone.utc
UA = "upbit-auto-pc/2.0"


def now_kst() -> datetime:
    return datetime.now(KST)


# ────────────────────────────────────────────────────────────
# 저장 위치
# ────────────────────────────────────────────────────────────
HERE = os.path.dirname(os.path.abspath(__file__))


def _pick_data_dir() -> str:
    """프로그램 폴더에 쓸 수 있으면 거기, 아니면 사용자 홈의 .upbit_auto."""
    if os.access(HERE, os.W_OK):
        return HERE
    home = os.path.join(os.path.expanduser("~"), ".upbit_auto")
    try:
        os.makedirs(home, exist_ok=True)
        return home
    except Exception:
        return os.path.expanduser("~")


_ENV_DIR = os.environ.get("UBAT_DATA_DIR", "").strip()
if _ENV_DIR:
    try:
        os.makedirs(_ENV_DIR, exist_ok=True)
    except Exception:
        pass
DATA_DIR = _ENV_DIR or _pick_data_dir()
KEYS_PATH = os.path.join(DATA_DIR, "keys.json")
SETTINGS_PATH = os.path.join(DATA_DIR, "settings.json")
STATE_PATH = os.path.join(DATA_DIR, "state.json")

# ────────────────────────────────────────────────────────────
# 기본 상수
# ────────────────────────────────────────────────────────────
MAX_POSITIONS = 3              # 동시에 보유할 최대 종목 수
MIN_ORDER_KRW = 5000           # 업비트 원화마켓 최소 주문금액
FEE_PCT = 0.05                 # 편도 수수료(%)
DRY_START_KRW = 1_000_000      # 모의매매 시작 잔고
DAILY_MAX_LOSS_KRW = 50_000    # 하루 실현손실 한도(도달 시 신규 매수 중단)
TOP_N = 18

# 전략 조건 (기존 봇·미니앱과 동일)
RSI_BUY_MIN = 35.0
RSI_BUY_MAX = 60.0
VOLUME_MULT = 1.5
RSI_SELL = 75.0
RSI_BUY_MAX_SHORT = 65.0       # 1·5분봉 매수 RSI 상한
RSI_TP_SHORT = 70.0            # 1·5분봉 익절(과열) 기준
SURGE_PCT = {1: 1.5, 5: 2.0, 15: 3.0, 30: 4.0, 60: 4.0, 240: 6.0}

# 추가 신호(보조 지표)
BB_PERIOD = 20
BB_K = 2.0
BB_NEAR_PCT = 25.0
MACD_FAST, MACD_SLOW, MACD_SIGNAL = 12, 26, 9
VOL_SURGE_MULT = 3.0           # 직전 20봉 평균 거래량 대비 3배 이상
VOL_SURGE_LOOKBACK = 20

STABLECOINS = {
    "KRW-USDT", "KRW-USDC", "KRW-USDS", "KRW-DAI", "KRW-TUSD", "KRW-BUSD",
    "KRW-PYUSD", "KRW-USDE", "KRW-FDUSD", "KRW-XUSD", "KRW-USD1", "KRW-RLUSD",
}

# ────────────────────────────────────────────────────────────
# 신호 · 등급 · 색
# ────────────────────────────────────────────────────────────
SIGNAL_LABELS = {"buy": "매수", "take_profit": "익절", "sell": "매도", "hold": "관망",
                 "stop_loss": "손절"}
SIGNAL_COLORS = {"buy": "#e03131", "take_profit": "#128a4b", "sell": "#1c6fd6",
                 "hold": "#8a94a6", "stop_loss": "#c2740a"}
SIGNAL_RANK = {"buy": 0, "take_profit": 1, "sell": 2, "hold": 3, "stop_loss": 1}

# 겹침 점수 등급 (0~4)
GRADE_LABELS = {
    "strong": "강력",
    "good": "유망",
    "watch": "주의",
    "none": "-",
}
GRADE_COLORS = {"strong": "#e03131", "good": "#e8590c", "watch": "#8a94a6", "none": "#b8c1d1"}
SCORE_COND_LABELS = {
    "buy": "기본 매수신호",
    "bb": "볼린저 반등",
    "macd": "MACD 골든",
    "vol": "수급 급증",
}

# 화면 색
C_BG = "#eef1f7"
C_CARD = "#ffffff"
C_HEAD = "#101a2e"
C_HEAD_SUB = "#8fa1c0"
C_LINE = "#dfe4ee"
C_TEXT = "#1b2434"
C_DIM = "#6b7789"
C_UP = "#e03131"
C_DOWN = "#1c6fd6"
C_MA5 = "#f08c00"
C_MA20 = "#7048e8"
C_BB = "#a9b7d0"
C_TP = "#128a4b"

# ────────────────────────────────────────────────────────────
# 타임프레임 (차트 · 신호)
# ────────────────────────────────────────────────────────────
TF_SPEC = {
    "1m":   {"unit": 1,    "label": "1분",   "group": "단기", "count": 130, "ttl": 10,  "sec": 60},
    "5m":   {"unit": 5,    "label": "5분",   "group": "단기", "count": 130, "ttl": 15,  "sec": 300},
    "15m":  {"unit": 15,   "label": "15분",  "group": "단기", "count": 130, "ttl": 25,  "sec": 900},
    "30m":  {"unit": 30,   "label": "30분",  "group": "단기", "count": 130, "ttl": 30,  "sec": 1800},
    "60m":  {"unit": 60,   "label": "60분",  "group": "중기", "count": 130, "ttl": 45,  "sec": 3600},
    "240m": {"unit": 240,  "label": "4시간", "group": "중기", "count": 130, "ttl": 90,  "sec": 14400},
    "1d":   {"unit": None, "label": "일봉",  "group": "장기", "count": 130, "ttl": 180, "sec": 86400},
}
TF_GROUPS = (("단기", ("1m", "5m", "15m")), ("중기", ("60m", "240m")), ("장기", ("1d",)))
TF_ORDER = ("1m", "5m", "15m", "30m", "60m", "240m", "1d")
DEFAULT_TF = "15m"

TRADE_UNITS = {"5분봉": 5, "15분봉": 15, "30분봉": 30, "1시간봉": 60, "4시간봉": 240}
UNIT_NAMES = {v: k for k, v in TRADE_UNITS.items()}
INTERVAL_LABELS = {"1분마다": 60, "3분마다": 180, "5분마다": 300, "15분마다": 900}

TARGET_TOP18 = "거래대금 상위 18개"
TARGET_TOP40 = "거래대금 상위 40개"
TARGET_WATCH = "내 추가 종목만"
TARGET_ALL = "전체 마켓"
TARGETS = [TARGET_TOP18, TARGET_TOP40, TARGET_WATCH, TARGET_ALL]
TARGET_TO_KEY = {TARGET_TOP18: "top18", TARGET_TOP40: "top40",
                 TARGET_WATCH: "watch", TARGET_ALL: "all"}
KEY_TO_TOP_N = {"top18": 18, "top40": 40}

# 백테스트(최근 7일 · 상위 18개 · 24조합)에서 고른 프리셋
PRESET_BEST = "최적 조합 (1시간봉 +4/-2)"
PRESETS = {
    PRESET_BEST: {"unit": 60, "tp": 4.0, "sl": 2.0, "dead_cross": True, "interval": "5분마다"},
    "단타 (15분봉 +3/-1.5)": {"unit": 15, "tp": 3.0, "sl": 1.5, "dead_cross": False, "interval": "1분마다"},
    "중기 (30분봉 +5/-2)": {"unit": 30, "tp": 5.0, "sl": 2.0, "dead_cross": True, "interval": "3분마다"},
    "직접 설정": None,
}

FILTERS = [("all", "전체"), ("strong", "강력·유망(2개+)"), ("buy", "매수"),
           ("tp", "익절"), ("sell", "매도"), ("watch", "관심")]


# ────────────────────────────────────────────────────────────
# 작은 도우미
# ────────────────────────────────────────────────────────────
def fmt_price(p) -> str:
    if p is None:
        return "-"
    try:
        p = float(p)
    except Exception:
        return "-"
    if p >= 1000:
        return "{:,.0f}".format(p)
    if p >= 100:
        return "{:,.1f}".format(p)
    if p >= 1:
        return "{:,.2f}".format(p)
    return "{:,.4f}".format(p)


def fmt_vol(v) -> str:
    if v is None:
        return "-"
    try:
        s = "{:.8f}".format(float(v)).rstrip("0").rstrip(".")
    except Exception:
        return "-"
    return s or "0"


def fmt_pct(v, nd: int = 2) -> str:
    if v is None:
        return "-"
    try:
        return "{:+.{nd}f}%".format(float(v), nd=nd)
    except Exception:
        return "-"


def fmt_krw(v) -> str:
    if v is None:
        return "-"
    try:
        return "{:,.0f}원".format(float(v))
    except Exception:
        return "-"


def fmt_value(v) -> str:
    """거래대금 → 억/조 단위."""
    try:
        v = float(v)
    except Exception:
        return "-"
    if v >= 1e12:
        return "{:.1f}조".format(v / 1e12)
    if v >= 1e8:
        return "{:.0f}억".format(v / 1e8)
    if v >= 1e4:
        return "{:.0f}만".format(v / 1e4)
    return "{:,.0f}".format(v)


def fmt_num(v, nd: int = 2) -> str:
    if v is None:
        return "-"
    try:
        return "{:,.{nd}f}".format(float(v), nd=nd)
    except Exception:
        return "-"


def grade_label(score: int) -> str:
    """0~4점 → '강력 (3/4)' 같은 딱지."""
    try:
        score = int(score)
    except Exception:
        score = 0
    if score >= 3:
        return "강력 ({}/4)".format(score)
    if score == 2:
        return "유망 (2/4)"
    if score == 1:
        return "주의 (1/4)"
    return "-"


def grade_key(score: int) -> str:
    try:
        score = int(score)
    except Exception:
        score = 0
    return "strong" if score >= 3 else ("good" if score == 2 else ("watch" if score == 1 else "none"))


def local_ip() -> str:
    """같은 와이파이에서 접속할 이 PC의 IP."""
    s = None
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(0.4)
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except Exception:
        pass
    finally:
        try:
            if s:
                s.close()
        except Exception:
            pass
    try:
        return socket.gethostbyname(socket.gethostname())
    except Exception:
        return "127.0.0.1"


# ────────────────────────────────────────────────────────────
# 메모리 캐시
# ────────────────────────────────────────────────────────────
_CACHE = {}
_CACHE_LOCK = threading.Lock()


def cache_get(key, ttl=None):
    with _CACHE_LOCK:
        hit = _CACHE.get(key)
    if not hit:
        return None
    ts, data = hit
    if ttl is not None and time.time() - ts > ttl:
        return None
    return data


def cache_put(key, data):
    with _CACHE_LOCK:
        _CACHE[key] = (time.time(), data)
        if len(_CACHE) > 900:                     # 너무 커지면 오래된 것부터 정리
            for k in sorted(_CACHE, key=lambda k: _CACHE[k][0])[:200]:
                _CACHE.pop(k, None)
    return data


# ────────────────────────────────────────────────────────────
# 업비트 Open API
# ────────────────────────────────────────────────────────────
class UpbitError(Exception):
    def __init__(self, code: int, body: str):
        self.code = code
        self.body = body
        msg = body
        try:
            j = json.loads(body)
            msg = "{} {}".format(j.get("error", {}).get("name", ""),
                                 j.get("error", {}).get("message", "")).strip()
        except Exception:
            pass
        super().__init__("[{}] {}".format(code, msg))


_rate_lock = threading.Lock()
_last_call = [0.0]
MIN_CALL_GAP = 0.12           # 초당 약 8회 (업비트 공개 API 한도 10회/초보다 여유)


def _http(url: str, method: str = "GET", headers: dict = None,
          data: bytes = None, timeout: int = 12, retries: int = 3):
    last_err = None
    for attempt in range(retries):
        with _rate_lock:
            gap = MIN_CALL_GAP - (time.time() - _last_call[0])
            if gap > 0:
                time.sleep(gap)
            _last_call[0] = time.time()
        try:
            req = urllib.request.Request(url, data=data, method=method,
                                         headers=headers or {"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read().decode("utf-8")
            return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", "replace")
            except Exception:
                pass
            last_err = UpbitError(e.code, body or str(e))
            if e.code in (429, 418, 500, 502, 503, 504) and attempt < retries - 1:
                time.sleep(0.8 * (attempt + 1))
                continue
            raise last_err
        except (urllib.error.URLError, socket.timeout, TimeoutError) as e:
            last_err = UpbitError(0, "네트워크 오류: {}".format(e))
            if attempt < retries - 1:
                time.sleep(0.5 * (attempt + 1))
                continue
            raise last_err
    raise last_err or UpbitError(0, "요청 실패")


class UpbitClient:
    """공개 조회는 키 없이, 주문/잔고는 JWT 인증."""

    def __init__(self, access_key: str = "", secret_key: str = ""):
        self.access = (access_key or "").strip()
        self.secret = (secret_key or "").strip()

    @property
    def has_key(self) -> bool:
        return bool(self.access and self.secret)

    def _jwt(self, query: str = None) -> str:
        payload = {"access_key": self.access, "nonce": str(uuid.uuid4())}
        if query:
            payload["query"] = query
            payload["query_hash"] = hashlib.sha512(query.encode()).hexdigest()
            payload["query_hash_alg"] = "SHA512"
        def b64(d):
            return base64.urlsafe_b64encode(d).decode().rstrip("=")
        head = b64(json.dumps({"alg": "HS256", "typ": "JWT"},
                              separators=(",", ":")).encode())
        body = b64(json.dumps(payload, separators=(",", ":")).encode())
        sig = hmac.new(self.secret.encode(), (head + "." + body).encode(),
                       hashlib.sha256).digest()
        return head + "." + body + "." + b64(sig)

    def _auth_headers(self, query: str = None) -> dict:
        return {"Authorization": "Bearer " + self._jwt(query),
                "Content-Type": "application/x-www-form-urlencoded; charset=utf-8"}

    # --- 공개 조회 ---
    def markets(self, exclude_warning: bool = True, exclude_stable: bool = True) -> list:
        key = "markets:{}:{}".format(exclude_warning, exclude_stable)
        hit = cache_get(key, 600)
        if hit:
            return hit
        data = _http(API_BASE + "/v1/market/all?isDetails=true")
        out = []
        for m in data or []:
            if not str(m.get("market", "")).startswith("KRW-"):
                continue
            ev = m.get("market_event") or {}
            if exclude_warning and ev.get("warning"):
                continue
            if exclude_stable and m["market"] in STABLECOINS:
                continue
            out.append(m)
        if out:
            cache_put(key, out)
        return out

    def tickers(self, codes) -> dict:
        codes = [c for c in dict.fromkeys(codes or []) if c]
        out = {}
        for i in range(0, len(codes), 100):
            chunk = codes[i:i + 100]
            q = urllib.parse.urlencode({"markets": ",".join(chunk)})
            for t in _http("{}/v1/ticker?{}".format(API_BASE, q)) or []:
                out[t["market"]] = t
        return out

    def candle_page(self, market: str, unit, count: int, to: str = None,
                    timeout: int = 12) -> list:
        count = max(1, min(200, int(count)))
        params = {"market": market, "count": count}
        if to:
            params["to"] = to
        if unit is None or unit == 0:               # 일봉
            url = "{}/v1/candles/days?{}".format(API_BASE, urllib.parse.urlencode(params))
        else:
            url = "{}/v1/candles/minutes/{}?{}".format(
                API_BASE, int(unit), urllib.parse.urlencode(params))
        return _http(url, timeout=timeout) or []

    # --- 인증 ---
    def accounts(self) -> list:
        if not self.has_key:
            raise UpbitError(401, "API 키가 없습니다")
        return _http(API_BASE + "/v1/accounts", headers=self._auth_headers())

    def krw_balance(self):
        for a in self.accounts():
            if a.get("currency") == "KRW":
                return float(a.get("balance") or 0), float(a.get("locked") or 0)
        return 0.0, 0.0

    def order(self, market: str, side: str, ord_type: str,
              price: str = None, volume: str = None) -> dict:
        params = {"market": market, "side": side, "ord_type": ord_type}
        if price is not None:
            params["price"] = price
        if volume is not None:
            params["volume"] = volume
        q = urllib.parse.urlencode(params)
        return _http(API_BASE + "/v1/orders", method="POST",
                     headers=self._auth_headers(q), data=q.encode("utf-8"))

    def get_order(self, order_id: str) -> dict:
        q = urllib.parse.urlencode({"uuid": order_id})
        return _http("{}/v1/order?{}".format(API_BASE, q), headers=self._auth_headers(q))

    def wait_fill(self, order_id: str, seconds: int = 15) -> dict:
        deadline = time.time() + seconds
        last = {}
        while time.time() < deadline:
            try:
                last = self.get_order(order_id)
            except UpbitError:
                time.sleep(1)
                continue
            if last.get("state") in ("done", "cancel") and float(last.get("executed_volume") or 0) > 0:
                return last
            time.sleep(1)
        return last


# ────────────────────────────────────────────────────────────
# 봉 가져오기 (실시간 마지막 봉 포함 / 완성된 봉만)
# ────────────────────────────────────────────────────────────
def fetch_candles(client: UpbitClient, market: str, tf: str = DEFAULT_TF,
                  count: int = None, live: bool = False) -> list:
    """오래된 순서로 봉 리스트.

    각 봉: {"ts": epoch초, "t": KST datetime, "open/high/low/close/volume/value": float}
    live=True  → 아직 끝나지 않은 마지막 봉까지 포함(차트용)
    live=False → 완성된 봉만(신호 계산용)
    """
    spec = TF_SPEC.get(tf) or TF_SPEC[DEFAULT_TF]
    unit = spec["unit"]
    count = int(count or spec["count"])
    ttl = 2.0 if live else spec["ttl"]
    key = "candles:{}:{}:{}:{}:{}".format(market, tf, count, bool(live), unit)
    hit = cache_get(key, ttl)
    if hit:
        return hit

    got, to = [], None
    need = count + (1 if live else 2)
    while len(got) < need:
        page = client.candle_page(market, unit, min(200, need - len(got)), to=to)
        if not page:
            break
        got.extend(page)
        nxt = page[-1].get("candle_date_time_utc")
        if not nxt or nxt == to or len(page) < 2:
            break
        to = nxt
        if len(page) < 50:
            break

    now = time.time()
    span = unit * 60 if unit else 86400
    out, seen = [], set()
    for c in got:
        try:
            start = datetime.strptime(c["candle_date_time_utc"],
                                      "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
            ts = start.timestamp()
        except Exception:
            try:
                ts = float(c.get("timestamp") or 0) / 1000.0
            except Exception:
                continue
        if not ts:
            continue
        if ts in seen:
            continue
        seen.add(ts)
        if not live and ts + span > now:          # 진행 중인 봉은 뺀다
            continue
        try:
            t = datetime.strptime(c["candle_date_time_kst"], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST)
        except Exception:
            t = datetime.fromtimestamp(ts, KST)
        out.append({
            "ts": ts, "t": t,
            "open": float(c.get("opening_price") or 0),
            "high": float(c.get("high_price") or 0),
            "low": float(c.get("low_price") or 0),
            "close": float(c.get("trade_price") or 0),
            "volume": float(c.get("candle_acc_trade_volume") or 0),
            "value": float(c.get("candle_acc_trade_price") or 0),
        })
    out.sort(key=lambda x: x["ts"])
    out = out[-need:]
    if out:
        cache_put(key, out)
    return out


def market_name_map(client: UpbitClient) -> dict:
    """KRW-BTC → 비트코인 이름표."""
    hit = cache_get("name_map", 900)
    if hit:
        return hit
    out = {}
    for m in client.markets(False, False):
        out[m["market"]] = m.get("korean_name") or m["market"]
    if out:
        cache_put("name_map", out)
    return out

# ────────────────────────────────────────────────────────────
# 지표 (파이썬 기본 모듈만)
# ────────────────────────────────────────────────────────────
def sma(values, period):
    out = [None] * len(values)
    run = 0.0
    for i, v in enumerate(values):
        run += v
        if i >= period:
            run -= values[i - period]
        if i >= period - 1:
            out[i] = run / period
    return out


def rsi(values, period: int = 14):
    out = [None] * len(values)
    if len(values) <= period:
        return out
    gains = losses = 0.0
    for i in range(1, period + 1):
        diff = values[i] - values[i - 1]
        gains += max(diff, 0.0)
        losses += max(-diff, 0.0)
    ag, al = gains / period, losses / period
    out[period] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    for i in range(period + 1, len(values)):
        diff = values[i] - values[i - 1]
        ag = (ag * (period - 1) + max(diff, 0.0)) / period
        al = (al * (period - 1) + max(-diff, 0.0)) / period
        out[i] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    return out


def vwma(candles, period):
    """거래량 가중 이동평균: (종가×거래량) 합 / 거래량 합."""
    out = [None] * len(candles)
    pv = vv = 0.0
    for i, c in enumerate(candles):
        p, v = c["close"], c["volume"] or 0.0
        pv += p * v
        vv += v
        if i >= period:
            c0 = candles[i - period]
            pv -= c0["close"] * (c0["volume"] or 0.0)
            vv -= c0["volume"] or 0.0
        if i >= period - 1 and vv > 0:
            out[i] = pv / vv
    return out


def bollinger(closes, period: int = BB_PERIOD, k: float = BB_K):
    """볼린저밴드 중심선(SMA)·상단·하단."""
    n = len(closes)
    mid = [None] * n
    up = [None] * n
    dn = [None] * n
    run = runsq = 0.0
    for i, v in enumerate(closes):
        run += v
        runsq += v * v
        if i >= period:
            old = closes[i - period]
            run -= old
            runsq -= old * old
        if i >= period - 1:
            m = run / period
            var = max(0.0, runsq / period - m * m)
            sd = math.sqrt(var)
            mid[i] = m
            up[i] = m + k * sd
            dn[i] = m - k * sd
    return mid, up, dn


def ema_series(values, period):
    out = [None] * len(values)
    if not values:
        return out
    k = 2.0 / (period + 1)
    prev = float(values[0])
    out[0] = prev
    for i in range(1, len(values)):
        prev = float(values[i]) * k + prev * (1 - k)
        out[i] = prev
    return out


def macd_lines(closes, fast: int = MACD_FAST, slow: int = MACD_SLOW,
               signal: int = MACD_SIGNAL):
    ef = ema_series(closes, fast)
    es = ema_series(closes, slow)
    line = [None if (ef[i] is None or es[i] is None) else ef[i] - es[i]
            for i in range(len(closes))]
    seeded = [0.0 if v is None else v for v in line]
    sig = ema_series(seeded, signal)
    return line, sig


class Series:
    """봉 리스트 → 지표 묶음."""

    def __init__(self, candles):
        self.candles = candles
        self.closes = [c["close"] for c in candles]
        self.volumes = [c["volume"] for c in candles]
        self.sma5 = sma(self.closes, 5)
        self.sma20 = sma(self.closes, 20)
        self.vwma5 = vwma(candles, 5)
        self.vwma20 = vwma(candles, 20)
        self.rsi14 = rsi(self.closes, 14)
        self.bb_mid, self.bb_up, self.bb_dn = bollinger(self.closes, BB_PERIOD, BB_K)
        self.macd_line, self.macd_sig = macd_lines(self.closes, MACD_FAST,
                                                   MACD_SLOW, MACD_SIGNAL)

    # --- 거래량 ---
    def volume_ratio(self, i, lookback: int = 5):
        """직전 5봉 평균 대비 현재봉 거래량 배수(기본 매수 조건)."""
        if i < lookback:
            return None
        prev = self.volumes[i - lookback:i]
        avg = sum(prev) / len(prev)
        if avg <= 0:
            return None
        return self.volumes[i] / avg

    def vol_surge_ratio(self, i, lookback: int = VOL_SURGE_LOOKBACK):
        """직전 20봉 평균 거래량 대비 배수(수급 급증 판정)."""
        if i < lookback:
            return None
        prev = self.volumes[i - lookback:i]
        avg = sum(prev) / len(prev)
        if avg <= 0:
            return None
        return self.volumes[i] / avg

    def value_surge_ratio(self, i, lookback: int = VOL_SURGE_LOOKBACK):
        if i < lookback:
            return None
        prev = [(self.candles[j]["close"] or 0.0) * (self.volumes[j] or 0.0)
                for j in range(i - lookback, i)]
        avg = sum(prev) / len(prev)
        if avg <= 0:
            return None
        cur = (self.candles[i]["close"] or 0.0) * (self.volumes[i] or 0.0)
        return cur / avg

    # --- 볼린저 ---
    def bb_pos(self, i):
        dn, up = self.bb_dn[i], self.bb_up[i]
        if dn is None or up is None or up <= dn:
            return None
        pos = (self.closes[i] - dn) / (up - dn) * 100
        return max(0.0, min(100.0, pos))

    def bb_bounce(self, i):
        """볼린저 하단을 1~2봉 안에 터치한 뒤 양봉으로 되돌아오는 반등."""
        if i < BB_PERIOD:
            return False
        dn, up = self.bb_dn[i], self.bb_up[i]
        if dn is None or up is None:
            return False
        c = self.candles[i]
        if not (c["close"] > c["open"]):            # 양봉이어야 한다
            return False
        if c["close"] < dn:                         # 하단 밴드 위로 회복
            return False
        pos = self.bb_pos(i)
        if pos is not None and pos > 55.0:
            return False
        touched = False
        for j in (i - 1, i - 2):
            if j < BB_PERIOD - 1 or self.bb_dn[j] is None:
                continue
            cj = self.candles[j]
            if cj["low"] <= self.bb_dn[j] or cj["close"] <= self.bb_dn[j]:
                touched = True
                break
        if not touched and c["low"] <= dn * 1.002:
            touched = True
        if not touched:
            touched = pos is not None and pos <= BB_NEAR_PCT
        return bool(touched)

    # --- MACD · 이평 교차 ---
    def macd_cross(self, i):
        if i < MACD_SLOW + MACD_SIGNAL - 1:
            return "none"
        a, b = self.macd_line[i - 1], self.macd_sig[i - 1]
        c, d = self.macd_line[i], self.macd_sig[i]
        if None in (a, b, c, d):
            return "none"
        if a <= b and c > d:
            return "golden"
        if a >= b and c < d:
            return "dead"
        return "none"

    def golden_cross(self, i):
        if i < 1 or None in (self.sma5[i], self.sma20[i], self.sma5[i - 1], self.sma20[i - 1]):
            return False
        return self.sma5[i - 1] <= self.sma20[i - 1] and self.sma5[i] > self.sma20[i]

    def dead_cross(self, i):
        if i < 1 or None in (self.sma5[i], self.sma20[i], self.sma5[i - 1], self.sma20[i - 1]):
            return False
        return self.sma5[i - 1] >= self.sma20[i - 1] and self.sma5[i] < self.sma20[i]

    def vwma_cross(self, i, lookback: int = 2):
        """거래량 가중 5·20선 교차: 'golden' / 'dead' / None (최근 2봉까지 훑음)."""
        for j in range(i, max(0, i - lookback), -1):
            a5, a20 = self.vwma5[j - 1], self.vwma20[j - 1]
            b5, b20 = self.vwma5[j], self.vwma20[j]
            if None in (a5, a20, b5, b20):
                continue
            if a5 <= a20 and b5 > b20:
                return "golden"
            if a5 >= a20 and b5 < b20:
                return "dead"
        return None

    def gap_pct(self, i):
        if self.sma5[i] is None or not self.sma20[i]:
            return None
        return (self.sma5[i] / self.sma20[i] - 1) * 100

    def vwma_gap_pct(self, i):
        if self.vwma5[i] is None or not self.vwma20[i]:
            return None
        return (self.vwma5[i] / self.vwma20[i] - 1) * 100

    def surge_pct(self, i, lookback: int = 5):
        if i < lookback:
            return None
        base = self.closes[i - lookback]
        if not base:
            return None
        return (self.closes[i] / base - 1) * 100

    def vol_avg(self, i, lookback: int = VOL_SURGE_LOOKBACK):
        prev = self.volumes[max(0, i - lookback):i]
        return (sum(prev) / len(prev)) if prev else None


# ────────────────────────────────────────────────────────────
# 신호 판정
# ────────────────────────────────────────────────────────────
def indicators(s: Series, i: int, unit) -> dict:
    """신호 판정에 쓰는 지표 묶음 (스캔·차트·자동매매 공용)."""
    try:
        unit = int(unit or 15)
    except Exception:
        unit = 15
    vr = s.volume_ratio(i)
    r = s.rsi14[i]
    gap = s.vwma_gap_pct(i)
    sur = s.surge_pct(i, 5)
    vc = s.vwma_cross(i)
    gc = s.golden_cross(i)
    dc = s.dead_cross(i)
    cross = vc or ("golden" if gc else ("dead" if dc else None))

    bb_b = s.bb_bounce(i)
    bb_p = s.bb_pos(i)
    mcross = s.macd_cross(i)
    vsr = s.vol_surge_ratio(i)
    vval = s.value_surge_ratio(i)
    vol_surge = bool(vsr is not None and vsr >= VOL_SURGE_MULT)
    bullish = s.candles[i]["close"] > s.candles[i]["open"]
    strong_extra = bool(bb_b or (mcross == "golden" and vol_surge))

    extra_signals, extra_detail = [], []
    if bb_b:
        extra_signals.append("볼린저 반등")
        extra_detail.append("볼린저 하단 터치 후 양봉 반등" if bb_p is None
                            else "볼린저 하단 터치 후 양봉 반등 (밴드 위치 {:.0f}%)".format(bb_p))
    if mcross == "golden":
        extra_signals.append("MACD 골든")
        extra_detail.append("MACD선이 신호선을 상향 돌파")
    elif mcross == "dead":
        extra_signals.append("MACD 데드")
        extra_detail.append("MACD선이 신호선을 하향 이탈")
    if vol_surge and vsr is not None:
        extra_signals.append("수급 {:.1f}x".format(vsr))
        extra_detail.append("20봉 평균 거래량의 {:.1f}배 · {}".format(
            vsr, "양봉 상승 수급" if bullish else "음봉 매도 수급"))

    return {
        "rsi": None if r is None else round(r, 1),
        "volume_ratio": None if vr is None else round(vr, 2),
        "vwma5": None if s.vwma5[i] is None else s.vwma5[i],
        "vwma20": None if s.vwma20[i] is None else s.vwma20[i],
        "vwma_gap_pct": None if gap is None else round(gap, 3),
        "vwma_cross": cross,
        "surge_pct": None if sur is None else round(sur, 2),
        "golden_cross": bool(gc),
        "dead_cross": bool(dc),
        "candle_time": s.candles[i]["t"],
        "bb_bounce": bb_b,
        "bb_pos": None if bb_p is None else round(bb_p, 1),
        "bb_upper": s.bb_up[i],
        "bb_mid": s.bb_mid[i],
        "bb_lower": s.bb_dn[i],
        "macd_cross": mcross,
        "macd": s.macd_line[i],
        "macd_signal": s.macd_sig[i],
        "macd_hist": (None if (s.macd_line[i] is None or s.macd_sig[i] is None)
                      else s.macd_line[i] - s.macd_sig[i]),
        "vol_surge": vol_surge,
        "vol_ratio": None if vsr is None else round(vsr, 2),
        "value_ratio": None if vval is None else round(vval, 2),
        "vol_dir": "up" if bullish else "down",
        "extra_signals": extra_signals,
        "extra_detail": extra_detail,
        "strong_extra": strong_extra,
    }


def evaluate_signal(unit, ind: dict, held: bool = False, pnl_pct=None,
                    tp=None, sl=None) -> dict:
    """지표 → 색으로 구분되는 신호 한 가지."""
    try:
        unit = int(unit or 15)
    except Exception:
        unit = 15
    short = unit <= 5
    rsi_v = ind.get("rsi")
    vr = ind.get("volume_ratio")
    cross = ind.get("vwma_cross")
    sur = ind.get("surge_pct")
    gap = ind.get("vwma_gap_pct")
    rsi_tp = RSI_TP_SHORT if short else RSI_SELL
    rsi_buy_max = RSI_BUY_MAX_SHORT if short else RSI_BUY_MAX
    surge_need = SURGE_PCT.get(unit, 4.0)

    kind = "hold"
    reasons = []
    if held and pnl_pct is not None and sl is not None and pnl_pct <= -float(sl):
        kind = "stop_loss"
        reasons = ["손절 기준 도달", "{:+.2f}%".format(pnl_pct)]
    elif held and pnl_pct is not None and tp is not None and pnl_pct >= float(tp):
        kind = "take_profit"
        reasons = ["익절 기준 도달", "{:+.2f}%".format(pnl_pct)]
    elif cross == "dead":
        kind = "sell"
        reasons = ["VWMA 5·20 데드크로스"]
    elif rsi_v is not None and rsi_v >= rsi_tp:
        kind = "take_profit"
        reasons = ["RSI {:.1f} 과열".format(rsi_v), "익절 타이밍"]
    elif sur is not None and sur >= surge_need and (rsi_v is None or rsi_v >= 55):
        kind = "take_profit"
        reasons = ["5봉 {:+.1f}% 급등".format(sur), "익절 타이밍"]
    elif (held and pnl_pct is not None and tp and pnl_pct >= float(tp) * 0.7
          and rsi_v is not None and rsi_v >= 60):
        kind = "take_profit"
        reasons = ["익절 목표 근접", "{:+.2f}%".format(pnl_pct)]
    elif (cross == "golden" and vr is not None and vr >= VOLUME_MULT
          and rsi_v is not None and RSI_BUY_MIN <= rsi_v <= rsi_buy_max):
        kind = "buy"
        reasons = ["VWMA 5·20 골든크로스", "거래량 {:.1f}배".format(vr), "RSI {:.1f}".format(rsi_v)]
    else:
        if cross == "golden":
            reasons.append("골든크로스 직후" if (vr is None or vr < VOLUME_MULT) else "골든크로스")
            if vr is not None and vr < VOLUME_MULT:
                reasons.append("거래량 부족")
        elif gap is not None:
            reasons.append("VWMA 정배열" if gap > 0 else "VWMA 역배열")
        if rsi_v is not None:
            if rsi_v < RSI_BUY_MIN:
                reasons.append("RSI {:.1f} 침체".format(rsi_v))
            elif rsi_v >= rsi_tp - 5:
                reasons.append("RSI {:.1f} 과열 주의".format(rsi_v))
        if not reasons:
            reasons = ["뚜렷한 신호 없음"]

    return {"signal_type": kind, "signal_label": SIGNAL_LABELS[kind],
            "signal_color": SIGNAL_COLORS[kind], "signal_reasons": reasons[:3]}


def score_conditions(ind: dict, buy: bool = False) -> list:
    """매수 쪽으로 겹친 조건 키 목록 (0~4개)."""
    conds = []
    if buy:
        conds.append("buy")
    if ind.get("bb_bounce"):
        conds.append("bb")
    if ind.get("macd_cross") == "golden":
        conds.append("macd")
    if ind.get("vol_surge") and ind.get("vol_dir") == "up":
        conds.append("vol")
    return conds


def signal_score(ind: dict, buy: bool = False) -> dict:
    """겹침 점수 0~4 + 등급."""
    conds = score_conditions(ind, buy)
    n = len(conds)
    grade = "strong" if n >= 3 else ("good" if n == 2 else ("watch" if n == 1 else "none"))
    return {"signal_score": n, "signal_grade": grade, "score_conds": conds,
            "score_labels": [SCORE_COND_LABELS[c] for c in conds],
            "grade_label": grade_label(n), "grade_color": GRADE_COLORS[grade]}


def analyze_bars(candles: list, unit) -> dict:
    """봉 리스트 → 마지막 봉의 지표 + 신호 + 점수."""
    if len(candles) < 25:
        return {"ok": False, "signal": {"signal_type": "hold", "signal_label": "관망",
                                        "signal_color": SIGNAL_COLORS["hold"],
                                        "signal_reasons": ["데이터 부족"]},
                "score": signal_score({}, False), "ind": {}, "price": None}
    s = Series(candles)
    i = len(candles) - 1
    ind = indicators(s, i, unit)
    sig = evaluate_signal(unit, ind)
    sc = signal_score(ind, sig["signal_type"] == "buy")
    return {"ok": True, "signal": sig, "score": sc, "ind": ind,
            "price": candles[i]["close"], "series": s}


def analyze_snapshot(candles: list, unit) -> dict:
    """analyze_bars 의 가벼운 버전(series 제외)."""
    d = analyze_bars(candles, unit)
    d.pop("series", None)
    return d


# ────────────────────────────────────────────────────────────
# 감시 종목 · 스캔
# ────────────────────────────────────────────────────────────
def build_universe(client: UpbitClient, target: str, watch=None) -> list:
    """감시할 종목 목록. watch 는 어떤 범위에서도 항상 함께 넣는다."""
    watch_items = [w for w in (watch or []) if w.get("market")]
    if target == "watch":
        if not watch_items:
            return []
        info = {}
        try:
            for m in client.markets(False, False):
                info[m["market"]] = m
        except UpbitError:
            info = {}
        return [info.get(w["market"]) or {"market": w["market"],
                                          "korean_name": w.get("korean_name", "")}
                for w in watch_items]

    cand = client.markets(True, True)
    if target == "all":
        base = list(cand)
    else:
        n = KEY_TO_TOP_N.get(target, TOP_N)
        tk = client.tickers([m["market"] for m in cand])
        ranked = sorted(tk.values(), key=lambda x: x.get("acc_trade_price_24h") or 0,
                        reverse=True)[:n]
        info2 = {m["market"]: m for m in cand}
        base = [info2[x["market"]] for x in ranked if x["market"] in info2]

    have = {m["market"] for m in base}
    known = {m["market"]: m for m in cand}
    extra = []
    for w in watch_items:
        code = w["market"]
        if code in have:
            continue
        have.add(code)
        extra.append(known.get(code) or {"market": code,
                                        "korean_name": w.get("korean_name", "")})
    return extra + base


def scan_one(client: UpbitClient, m: dict, unit) -> dict:
    """코인 하나의 신호 판정. 실패하면 None."""
    try:
        tf = _tf_for_unit(unit)
        candles = fetch_candles(client, m["market"], tf=tf, count=100, live=False)
    except Exception:
        return None
    if not candles or len(candles) < 25:
        return None
    s = Series(candles)
    i = len(candles) - 1
    ind = indicators(s, i, unit)
    sig = evaluate_signal(unit, ind)
    sc = signal_score(ind, sig["signal_type"] == "buy")
    gap = s.gap_pct(i)
    tick = m.get("tick") or {}
    return {
        "market": m["market"],
        "korean_name": m.get("korean_name") or m["market"],
        "price": tick.get("trade_price") or candles[i]["close"],
        "change_24h": round((tick.get("signed_change_rate") or 0) * 100, 2) if tick else None,
        "trade_value_24h": tick.get("acc_trade_price_24h") or 0,
        "candle_time": candles[i]["t"],
        "rsi": ind["rsi"],
        "volume_ratio": ind["volume_ratio"],
        "gap_pct": None if gap is None else round(gap, 2),
        "vwma5": ind["vwma5"],
        "vwma20": ind["vwma20"],
        "vwma_gap_pct": ind["vwma_gap_pct"],
        "vwma_cross": ind["vwma_cross"],
        "surge_pct": ind["surge_pct"],
        "golden_cross": ind["golden_cross"],
        "dead_cross": ind["dead_cross"],
        "bb_bounce": ind["bb_bounce"],
        "bb_pos": ind["bb_pos"],
        "macd_cross": ind["macd_cross"],
        "macd": ind["macd"],
        "macd_signal": ind["macd_signal"],
        "vol_surge": ind["vol_surge"],
        "vol_ratio": ind["vol_ratio"],
        "vol_dir": ind["vol_dir"],
        "extra_signals": ind["extra_signals"],
        "extra_detail": ind["extra_detail"],
        "strong_extra": ind["strong_extra"],
        "signal_score": sc["signal_score"],
        "signal_grade": sc["signal_grade"],
        "score_conds": sc["score_conds"],
        "score_labels": sc["score_labels"],
        "grade_label": sc["grade_label"],
        "grade_color": sc["grade_color"],
        "signal_type": sig["signal_type"],
        "signal_label": sig["signal_label"],
        "signal_color": sig["signal_color"],
        "signal_reasons": sig["signal_reasons"],
    }


_UNIT_TO_TF = {1: "1m", 5: "5m", 15: "15m", 30: "30m", 60: "60m", 240: "240m"}


def _tf_for_unit(unit) -> str:
    try:
        unit = int(unit or 60)
    except Exception:
        unit = 60
    return _UNIT_TO_TF.get(unit, "60m")


def scan_sort_key(r: dict):
    """관심 종목 → 겹침 점수 → 신호 종류 → 강한 추가 신호 → 거래대금."""
    try:
        score = int(r.get("signal_score") or 0)
    except Exception:
        score = 0
    return (not r.get("is_watch"),
            -score,
            SIGNAL_RANK.get(r.get("signal_type"), 3),
            not r.get("strong_extra"),
            -(r.get("trade_value_24h") or 0))


def scan_markets(client: UpbitClient, markets: list, unit, watch_codes=None,
                 progress=None) -> dict:
    """여러 종목 동시 스캔 (6개 병렬). 진행률은 progress(done, total)로 알린다."""
    started = time.time()
    watch_set = set(watch_codes or [])
    codes = [m["market"] for m in markets]
    tick = {}
    if codes:
        try:
            tick = client.tickers(codes)
        except UpbitError:
            tick = {}
    rows, failed, done = [], 0, 0
    total = len(markets)
    if progress:
        progress(0, total)
    ex = ThreadPoolExecutor(max_workers=6)
    futs = {}
    for m in markets:
        m2 = dict(m)
        m2["tick"] = tick.get(m["market"]) or {}
        futs[ex.submit(scan_one, client, m2, unit)] = m
    try:
        for fut in as_completed(futs):
            done += 1
            try:
                r = fut.result()
            except Exception:
                r = None
            if r:
                r["is_watch"] = r["market"] in watch_set
                rows.append(r)
            else:
                failed += 1
            if progress and (done % 3 == 0 or done == total):
                progress(done, total)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    rows.sort(key=scan_sort_key)
    return {
        "ok": True,
        "unit": int(unit),
        "tf": _tf_for_unit(unit),
        "at": now_kst().strftime("%m-%d %H:%M:%S"),
        "at_ts": time.time(),
        "rows": rows,
        "total": total,
        "failed": failed,
        "elapsed": round(time.time() - started, 1),
        "buy_count": sum(1 for r in rows if r["signal_type"] == "buy"),
        "tp_count": sum(1 for r in rows if r["signal_type"] == "take_profit"),
        "sell_count": sum(1 for r in rows if r["signal_type"] in ("sell", "stop_loss")),
        "strong_count": sum(1 for r in rows if int(r.get("signal_score") or 0) >= 3),
        "good_count": sum(1 for r in rows if int(r.get("signal_score") or 0) >= 2),
        "watch_count": len(watch_set),
    }


# ────────────────────────────────────────────────────────────
# 단기 · 중기 · 장기 판정 배지
# ────────────────────────────────────────────────────────────
PERIOD_SPEC = {
    "short": {"label": "단기", "tf": "15m", "hint": "15분봉 · VWMA 5/20 · 거래량 · RSI"},
    "mid":   {"label": "중기", "tf": "240m", "hint": "4시간봉 · 볼린저 · MACD · 수급"},
    "long":  {"label": "장기", "tf": "1d", "hint": "일봉 · 20/60선 · 추세"},
}
PERIOD_ORDER = ("short", "mid", "long")


def period_badges(client: UpbitClient, market: str) -> dict:
    """단기/중기/장기 세 가지 판정을 한 번에."""
    key = "badges:{}".format(market)
    hit = cache_get(key, 60)
    if hit:
        return hit
    out = {}
    for per in PERIOD_ORDER:
        spec = PERIOD_SPEC[per]
        try:
            candles = fetch_candles(client, market, tf=spec["tf"], count=110, live=False)
            d = analyze_snapshot(candles, TF_SPEC[spec["tf"]]["unit"] or 1440)
        except Exception:
            d = {"ok": False}
        if not d.get("ok"):
            out[per] = {"label": spec["label"], "tf": spec["tf"], "signal_type": "hold",
                        "signal_label": "관망", "signal_color": SIGNAL_COLORS["hold"],
                        "signal_score": 0, "grade_label": "-", "reasons": ["데이터 없음"]}
            continue
        sig, sc = d["signal"], d["score"]
        out[per] = {
            "label": spec["label"], "tf": spec["tf"], "hint": spec["hint"],
            "signal_type": sig["signal_type"], "signal_label": sig["signal_label"],
            "signal_color": sig["signal_color"], "signal_score": sc["signal_score"],
            "grade_label": sc["grade_label"], "grade_color": sc["grade_color"],
            "rsi": d["ind"].get("rsi"), "reasons": sig["signal_reasons"][:2],
        }
    cache_put(key, out)
    return out


# ────────────────────────────────────────────────────────────
# 매매 타이밍 (요일별 승률 · KST 시간대별 강세)
# ────────────────────────────────────────────────────────────
WD_KO = ("월", "화", "수", "목", "금", "토", "일")


def timing_stats(client: UpbitClient, market: str) -> dict:
    """최근 업비트 일봉(요일별 승률) + 60분봉(KST 시간대별 강세)."""
    key = "timing:{}".format(market)
    hit = cache_get(key, 300)
    if hit:
        return hit
    out = {"ok": False, "market": market, "weekday": [], "hours": [],
           "best_day": None, "worst_day": None, "best_hours": [], "weak_hours": [],
           "tips": [], "src": "업비트 일봉 200개 · 60분봉 480개"}

    # ── 요일별 (일봉 최근 200개 ≈ 6개월)
    try:
        daily = fetch_candles(client, market, tf="1d", count=200, live=False)
    except Exception:
        daily = []
    agg = {i: [0, 0, 0.0] for i in range(7)}       # [표본, 상승, 합계%]
    for i in range(1, len(daily)):
        try:
            wd = daily[i]["t"].weekday()
        except Exception:
            continue
        base = daily[i - 1]["close"]
        if not base:
            continue
        chg = (daily[i]["close"] / base - 1) * 100
        a = agg[wd]
        a[0] += 1
        a[1] += 1 if chg > 0 else 0
        a[2] += chg
    days = []
    for wd in range(7):
        n, up, tot = agg[wd]
        if n == 0:
            continue
        days.append({"wd": wd, "label": WD_KO[wd], "n": n,
                     "win": round(up / n * 100.0, 1), "avg": round(tot / n, 3)})
    solid = [d for d in days if d["n"] >= 4] or days
    if solid:
        best = max(solid, key=lambda d: (d["win"], d["avg"]))
        worst = min(solid, key=lambda d: (d["win"], d["avg"]))
        out["best_day"], out["worst_day"] = best["label"], worst["label"]
        for d in days:
            d["best"] = d is best
            d["worst"] = d is worst

    # ── 시간대별 (60분봉 → KST 시각)
    try:
        ibars = fetch_candles(client, market, tf="60m", count=480, live=False)
    except Exception:
        ibars = []
    hagg = {}
    for b in ibars:
        try:
            hh = b["t"].hour
        except Exception:
            continue
        if not b["open"]:
            continue
        chg = (b["close"] / b["open"] - 1) * 100
        a = hagg.setdefault(hh, [0, 0, 0.0])
        a[0] += 1
        a[1] += 1 if chg > 0 else 0
        a[2] += chg
    hours = []
    for hh in sorted(hagg):
        n, up, tot = hagg[hh]
        if n < 3:
            continue
        hours.append({"hour": hh, "label": "{:02d}시".format(hh), "n": n,
                      "win": round(up / n * 100.0, 1), "avg": round(tot / n, 3)})
    hs = [h for h in hours if h["n"] >= 8] or hours
    if hs:
        bset = sorted(hs, key=lambda h: (h["win"], h["avg"]), reverse=True)[:3]
        wset = sorted(hs, key=lambda h: (h["win"], h["avg"]))[:2]
        out["best_hours"], out["weak_hours"] = bset, wset
        for h in hours:
            h["best"] = any(h is b for b in bset)
            h["worst"] = any(h is w for w in wset)

    out["tips"] = [
        "코인은 24시간 거래 — 밤 10시~새벽 2시(미국장)에 수급이 몰리고, 새벽 3~5시는 변동이 큽니다.",
        "주말은 거래량이 줄어 급등·급락이 잦으니 손절선을 조금 넓게 보세요.",
    ]
    out["weekday"] = days
    out["hours"] = hours
    out["ok"] = bool(days or hours)
    if out["ok"]:
        cache_put(key, out)
    return out


# ────────────────────────────────────────────────────────────
# 차트 데이터 (봉 + 지표 + 타점)
# ────────────────────────────────────────────────────────────
CHART_MARKER_GAP = 3


def chart_markers(s: Series, unit, candles: list) -> list:
    """봉마다 매수/익절/매도 타점을 골라 촘촘하지 않게 추린다."""
    n = len(candles)
    if n < 2:
        return []
    now = time.time()
    span = unit * 60
    end = n - 1
    if candles[-1]["ts"] + span > now:          # 진행 중인 봉은 타점 제외
        end = n - 2
    out, last = [], -99
    for i in range(20, end + 1):
        ind = indicators(s, i, unit)
        sig = evaluate_signal(unit, ind)
        st = sig["signal_type"]
        kind = label = None
        reason = ""
        if st == "buy":
            kind, label = "buy", "매수"
            reason = " · ".join(sig["signal_reasons"][:2])
        elif st == "take_profit":
            kind, label = "tp", "익절"
            reason = " · ".join(sig["signal_reasons"][:2])
        elif st == "sell":
            kind, label = "sell", "매도"
            reason = " · ".join(sig["signal_reasons"][:2])
        else:
            sc = signal_score(ind, False)
            if sc["signal_score"] >= 2:
                kind, label = "buy", "매수"
                reason = " · ".join(sc["score_labels"])
        if not kind or i - last < CHART_MARKER_GAP:
            continue
        last = i
        c = candles[i]
        out.append({"i": i, "ts": c["ts"], "kind": kind, "label": label,
                    "reason": reason, "price": c["close"],
                    "y": c["low"] if kind == "buy" else c["high"]})
    return out


def _closed_index(candles: list, unit) -> int:
    """마지막 '완성된' 봉의 인덱스 (진행 중 봉은 제외)."""
    if not candles:
        return -1
    span = (unit * 60) if unit else 86400
    now = time.time()
    i = len(candles) - 1
    while i >= 0 and candles[i]["ts"] + span > now:
        i -= 1
    return i


def chart_payload(client: UpbitClient, market: str, tf: str = DEFAULT_TF,
                  count: int = None, with_markers: bool = True) -> dict:
    """차트 화면이 그대로 그리는 자료."""
    tf = tf if tf in TF_SPEC else DEFAULT_TF
    spec = TF_SPEC[tf]
    unit = spec["unit"]
    count = max(40, min(200, int(count or spec["count"])))
    candles = fetch_candles(client, market, tf=tf, count=count, live=True)
    if not candles or len(candles) < 5:
        raise RuntimeError("봉을 받지 못했습니다. 잠시 후 다시 시도해 주세요.")
    s = Series(candles)
    ci = _closed_index(candles, unit)
    if ci < 0:
        ci = len(candles) - 1
    ind = indicators(s, ci, unit if unit else 1440)
    sig = evaluate_signal(unit if unit else 1440, ind)
    sc = signal_score(ind, sig["signal_type"] == "buy")

    vol_avg = []
    for j in range(len(candles)):
        prev = s.volumes[max(0, j - VOL_SURGE_LOOKBACK):j]
        vol_avg.append(sum(prev) / len(prev) if prev else None)

    price = candles[-1]["close"]
    change_24h = trade_value_24h = None
    try:
        t = (client.tickers([market]) or {}).get(market) or {}
        price = t.get("trade_price") or price
        change_24h = round((t.get("signed_change_rate") or 0) * 100, 2)
        trade_value_24h = t.get("acc_trade_price_24h") or 0
    except Exception:
        pass

    name = (market_name_map(client) or {}).get(market, market)
    live_open = (candles[-1]["ts"] + (spec["sec"])) > time.time()
    prev_close = candles[ci - 1]["close"] if ci > 0 else None
    markers = chart_markers(s, unit if unit else 1440, candles) if with_markers else []

    def rn(v, nd=8):
        try:
            return None if v is None else round(float(v), nd)
        except Exception:
            return None

    return {
        "ok": True,
        "market": market,
        "korean_name": name,
        "tf": tf,
        "tf_label": spec["label"],
        "tf_group": spec["group"],
        "unit": unit,
        "count": len(candles),
        "live_open": live_open,
        "at": now_kst().strftime("%m-%d %H:%M:%S"),
        "at_ts": time.time(),
        "candles": [{"ts": c["ts"], "t": c["t"].strftime("%m-%d %H:%M"),
                     "open": rn(c["open"]), "high": rn(c["high"]),
                     "low": rn(c["low"]), "close": rn(c["close"]),
                     "volume": rn(c["volume"])} for c in candles],
        "lines": {
            "ma5": [rn(v) for v in s.sma5],
            "ma20": [rn(v) for v in s.sma20],
            "vwma5": [rn(v) for v in s.vwma5],
            "vwma20": [rn(v) for v in s.vwma20],
            "bb_up": [rn(v) for v in s.bb_up],
            "bb_mid": [rn(v) for v in s.bb_mid],
            "bb_dn": [rn(v) for v in s.bb_dn],
            "rsi": [rn(v, 1) for v in s.rsi14],
            "macd": [rn(v, 6) for v in s.macd_line],
            "macd_sig": [rn(v, 6) for v in s.macd_sig],
        },
        "vol_avg": [rn(v) for v in vol_avg],
        "markers": markers,
        "price": price,
        "last_close": candles[-1]["close"],
        "change_prev_pct": None if not prev_close else round((price / prev_close - 1) * 100, 2),
        "change_24h": change_24h,
        "trade_value_24h": trade_value_24h,
        "closed_idx": ci,
        "signal": sig,
        "score": sc,
        "ind": {k: (v.strftime("%m-%d %H:%M") if isinstance(v, datetime) else v)
                for k, v in ind.items() if k not in ("candle_time",)},
    }

# ────────────────────────────────────────────────────────────
# 저장 (keys · settings · state)
# ────────────────────────────────────────────────────────────
def _read_json(path: str, default):
    try:
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                d = json.load(f)
            if isinstance(d, type(default)):
                return d
    except Exception:
        pass
    return default


def _write_json(path: str, obj) -> bool:
    try:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
        return True
    except Exception:
        return False


def load_keys() -> dict:
    d = _read_json(KEYS_PATH, {})
    return {"access_key": str(d.get("access_key", "")),
            "secret_key": str(d.get("secret_key", ""))}


def save_keys(access: str, secret: str) -> bool:
    ok = _write_json(KEYS_PATH, {"access_key": (access or "").strip(),
                                 "secret_key": (secret or "").strip()})
    try:
        os.chmod(KEYS_PATH, 0o600)
    except Exception:
        pass
    return ok


def _clean_watch_items(items) -> list:
    """관심 종목을 [{'market': 'KRW-MON', 'korean_name': '모나드'}] 형태로 정리."""
    out, seen = [], set()
    for it in items or []:
        if isinstance(it, str):
            code, name = it, ""
        elif isinstance(it, dict):
            code = str(it.get("market") or it.get("code") or "")
            name = str(it.get("korean_name") or it.get("name") or "")
        else:
            continue
        code = code.strip().upper().replace(" ", "")
        if not code:
            continue
        if not code.startswith("KRW-"):
            code = "KRW-" + code
        parts = code.split("-")
        if len(parts) != 2 or not parts[1]:
            continue
        code = "KRW-" + parts[1]
        if code in seen:
            continue
        seen.add(code)
        out.append({"market": code, "korean_name": name.strip()})
    return out


def load_config() -> dict:
    cfg = _read_json(SETTINGS_PATH, {})
    if not isinstance(cfg, dict):
        cfg = {}
    cfg["watchlist"] = _clean_watch_items(cfg.get("watchlist"))
    st = cfg.get("settings")
    cfg["settings"] = st if isinstance(st, dict) else {}
    return cfg


def save_config(cfg: dict) -> dict:
    cfg = dict(cfg or {})
    cfg["watchlist"] = _clean_watch_items(cfg.get("watchlist"))
    if not isinstance(cfg.get("settings"), dict):
        cfg["settings"] = {}
    _write_json(SETTINGS_PATH, cfg)
    return cfg


def load_state() -> dict:
    st = _read_json(STATE_PATH, {})
    if not isinstance(st, dict):
        st = {}
    for mode in ("dry", "live"):
        sub = st.get(mode)
        if not isinstance(sub, dict):
            sub = {}
        sub.setdefault("positions", {})
        sub.setdefault("history", [])
        sub.setdefault("daily", {})
        if mode == "dry":
            sub.setdefault("cash_krw", DRY_START_KRW)
        st[mode] = sub
    st.setdefault("signal_keys", {})
    return st


def save_state(state: dict) -> bool:
    return _write_json(STATE_PATH, state)


def watch_codes(items) -> list:
    return [w["market"] for w in _clean_watch_items(items)]


def resolve_market(query: str, markets: list):
    """'MON'·'모나드'·'Monad'·'KRW-MON'·'리플' 같은 입력을 KRW 마켓에서 찾는다.
    반환: (찾은 종목 또는 None, 후보 목록)"""
    raw = (query or "").strip()
    if not raw:
        return None, []
    qu = raw.upper().replace(" ", "")
    if qu.startswith("KRW-"):
        qu = qu[4:]
    name_q = raw.replace(" ", "").lower()

    def _sym(m):
        return m["market"].split("-", 1)[1].upper()

    def _kn(m):
        return (m.get("korean_name") or "").replace(" ", "").lower()

    def _en(m):
        return (m.get("english_name") or "").replace(" ", "").lower()

    def _parens(m):
        return [p.replace(" ", "").lower()
                for p in re.findall(r"\(([^)]*)\)", m.get("korean_name") or "") if p.strip()]

    scored = []
    for m in markets:
        sym, kn, en = _sym(m), _kn(m), _en(m)
        parens = _parens(m)
        score = 0
        if qu == sym or name_q == kn or name_q == en:
            score = 100
        elif name_q in parens:
            score = 96
        elif kn.startswith(name_q):
            score = 88
        elif any(p and name_q in p for p in parens):
            score = 86
        elif len(qu) >= 2 and sym.startswith(qu):
            score = 80
        elif len(name_q) >= 2 and en.startswith(name_q):
            score = 78
        elif len(name_q) >= 2 and name_q in kn:
            score = 70
        elif len(name_q) >= 2 and name_q in en:
            score = 60
        if score:
            scored.append((score, m))
    if not scored:
        return None, []
    scored.sort(key=lambda x: (-x[0], len(x[1].get("korean_name") or ""),
                               len(x[1]["market"]), x[1]["market"]))
    best = scored[0][0]
    top = [m for sc, m in scored if sc == best]
    if len(top) == 1:
        return top[0], top
    return None, top


def market_note(m: dict) -> str:
    notes = []
    if (m.get("market_event") or {}).get("warning"):
        notes.append("업비트 유의종목")
    if m.get("market") in STABLECOINS:
        notes.append("스테이블코인")
    return ", ".join(notes)


# ────────────────────────────────────────────────────────────
# 매매 엔진 (화면과 분리 → 단독 테스트 가능)
# ────────────────────────────────────────────────────────────
class Trader:
    def __init__(self, settings: dict, mode: str, post):
        self.s = dict(settings or {})
        self.mode = mode                       # "dry" | "live"
        self.dry = (mode == "dry")
        self.post = post                       # 화면으로 보내는 함수(스레드 안전)
        self.client = UpbitClient(self.s.get("access_key", ""), self.s.get("secret_key", ""))
        self.state = load_state()
        self.sub = self.state.setdefault(self.mode, {})
        self.sub.setdefault("positions", {})
        self.sub.setdefault("history", [])
        self.sub.setdefault("daily", {})
        if self.dry:
            self.sub.setdefault("cash_krw", DRY_START_KRW)
        self._krw = None
        self._universe = []
        self._universe_key = None
        self._universe_at = 0.0
        self.last_tick = {}
        self.recent_signals = []

    # --- 화면 통신 ---
    def log(self, text: str) -> None:
        try:
            self.post("log", text)
        except Exception:
            pass

    def save(self) -> None:
        save_state(self.state)

    # --- 감시 종목 ---
    def universe(self) -> list:
        key = (self.s.get("target", "top18"), tuple(watch_codes(self.s.get("watch"))))
        if self._universe and self._universe_key == key and time.time() - self._universe_at < 300:
            return self._universe
        self._universe = build_universe(self.client, self.s.get("target", "top18"),
                                       self.s.get("watch"))
        self._universe_key = key
        self._universe_at = time.time()
        return self._universe

    # --- 잔고 ---
    def available_krw(self) -> float:
        if self.dry:
            return float(self.sub.get("cash_krw", 0))
        return float(self._krw or 0.0)

    def refresh_balance(self) -> None:
        if self.dry:
            self._krw = float(self.sub.get("cash_krw", 0))
            return
        bal, _locked = self.client.krw_balance()
        self._krw = bal

    def _daily(self) -> dict:
        d = self.sub.setdefault("daily", {})
        return d.setdefault(now_kst().strftime("%Y-%m-%d"),
                            {"realized_krw": 0.0, "trades": 0})

    def daily_stopped(self) -> bool:
        return self._daily()["realized_krw"] <= -DAILY_MAX_LOSS_KRW

    def _add_cash(self, amount: float) -> None:
        if self.dry:
            self.sub["cash_krw"] = float(self.sub.get("cash_krw", 0)) + amount

    # --- 실전 시작 시 보유 기록 맞추기 ---
    def reconcile_live(self) -> None:
        if self.dry:
            return
        acct = {}
        for a in self.client.accounts():
            acct[a["currency"]] = float(a["balance"]) + float(a.get("locked") or 0)
        positions = self.sub["positions"]
        for market in list(positions.keys()):
            cur = market.split("-")[1]
            if acct.get(cur, 0.0) <= 0:
                self.log("업비트에 {} 잔고가 없어 {} 기록을 정리했습니다.".format(cur, market))
                del positions[market]
        known = {m["market"] for m in self.universe()} if positions else set()
        for cur, bal in acct.items():
            if cur == "KRW" or bal <= 0:
                continue
            market = "KRW-" + cur
            if market in positions:
                continue
            if not known or market in known:
                self.log("주의: 업비트에 {} {}개가 있는데 프로그램 기록에 없습니다. "
                         "직접 확인해 주세요(자동매도 대상이 아닙니다).".format(market, fmt_vol(bal)))
        self.save()

    # --- 매수 ---
    def try_buy(self, market: str, name: str, price: float, detail: dict) -> bool:
        positions = self.sub["positions"]
        if market in positions:
            return False
        if len(positions) >= MAX_POSITIONS:
            return False
        amount = int(self.s.get("amount", 50000))
        if amount < MIN_ORDER_KRW:
            self.log("1회 주문금액({:,}원)이 업비트 최소 주문금액({:,}원)보다 작아 "
                     "매수하지 않습니다.".format(amount, MIN_ORDER_KRW))
            return False
        if self.daily_stopped():
            self.log("오늘 실현손실이 한도(-{:,}원)에 도달해 신규 매수를 멈췄습니다. "
                     "(내일 다시 시작)".format(DAILY_MAX_LOSS_KRW))
            return False
        if (not self.dry) and self._krw is None:       # 실전: 잔고를 아직 못 읽었으면 먼저 읽는다
            try:
                self.refresh_balance()
            except UpbitError as e:
                self.log("업비트 잔고를 읽지 못해 매수를 건너뜁니다: {}".format(e))
                return False
        if self.available_krw() < amount:
            self.log("주문 가능한 원화가 부족합니다(보유 {:,.0f}원 / 필요 {:,}원). "
                     "매수를 건너뜁니다.".format(self.available_krw(), amount))
            return False

        fee = FEE_PCT / 100
        head = "매수 신호 → {}({}) / 현재가 {}원 / RSI {} / 거래량 {}배 / 겹침 {}".format(
            market, name, fmt_price(price), detail.get("rsi"),
            detail.get("volume_ratio"), detail.get("grade") or "-")

        if self.dry:
            volume = amount / (price * (1 + fee))
            self._add_cash(-amount)
            positions[market] = {
                "market": market, "korean_name": name, "volume": volume,
                "entry_price": price, "amount_krw": amount,
                "entry_time": now_kst().strftime("%Y-%m-%d %H:%M:%S"),
                "score": detail.get("score"), "unit": detail.get("unit"),
            }
            self.save()
            self.log("[모의] " + head)
            self.log("[모의] 체결: {:,}원어치 {}개 @ {}원 (수수료 {}% 반영) · "
                     "남은 모의잔고 {:,.0f}원".format(amount, fmt_vol(volume), fmt_price(price),
                                                FEE_PCT, self.available_krw()))
            self.post_board()
            return True

        try:
            self.log(head)
            res = self.client.order(market, "bid", "price", price=str(amount))
            oid = res.get("uuid", "")
            final = self.client.wait_fill(oid, seconds=15)
            ex_vol = float(final.get("executed_volume") or 0)
            ex_funds = float(final.get("executed_funds") or amount)
            if ex_vol <= 0:
                self.log("매수 주문이 체결되지 않았습니다(상태 {}). 주문번호 {}".format(
                    final.get("state"), oid))
                return False
            avg = ex_funds / ex_vol
            positions[market] = {
                "market": market, "korean_name": name, "volume": ex_vol,
                "entry_price": avg, "amount_krw": ex_funds,
                "entry_time": now_kst().strftime("%Y-%m-%d %H:%M:%S"),
                "order_id": oid, "score": detail.get("score"), "unit": detail.get("unit"),
            }
            self._krw = max(0.0, (self._krw or 0.0) - ex_funds)
            self.save()
            self.log("실전 매수 완료: {:,.0f}원 / {}개 / 평균 {}원 (주문 {})".format(
                ex_funds, fmt_vol(ex_vol), fmt_price(avg), oid))
            self.post_board()
            return True
        except UpbitError as e:
            self.log("매수 주문 실패: {}".format(e))
            return False

    # --- 매도 ---
    def try_sell(self, market: str, price: float, reason: str) -> bool:
        positions = self.sub["positions"]
        pos = positions.get(market)
        if not pos:
            return False
        fee = FEE_PCT / 100
        entry = pos["entry_price"]
        pnl_pct = ((price * (1 - fee)) / (entry * (1 + fee)) - 1) * 100

        if self.dry:
            proceeds = pos["volume"] * price * (1 - fee)
            pnl_krw = proceeds - pos["amount_krw"]
            self._add_cash(proceeds)
            del positions[market]
            d = self._daily()
            d["realized_krw"] += pnl_krw
            d["trades"] += 1
            self.save()
            self.log("[모의] 매도({}) {} {}원 / 손익 {:+.2f}% ({:+,.0f}원) · "
                     "모의잔고 {:,.0f}원".format(reason, market, fmt_price(price), pnl_pct,
                                              pnl_krw, self.available_krw()))
            self._record_close(market, price, pnl_pct, pnl_krw, reason, pos, "모의매도")
            self.post_board()
            return True

        try:
            vol = float(pos["volume"])
            if vol <= 0:
                self.log("{} 보유 수량이 0이라 팔 수 없습니다.".format(market))
                return False
            res = self.client.order(market, "ask", "market", volume="{:.8f}".format(vol))
            oid = res.get("uuid", "")
            final = self.client.wait_fill(oid, seconds=15)
            ex_vol = float(final.get("executed_volume") or 0)
            ex_funds = float(final.get("executed_funds") or 0)
            if ex_vol <= 0:
                self.log("매도 주문이 체결되지 않았습니다(상태 {}). 보유 기록을 유지합니다.".format(
                    final.get("state")))
                return False
            avg = ex_funds / ex_vol if ex_vol else price
            pnl_krw = ex_funds - pos["amount_krw"]
            del positions[market]
            d = self._daily()
            d["realized_krw"] += pnl_krw
            d["trades"] += 1
            self._krw = (self._krw or 0.0) + ex_funds
            self.save()
            self.log("실전 매도({}) {} 평균 {}원 / 손익 {:+.2f}% ({:+,.0f}원) (주문 {})".format(
                reason, market, fmt_price(avg), pnl_pct, pnl_krw, oid))
            self._record_close(market, avg, pnl_pct, pnl_krw, reason, pos, "매도")
            self.post_board()
            return True
        except UpbitError as e:
            self.log("매도 주문 실패: {} — 보유 기록은 그대로 둡니다.".format(e))
            return False

    def _record_close(self, market, price, pnl_pct, pnl_krw, reason, pos, kind):
        self.sub.setdefault("history", []).append({
            "time": now_kst().strftime("%Y-%m-%d %H:%M:%S"), "kind": kind, "market": market,
            "entry_time": pos.get("entry_time"), "entry_price": pos["entry_price"],
            "exit_price": price, "pnl_pct": round(pnl_pct, 3),
            "pnl_krw": round(pnl_krw, 0), "reason": reason,
        })
        self.save()

    # --- 한 바퀴 점검 ---
    def cycle(self, stop=None) -> None:
        self._krw = None
        unit = int(self.s.get("unit", 60))
        tf = _tf_for_unit(unit)
        use_dc = bool(self.s.get("dead_cross", True))
        self.refresh_balance()
        markets = self.universe()
        if not markets:
            if self.s.get("target") == "watch":
                self.log("내 추가 종목이 없습니다. [종목 추가]로 코인을 먼저 담아 주세요.")
            else:
                self.log("감시할 종목이 없습니다.")
            return

        codes = [m["market"] for m in markets]
        positions = self.sub["positions"]
        held = list(positions.keys())
        try:
            tick = self.client.tickers(list(dict.fromkeys(codes + held)))
        except UpbitError as e:
            self.log("시세 조회 실패: {}".format(e))
            return
        self.last_tick = tick

        # 1) 보유 종목 청산 점검
        for market in held:
            if stop is not None and stop.is_set():
                return
            pos = positions.get(market)
            if not pos:
                continue
            price = (tick.get(market) or {}).get("trade_price")
            if not price:
                continue
            chg = (price / pos["entry_price"] - 1) * 100
            reason = None
            if chg <= -float(self.s.get("sl", 2.0)):
                reason = "손절"
            elif chg >= float(self.s.get("tp", 4.0)):
                reason = "익절"
            else:
                try:
                    candles = fetch_candles(self.client, market, tf=tf, count=100, live=False)
                    d = analyze_snapshot(candles, unit)
                    if d.get("ok"):
                        ind = d["ind"]
                        if use_dc and ind.get("vwma_cross") == "dead":
                            reason = "데드크로스"
                        elif ind.get("rsi") is not None and ind["rsi"] >= RSI_SELL:
                            reason = "RSI과열"
                except UpbitError as e:
                    self.log("{} 봉 조회 실패: {}".format(market, e))
            if reason:
                self.log("{} 청산 조건 충족: {} (현재 {}원, 수익률 {:+.2f}%)".format(
                    market, reason, fmt_price(price), chg))
                self.try_sell(market, price, reason)

        # 2) 신규 매수 신호 찾기
        slots = MAX_POSITIONS - len(positions)
        signal_keys = self.state.setdefault("signal_keys", {})
        for m in markets:
            if stop is not None and stop.is_set():
                return
            if slots <= 0:
                break
            market, name = m["market"], m.get("korean_name", "")
            if market in positions:
                continue
            try:
                candles = fetch_candles(self.client, market, tf=tf, count=100, live=False)
            except UpbitError as e:
                self.log("{} 봉 조회 실패: {}".format(market, e))
                continue
            if len(candles) < 25:
                continue
            d = analyze_snapshot(candles, unit)
            if not d.get("ok"):
                continue
            sig, sc, ind = d["signal"], d["score"], d["ind"]
            if sig["signal_type"] != "buy":
                continue
            key = "{}@{}@{}".format(market, unit, candles[-1]["t"].strftime("%Y-%m-%d %H:%M"))
            if signal_keys.get(market) == key:
                continue                      # 같은 봉에서 이미 시도함
            signal_keys[market] = key
            self.save()
            price = (tick.get(market) or {}).get("trade_price") or candles[-1]["close"]
            self.log("{} 매수 조건 충족({}분봉): {} / 겹침 {}".format(
                market, unit, " · ".join(sig["signal_reasons"][:2]), sc["grade_label"]))
            self._remember_signal(market, name, price, ind.get("rsi"),
                                  ind.get("volume_ratio"), sc)
            self.try_buy(market, name, price, {
                "rsi": ind.get("rsi"), "volume_ratio": ind.get("volume_ratio"),
                "score": sc["signal_score"], "grade": sc["grade_label"], "unit": unit})
            slots = MAX_POSITIONS - len(positions)

        # 3) 화면 갱신
        self.post_board(tick)

    def _remember_signal(self, market, name, price, r, vr, sc=None, chg=None):
        self.recent_signals = [x for x in self.recent_signals if x["market"] != market]
        self.recent_signals.insert(0, {
            "market": market, "name": name, "price": price, "rsi": r, "vol": vr,
            "score": (sc or {}).get("signal_score"), "grade": (sc or {}).get("grade_label"),
            "chg": chg, "time": now_kst().strftime("%H:%M:%S"),
        })
        self.recent_signals = self.recent_signals[:12]
        try:
            self.post("signals", self.signal_rows())
        except Exception:
            pass

    def signal_rows(self) -> list:
        return list(self.recent_signals)

    # --- 화면용 자료 ---
    def position_rows(self, tick=None) -> list:
        rows = []
        for market, p in self.sub["positions"].items():
            price = ((tick or {}).get(market) or {}).get("trade_price") or p["entry_price"]
            eval_krw = p["volume"] * price
            pnl_krw = eval_krw - p["amount_krw"]
            rate = (eval_krw / p["amount_krw"] - 1) * 100 if p["amount_krw"] else 0.0
            rows.append({
                "market": market, "name": p.get("korean_name", ""),
                "volume": fmt_vol(p["volume"]), "entry": fmt_price(p["entry_price"]),
                "price": fmt_price(price), "rate": "{:+.2f}%".format(rate),
                "eval": "{:,.0f}".format(eval_krw), "pnl": pnl_krw, "rate_num": rate,
                "score": p.get("score"),
            })
        return rows

    def summary_text(self, tick=None) -> str:
        rows = self.position_rows(tick)
        positions = self.sub["positions"]
        total_eval = total_cost = 0.0
        for market, p in positions.items():
            price = ((tick or {}).get(market) or {}).get("trade_price") or p["entry_price"]
            total_eval += p["volume"] * price
            total_cost += p["amount_krw"]
        d = self._daily()
        pnl = total_eval - total_cost
        rate = (total_eval / total_cost - 1) * 100 if total_cost else 0.0
        mode = "모의" if self.dry else "실전"
        try:
            cash_txt = "{}잔고 {:,.0f}원".format(mode, self.available_krw())
        except Exception:
            cash_txt = ""
        line1 = "보유 {}종목 · 평가 {:,.0f}원 · 평가손익 {:+,.0f}원({:+.2f}%)".format(
            len(rows), total_eval, pnl, rate)
        line2 = "{} · 오늘 실현손익 {:+,.0f}원({}건)".format(
            cash_txt, d["realized_krw"], d["trades"])
        return line1 + "  ·  " + line2

    def post_board(self, tick=None) -> None:
        try:
            self.post("positions", {"rows": self.position_rows(tick),
                                    "summary": self.summary_text(tick)})
        except Exception:
            pass

    def reset_dry(self) -> None:
        st = self.state.get("dry", {})
        st["positions"] = {}
        st["history"] = []
        st["daily"] = {}
        st["cash_krw"] = DRY_START_KRW
        self.state["dry"] = st
        save_state(self.state)
        self.sub = st
        self.post_board()

# ────────────────────────────────────────────────────────────
# 자동 업데이트 (GitHub raw 의 version.json 확인 → 새 파일로 교체)
# ────────────────────────────────────────────────────────────
UPDATE_OWNER = "uhu7186-alt"
# 저장소 이름이 바뀌어도 찾을 수 있게 순서대로 시도 (앞의 것이 실제 저장소)
UPDATE_REPOS = ("animated-memory", "dohu-signals")
UPDATE_REPO = "%s/%s" % (UPDATE_OWNER, UPDATE_REPOS[0])
UPDATE_BRANCH = "main"
UPDATE_BASE = (os.environ.get("UBAT_UPDATE_BASE")
               or "https://raw.githubusercontent.com/{}/{}/".format(UPDATE_REPO, UPDATE_BRANCH))


def update_bases():
    """version.json 을 찾을 주소 목록 (환경변수로 지정하면 그것만)."""
    if os.environ.get("UBAT_UPDATE_BASE"):
        return [UPDATE_BASE]
    out = [UPDATE_BASE]
    for repo in UPDATE_REPOS[1:]:
        b = "https://raw.githubusercontent.com/{}/{}/".format(repo, UPDATE_BRANCH)
        if b not in out:
            out.append(b)
    return out
if not UPDATE_BASE.endswith("/"):
    UPDATE_BASE += "/"
UPDATE_FILE = "업비트_자동매매.py"
APP_PATH = os.path.abspath(globals().get("__file__") or "")
UPDATE_TIMEOUT = 3.0        # version.json 은 3초 안에 안 오면 조용히 포기


def version_tuple(v) -> tuple:
    """'2.0.1' · 'v2.1' · '2.0.0-beta' → (2, 0, 1) 처럼 비교 가능한 숫자 3개."""
    parts = re.findall(r"\d+", str(v or ""))[:3]
    out = [int(p) for p in parts]
    while len(out) < 3:
        out.append(0)
    return tuple(out)


def _fetch_json(url: str, timeout: float = UPDATE_TIMEOUT):
    req = urllib.request.Request(url, headers={"User-Agent": UA,
                                               "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def _fetch_bytes(url: str, timeout: float = 20.0) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": UA,
                                               "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def fetch_update_info(timeout: float = UPDATE_TIMEOUT):
    """version.json 의 upbit 항목을 읽는다. 오프라인·404·형식 오류면 None (조용히)."""
    data, base = None, UPDATE_BASE
    for b in update_bases():
        try:
            data = _fetch_json(b + "version.json", timeout)
        except Exception:
            data = None
        if isinstance(data, dict):
            base = b
            break
    if not isinstance(data, dict):
        return None
    info = data.get("upbit") or data.get("업비트") or {}
    if not isinstance(info, dict):
        info = {}
    ver = info.get("version") or info.get("latest") or data.get("version")
    if not ver:
        return None
    name = str(info.get("file") or UPDATE_FILE)
    url = str(info.get("url") or "").strip()
    if not url:
        url = base + urllib.parse.quote(name)
    return {
        "version": str(ver).strip().lstrip("vV"),
        "url": url,
        "base": base,
        "file": name,
        "sha256": str(info.get("sha256") or "").strip().lower(),
        "notes": str(info.get("notes") or info.get("note") or "").strip(),
        "date": str(info.get("date") or "").strip(),
        "min": str(info.get("min") or "").strip(),
    }


def update_available(info=None, current: str = None):
    """새 버전이 있으면 info 를, 없으면 None."""
    if info is None:
        info = fetch_update_info()
    if not info:
        return None
    cur = current if current else APP_VERSION
    if version_tuple(info.get("version")) > version_tuple(cur):
        return info
    return None


def download_update(info: dict, target: str = None, timeout: float = 20.0) -> dict:
    """새 프로그램 파일을 받아 target(기본: 이 파일)을 교체한다.

    - 프로그램 파일인지 확인(APP_VERSION·main 함수) + 문법 검사
    - sha256 이 있으면 대조
    - 실패하면 기존 파일은 그대로 두고, 성공하면 원본을 .bak 으로 남긴다
    """
    target = target or APP_PATH
    url = (info or {}).get("url")
    if not url:
        return {"ok": False, "msg": "내려받을 주소가 없습니다", "version": info.get("version")}
    try:
        body = _fetch_bytes(url, timeout)
    except Exception as e:
        return {"ok": False, "msg": "내려받기 실패: {}".format(e), "version": info.get("version")}
    if len(body) < 20000:
        return {"ok": False, "msg": "내려받은 파일이 너무 작습니다 ({}바이트)".format(len(body)),
                "version": info.get("version")}
    text = body.decode("utf-8", "replace")
    if "APP_VERSION" not in text or "def main(" not in text:
        return {"ok": False, "msg": "프로그램 파일이 아닌 것 같습니다", "version": info.get("version")}
    want = (info.get("sha256") or "").lower()
    got = hashlib.sha256(body).hexdigest()
    if want and want != got:
        return {"ok": False, "msg": "파일 검증(sha256)이 맞지 않습니다", "version": info.get("version")}
    try:
        compile(body, target, "exec")
    except SyntaxError as e:
        return {"ok": False, "msg": "새 파일에 문법 오류가 있습니다: {}".format(e),
                "version": info.get("version")}
    tmp = target + ".new"
    bak = target + ".bak"
    try:
        with open(tmp, "wb") as f:
            f.write(body)
        if os.path.exists(target):
            try:
                shutil.copy2(target, bak)
            except Exception:
                pass
        os.replace(tmp, target)
    except Exception as e:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception:
            pass
        return {"ok": False, "msg": "파일을 바꾸지 못했습니다: {}".format(e),
                "version": info.get("version")}
    return {"ok": True, "version": info.get("version"), "path": target,
            "backup": bak if os.path.exists(bak) else "", "sha256": got}


def restart_program() -> bool:
    """업데이트 후 새 파일로 프로그램을 다시 켠다."""
    try:
        args = [sys.executable, APP_PATH] + [a for a in sys.argv[1:] if a != "--web-only"]
        os.execv(sys.executable, args)
        return True
    except Exception:
        return False


def check_update_cli() -> int:
    """--check-update : 현재/최신 버전만 확인하고 끝낸다."""
    info = fetch_update_info(5.0)
    print("현재 버전: v{}".format(APP_VERSION))
    if not info:
        print("새 버전 정보를 받지 못했습니다 (오프라인이거나 version.json 이 없습니다).")
        return 2
    newest = update_available(info)
    print("최신 버전: v{} ({}).".format(info.get("version"), info.get("date") or "-"))
    print("새 버전 있습니다." if newest else "이미 최신입니다.")
    if newest and newest.get("notes"):
        print("변경 내용:", newest["notes"])
    return 0 if newest else 1

# ────────────────────────────────────────────────────────────
# 웹 대시보드 (휴대폰·다른 PC에서 보기)
# ────────────────────────────────────────────────────────────
class WebHub:
    """웹서버가 쓰는 자료 묶음. GUI가 있으면 GUI 설정을 그대로 바라본다."""

    def __init__(self, cfg: dict = None):
        self.cfg = cfg if isinstance(cfg, dict) else load_config()
        self._scan = {}          # key -> (ts, payload)
        self._lock = threading.Lock()
        self.client = self._client()

    def _client(self) -> UpbitClient:
        keys = load_keys()
        st = self.cfg.get("settings") or {}
        return UpbitClient(st.get("access_key") or keys.get("access_key", ""),
                           st.get("secret_key") or keys.get("secret_key", ""))

    @property
    def settings(self) -> dict:
        return self.cfg.get("settings") or {}

    @property
    def watch(self) -> list:
        return _clean_watch_items(self.cfg.get("watchlist"))

    def scan(self, unit: int, scope: str, force: bool = False) -> dict:
        wkey = ",".join(sorted(watch_codes(self.watch)))
        key = "{}|{}|{}".format(unit, scope, wkey)
        with self._lock:
            hit = self._scan.get(key)
            if hit and not force and time.time() - hit[0] < 45:
                data = dict(hit[1])
                data["cached"] = True
                data["age"] = int(time.time() - hit[0])
                return data
        markets = build_universe(self.client, scope, self.watch)
        if not markets:
            return {"ok": False, "error": "감시 종목이 없습니다. 관심 종목을 먼저 추가해 주세요.",
                    "rows": [], "at": now_kst().strftime("%m-%d %H:%M:%S")}
        data = scan_markets(self.client, markets, unit, watch_codes(self.watch))
        data["scope"] = scope
        data["cached"] = False
        with self._lock:
            self._scan[key] = (time.time(), data)
        return data


def wallet_payload(hub: WebHub) -> dict:
    st = load_state()
    mode = (hub.settings.get("mode") or "dry")
    sub = st.get(mode) or {}
    positions = sub.get("positions") or {}
    ticks = {}
    if positions:
        try:
            ticks = hub.client.tickers(list(positions.keys()))
        except Exception:
            ticks = {}
    rows, total_eval, total_cost, unreal = [], 0.0, 0.0, 0.0
    for market, p in positions.items():
        price = (ticks.get(market) or {}).get("trade_price") or p.get("entry_price") or 0
        qty = float(p.get("volume") or 0)
        cost = float(p.get("amount_krw") or 0)
        ev = qty * price
        rate = (ev / cost - 1) * 100 if cost else 0.0
        total_eval += ev
        total_cost += cost
        unreal += ev - cost
        rows.append({"market": market, "name": p.get("korean_name") or market,
                     "volume": fmt_vol(qty), "entry": fmt_price(p.get("entry_price")),
                     "price": fmt_price(price), "rate": round(rate, 2),
                     "eval": round(ev), "pnl": round(ev - cost),
                     "score": p.get("score"), "entry_time": p.get("entry_time")})
    cash = sub.get("cash_krw") if mode == "dry" else None
    daily = (sub.get("daily") or {}).get(now_kst().strftime("%Y-%m-%d")) or {}
    return {
        "ok": True, "mode": mode, "mode_label": "모의매매" if mode == "dry" else "실전매매",
        "positions": rows, "cash": cash, "total_eval": round(total_eval),
        "total_cost": round(total_cost), "unrealized": round(unreal),
        "rate": round((total_eval / total_cost - 1) * 100, 2) if total_cost else 0.0,
        "daily_pnl": round(daily.get("realized_krw") or 0),
        "daily_trades": daily.get("trades") or 0,
        "max_positions": MAX_POSITIONS,
        "history": (sub.get("history") or [])[-8:][::-1],
        "at": now_kst().strftime("%m-%d %H:%M:%S"),
    }


DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>업비트 자동매매 · 웹</title>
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
  header{background:var(--head);color:#fff;padding:12px 16px;display:flex;align-items:center;gap:10px;flex-wrap:wrap}
  header .t{font-size:19px;font-weight:800;letter-spacing:-.3px}
  header .s{color:#8fa1c0;font-size:12px}
  header .sp{flex:1}
  .btn{border:1px solid transparent;border-radius:9px;padding:8px 12px;font-size:13px;font-weight:700;
       cursor:pointer;background:#25324a;color:#dfe7f5}
  .btn:hover{background:#31415e}
  .btn.on{background:#2f6b4f;color:#fff}
  .wrap{padding:14px;max-width:1440px;margin:0 auto}
  .topbar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:10px}
  select{border:1px solid #c9d2e2;border-radius:9px;padding:8px 10px;font-size:13px;font-family:inherit;
         background:#fbfcff;color:var(--text);outline:none}
  .chips{display:flex;gap:6px;flex-wrap:wrap}
  .chip{border:1px solid var(--line);background:#f7f9fd;border-radius:20px;padding:6px 11px;font-size:12.5px;
        font-weight:800;color:#4a566b;cursor:pointer;white-space:nowrap}
  .chip.on{background:var(--head);color:#fff;border-color:var(--head)}
  .note{color:var(--dim);font-size:12px}
  .main{display:grid;grid-template-columns:minmax(340px,460px) 1fr;gap:12px;align-items:start}
  .card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:12px;margin-bottom:12px}
  table{width:100%;border-collapse:collapse;font-size:13px}
  th{font-size:11.5px;color:var(--dim);text-align:right;padding:6px 4px;border-bottom:1px solid var(--line);font-weight:700}
  th:first-child,td:first-child{text-align:left}
  td{padding:8px 4px;border-bottom:1px solid #f0f3f8;text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}
  tbody tr{cursor:pointer} tbody tr:hover{background:#f6f8fd} tbody tr.sel{background:#eaf1ff}
  .nm{font-weight:800} .code{font-size:11px;color:var(--dim);font-weight:600}
  .sig{display:inline-block;padding:2px 7px;border-radius:6px;font-size:11px;font-weight:800;color:#fff}
  .sig.buy{background:var(--buy)} .sig.tp{background:var(--tp)} .sig.sell{background:var(--sell)}
  .sig.hold{background:var(--hold)}
  .grade{display:inline-block;padding:2px 7px;border-radius:6px;font-size:11px;font-weight:800;color:#fff}
  .g-strong{background:#e03131} .g-good{background:#e8590c} .g-watch{background:#8a94a6} .g-none{background:#c8d0dd;color:#5a6678}
  .charthead{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:8px}
  .charthead .nm{font-size:18px} .charthead .pr{font-size:20px;font-weight:800}
  .badges{display:flex;gap:6px;flex-wrap:wrap;margin-left:auto}
  .pb{padding:4px 9px;border-radius:8px;font-size:11.5px;font-weight:800;color:#fff}
  #chart{width:100%;height:340px;display:block;touch-action:none}
  .ctl{display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin-bottom:6px}
  .tf{border:1px solid var(--line);background:#f7f9fd;border-radius:8px;padding:5px 9px;font-size:12px;
      font-weight:800;color:#4a566b;cursor:pointer}
  .tf.on{background:#dfe8ff;border-color:#9fb8f5;color:#173a7a}
  .grp{font-size:11px;color:var(--dim);font-weight:800;margin:0 2px 0 6px}
  .kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(104px,1fr));gap:8px;margin-top:10px}
  .kpi{background:#f8fafd;border:1px solid var(--line);border-radius:10px;padding:7px 9px}
  .kpi .k{font-size:11px;color:var(--dim);font-weight:700}
  .kpi .v{font-size:13.5px;font-weight:800;margin-top:2px}
  .cross{font-size:12px;color:#4a566b;margin-top:8px;min-height:18px}
  .up{color:var(--up)} .down{color:var(--down)} .flat{color:var(--dim)}
  .tdays{display:grid;grid-template-columns:repeat(7,1fr);gap:5px}
  .tday{background:#f8fafd;border:1px solid var(--line);border-radius:9px;padding:5px 2px;text-align:center}
  .tday.best{background:#eaf7ef;border-color:#7fc79b}
  .tday.worst{background:#fdeeee;border-color:#e6a6a6}
  .tday .d{font-size:11px;color:var(--dim);font-weight:800}
  .tday .w{font-size:13.5px;font-weight:800}
  .tday .a{font-size:10.5px;font-weight:700}
  .ttl{font-size:13.5px;font-weight:800;margin:0 0 8px}
  .line{font-size:12.5px;margin:4px 0;line-height:1.5}
  .empty{color:var(--dim);font-size:12.5px;padding:10px 2px}
  .tot{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:8px;margin-bottom:10px}
  .tot .c{background:#f8fafd;border:1px solid var(--line);border-radius:10px;padding:9px 11px}
  .tot .k{font-size:11px;color:var(--dim);font-weight:700}
  .tot .v{font-size:17px;font-weight:800;margin-top:3px}
  @media(max-width:980px){ .main{grid-template-columns:1fr} #chart{height:300px} }
  @media(max-width:560px){ .tdays{grid-template-columns:repeat(4,1fr)} .tday .w{font-size:12.5px}
    .tday .a{font-size:10px} table{font-size:12.5px} .kpis{grid-template-columns:repeat(3,1fr)} }
</style>
</head>
<body>
<header>
  <div class="t">업비트 자동매매</div>
  <div class="s" id="sub">웹 대시보드 · 스캔 · 차트 · 보유현황</div>
  <div class="sp"></div>
  <button class="btn" id="liveBtn">LIVE 2초 ○</button>
  <button class="btn" id="refreshBtn">새로고침</button>
</header>
<div class="wrap">
  <div class="topbar">
    <span class="note">거래 봉</span>
    <select id="unitSel">
      <option value="5">5분봉</option><option value="15">15분봉</option>
      <option value="30">30분봉</option><option value="60" selected>1시간봉</option>
      <option value="240">4시간봉</option>
    </select>
    <span class="note">감시</span>
    <select id="scopeSel">
      <option value="top18" selected>거래대금 상위 18</option>
      <option value="top40">거래대금 상위 40</option>
      <option value="watch">내 종목만</option>
      <option value="all">전체 마켓</option>
    </select>
    <div class="chips" id="filters"></div>
    <span class="note" id="scanNote">불러오는 중…</span>
  </div>
  <div class="main">
    <div>
      <div class="card">
        <div class="ttl">신호 스캔 <span class="note" id="scanAt"></span></div>
        <table>
          <thead><tr><th>코인</th><th>신호</th><th>겹침</th><th>현재가</th><th>24h</th><th>RSI</th></tr></thead>
          <tbody id="rows"></tbody>
        </table>
        <div class="empty" id="rowsEmpty">신호를 계산하는 중…</div>
      </div>
      <div class="card">
        <div class="ttl">보유 현황 <span class="note" id="walletMode"></span></div>
        <div class="tot" id="walletTot"></div>
        <table>
          <thead><tr><th>코인</th><th>수량</th><th>매수가</th><th>현재가</th><th>수익률</th></tr></thead>
          <tbody id="posRows"></tbody>
        </table>
        <div class="empty" id="posEmpty">보유 종목이 없습니다.</div>
      </div>
    </div>
    <div>
      <div class="card">
        <div class="charthead">
          <div>
            <div class="nm" id="cName">코인을 선택하세요</div>
            <div class="note" id="cMeta">왼쪽 목록에서 종목을 누르면 차트가 나옵니다</div>
          </div>
          <div class="pr" id="cPrice"></div>
          <div class="badges" id="cBadges"></div>
        </div>
        <div class="ctl" id="tfBar"></div>
        <canvas id="chart"></canvas>
        <div class="cross" id="crossLine">차트를 좌우로 끌면 과거 봉을 볼 수 있습니다 · 마우스를 올리면 그 봉의 사유가 나옵니다</div>
        <div class="kpis" id="kpis"></div>
      </div>
      <div class="card">
        <div class="ttl">매매 타이밍 <span class="note" id="timingSrc"></span></div>
        <div class="tdays" id="timingDays"></div>
        <div id="timingLines" class="line"></div>
        <div class="line" id="timingTip" style="color:#6b7789"></div>
      </div>
    </div>
  </div>
</div>
<script>
const state = {unit:60, scope:'top18', filter:'all', sel:null, tf:'15m', live:false,
               rows:[], viewN:90, viewEnd:null, chart:null, crossIdx:null};
const $ = s => document.querySelector(s);
function esc(s){ return String(s==null?'':s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c])); }
function fmt(v,d){ if(v==null||isNaN(v)) return '-';
  let n = Number(v); const a = Math.abs(n);
  if(d==null) d = a>=1000?0:(a>=100?1:(a>=1?2:4));
  return n.toLocaleString('ko-KR',{minimumFractionDigits:d,maximumFractionDigits:d}); }
function pct(v){ return v==null?'-':(v>0?'+':'')+Number(v).toFixed(2)+'%'; }
function cls(v){ return v>0?'up':(v<0?'down':'flat'); }
async function api(p){
  const r = await fetch(p, {cache:'no-store'});
  if(!r.ok) throw new Error('HTTP '+r.status);
  return await r.json();
}

/* ── 필터 ── */
const FILTERS = [['all','전체'],['strong','강력·유망(2개+)'],['buy','매수'],['tp','익절'],['sell','매도'],['watch','관심']];
function renderFilters(){
  $('#filters').innerHTML = FILTERS.map(([k,t]) =>
    `<div class="chip ${state.filter===k?'on':''}" data-f="${k}">${t}</div>`).join('');
  document.querySelectorAll('[data-f]').forEach(el => el.onclick = () => {
    state.filter = el.dataset.f; renderFilters(); renderRows(); });
}
function visible(){
  if(state.filter==='all') return state.rows;
  if(state.filter==='strong') return state.rows.filter(r => (r.signal_score||0) >= 2);
  if(state.filter==='buy') return state.rows.filter(r => r.signal_type==='buy');
  if(state.filter==='tp') return state.rows.filter(r => r.signal_type==='take_profit');
  if(state.filter==='sell') return state.rows.filter(r => r.signal_type==='sell'||r.signal_type==='stop_loss');
  if(state.filter==='watch') return state.rows.filter(r => r.is_watch);
  return state.rows;
}
function renderRows(){
  const rows = visible();
  $('#rowsEmpty').style.display = rows.length ? 'none' : 'block';
  if(!rows.length) $('#rowsEmpty').textContent = '조건에 맞는 종목이 없습니다.';
  $('#rows').innerHTML = rows.map(r => {
    const g = r.signal_grade || 'none';
    return `<tr data-m="${r.market}" class="${state.sel===r.market?'sel':''}">
      <td><span class="nm">${esc(r.korean_name)}</span><div class="code">${esc(r.market)}</div></td>
      <td><span class="sig ${r.signal_type==='take_profit'?'tp':(r.signal_type==='stop_loss'?'sell':r.signal_type)}">${esc(r.signal_label)}</span></td>
      <td><span class="grade g-${g}">${esc(r.grade_label||'-')}</span></td>
      <td>${fmt(r.price)}</td>
      <td class="${cls(r.change_24h)}">${pct(r.change_24h)}</td>
      <td>${r.rsi==null?'-':Number(r.rsi).toFixed(1)}</td></tr>`;
  }).join('');
  document.querySelectorAll('#rows tr').forEach(tr => tr.onclick = () => selectCoin(tr.dataset.m));
}

/* ── 스캔 ── */
let scanBusy = false;
async function loadScan(force){
  if(scanBusy) return; scanBusy = true;
  $('#scanNote').textContent = '신호를 계산하는 중…';
  try{
    const d = await api(`/api/scan?unit=${state.unit}&scope=${state.scope}&refresh=${force?'1':'0'}`);
    if(d.error){ $('#scanNote').textContent = d.error; $('#rowsEmpty').textContent = d.error;
      $('#rowsEmpty').style.display='block'; return; }
    state.rows = d.rows || [];
    $('#scanAt').textContent = `${d.at||''} · ${state.rows.length}종목 · 매수 ${d.buy_count||0} · 익절 ${d.tp_count||0} · 강력 ${d.strong_count||0}`;
    $('#scanNote').textContent = d.cached ? `캐시 ${d.age}초 전` : `방금 계산 (${d.elapsed||0}초)`;
    renderRows();
    if(!state.sel && state.rows.length) selectCoin(state.rows[0].market);
  }catch(e){ $('#scanNote').textContent = '스캔 실패: '+e.message; }
  finally{ scanBusy = false; }
}

/* ── 차트 ── */
function renderTFs(){
  const groups = [['단기',['1m','5m','15m']],['중기',['60m','240m']],['장기',['1d']]];
  const labels = {'1m':'1분','5m':'5분','15m':'15분','60m':'60분','240m':'4시간','1d':'일봉'};
  $('#tfBar').innerHTML = groups.map(([g,tfs]) =>
    `<span class="grp">${g}</span>` + tfs.map(k =>
      `<div class="tf ${state.tf===k?'on':''}" data-tf="${k}">${labels[k]}</div>`).join('')).join('');
  document.querySelectorAll('[data-tf]').forEach(el => el.onclick = () => {
    state.tf = el.dataset.tf; state.viewEnd = null; renderTFs();
    if(state.sel) loadChart();
  });
}
function prepare(cv){
  const dpr = window.devicePixelRatio || 1;
  const w = cv.clientWidth || 600, h = cv.clientHeight || 340;
  cv.width = Math.round(w*dpr); cv.height = Math.round(h*dpr);
  const ctx = cv.getContext('2d');
  ctx.setTransform(dpr,0,0,dpr,0,0);
  return {ctx,w,h};
}
function sliceView(p){
  const cs = p.candles || [];
  const n = Math.min(cs.length, Math.max(20, state.viewN));
  let end = state.viewEnd==null ? cs.length : Math.max(n, Math.min(cs.length, state.viewEnd));
  return {cs, n, s0: end-n, end};
}
function drawChart(){
  const p = state.chart; const cv = $('#chart');
  const {ctx,w,h} = prepare(cv);
  ctx.clearRect(0,0,w,h);
  if(!p){ ctx.fillStyle='#8a94a6'; ctx.font='13px sans-serif'; ctx.textAlign='center';
    ctx.fillText('종목을 선택하면 차트가 나옵니다', w/2, h/2); return; }
  const {cs, n, s0} = sliceView(p);
  if(!cs.length) return;
  const bars = cs.slice(s0, s0+n);
  const L = p.lines || {};
  const cut = arr => (arr||[]).slice(s0, s0+n);
  const ma5 = cut(L.ma5), ma20 = cut(L.ma20), bu = cut(L.bb_up), bd = cut(L.bb_dn);
  const va = cut(p.vol_avg);
  const padL=6, padR=62, padT=22, padB=20;
  const volH = Math.round((h-padT-padB)*0.22), priceH = h-padT-padB-volH-8;
  const plotW = w-padL-padR, step = plotW/n, bw = Math.max(1.4, step*0.62);
  let lo=Infinity, hi=-Infinity;
  bars.forEach(b => { lo=Math.min(lo,b.low); hi=Math.max(hi,b.high); });
  [...bu,...bd].forEach(v => { if(v!=null){ lo=Math.min(lo,v); hi=Math.max(hi,v);} });
  const padv=(hi-lo)*0.06||1; lo-=padv; hi+=padv;
  const Y = v => padT+(hi-v)/(hi-lo)*priceH;
  const X = i => padL+step*i+step/2;

  // 타점 하이라이트 띠
  (p.markers||[]).forEach(m => {
    const i = m.i - s0;
    if(i<0||i>=n) return;
    const col = m.kind==='buy' ? 'rgba(224,49,49,.06)' : (m.kind==='tp' ? 'rgba(18,138,75,.06)' : 'rgba(28,111,214,.06)');
    ctx.fillStyle = col;
    ctx.fillRect(X(i)-Math.max(1.5,bw*0.28), padT, Math.max(3,bw*0.56), priceH+volH+8);
  });
  // 그리드
  ctx.font='11px "Malgun Gothic",sans-serif'; ctx.textBaseline='middle';
  for(let g=0; g<=4; g++){
    const v = lo+(hi-lo)*g/4, y = Y(v);
    ctx.strokeStyle='#eef1f7'; ctx.beginPath(); ctx.moveTo(padL,y); ctx.lineTo(w-padR,y); ctx.stroke();
    ctx.fillStyle='#8a94a6'; ctx.textAlign='left'; ctx.fillText(fmt(v, v>1000?0:2), w-padR+6, y);
  }
  // 볼린저
  ctx.beginPath(); let started=false;
  bu.forEach((v,i)=>{ if(v==null) return; const y=Y(v),x=X(i); if(!started){ctx.moveTo(x,y);started=true;} else ctx.lineTo(x,y); });
  for(let i=bd.length-1;i>=0;i--){ if(bd[i]==null) continue; ctx.lineTo(X(i),Y(bd[i])); }
  if(started){ ctx.closePath(); ctx.fillStyle='rgba(169,183,208,.13)'; ctx.fill();
    ctx.strokeStyle='#b9c4d8'; ctx.setLineDash([3,3]); ctx.stroke(); ctx.setLineDash([]); }
  // 거래량
  const vmax = Math.max(...bars.map(b=>b.volume||0), 1);
  const vbase = padT+priceH+8+volH;
  bars.forEach((b,i)=>{
    const hh = Math.max(1,(b.volume||0)/vmax*volH);
    ctx.fillStyle = b.close>=b.open ? 'rgba(224,49,49,.32)' : 'rgba(28,111,214,.32)';
    ctx.fillRect(X(i)-bw/2, vbase-hh, bw, hh);
  });
  // 20봉 평균 거래량선
  ctx.strokeStyle='#9aa7bd'; ctx.lineWidth=1.2; ctx.beginPath(); let st=false;
  va.forEach((v,i)=>{ if(v==null) return; const x=X(i), y=vbase-Math.min(1,v/vmax)*volH;
    if(!st){ctx.moveTo(x,y);st=true;} else ctx.lineTo(x,y); });
  ctx.stroke();
  // 캔들
  bars.forEach((b,i)=>{
    const c = b.close>=b.open ? '#e03131' : '#1c6fd6'; const x=X(i);
    ctx.strokeStyle=c; ctx.lineWidth=1; ctx.beginPath(); ctx.moveTo(x,Y(b.high)); ctx.lineTo(x,Y(b.low)); ctx.stroke();
    const y1=Y(Math.max(b.open,b.close)), y2=Y(Math.min(b.open,b.close));
    ctx.fillStyle=c; ctx.fillRect(x-bw/2, y1, bw, Math.max(1,y2-y1));
  });
  // 이평선
  const line=(arr,color,wd)=>{ ctx.strokeStyle=color; ctx.lineWidth=wd; ctx.beginPath();
    let s=false; arr.forEach((v,i)=>{ if(v==null) return; const x=X(i),y=Y(v);
      if(!s){ctx.moveTo(x,y);s=true;} else ctx.lineTo(x,y); }); ctx.stroke(); };
  line(ma5,'#f08c00',1.4); line(ma20,'#7048e8',1.6);
  // 타점 화살표
  (p.markers||[]).forEach(m=>{
    const i=m.i-s0; if(i<0||i>=n) return; const x=X(i);
    ctx.font='bold 12px sans-serif'; ctx.textAlign='center'; ctx.textBaseline='middle';
    if(m.kind==='buy'){ ctx.fillStyle='#e03131'; ctx.fillText('▲', x, Math.min(padT+priceH+2, Y(m.y)+11)); }
    else if(m.kind==='tp'){ ctx.fillStyle='#128a4b'; ctx.fillText('▼', x, Math.max(padT+2, Y(m.y)-12)); }
    else { ctx.fillStyle='#1c6fd6'; ctx.fillText('▼', x, Math.max(padT+2, Y(m.y)-12)); }
  });
  // 현재가
  if(p.price){ const y=Y(p.price);
    if(y>=padT && y<=padT+priceH){
      ctx.strokeStyle='#b7c2d6'; ctx.setLineDash([4,3]); ctx.beginPath();
      ctx.moveTo(padL,y); ctx.lineTo(w-padR,y); ctx.stroke(); ctx.setLineDash([]);
      ctx.fillStyle='#1b2434'; ctx.fillRect(w-padR+2,y-8,padR-4,16);
      ctx.fillStyle='#fff'; ctx.textAlign='left'; ctx.font='bold 11px sans-serif';
      ctx.fillText(fmt(p.price, p.price>1000?0:2), w-padR+5, y);
    }
  }
  // 범례
  ctx.font='10.5px "Malgun Gothic",sans-serif'; ctx.textAlign='left'; ctx.textBaseline='top';
  ctx.fillStyle='#f08c00'; ctx.fillText('─ MA5', padL+2, 3);
  ctx.fillStyle='#7048e8'; ctx.fillText('─ MA20', padL+52, 3);
  ctx.fillStyle='#8a94a6'; ctx.fillText('▨ 볼린저', padL+112, 3);
  ctx.fillStyle='#9aa7bd'; ctx.fillText('— vol20평균', padL+176, 3);
  ctx.fillStyle='#e03131'; ctx.fillText('▲ 매수', padL+258, 3);
  ctx.fillStyle='#128a4b'; ctx.fillText('▼ 익절', padL+310, 3);
  ctx.fillStyle='#1c6fd6'; ctx.fillText('▼ 매도', padL+362, 3);
  // 시간축
  ctx.textBaseline='alphabetic'; ctx.fillStyle='#8a94a6'; ctx.textAlign='center';
  const lab = ts => { const d=new Date(ts*1000);
    const mm=String(d.getMonth()+1).padStart(2,'0'), dd=String(d.getDate()).padStart(2,'0');
    const hh=String(d.getHours()).padStart(2,'0'), mi=String(d.getMinutes()).padStart(2,'0');
    return (p.tf==='1d') ? `${mm}.${dd}` : `${mm}.${dd} ${hh}:${mi}`; };
  for(let k=0;k<5;k++){ const i=Math.round((n-1)*k/4); if(!bars[i]) continue;
    ctx.fillText(lab(bars[i].ts), Math.min(w-padR-24, Math.max(padL+24, X(i))), h-4); }
  // 크로스헤어
  if(state.crossIdx!=null){
    const i = state.crossIdx - s0;
    if(i>=0 && i<n){
      const x = X(i);
      ctx.strokeStyle='#5a6678'; ctx.setLineDash([3,3]); ctx.beginPath();
      ctx.moveTo(x,padT); ctx.lineTo(x,padT+priceH); ctx.stroke(); ctx.setLineDash([]);
      const b = bars[i];
      ctx.fillStyle='#1b2434'; ctx.font='10px "Malgun Gothic",sans-serif'; ctx.textAlign='center';
      ctx.fillRect(x-30, padT+priceH+2, 60, 14);
      ctx.fillStyle='#fff'; ctx.fillText(fmt(b.close, b.close>1000?0:2), x, padT+priceH+13);
    }
  }
}
function barReason(i){
  const p = state.chart; if(!p) return '';
  const cs = p.candles; if(i<0||i>=cs.length) return '';
  const b = cs[i], L = p.lines||{};
  const g = k => (L[k]||[])[i];
  const parts = [];
  parts.push(`${cs[i].t} · 시 ${fmt(b.open)} / 고 ${fmt(b.high)} / 저 ${fmt(b.low)} / 종 ${fmt(b.close)}`);
  if(g('rsi')!=null) parts.push(`RSI ${Number(g('rsi')).toFixed(1)}`);
  if(g('ma5')!=null && g('ma20')!=null) parts.push(`MA5 ${fmt(g('ma5'))} ${g('ma5')>=g('ma20')?'▲MA20':'▼MA20'}`);
  const va = (p.vol_avg||[])[i];
  if(va) parts.push(`거래량 ${(b.volume/va).toFixed(1)}배(20봉평균)`);
  if(g('bb_dn')!=null && g('bb_up')!=null && g('bb_up')>g('bb_dn'))
    parts.push(`볼린저 위치 ${Math.round((b.close-g('bb_dn'))/(g('bb_up')-g('bb_dn'))*100)}%`);
  if(g('macd')!=null && g('macd_sig')!=null){
    const d0 = (L.macd[i-1]!=null && L.macd_sig[i-1]!=null) ? L.macd[i-1]-L.macd_sig[i-1] : null;
    const d1 = g('macd')-g('macd_sig');
    parts.push(d1>=0 ? (d0!=null&&d0<0 ? 'MACD 골든크로스' : 'MACD 양수') : (d0!=null&&d0>=0 ? 'MACD 데드크로스' : 'MACD 음수'));
  }
  const mk = (p.markers||[]).find(m => m.i===i);
  if(mk) parts.push(`[${mk.label}] ${mk.reason}`);
  return parts.join(' · ');
}
function renderKpis(){
  const p = state.chart; if(!p){ $('#kpis').innerHTML=''; return; }
  const ind = p.ind || {}, sc = p.score || {};
  const items = [
    ['RSI(14)', ind.rsi==null?'-':Number(ind.rsi).toFixed(1)],
    ['VWMA5', ind.vwma5==null?'-':fmt(ind.vwma5)],
    ['VWMA20', ind.vwma20==null?'-':fmt(ind.vwma20)],
    ['거래량 배수', ind.volume_ratio==null?'-':Number(ind.volume_ratio).toFixed(1)+'배'],
    ['MACD', ind.macd==null?'-':fmt(ind.macd,3)],
    ['볼린저 위치', ind.bb_pos==null?'-':Math.round(ind.bb_pos)+'%'],
    ['겹침 점수', (sc.grade_label||'-')],
  ];
  $('#kpis').innerHTML = items.map(([k,v])=>`<div class="kpi"><div class="k">${k}</div><div class="v">${esc(v)}</div></div>`).join('');
}
async function loadChart(){
  if(!state.sel) return;
  try{
    const p = await api(`/api/chart?market=${encodeURIComponent(state.sel)}&tf=${state.tf}`);
    if(p.error){ $('#crossLine').textContent = p.error; return; }
    state.chart = p;
    $('#cName').textContent = p.korean_name || p.market;
    $('#cMeta').textContent = `${p.market} · ${p.tf_label} · ${p.at} 갱신${p.live_open?' · 진행 중 봉 포함':''}`;
    $('#cPrice').innerHTML = `${fmt(p.price)}원 <span class="${cls(p.change_24h)}" style="font-size:13px">${pct(p.change_24h)}</span>`;
    drawChart(); renderKpis();
    if(state.crossIdx==null){
      const s = p.signal||{}, sc = p.score||{};
      state.crossIdx = p.closed_idx;
      $('#crossLine').textContent = `현재 ${s.signal_label||''} · ${(s.signal_reasons||[]).join(' · ')} · 겹침 ${sc.grade_label||'-'}`;
    } else if(state.crossIdx >= 0){
      $('#crossLine').textContent = barReason(state.crossIdx);
    }
  }catch(e){ $('#crossLine').textContent = '차트를 불러오지 못했습니다: '+e.message; }
}
async function loadBadges(){
  if(!state.sel) return;
  try{
    const d = await api(`/api/badges?market=${encodeURIComponent(state.sel)}`);
    $('#cBadges').innerHTML = ['short','mid','long'].map(k => {
      const b = d[k]; if(!b) return '';
      const col = b.signal_color || '#8a94a6';
      return `<span class="pb" style="background:${col}" title="${esc((b.reasons||[]).join(' / '))}">
        ${esc(b.label)} ${esc(b.signal_label)} <b>${b.signal_score||0}/4</b></span>`;
    }).join('');
  }catch(e){}
}
async function loadTiming(){
  if(!state.sel) return;
  const el = $('#timingDays');
  el.innerHTML = '<div class="empty">계산 중…</div>';
  try{
    const d = await api(`/api/timing?market=${encodeURIComponent(state.sel)}`);
    if(!d.ok){ el.innerHTML='<div class="empty">데이터가 부족합니다.</div>'; return; }
    $('#timingSrc').textContent = d.src || '';
    el.innerHTML = (d.weekday||[]).map(x => `
      <div class="tday ${x.best?'best':(x.worst?'worst':'')}">
        <div class="d">${esc(x.label)}</div>
        <div class="w ${x.win>=50?'up':'down'}">${Math.round(x.win)}%</div>
        <div class="a ${x.avg>0?'up':'down'}">${x.avg>=0?'+':''}${Number(x.avg).toFixed(2)}%</div></div>`).join('');
    const line = (t,hs)=> `<div><b style="color:#6b7789">${t}</b> ` +
      ((hs||[]).length ? hs.map(h=>`${esc(h.label)} ${Math.round(h.win)}%`).join(' · ') : '-') + '</div>';
    $('#timingLines').innerHTML = line('유망 시간', d.best_hours) + line('주의 시간', d.weak_hours);
    $('#timingTip').textContent = (d.best_day ? `추천: ${d.best_day}요일 강세 · ${d.worst_day}요일 약세. ` : '')
      + (d.tips||[]).join(' ');
  }catch(e){ el.innerHTML='<div class="empty">불러오지 못했습니다.</div>'; }
}
function selectCoin(m){
  state.sel = m; state.viewEnd = null; state.crossIdx = null; renderRows();
  loadChart(); loadBadges(); loadTiming();
}
/* ── 보유 현황 ── */
async function loadWallet(){
  try{
    const d = await api('/api/wallet');
    $('#walletMode').textContent = `${d.mode_label||''} · ${d.at||''}`;
    $('#walletTot').innerHTML = [
      ['보유', `${(d.positions||[]).length} / ${d.max_positions||3}종목`],
      ['평가금액', `${fmt(d.total_eval)}원`],
      ['평가손익', `${d.unrealized>0?'+':''}${fmt(d.unrealized)}원 (${pct(d.rate)})`],
      ['오늘 실현', `${d.daily_pnl>0?'+':''}${fmt(d.daily_pnl)}원`],
    ].map(([k,v])=>`<div class="c"><div class="k">${k}</div><div class="v">${v}</div></div>`).join('');
    const rows = d.positions||[];
    $('#posEmpty').style.display = rows.length ? 'none' : 'block';
    $('#posRows').innerHTML = rows.map(p=>`<tr>
      <td><span class="nm">${esc(p.name)}</span><div class="code">${esc(p.market)}</div></td>
      <td>${esc(p.volume)}</td><td>${esc(p.entry)}</td><td>${esc(p.price)}</td>
      <td class="${p.rate>0?'up':(p.rate<0?'down':'flat')}">${pct(p.rate)}</td></tr>`).join('');
  }catch(e){}
}
/* ── 차트 조작 ── */
(function bindChart(){
  const cv = () => $('#chart');
  let drag = null;
  document.addEventListener('DOMContentLoaded', bindNow);
  function bindNow(){
    const c = cv(); if(!c) return;
    c.addEventListener('mousedown', e => {
      drag = {x:e.clientX, end: (state.viewEnd==null ? (state.chart?state.chart.candles.length:0) : state.viewEnd), moved:false};
      c.style.cursor='grabbing';
    });
    window.addEventListener('mousemove', e => {
      const c2 = cv(); if(!c2 || !state.chart) return;
      const rect = c2.getBoundingClientRect();
      const w = rect.width, padL=6, padR=62;
      const {n,s0} = sliceView(state.chart);
      if(drag){
        const dx = e.clientX - drag.x;
        const step = (w-padL-padR)/n;
        const moved = Math.round(dx/step);
        if(Math.abs(dx)>3) drag.moved = true;
        const total = state.chart.candles.length;
        state.viewEnd = Math.max(n, Math.min(total, drag.end - moved));
        state.crossIdx = null; drawChart();
        return;
      }
      if(e.clientX>=rect.left && e.clientX<=rect.right && e.clientY>=rect.top && e.clientY<=rect.bottom){
        const x = e.clientX-rect.left;
        const step = (w-padL-padR)/n;
        const i = Math.floor((x-padL)/step);
        if(i>=0 && i<n){
          state.crossIdx = s0+i;
          drawChart();
          $('#crossLine').textContent = barReason(state.crossIdx);
        }
      }
    });
    window.addEventListener('mouseup', () => { drag=null; const c2=cv(); if(c2) c2.style.cursor='crosshair'; });
    c.addEventListener('wheel', e => {
      e.preventDefault();
      if(!state.chart) return;
      state.viewN = Math.round(Math.max(25, Math.min(200, state.viewN * (e.deltaY>0?1.15:0.87))));
      drawChart();
    }, {passive:false});
    c.style.cursor='crosshair';
  }
})();
$('#liveBtn').onclick = () => {
  state.live = !state.live;
  $('#liveBtn').textContent = state.live ? 'LIVE 2초 ●' : 'LIVE 2초 ○';
  $('#liveBtn').classList.toggle('on', state.live);
};
$('#refreshBtn').onclick = () => { loadScan(true); loadWallet(); if(state.sel) loadChart(); };
$('#unitSel').onchange = e => { state.unit = Number(e.target.value); loadScan(true); };
$('#scopeSel').onchange = e => { state.scope = e.target.value; loadScan(true); };
window.addEventListener('resize', () => drawChart());

/* ── 시작 ── */
renderFilters(); renderTFs();
api('/api/health').then(h => { $('#sub').textContent = `웹 대시보드 · v${h.version} · 포트 ${h.port} · ${h.app}`; }).catch(()=>{});
loadScan(false); loadWallet();
setInterval(() => { if(state.live){ loadChart(); loadWallet(); } }, 2000);
setInterval(() => { loadScan(false); loadWallet(); }, 30000);
</script>
</body>
</html>
"""


def make_handler(hub: WebHub, on_error=None):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "UpbitAutoWeb/2.0"

        def log_message(self, fmt, *args):
            pass

        def _send(self, code, body, ctype="application/json; charset=utf-8", extra=None):
            if isinstance(body, str):
                body = body.encode("utf-8")
            try:
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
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
            return (qs.get(key) or [default])[0]

        def do_GET(self):
            u = urllib.parse.urlparse(self.path)
            path, qs = u.path, urllib.parse.parse_qs(u.query)
            try:
                if path in ("/", "/index.html"):
                    return self._send(200, DASHBOARD_HTML, "text/html; charset=utf-8")
                if path == "/favicon.ico":
                    return self._send(204, b"", "image/x-icon")
                if path == "/api/health":
                    return self._json({"ok": True, "app": APP_NAME, "version": APP_VERSION,
                                       "time": int(time.time()),
                                       "port": self.server.server_address[1]})
                if path == "/api/watch":
                    return self._json({"ok": True, "watch": hub.watch,
                                       "settings": hub.settings})
                if path == "/api/markets":
                    mk = hub.client.markets(False, False)
                    q = self._q(qs, "q").strip()
                    out = []
                    for m in mk:
                        if q and q.upper() not in m["market"] and q not in (m.get("korean_name") or ""):
                            continue
                        out.append({"market": m["market"],
                                    "korean_name": m.get("korean_name") or m["market"],
                                    "warning": bool((m.get("market_event") or {}).get("warning"))})
                    return self._json({"ok": True, "items": out[:80]})
                if path == "/api/scan":
                    try:
                        unit = int(self._q(qs, "unit", "60"))
                    except Exception:
                        unit = 60
                    if unit not in TRADE_UNITS.values():
                        unit = 60
                    scope = self._q(qs, "scope", "top18")
                    if scope not in ("top18", "top40", "watch", "all"):
                        scope = "top18"
                    force = self._q(qs, "refresh", "0") in ("1", "true", "yes")
                    return self._json(hub.scan(unit, scope, force))
                if path == "/api/chart":
                    market = self._q(qs, "market").strip().upper()
                    if not market:
                        return self._json({"error": "market이 필요합니다"}, 400)
                    tf = self._q(qs, "tf", DEFAULT_TF)
                    data = chart_payload(hub.client, market, tf)
                    return self._json(data)
                if path == "/api/badges":
                    market = self._q(qs, "market").strip().upper()
                    if not market:
                        return self._json({"error": "market이 필요합니다"}, 400)
                    return self._json(period_badges(hub.client, market))
                if path == "/api/timing":
                    market = self._q(qs, "market").strip().upper()
                    if not market:
                        return self._json({"error": "market이 필요합니다"}, 400)
                    return self._json(timing_stats(hub.client, market))
                if path == "/api/wallet":
                    return self._json(wallet_payload(hub))
                return self._json({"error": "없는 주소입니다", "path": path}, 404)
            except Exception as e:
                if on_error:
                    on_error(e)
                return self._json({"error": str(e)}, 500)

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
                if path == "/api/watch":
                    action = (body.get("action") or "add").lower()
                    items = _clean_watch_items(hub.cfg.get("watchlist"))
                    code = str(body.get("market") or "").strip().upper()
                    if action == "remove":
                        items = [w for w in items if w["market"] != code]
                    else:
                        name = str(body.get("korean_name") or "").strip()
                        if not code.startswith("KRW-"):
                            code = "KRW-" + code
                        if not re.match(r"^KRW-[A-Z0-9]{1,15}$", code):
                            return self._json({"ok": False, "msg": "종목 코드가 올바르지 않습니다"}, 400)
                        if not any(w["market"] == code for w in items):
                            if not name:
                                name = (market_name_map(hub.client) or {}).get(code, code)
                            items.append({"market": code, "korean_name": name})
                    hub.cfg["watchlist"] = items
                    save_config(hub.cfg)
                    return self._json({"ok": True, "watch": _clean_watch_items(items)})
                return self._json({"error": "없는 주소입니다", "path": path}, 404)
            except Exception as e:
                if on_error:
                    on_error(e)
                return self._json({"error": str(e)}, 500)

        def do_OPTIONS(self):
            self._send(204, b"", extra={"Access-Control-Allow-Methods": "GET,POST,OPTIONS",
                                        "Access-Control-Allow-Headers": "Content-Type"})

    return Handler


class WebServer:
    """0.0.0.0:포트 에 뜨는 웹 대시보드. 포트가 사용 중이면 다음 포트로."""

    def __init__(self, hub: WebHub, port: int = 8586, host: str = "0.0.0.0"):
        self.hub = hub
        self.host = host
        self.base_port = int(port)
        self.port = None
        self.httpd = None
        self.thread = None
        self.last_error = ""
        self.on_error = None

    @property
    def running(self) -> bool:
        return self.httpd is not None

    def start(self, tries: int = 12):
        if self.running:
            return self.port
        handler = make_handler(self.hub, self.on_error)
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
        raise RuntimeError("포트를 열 수 없습니다 (사용 중): {}".format(self.last_error))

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

    def urls(self) -> dict:
        p = self.port or self.base_port
        return {"local": "http://localhost:{}".format(p),
                "lan": "http://{}:{}".format(local_ip(), p)}

# ────────────────────────────────────────────────────────────
# 화면 (tkinter) — tkinter 가 없으면 웹서버 모드로만 동작
# ────────────────────────────────────────────────────────────
try:
    import tkinter as tk
    from tkinter import ttk, messagebox
    TK_OK = True
except Exception:                      # tkinter 없는 파이썬(일부 리눅스)
    class _TkStub(object):
        def __init__(self, *a, **k):
            pass

        def __getattr__(self, name):
            return lambda *a, **k: None

    class _TkStubModule(object):
        Frame = Canvas = Toplevel = Button = Label = Entry = Checkbutton = Menu = _TkStub
        Tk = StringVar = BooleanVar = IntVar = _TkStub
        TclError = Exception

    tk = _TkStubModule()
    ttk = _TkStub()
    messagebox = _TkStub()
    TK_OK = False

FONT = "Malgun Gothic"
FONT_STACK = ("Malgun Gothic", "맑은 고딕", "Apple SD Gothic Neo", "Noto Sans CJK KR",
              "NanumGothic", "Noto Sans KR", "Segoe UI", "Tahoma", "DejaVu Sans")


def pick_font(root):
    global FONT
    try:
        import tkinter.font as tkfont
        have = set(tkfont.families(root))
        for f in FONT_STACK:
            if f in have:
                FONT = f
                break
    except Exception:
        pass
    return FONT


def _button(parent, text, command, bg="#eef2f9", fg=C_TEXT, size=10, bold=True,
            padx=10, pady=5, hover="#e3e9f4"):
    b = tk.Button(parent, text=text, command=command,
                  font=(FONT, size, "bold" if bold else "normal"),
                  bg=bg, fg=fg, activebackground=hover, activeforeground=fg,
                  relief="flat", bd=0, padx=padx, pady=pady, cursor="hand2")
    b.bind("<Enter>", lambda e: b.configure(bg=hover))
    b.bind("<Leave>", lambda e: b.configure(bg=bg))
    return b


class ScrollFrame(tk.Frame):
    """세로 스크롤 되는 영역."""

    def __init__(self, parent, bg=C_CARD, height=150):
        tk.Frame.__init__(self, parent, bg=bg)
        self.canvas = tk.Canvas(self, bg=bg, highlightthickness=0, height=height)
        self.canvas.pack(side="left", fill="both", expand=True)
        self.sb = ttk.Scrollbar(self, orient="vertical", command=self.canvas.yview)
        self.sb.pack(side="right", fill="y")
        self.inner = tk.Frame(self.canvas, bg=bg)
        self._win = self.canvas.create_window((0, 0), window=self.inner, anchor="nw")
        self.inner.bind("<Configure>", self._on_inner)
        self.canvas.bind("<Configure>", self._on_canvas)
        self.canvas.configure(yscrollcommand=self.sb.set)
        self.canvas.bind("<Enter>", self._wheel_on)
        self.canvas.bind("<Leave>", self._wheel_off)

    def _on_inner(self, _e=None):
        self.canvas.configure(scrollregion=self.canvas.bbox("all"))

    def _on_canvas(self, e):
        self.canvas.itemconfigure(self._win, width=e.width)

    def _wheel_on(self, _e=None):
        self.canvas.bind_all("<MouseWheel>", self._on_wheel)
        self.canvas.bind_all("<Button-4>", lambda e: self.canvas.yview_scroll(-3, "units"))
        self.canvas.bind_all("<Button-5>", lambda e: self.canvas.yview_scroll(3, "units"))

    def _wheel_off(self, _e=None):
        self.canvas.unbind_all("<MouseWheel>")
        self.canvas.unbind_all("<Button-4>")
        self.canvas.unbind_all("<Button-5>")

    def _on_wheel(self, e):
        self.canvas.yview_scroll(int(-1 * (e.delta / 120)), "units")

    def clear(self):
        for w in self.inner.winfo_children():
            w.destroy()


class App:
    def __init__(self, root, port: int = 8586, start_web: bool = False, host: str = "0.0.0.0"):
        self.root = root
        self.port = int(port)
        self.host = host
        self.q = queue.Queue()
        self.cfg = load_config()
        self.state = load_state()
        self.keys = load_keys()
        self.client = UpbitClient(self.keys.get("access_key", ""),
                                  self.keys.get("secret_key", ""))
        self.trader = None
        self.auto_thread = None
        self.stop_flag = threading.Event()
        self.scan_thread = None
        self.chart_thread = None
        self.busy = False
        self.running = False
        self.scan_rows = []
        self.scan_by_market = {}
        self.chart_data = None
        self.chart_token = None
        self.chart_loading = False
        self.selected = None
        self.view_n = 90
        self.view_end = None
        self.cross_idx = None
        self.drag = None
        self.press = None
        self.web = None
        self.update_info = None
        self.recent_signals = []
        self.tf_btns = {}
        self.filter_btns = {}
        self.pbadge = {}
        self.kpi = {}
        self.pcells = []
        self._dc_guard = False
        self.filter = "all"
        self.key_dialog_status = None

        self.watch_items = _clean_watch_items(self.cfg.get("watchlist"))
        self.hub = WebHub(self.cfg)
        self.hub.client = self.client

        self._build_vars()
        self._build_ui()
        self._render_watchlist()
        self._on_mode_change()
        self._show_saved_state()
        self.root.after(120, self._drain)
        self.root.after(2000, self._live_tick)
        self.root.after(1500, self.check_update_silent)
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)

        self.log("프로그램이 준비되었습니다. [지금 신호 찾기]로 매수 신호를 확인해 보세요.")
        self.log("기본은 모의매매입니다. 실제 돈이 나가지 않습니다.")
        if self.keys.get("access_key"):
            self.log("저장된 API 키(keys.json)를 불러왔습니다.")
        if self.watch_items:
            self.log("저장된 내 관심 종목 {}개: {}".format(
                len(self.watch_items), ", ".join(watch_codes(self.watch_items))))
        if start_web:
            self.root.after(400, self.toggle_web)

    # ════════════════════════════════════════════════ 변수
    def _build_vars(self):
        st = self.cfg.get("settings") or {}
        tf = st.get("chart_tf") if st.get("chart_tf") in TF_SPEC else DEFAULT_TF
        self.chart_tf = tf
        unit = int(st.get("unit") or 60)
        self.mode_var = tk.StringVar(value=(st.get("mode") or "dry"))
        self.amount_var = tk.StringVar(value=str(int(st.get("amount") or 50000)))
        self.tp_var = tk.StringVar(value=str(st.get("tp") or 4.0))
        self.sl_var = tk.StringVar(value=str(st.get("sl") or 2.0))
        self.unit_var = tk.StringVar(value=UNIT_NAMES.get(unit, "1시간봉"))
        target = st.get("target") or "top18"
        self.target_var = tk.StringVar(value={v: k for k, v in TARGET_TO_KEY.items()}.get(
            target, TARGET_TOP18))
        self.interval_var = tk.StringVar(value=st.get("interval") or "5분마다")
        self.preset_var = tk.StringVar(value=st.get("preset") or PRESET_BEST)
        self.dc_var = tk.BooleanVar(value=bool(st.get("dead_cross", True)))
        self.live_var = tk.BooleanVar(value=bool(st.get("live", True)))
        self.watch_var = tk.StringVar(value="")
        self.status_var = tk.StringVar(value="대기 중")
        self.banner_var = tk.StringVar(value="")
        self.hold_summary_var = tk.StringVar(value="보유 0종목")
        self.scan_sum_var = tk.StringVar(value="아직 스캔하지 않았습니다")
        self.cross_var = tk.StringVar(
            value="차트를 좌우로 끌면 과거 봉을 볼 수 있습니다 · 마우스를 올리면 그 봉의 사유가 나옵니다")
        self.cname_var = tk.StringVar(value="코인을 선택하세요")
        self.cmeta_var = tk.StringVar(value="왼쪽 목록에서 종목을 누르면 차트가 나옵니다")
        self.cprice_var = tk.StringVar(value="")
        self.cchg_var = tk.StringVar(value="")
        self.web_text_var = tk.StringVar(value="")
        self.key_status_var = tk.StringVar(value="")
        self.timing_src_var = tk.StringVar(value="")
        self.timing_best_var = tk.StringVar(value="유망 시간 -")
        self.timing_weak_var = tk.StringVar(value="주의 시간 -")
        self.timing_tip_var = tk.StringVar(value="")
        self._update_key_status()

    def _update_key_status(self):
        if self.keys.get("access_key") and self.keys.get("secret_key"):
            self.key_status_var.set("키 등록됨 ✓ 실전 가능")
        else:
            self.key_status_var.set("키 미등록 · 모의매매만")

    # ════════════════════════════════════════════════ 화면 만들기
    def _build_ui(self):
        pick_font(self.root)
        self.root.title("{} · PC용".format(APP_NAME))
        sw, sh = self.root.winfo_screenwidth(), self.root.winfo_screenheight()
        w = min(1480, max(1240, sw - 60))
        h = min(960, max(780, sh - 80))
        self.root.geometry("{}x{}".format(w, h))
        self.root.minsize(1200, 760)
        self.root.configure(bg=C_BG)

        style = ttk.Style()
        try:
            style.theme_use("clam")
        except Exception:
            pass
        style.configure("Treeview", font=(FONT, 9), rowheight=23, background="#ffffff",
                        fieldbackground="#ffffff")
        style.configure("Treeview.Heading", font=(FONT, 9, "bold"))
        style.configure("TCombobox", font=(FONT, 9))
        style.configure("TNotebook.Tab", font=(FONT, 9, "bold"), padding=(10, 5))

        root = self.root
        root.grid_columnconfigure(0, weight=0, minsize=650)
        root.grid_columnconfigure(1, weight=1)
        root.grid_rowconfigure(1, weight=1)

        self._build_header()

        left = tk.Frame(root, bg=C_BG)
        left.grid(row=1, column=0, sticky="nsew", padx=(10, 5), pady=(0, 10))
        left.grid_rowconfigure(2, weight=1)
        left.grid_columnconfigure(0, weight=1)
        self._build_settings(left)
        self._build_watch(left)
        self._build_scan(left)

        right = tk.Frame(root, bg=C_BG)
        right.grid(row=1, column=1, sticky="nsew", padx=(5, 10), pady=(0, 10))
        right.grid_rowconfigure(0, weight=3)
        right.grid_rowconfigure(1, weight=2, minsize=198)
        right.grid_columnconfigure(0, weight=1)
        self._build_chart(right)
        self._build_bottom(right)

    def _build_header(self):
        head = tk.Frame(self.root, bg=C_HEAD)
        head.grid(row=0, column=0, columnspan=2, sticky="ew", padx=10, pady=(10, 6))
        head.grid_columnconfigure(4, weight=1)

        tk.Label(head, text=APP_NAME, font=(FONT, 17, "bold"), bg=C_HEAD, fg="#ffffff"
                 ).grid(row=0, column=0, padx=(16, 8), pady=10)
        tk.Label(head, text="신호 겹침 점수 · 실시간 차트 · 웹 공유",
                 font=(FONT, 9), bg=C_HEAD, fg=C_HEAD_SUB
                 ).grid(row=0, column=1, padx=(0, 16), sticky="w")

        for text, val in (("모의매매 (안전)", "dry"), ("실전매매", "live")):
            rb = tk.Radiobutton(head, text=text, value=val, variable=self.mode_var,
                                command=self._on_mode_change, font=(FONT, 10, "bold"),
                                bg=C_HEAD, fg="#dfe7f5", activebackground=C_HEAD,
                                activeforeground="#ffffff", selectcolor="#25324a",
                                highlightthickness=0, bd=0)
            rb.grid(row=0, column=2 if val == "dry" else 3, padx=(0, 10))

        self.banner = tk.Label(head, textvariable=self.banner_var, font=(FONT, 9, "bold"),
                               bg="#1c3a2a", fg="#9ff0bf", anchor="w", padx=10, pady=6)
        self.banner.grid(row=0, column=4, sticky="ew", padx=(4, 10))

        self.update_btn = _button(head, "업데이트", self.check_update_clicked,
                                  bg="#25324a", fg="#dfe7f5", hover="#31415e", size=10)
        self.update_btn.grid(row=0, column=5, padx=(0, 6))
        self.web_btn = _button(head, "◎ IP 웹서버 켜기", self.toggle_web,
                               bg="#25324a", fg="#dfe7f5", hover="#31415e", size=10)
        self.web_btn.grid(row=0, column=6, padx=(0, 8))
        self.web_text = tk.Label(head, textvariable=self.web_text_var, font=(FONT, 9),
                                 bg=C_HEAD, fg="#9fb0cc", cursor="hand2")
        self.web_text.grid(row=0, column=7, padx=(0, 14), sticky="w")
        self.web_text.bind("<Button-1>", lambda e: self.copy_web_url())

    def _build_settings(self, parent):
        box = tk.LabelFrame(parent, text=" 설정 ", font=(FONT, 9, "bold"),
                            bg=C_CARD, fg="#4a566b", padx=10, pady=6, bd=1, relief="solid")
        box.grid(row=0, column=0, sticky="ew", pady=(0, 6))
        for c in range(9):
            box.grid_columnconfigure(c, weight=0)
        box.grid_columnconfigure(8, weight=1)

        tk.Label(box, text="프리셋", bg=C_CARD, font=(FONT, 9)).grid(row=0, column=0, sticky="e", padx=(2, 4))
        self.preset_box = ttk.Combobox(box, textvariable=self.preset_var, width=22,
                                       state="readonly", values=list(PRESETS.keys()),
                                       font=(FONT, 9))
        self.preset_box.grid(row=0, column=1, columnspan=2, sticky="w", pady=2)
        self.preset_box.bind("<<ComboboxSelected>>", lambda e: self._apply_preset())

        tk.Label(box, text="거래 봉", bg=C_CARD, font=(FONT, 9)).grid(row=0, column=3, sticky="e", padx=(10, 4))
        self.unit_box = ttk.Combobox(box, textvariable=self.unit_var, width=9, state="readonly",
                                     values=list(TRADE_UNITS.keys()), font=(FONT, 9))
        self.unit_box.grid(row=0, column=4, sticky="w")
        self.unit_box.bind("<<ComboboxSelected>>", lambda e: self._on_strategy_changed())

        self.dc_check = tk.Checkbutton(box, text="데드크로스 청산", variable=self.dc_var,
                                       command=self._on_strategy_changed, font=(FONT, 9),
                                       bg=C_CARD, activebackground=C_CARD, selectcolor=C_CARD)
        self.dc_check.grid(row=0, column=5, columnspan=3, sticky="w", padx=(12, 0))

        tk.Label(box, text="1회 주문", bg=C_CARD, font=(FONT, 9)).grid(row=1, column=0, sticky="e", padx=(2, 4), pady=2)
        self.amount_entry = tk.Entry(box, textvariable=self.amount_var, width=10,
                                     justify="right", font=(FONT, 9))
        self.amount_entry.grid(row=1, column=1, sticky="w")
        tk.Label(box, text="원", bg=C_CARD, font=(FONT, 9)).grid(row=1, column=2, sticky="w", padx=(2, 8))

        tk.Label(box, text="익절", bg=C_CARD, font=(FONT, 9)).grid(row=1, column=3, sticky="e", padx=(6, 4))
        self.tp_entry = tk.Entry(box, textvariable=self.tp_var, width=6, justify="right", font=(FONT, 9))
        self.tp_entry.grid(row=1, column=4, sticky="w")
        tk.Label(box, text="%", bg=C_CARD, font=(FONT, 9)).grid(row=1, column=5, sticky="w")

        tk.Label(box, text="손절", bg=C_CARD, font=(FONT, 9)).grid(row=1, column=6, sticky="e", padx=(6, 4))
        self.sl_entry = tk.Entry(box, textvariable=self.sl_var, width=6, justify="right", font=(FONT, 9))
        self.sl_entry.grid(row=1, column=7, sticky="w")
        tk.Label(box, text="%", bg=C_CARD, font=(FONT, 9)).grid(row=1, column=8, sticky="w")
        for w in (self.amount_entry, self.tp_entry, self.sl_entry):
            w.bind("<KeyRelease>", lambda e: self._on_strategy_changed())

        tk.Label(box, text="감시 대상", bg=C_CARD, font=(FONT, 9)).grid(row=2, column=0, sticky="e", padx=(2, 4), pady=2)
        self.target_box = ttk.Combobox(box, textvariable=self.target_var, width=17,
                                       state="readonly", values=TARGETS, font=(FONT, 9))
        self.target_box.grid(row=2, column=1, columnspan=2, sticky="w")
        self.target_box.bind("<<ComboboxSelected>>", lambda e: self._target_changed())

        tk.Label(box, text="점검", bg=C_CARD, font=(FONT, 9)).grid(row=2, column=3, sticky="e", padx=(6, 4))
        self.interval_box = ttk.Combobox(box, textvariable=self.interval_var, width=8,
                                         state="readonly", values=list(INTERVAL_LABELS.keys()),
                                         font=(FONT, 9))
        self.interval_box.grid(row=2, column=4, sticky="w")

        self.key_btn = _button(box, "🔑 API 키", self.open_keys_dialog, bg="#eef2f9", size=9, padx=8, pady=3)
        self.key_btn.grid(row=2, column=5, columnspan=2, sticky="w", padx=(10, 4))
        self.key_label = tk.Label(box, textvariable=self.key_status_var, bg=C_CARD,
                                  fg=C_DIM, font=(FONT, 8))
        self.key_label.grid(row=2, column=7, columnspan=2, sticky="w")

        btns = tk.Frame(box, bg=C_CARD)
        btns.grid(row=3, column=0, columnspan=9, sticky="ew", pady=(6, 0))
        btns.grid_columnconfigure(3, weight=1)
        self.scan_btn = _button(btns, "지금 신호 찾기", self.find_signals_clicked,
                                bg="#1c6fd6", fg="#ffffff", hover="#175cb4", size=11, padx=14, pady=7)
        self.scan_btn.grid(row=0, column=0, padx=(0, 6))
        self.start_btn = _button(btns, "자동매매 시작", self.start_clicked,
                                 bg="#128a4b", fg="#ffffff", hover="#0f7440", size=11, padx=14, pady=7)
        self.start_btn.grid(row=0, column=1, padx=(0, 6))
        self.stop_btn = _button(btns, "중지", self.stop_clicked,
                                bg="#d94848", fg="#ffffff", hover="#bd3a3a", size=11, padx=14, pady=7)
        self.stop_btn.grid(row=0, column=2)
        self.stop_btn.configure(state="disabled")
        tk.Label(btns, textvariable=self.status_var, bg=C_CARD, fg="#4a566b",
                 font=(FONT, 9, "bold")).grid(row=0, column=3, sticky="w", padx=12)

    def _build_watch(self, parent):
        box = tk.LabelFrame(parent, text=" 내 관심 종목 ", font=(FONT, 9, "bold"),
                            bg=C_CARD, fg="#4a566b", padx=8, pady=5, bd=1, relief="solid")
        box.grid(row=1, column=0, sticky="ew", pady=(0, 6))
        box.grid_columnconfigure(1, weight=1)

        ctl = tk.Frame(box, bg=C_CARD)
        ctl.grid(row=0, column=0, sticky="nw", padx=(2, 8))
        tk.Label(ctl, text="코인 이름·심볼", bg=C_CARD, font=(FONT, 9)).grid(row=0, column=0, sticky="e", padx=(0, 4))
        self.watch_entry = tk.Entry(ctl, textvariable=self.watch_var, width=16, font=(FONT, 9))
        self.watch_entry.grid(row=0, column=1, sticky="w", pady=(0, 3))
        self.watch_entry.bind("<Return>", lambda e: self.add_watch_clicked())
        _button(ctl, "종목 추가", self.add_watch_clicked, bg="#1c6fd6", fg="#ffffff",
                hover="#175cb4", size=9, padx=8, pady=3).grid(row=0, column=2, padx=(4, 3), pady=(0, 3))
        _button(ctl, "선택 삭제", self.del_watch_clicked, bg="#eef2f9", size=9, padx=8, pady=3
                ).grid(row=0, column=3, pady=(0, 3))
        tk.Label(ctl, text="예: MON · 모나드 · XRP · 리플 (엔터로도 추가)", bg=C_CARD,
                 fg="#8a94a6", font=(FONT, 8)).grid(row=1, column=0, columnspan=4, sticky="w")

        wrap = tk.Frame(box, bg=C_CARD)
        wrap.grid(row=0, column=1, sticky="nsew")
        wrap.grid_rowconfigure(0, weight=1)
        wrap.grid_columnconfigure(0, weight=1)
        self.watch_list = tk.Listbox(wrap, height=3, selectmode="extended", exportselection=False,
                                     activestyle="none", font=(FONT, 9), bg="#fbfcff",
                                     relief="solid", bd=1, highlightthickness=0)
        self.watch_list.grid(row=0, column=0, sticky="nsew")
        sb = ttk.Scrollbar(wrap, orient="vertical", command=self.watch_list.yview)
        sb.grid(row=0, column=1, sticky="ns")
        self.watch_list.configure(yscrollcommand=sb.set)
        self.watch_list.bind("<Delete>", lambda e: self.del_watch_clicked())
        self.watch_list.bind("<Double-Button-1>", lambda e: self._open_watch_selected())

    def _build_scan(self, parent):
        box = tk.LabelFrame(parent, text=" 신호 스캔 ", font=(FONT, 9, "bold"),
                            bg=C_CARD, fg="#4a566b", padx=8, pady=6, bd=1, relief="solid")
        box.grid(row=2, column=0, sticky="nsew")
        box.grid_rowconfigure(2, weight=1)
        box.grid_columnconfigure(0, weight=1)

        top = tk.Frame(box, bg=C_CARD)
        top.grid(row=0, column=0, sticky="ew")
        top.grid_columnconfigure(0, weight=1)
        tk.Label(top, textvariable=self.scan_sum_var, bg=C_CARD, fg="#4a566b",
                 font=(FONT, 9, "bold"), anchor="w").grid(row=0, column=0, sticky="w")

        chips = tk.Frame(box, bg=C_CARD)
        chips.grid(row=1, column=0, sticky="ew", pady=(5, 4))
        for key, label in FILTERS:
            b = _button(chips, label, lambda k=key: self.set_filter(k), bg="#f2f5fb",
                        fg="#4a566b", size=8, padx=8, pady=3, hover="#e4ebf7")
            b.pack(side="left", padx=(0, 4))
            self.filter_btns[key] = b
        self._paint_filters()

        cols = (("coin", "코인", 152), ("sig", "신호", 58), ("grade", "겹침", 88),
                ("price", "현재가", 96), ("chg", "24h", 66), ("rsi", "RSI", 50),
                ("vol", "거래량", 58), ("time", "봉 시각", 84))
        wrap = tk.Frame(box, bg=C_CARD)
        wrap.grid(row=2, column=0, sticky="nsew")
        wrap.grid_rowconfigure(0, weight=1)
        wrap.grid_columnconfigure(0, weight=1)
        self.tree = ttk.Treeview(wrap, columns=[c[0] for c in cols], show="headings",
                                 selectmode="browse")
        for key, label, width in cols:
            self.tree.heading(key, text=label)
            self.tree.column(key, width=width, anchor="center" if key != "coin" else "w",
                             stretch=(key == "coin"))
        self.tree.tag_configure("strong", background="#fff1f0")
        self.tree.tag_configure("good", background="#fff8f0")
        self.tree.tag_configure("watch", background="#fffdf2")
        self.tree.grid(row=0, column=0, sticky="nsew")
        sb = ttk.Scrollbar(wrap, orient="vertical", command=self.tree.yview)
        sb.grid(row=0, column=1, sticky="ns")
        self.tree.configure(yscrollcommand=sb.set)
        self.tree.bind("<<TreeviewSelect>>", self._on_tree_select)

    def _build_chart(self, parent):
        box = tk.LabelFrame(parent, text=" 실시간 차트 ", font=(FONT, 9, "bold"),
                            bg=C_CARD, fg="#4a566b", padx=8, pady=6, bd=1, relief="solid")
        box.grid(row=0, column=0, sticky="nsew", pady=(0, 6))
        box.grid_rowconfigure(3, weight=1)
        box.grid_columnconfigure(0, weight=1)

        head = tk.Frame(box, bg=C_CARD)
        head.grid(row=0, column=0, sticky="ew")
        head.grid_columnconfigure(2, weight=1)
        tk.Label(head, textvariable=self.cname_var, bg=C_CARD, fg=C_TEXT,
                 font=(FONT, 15, "bold")).grid(row=0, column=0, sticky="w")
        tk.Label(head, textvariable=self.cmeta_var, bg=C_CARD, fg=C_DIM,
                 font=(FONT, 8)).grid(row=1, column=0, sticky="w")
        tk.Label(head, textvariable=self.cprice_var, bg=C_CARD, fg=C_TEXT,
                 font=(FONT, 15, "bold")).grid(row=0, column=1, rowspan=2, padx=(14, 6))
        self.cchg_label = tk.Label(head, textvariable=self.cchg_var, bg=C_CARD, fg=C_DIM,
                                   font=(FONT, 10, "bold"))
        self.cchg_label.grid(row=0, column=2, rowspan=2, sticky="w")

        pbadge = tk.Frame(head, bg=C_CARD)
        pbadge.grid(row=0, column=3, rowspan=2, sticky="e")
        for per in PERIOD_ORDER:
            lb = tk.Label(pbadge, text="{} -".format(PERIOD_SPEC[per]["label"]),
                          bg="#f2f5fb", fg=C_DIM, font=(FONT, 9, "bold"),
                          padx=8, pady=5)
            lb.pack(side="left", padx=(4, 0))
            self.pbadge[per] = lb

        ctl = tk.Frame(box, bg=C_CARD)
        ctl.grid(row=1, column=0, sticky="ew", pady=(6, 2))
        for group, tfs in TF_GROUPS:
            tk.Label(ctl, text=group, bg=C_CARD, fg="#8a94a6",
                     font=(FONT, 8, "bold")).pack(side="left", padx=(2, 3))
            for tf_key in tfs:
                b = tk.Button(ctl, text=TF_SPEC[tf_key]["label"],
                              command=lambda k=tf_key: self.set_tf(k),
                              font=(FONT, 9, "bold"), relief="flat", bd=0,
                              padx=9, pady=4, cursor="hand2")
                b.pack(side="left", padx=(0, 3))
                self.tf_btns[tf_key] = b
            tk.Frame(ctl, bg=C_CARD, width=8).pack(side="left")

        self.live_btn = _button(ctl, "LIVE 2초", self.toggle_live, bg="#eef2f9", size=9,
                                padx=9, pady=4)
        self.live_btn.pack(side="left", padx=(6, 8))
        _button(ctl, "최신", self.goto_latest, bg="#eef2f9", size=9, padx=9, pady=4
                ).pack(side="left", padx=(0, 4))
        _button(ctl, "◀", lambda: self.pan(-1), bg="#eef2f9", size=9, padx=7, pady=4
                ).pack(side="left", padx=(0, 2))
        _button(ctl, "▶", lambda: self.pan(1), bg="#eef2f9", size=9, padx=7, pady=4
                ).pack(side="left", padx=(0, 6))
        _button(ctl, "−", lambda: self.zoom(1.25), bg="#eef2f9", size=9, padx=7, pady=4
                ).pack(side="left", padx=(0, 2))
        _button(ctl, "+", lambda: self.zoom(0.8), bg="#eef2f9", size=9, padx=7, pady=4
                ).pack(side="left")

        self.canvas = tk.Canvas(box, bg="#ffffff", highlightthickness=0, height=215)
        self.canvas.grid(row=3, column=0, sticky="nsew", pady=(2, 2))
        self.canvas.bind("<Configure>", self._on_canvas_resize)
        self.canvas.bind("<ButtonPress-1>", self._on_press)
        self.canvas.bind("<B1-Motion>", self._on_drag)
        self.canvas.bind("<ButtonRelease-1>", self._on_release)
        self.canvas.bind("<Motion>", self._on_motion)
        self.canvas.bind("<Leave>", lambda e: self._clear_cross())
        self.canvas.bind("<MouseWheel>", lambda e: self.zoom(1.15 if e.delta > 0 else 0.87))
        self.canvas.bind("<Button-4>", lambda e: self.zoom(1.15))
        self.canvas.bind("<Button-5>", lambda e: self.zoom(0.87))

        self.cross_label = tk.Label(box, textvariable=self.cross_var, bg=C_CARD, fg="#4a566b",
                                    font=(FONT, 8), anchor="w", justify="left")
        self.cross_label.grid(row=4, column=0, sticky="ew", pady=(2, 0))

        kpis = tk.Frame(box, bg=C_CARD)
        kpis.grid(row=5, column=0, sticky="ew", pady=(4, 2))
        for i, (key, label) in enumerate((("rsi", "RSI(14)"), ("vol", "거래량 배수"),
                                          ("vwma", "VWMA5/20"), ("bb", "볼린저 위치"),
                                          ("macd", "MACD"), ("score", "겹침 점수"),
                                          ("sig", "현재 신호"))):
            cell = tk.Frame(kpis, bg="#f7f9fd", padx=8, pady=3)
            cell.grid(row=0, column=i, sticky="ew", padx=(0, 4))
            kpis.grid_columnconfigure(i, weight=1)
            tk.Label(cell, text=label, bg="#f7f9fd", fg=C_DIM, font=(FONT, 8)).pack(anchor="w")
            v = tk.Label(cell, text="-", bg="#f7f9fd", fg=C_TEXT, font=(FONT, 9, "bold"))
            v.pack(anchor="w")
            self.kpi[key] = v

    def _build_bottom(self, parent):
        nb = ttk.Notebook(parent)
        nb.grid(row=1, column=0, sticky="nsew")
        self.notebook = nb

        # ── 매매 타이밍
        tim = tk.Frame(nb, bg=C_CARD, padx=10, pady=8)
        nb.add(tim, text=" 매매 타이밍 ")
        top = tk.Frame(tim, bg=C_CARD)
        top.pack(fill="x")
        tk.Label(top, text="요일별 승률", bg=C_CARD, fg=C_TEXT,
                 font=(FONT, 9, "bold")).pack(side="left")
        tk.Label(top, textvariable=self.timing_src_var, bg=C_CARD, fg=C_DIM,
                 font=(FONT, 8)).pack(side="left", padx=8)

        days = tk.Frame(tim, bg=C_CARD)
        days.pack(fill="x", pady=(5, 4))
        for i, name in enumerate(WD_KO):
            cell = tk.Frame(days, bg="#f7f9fd", padx=4, pady=3,
                            highlightbackground=C_LINE, highlightthickness=1)
            cell.grid(row=0, column=i, sticky="ew", padx=(0, 4))
            days.grid_columnconfigure(i, weight=1)
            d = tk.Label(cell, text=name, bg="#f7f9fd", fg=C_DIM, font=(FONT, 8, "bold"))
            d.pack()
            w = tk.Label(cell, text="-", bg="#f7f9fd", fg=C_TEXT, font=(FONT, 10, "bold"))
            w.pack()
            a = tk.Label(cell, text="-", bg="#f7f9fd", fg=C_DIM, font=(FONT, 8))
            a.pack()
            self.pcells.append({"frame": cell, "day": d, "win": w, "avg": a})

        for var in (self.timing_best_var, self.timing_weak_var):
            tk.Label(tim, textvariable=var, bg=C_CARD, fg=C_TEXT, font=(FONT, 9),
                     anchor="w").pack(fill="x")
        tk.Label(tim, textvariable=self.timing_tip_var, bg=C_CARD, fg=C_DIM,
                 font=(FONT, 8), anchor="w", justify="left").pack(fill="x", pady=(4, 0))

        # ── 보유 현황
        pos = tk.Frame(nb, bg=C_CARD, padx=10, pady=8)
        nb.add(pos, text=" 보유 현황 ")
        prow = tk.Frame(pos, bg=C_CARD)
        prow.pack(fill="x")
        tk.Label(prow, textvariable=self.hold_summary_var, bg=C_CARD, fg=C_TEXT,
                 font=(FONT, 9, "bold"), anchor="w", justify="left").pack(side="left", fill="x", expand=True)
        _button(prow, "선택 기록 삭제", self.delete_position_clicked, bg="#f2f5fb",
                fg="#6b7789", size=8, padx=8, pady=3).pack(side="right", padx=(4, 0))
        _button(prow, "모의 기록 초기화", self.reset_dry_clicked, bg="#f2f5fb",
                fg="#6b7789", size=8, padx=8, pady=3).pack(side="right")

        wrap = tk.Frame(pos, bg=C_CARD)
        wrap.pack(fill="both", expand=True, pady=(4, 0))
        wrap.grid_rowconfigure(0, weight=1)
        wrap.grid_columnconfigure(0, weight=1)
        pcols = (("market", "코인", 150), ("volume", "수량", 90), ("entry", "매수가", 90),
                 ("price", "현재가", 90), ("rate", "수익률", 76), ("eval", "평가금액", 96))
        self.pos_tree = ttk.Treeview(wrap, columns=[c[0] for c in pcols], show="headings")
        for key, label, width in pcols:
            self.pos_tree.heading(key, text=label)
            self.pos_tree.column(key, width=width, anchor="center")
        self.pos_tree.tag_configure("up", foreground="#c92a2a")
        self.pos_tree.tag_configure("down", foreground="#1c6fd6")
        self.pos_tree.grid(row=0, column=0, sticky="nsew")
        sb = ttk.Scrollbar(wrap, orient="vertical", command=self.pos_tree.yview)
        sb.grid(row=0, column=1, sticky="ns")
        self.pos_tree.configure(yscrollcommand=sb.set)

        # ── 실행 로그
        log = tk.Frame(nb, bg=C_CARD, padx=8, pady=6)
        nb.add(log, text=" 실행 로그 ")
        log.grid_rowconfigure(0, weight=1)
        log.grid_columnconfigure(0, weight=1)
        self.log_text = tk.Text(log, height=6, wrap="word", font=(FONT, 8),
                                bg="#1e1e1e", fg="#d4d4d4", insertbackground="#d4d4d4",
                                relief="flat")
        self.log_text.grid(row=0, column=0, sticky="nsew")
        sb2 = ttk.Scrollbar(log, orient="vertical", command=self.log_text.yview)
        sb2.grid(row=0, column=1, sticky="ns")
        self.log_text.configure(yscrollcommand=sb2.set, state="disabled")

    # ════════════════════════════════════════════════ 설정 · 관심 종목
    def _on_mode_change(self):
        mode = self.mode_var.get()
        if mode == "live":
            self.banner_var.set("★ 실전매매 ★ 실제 돈으로 주문이 나갑니다.")
            self.banner.configure(bg="#4a1c1c", fg="#ffb3b3")
        else:
            self.banner_var.set("모의매매 중 · 실제 돈이 나가지 않습니다.")
            self.banner.configure(bg="#1c3a2a", fg="#9ff0bf")
        self.cfg.setdefault("settings", {})["mode"] = mode
        save_config(self.cfg)
        self._show_saved_state()

    def _target_changed(self):
        self._save_ui_settings()
        cnt = len(self.watch_items)
        if self.target_var.get() == TARGET_WATCH and cnt == 0:
            self.set_status("내 관심 종목이 비어 있습니다 — 종목을 먼저 추가하세요")
        else:
            self.set_status("감시 대상: {}".format(self.target_var.get()))

    def _apply_preset(self):
        name = self.preset_var.get()
        p = PRESETS.get(name)
        if not p:
            self._on_strategy_changed()
            return
        self._dc_guard = True
        self.unit_var.set(UNIT_NAMES.get(p["unit"], "1시간봉"))
        self.tp_var.set(str(p["tp"]))
        self.sl_var.set(str(p["sl"]))
        self.dc_var.set(bool(p["dead_cross"]))
        self.interval_var.set(p["interval"])
        self._dc_guard = False
        self._on_strategy_changed()
        self.log("프리셋 적용: {} → {} · 익절 +{}% / 손절 -{}% · {}".format(
            name, UNIT_NAMES.get(p["unit"]), p["tp"], p["sl"], p["interval"]))

    def _on_strategy_changed(self):
        if self._dc_guard:
            return
        unit = TRADE_UNITS.get(self.unit_var.get(), 60)
        self.set_status("{} 기준 · 익절 +{}% / 손절 -{}% (자동매매 시작 시 적용)".format(
            UNIT_NAMES.get(unit, "1시간봉"), self.tp_var.get(), self.sl_var.get()))
        self._save_ui_settings()

    def _save_ui_settings(self):
        st = self.cfg.setdefault("settings", {})
        try:
            st["amount"] = int(float(self.amount_var.get()))
        except Exception:
            pass
        try:
            st["tp"] = float(self.tp_var.get())
            st["sl"] = float(self.sl_var.get())
        except Exception:
            pass
        st["unit"] = TRADE_UNITS.get(self.unit_var.get(), 60)
        st["target"] = TARGET_TO_KEY.get(self.target_var.get(), "top18")
        st["dead_cross"] = bool(self.dc_var.get())
        st["interval"] = self.interval_var.get()
        st["preset"] = self.preset_var.get()
        st["mode"] = self.mode_var.get()
        st["chart_tf"] = self.chart_tf
        st["live"] = bool(self.live_var.get())
        st["watch"] = self.watch_items
        save_config(self.cfg)

    def _read_settings(self) -> dict:
        def num(var, default, cast=float):
            try:
                v = cast(str(var.get()).replace(",", "").strip())
                return v
            except Exception:
                return default
        unit = TRADE_UNITS.get(self.unit_var.get(), 60)
        amount = num(self.amount_var, 50000, int)
        tp = num(self.tp_var, 4.0)
        sl = num(self.sl_var, 2.0)
        if amount < 0:
            amount = 50000
        if tp <= 0:
            tp = 4.0
        if sl <= 0:
            sl = 2.0
        return {
            "mode": self.mode_var.get(),
            "amount": int(amount), "tp": float(tp), "sl": float(sl),
            "unit": int(unit), "target": TARGET_TO_KEY.get(self.target_var.get(), "top18"),
            "dead_cross": bool(self.dc_var.get()),
            "interval": self.interval_var.get(),
            "access_key": self.keys.get("access_key", ""),
            "secret_key": self.keys.get("secret_key", ""),
            "watch": list(self.watch_items),
        }

    # ── 내 관심 종목 ──
    def _render_watchlist(self):
        self.watch_list.delete(0, "end")
        for w in self.watch_items:
            name = w.get("korean_name") or ""
            self.watch_list.insert("end", "{}  {}".format(w["market"], name).strip())
        self._save_watch()

    def _save_watch(self):
        self.watch_items = _clean_watch_items(self.watch_items)
        self.cfg["watchlist"] = self.watch_items
        save_config(self.cfg)

    def add_watch_clicked(self):
        q = self.watch_var.get().strip()
        if not q:
            messagebox.showinfo("종목 추가", "코인 이름이나 심볼을 입력해 주세요.\n예: MON · 모나드 · XRP · 리플")
            return
        self.watch_var.set("")
        self.set_status("'{}' 찾는 중…".format(q))

        def work():
            try:
                markets = self.client.markets(False, False)
            except UpbitError as e:
                self.post("log", "업비트 종목 목록을 받지 못했습니다: {}".format(e))
                return
            self.post("watch_find", (q, markets))
        threading.Thread(target=work, daemon=True).start()

    def _handle_watch_add(self, query, markets):
        one, cands = resolve_market(query, markets)
        if one:
            self._add_watch(one)
        elif cands:
            self._ask_watch_candidate(query, cands)
        else:
            self.set_status("'{}' 종목을 찾지 못했습니다".format(query))
            messagebox.showinfo("종목 추가", "'{}'에 해당하는 업비트 원화 종목을 찾지 못했습니다.\n"
                                "심볼(예: XRP)이나 한글 이름(예: 리플)으로 다시 시도해 주세요.".format(query))

    def _ask_watch_candidate(self, query, cands):
        dlg = tk.Toplevel(self.root)
        dlg.title("어떤 종목인가요?")
        dlg.configure(bg=C_CARD)
        dlg.geometry("420x360+{}+{}".format(self.root.winfo_rootx() + 260,
                                            self.root.winfo_rooty() + 160))
        tk.Label(dlg, text="'{}' 후보 {}개 — 하나를 고르세요".format(query, len(cands)),
                 bg=C_CARD, fg=C_TEXT, font=(FONT, 10, "bold")).pack(pady=8)
        lb = tk.Listbox(dlg, font=(FONT, 10), activestyle="none")
        lb.pack(fill="both", expand=True, padx=12, pady=4)
        for m in cands[:40]:
            note = market_note(m)
            lb.insert("end", "{}  {}  {}".format(m["market"], m.get("korean_name", ""),
                                                 "({})".format(note) if note else ""))

        def choose(_e=None):
            sel = lb.curselection()
            if not sel:
                return
            self._add_watch(cands[sel[0]])
            dlg.destroy()

        lb.bind("<Double-Button-1>", choose)
        _button(dlg, "이 종목 추가", choose, bg="#1c6fd6", fg="#ffffff", hover="#175cb4"
                ).pack(pady=(0, 12))

    def _add_watch(self, m):
        code = m["market"]
        name = m.get("korean_name") or code
        if any(w["market"] == code for w in self.watch_items):
            self.set_status("{} 은(는) 이미 관심 종목에 있습니다".format(name))
            return False
        self.watch_items.append({"market": code, "korean_name": name})
        self._render_watchlist()
        note = market_note(m)
        self.log("관심 종목 추가: {} ({}){}".format(code, name, " — " + note if note else ""))
        self.set_status("관심 종목에 {} 추가".format(name))
        return True

    def del_watch_clicked(self):
        sel = self.watch_list.curselection()
        if not sel:
            self.set_status("삭제할 종목을 먼저 선택하세요")
            return
        for idx in sorted(sel, reverse=True):
            if 0 <= idx < len(self.watch_items):
                w = self.watch_items.pop(idx)
                self.log("관심 종목 삭제: {} ({})".format(w["market"], w.get("korean_name", "")))
        self._render_watchlist()

    def _open_watch_selected(self):
        sel = self.watch_list.curselection()
        if sel and 0 <= sel[0] < len(self.watch_items):
            self.select_market(self.watch_items[sel[0]]["market"])

    # ── API 키 ──
    def open_keys_dialog(self):
        dlg = tk.Toplevel(self.root)
        dlg.title("업비트 API 키")
        dlg.configure(bg=C_CARD)
        dlg.geometry("560x300+{}+{}".format(self.root.winfo_rootx() + 240,
                                            self.root.winfo_rooty() + 150))
        tk.Label(dlg, text="업비트 > Open API 관리 에서 만든 키를 넣어 주세요",
                 bg=C_CARD, fg=C_TEXT, font=(FONT, 10, "bold")).pack(anchor="w", padx=16, pady=(14, 2))
        tk.Label(dlg, text="권한: 자산조회 · 주문조회 · 주문하기 / 이 PC의 공인 IP 등록 필요\n"
                           "키는 이 폴더의keys.json 에만 저장됩니다.".replace("의keys", "의 keys"),
                 bg=C_CARD, fg=C_DIM, font=(FONT, 8), justify="left").pack(anchor="w", padx=16)

        frm = tk.Frame(dlg, bg=C_CARD)
        frm.pack(fill="x", padx=16, pady=8)
        tk.Label(frm, text="Access Key", bg=C_CARD, font=(FONT, 9), width=11, anchor="e"
                 ).grid(row=0, column=0, pady=3)
        acc = tk.Entry(frm, width=48, font=(FONT, 9))
        acc.insert(0, self.keys.get("access_key", ""))
        acc.grid(row=0, column=1, sticky="w")
        tk.Label(frm, text="Secret Key", bg=C_CARD, font=(FONT, 9), width=11, anchor="e"
                 ).grid(row=1, column=0, pady=3)
        sec = tk.Entry(frm, width=48, font=(FONT, 9), show="*")
        sec.insert(0, self.keys.get("secret_key", ""))
        sec.grid(row=1, column=1, sticky="w")

        status = tk.Label(dlg, text=self.key_status_var.get(), bg=C_CARD, fg=C_DIM, font=(FONT, 9))
        status.pack(anchor="w", padx=16)

        def do_save():
            ok = save_keys(acc.get(), sec.get())
            self.keys = load_keys()
            self.client = UpbitClient(self.keys["access_key"], self.keys["secret_key"])
            self.hub.client = self.client
            self._update_key_status()
            status.configure(text=self.key_status_var.get())
            self.log("API 키를 {}에 저장했습니다.".format(KEYS_PATH))
            if not ok:
                messagebox.showerror("저장 실패", "키 파일을 쓸 수 없습니다:\n" + KEYS_PATH)

        def do_check():
            do_save()
            status.configure(text="업비트에 확인 중…")

            def work():
                try:
                    bal, _ = UpbitClient(self.keys.get("access_key", ""),
                                        self.keys.get("secret_key", "")).krw_balance()
                    self.post("log", "키 확인 성공 — 업비트 원화 잔고 {:,.0f}원".format(bal))
                    self.post("key_ok", "키 확인 성공 · 원화 {:,.0f}원".format(bal))
                except UpbitError as e:
                    self.post("log", "키 확인 실패: {}".format(e))
                    self.post("key_ok", "키 확인 실패 — {}".format(e))
            threading.Thread(target=work, daemon=True).start()

        bar = tk.Frame(dlg, bg=C_CARD)
        bar.pack(pady=(10, 12))
        _button(bar, "저장", do_save, bg="#1c6fd6", fg="#ffffff", hover="#175cb4").pack(side="left", padx=4)
        _button(bar, "키 확인", do_check, bg="#128a4b", fg="#ffffff", hover="#0f7440").pack(side="left", padx=4)
        _button(bar, "닫기", dlg.destroy, bg="#eef2f9").pack(side="left", padx=4)
        self.key_dialog_status = status

    # ════════════════════════════════════════════════ 스캔
    def find_signals_clicked(self):
        if self.busy:
            return
        st = self._read_settings()
        self._save_ui_settings()
        self._set_busy(True)
        self.set_status("신호 스캔 중…")
        self.log("신호 스캔 시작 — 감시: {} · {} 기준".format(
            self.target_var.get(), UNIT_NAMES.get(st["unit"], "1시간봉")))
        self.scan_thread = threading.Thread(target=self._scan_worker, args=(st,), daemon=True)
        self.scan_thread.start()

    def _scan_worker(self, st):
        try:
            markets = build_universe(self.client, st["target"], st["watch"])
            if not markets:
                if st["target"] == "watch":
                    self.post("log", "내 추가 종목이 없습니다. [종목 추가]로 코인을 먼저 담아 주세요.")
                else:
                    self.post("log", "감시할 종목이 없습니다.")
                return
            data = scan_markets(self.client, markets, st["unit"],
                                watch_codes(st["watch"]),
                                progress=lambda d, t: self.post("progress", (d, t)))
            self.post("scan", data)
        except UpbitError as e:
            self.post("log", "신호 스캔 실패: {}".format(e))
        except Exception as e:
            self.post("log", "신호 스캔 오류: {}".format(e))
        finally:
            self.post("busy", False)

    def _apply_scan(self, data):
        rows = data.get("rows") or []
        self.scan_rows = rows
        self.scan_by_market = {r["market"]: r for r in rows}
        self._scan_summary = "{}종목 · 매수 {} · 익절 {} · 겹침 2개+ {} · {}".format(
            len(rows), data.get("buy_count", 0), data.get("tp_count", 0),
            data.get("good_count", 0), data.get("at", ""))
        self.scan_sum_var.set(self._scan_summary)
        self.set_status("스캔 완료 · {}".format(data.get("at", "")))
        self._render_scan()
        self.log("신호 스캔 완료 — {}종목 ({}초) · 매수 {} / 익절 {} / 겹침2+ {}".format(
            len(rows), data.get("elapsed", 0), data.get("buy_count", 0),
            data.get("tp_count", 0), data.get("good_count", 0)))
        if rows and not self.selected:
            self.select_market(rows[0]["market"])

    def _passes(self, r) -> bool:
        f = self.filter
        if f == "all":
            return True
        if f == "strong":
            return int(r.get("signal_score") or 0) >= 2
        if f == "buy":
            return r.get("signal_type") == "buy"
        if f == "tp":
            return r.get("signal_type") == "take_profit"
        if f == "sell":
            return r.get("signal_type") in ("sell", "stop_loss")
        if f == "watch":
            return bool(r.get("is_watch"))
        return True

    def _render_scan(self):
        try:
            self.tree.delete(*self.tree.get_children())
        except Exception:
            return
        n = 0
        for r in self.scan_rows:
            if not self._passes(r):
                continue
            n += 1
            ct = r.get("candle_time")
            ct = ct.strftime("%m-%d %H:%M") if hasattr(ct, "strftime") else str(ct or "")[5:16]
            sym = r["market"].split("-", 1)[-1]
            vals = ("{} {}".format(r.get("korean_name") or r["market"], sym),
                    r.get("signal_label") or "-",
                    r.get("grade_label") or "-",
                    fmt_price(r.get("price")),
                    fmt_pct(r.get("change_24h")),
                    "-" if r.get("rsi") is None else "{:.1f}".format(r["rsi"]),
                    "-" if r.get("volume_ratio") is None else "{:.1f}x".format(r["volume_ratio"]),
                    ct)
            tag = r.get("signal_grade") if r.get("signal_grade") in ("strong", "good", "watch") else ""
            try:
                self.tree.insert("", "end", iid=r["market"], values=vals, tags=(tag,) if tag else ())
            except Exception:
                pass
        if not n and self.scan_rows:
            self.scan_sum_var.set("표시할 종목이 없습니다 (필터: {})".format(
                dict(FILTERS).get(self.filter, self.filter)))
        elif n:
            self.scan_sum_var.set(getattr(self, "_scan_summary", "{}종목".format(len(self.scan_rows))))

    def set_filter(self, key):
        self.filter = key
        self._paint_filters()
        self._render_scan()
        self.set_status("필터: {}".format(dict(FILTERS).get(key, key)))

    def _paint_filters(self):
        for key, b in self.filter_btns.items():
            on = (key == self.filter)
            b.configure(bg=C_HEAD if on else "#f2f5fb", fg="#ffffff" if on else "#4a566b")

    def _on_tree_select(self, _e=None):
        sel = self.tree.selection()
        if not sel:
            return
        market = sel[0]
        if market != self.selected:
            self.select_market(market)

    # ════════════════════════════════════════════════ 종목 선택 · 차트
    def select_market(self, market, load=True):
        self.selected = market
        self.view_end = None
        self.cross_idx = None
        r = self.scan_by_market.get(market)
        name = (r or {}).get("korean_name") or (market_name_map(self.client) or {}).get(market, market)
        self.cname_var.set(name)
        self.cmeta_var.set("{} · {} · 불러오는 중…".format(market, self.chart_tf))
        if r:
            self.cprice_var.set("{}원".format(fmt_price(r.get("price"))))
            self.cchg_var.set(fmt_pct(r.get("change_24h")))
            self.cchg_label.configure(fg=C_UP if (r.get("change_24h") or 0) > 0 else
                                      (C_DOWN if (r.get("change_24h") or 0) < 0 else C_DIM))
        try:
            if self.tree.exists(market):
                self.tree.selection_set(market)
                self.tree.see(market)
        except Exception:
            pass
        if load:
            self.load_chart(market)
            self.load_badges(market)
            self.load_timing(market)

    def load_chart(self, market=None, tf=None, quiet=False):
        market = market or self.selected
        if not market:
            return
        tf = tf or self.chart_tf
        if self.chart_loading and not quiet:
            pass
        token = "{}-{}-{:.3f}".format(market, tf, time.time())
        self.chart_token = token
        self.chart_loading = True
        threading.Thread(target=self._chart_worker, args=(market, tf, token),
                         daemon=True).start()

    def _chart_worker(self, market, tf, token):
        try:
            p = chart_payload(self.client, market, tf)
            self.post("chart", (token, p))
        except Exception as e:
            self.post("chart_err", (token, str(e)))

    def _apply_chart(self, p, quiet=False):
        prev = self.chart_data
        self.chart_data = p
        self.chart_loading = False
        self.cname_var.set(p.get("korean_name") or p["market"])
        self.cmeta_var.set("{} · {} · {} 갱신{}".format(
            p["market"], p.get("tf_label"), p.get("at"),
            " · 진행 중 봉 포함" if p.get("live_open") else ""))
        self.cprice_var.set("{}원".format(fmt_price(p.get("price"))))
        ch = p.get("change_24h")
        self.cchg_var.set(fmt_pct(ch))
        self.cchg_label.configure(fg=C_UP if (ch or 0) > 0 else (C_DOWN if (ch or 0) < 0 else C_DIM))
        if not quiet or prev is None or prev.get("market") != p.get("market") or prev.get("tf") != p.get("tf"):
            self.cross_idx = p.get("closed_idx")
        self._paint_tf()
        self._draw_chart()
        self._paint_kpis()
        if self.cross_idx is not None:
            self.cross_var.set(self._bar_reason(self.cross_idx))

    def _paint_kpis(self):
        p = self.chart_data or {}
        ind = p.get("ind") or {}
        sc = p.get("score") or {}
        sig = p.get("signal") or {}
        self.kpi["rsi"].configure(text="-" if ind.get("rsi") is None else "{:.1f}".format(ind["rsi"]))
        self.kpi["vol"].configure(
            text="-" if ind.get("volume_ratio") is None else "{:.1f}배".format(ind["volume_ratio"]))
        v5, v20 = ind.get("vwma5"), ind.get("vwma20")
        self.kpi["vwma"].configure(text="{} / {}".format(fmt_price(v5), fmt_price(v20))
                                   if v5 and v20 else "-")
        self.kpi["bb"].configure(text="-" if ind.get("bb_pos") is None
                                 else "{:.0f}%".format(ind["bb_pos"]))
        self.kpi["macd"].configure(text="-" if ind.get("macd") is None
                                   else fmt_num(ind["macd"], 3))
        self.kpi["score"].configure(text=sc.get("grade_label") or "-",
                                    fg=sc.get("grade_color") or C_TEXT)
        self.kpi["sig"].configure(text=sig.get("signal_label") or "-",
                                  fg=sig.get("signal_color") or C_TEXT)

    def _paint_tf(self):
        for k, b in self.tf_btns.items():
            on = (k == self.chart_tf)
            b.configure(bg=C_HEAD if on else "#f2f5fb", fg="#ffffff" if on else "#4a566b")

    def set_tf(self, tf):
        if tf not in TF_SPEC:
            return
        self.chart_tf = tf
        self.view_end = None
        self.cross_idx = None
        self._paint_tf()
        self._save_ui_settings()
        if self.selected:
            self.load_chart(self.selected, tf)

    def toggle_live(self):
        on = not bool(self.live_var.get())
        self.live_var.set(on)
        self.live_btn.configure(bg="#128a4b" if on else "#eef2f9",
                                fg="#ffffff" if on else C_TEXT)
        self._save_ui_settings()
        self.set_status("실시간 차트 {}".format("켜짐 (2초)" if on else "꺼짐"))

    def _live_tick(self):
        try:
            if self.live_var.get() and self.selected and not self.chart_loading:
                self.load_chart(self.selected, self.chart_tf, quiet=True)
        except Exception:
            pass
        self.root.after(2000, self._live_tick)

    # ── 배지 · 타이밍 ──
    def load_badges(self, market):
        if not market:
            return

        def work():
            try:
                data = period_badges(self.client, market)
                self.post("badges", (market, data))
            except Exception as e:
                self.post("log", "기간 판정 실패: {}".format(e))
        threading.Thread(target=work, daemon=True).start()

    def _apply_badges(self, market, data):
        if market != self.selected:
            return
        for per in PERIOD_ORDER:
            b = data.get(per) or {}
            col = b.get("signal_color") or C_DIM
            lb = self.pbadge[per]
            lb.configure(text="{} {} {}/4".format(b.get("label", per), b.get("signal_label", "-"),
                                                  b.get("signal_score", 0)),
                         bg=col, fg="#ffffff")

    def load_timing(self, market):
        if not market:
            return
        self.timing_src_var.set("계산 중…")
        for c in self.pcells:
            c["win"].configure(text="-")
            c["avg"].configure(text="-")
            c["frame"].configure(bg="#f7f9fd")
            c["win"].configure(bg="#f7f9fd")
            c["avg"].configure(bg="#f7f9fd")
            c["day"].configure(bg="#f7f9fd")

        def work():
            try:
                d = timing_stats(self.client, market)
                self.post("timing", (market, d))
            except Exception as e:
                self.post("log", "매매 타이밍 실패: {}".format(e))
        threading.Thread(target=work, daemon=True).start()

    def _apply_timing(self, market, d):
        if market != self.selected:
            return
        self.timing_src_var.set(d.get("src") or "")
        by = {x["wd"]: x for x in d.get("weekday") or []}
        for i, c in enumerate(self.pcells):
            x = by.get(i)
            if not x:
                c["win"].configure(text="-", fg=C_DIM)
                c["avg"].configure(text="-")
                continue
            bg = "#f7f9fd"
            if x.get("best"):
                bg = "#eaf7ef"
            elif x.get("worst"):
                bg = "#fdeeee"
            for w in (c["frame"], c["win"], c["avg"], c["day"]):
                w.configure(bg=bg)
            c["win"].configure(text="{:.0f}%".format(x["win"]),
                               fg=C_UP if x["win"] >= 50 else C_DOWN)
            c["avg"].configure(text="{:+.2f}%".format(x["avg"]),
                               fg=C_UP if x["avg"] >= 0 else C_DOWN)
        best = d.get("best_hours") or []
        weak = d.get("weak_hours") or []
        self.timing_best_var.set("유망 시간  " + (" · ".join(
            "{} {:.0f}%".format(h["label"], h["win"]) for h in best) or "-"))
        self.timing_weak_var.set("주의 시간  " + (" · ".join(
            "{} {:.0f}%".format(h["label"], h["win"]) for h in weak) or "-"))
        tip = ""
        if d.get("best_day"):
            tip = "추천: {}요일 강세 · {}요일 약세. ".format(d["best_day"], d["worst_day"])
        self.timing_tip_var.set(tip + " ".join(d.get("tips") or []))

    # ════════════════════════════════════════════════ 차트 그리기
    def _on_canvas_resize(self, _e=None):
        if self.chart_data:
            self._draw_chart()

    def _visible(self):
        p = self.chart_data
        cs = p["candles"]
        n = min(len(cs), max(20, int(self.view_n)))
        end = len(cs) if self.view_end is None else max(n, min(len(cs), int(self.view_end)))
        return cs, n, end - n, end

    def _draw_chart(self):
        cv = self.canvas
        cv.delete("all")
        W, H = cv.winfo_width(), cv.winfo_height()
        if W < 80 or H < 80:
            return
        p = self.chart_data
        if not p:
            cv.create_text(W // 2, H // 2, text="종목을 선택하면 차트가 나옵니다",
                           fill=C_DIM, font=(FONT, 11))
            return
        cs, n, s0, _end = self._visible()
        bars = cs[s0:s0 + n]
        if not bars:
            return
        L = p.get("lines") or {}
        def cut(key):
            return (L.get(key) or [None] * len(cs))[s0:s0 + len(bars)]
        ma5, ma20, bu, bd = cut("ma5"), cut("ma20"), cut("bb_up"), cut("bb_dn")
        va = (p.get("vol_avg") or [None] * len(cs))[s0:s0 + len(bars)]

        padL, padR, padT, padB = 8, 66, 26, 20
        vol_h = int((H - padT - padB) * 0.20)
        price_h = H - padT - padB - vol_h - 10
        plot_w = W - padL - padR
        step = plot_w / max(1, len(bars))
        bw = max(1.6, step * 0.62)

        def X(i):
            return padL + step * i + step / 2

        hi = max(b["high"] for b in bars)
        lo = min(b["low"] for b in bars)
        for v in list(bu) + list(bd):
            if v is not None:
                hi = max(hi, v)
                lo = min(lo, v)
        padv = (hi - lo) * 0.06 or 1.0
        hi += padv
        lo -= padv
        price_h = max(60, price_h)

        def Y(v):
            return padT + (hi - v) / (hi - lo) * price_h

        # ── 타점 하이라이트 띠
        for m in p.get("markers") or []:
            i = m["i"] - s0
            if i < 0 or i >= len(bars):
                continue
            color = (C_UP if m["kind"] == "buy" else
                     (C_TP if m["kind"] == "tp" else C_DOWN))
            cv.create_rectangle(X(i) - bw / 2, padT, X(i) + bw / 2,
                                padT + price_h + vol_h + 8,
                                fill=color, outline="", stipple="gray12")

        # ── 가로 그리드 + 가격 눈금
        for g in range(5):
            v = lo + (hi - lo) * g / 4
            y = Y(v)
            cv.create_line(padL, y, W - padR, y, fill="#eef1f7")
            cv.create_text(W - padR + 6, y, text=fmt_price(v), fill="#8a94a6",
                           font=(FONT, 8), anchor="w")

        # ── 볼린저밴드
        pts = [(X(i), Y(v)) for i, v in enumerate(bu) if v is not None]
        pts += [(X(i), Y(v)) for i, v in reversed(list(enumerate(bd))) if v is not None]
        if len(pts) > 3:
            flat = [c for xy in pts for c in xy]
            cv.create_polygon(flat, fill="#dbe3f0", outline="", stipple="gray25")
        for arr in (bu, bd):
            seg = [(X(i), Y(v)) for i, v in enumerate(arr) if v is not None]
            if len(seg) > 1:
                cv.create_line([c for xy in seg for c in xy], fill="#b9c4d8", dash=(3, 3))

        # ── 거래량 + 20봉 평균선
        vmax = max([b["volume"] or 0 for b in bars] + [1])
        vbase = padT + price_h + 10 + vol_h
        for i, b in enumerate(bars):
            up = b["close"] >= b["open"]
            hh = max(1, (b["volume"] or 0) / vmax * vol_h)
            cv.create_rectangle(X(i) - bw / 2, vbase - hh, X(i) + bw / 2, vbase,
                                fill=("#f2b8b8" if up else "#b8cdf2"), outline="")
        seg = [(X(i), vbase - min(1.0, (v / vmax if vmax else 0)) * vol_h)
               for i, v in enumerate(va) if v is not None]
        if len(seg) > 1:
            cv.create_line([c for xy in seg for c in xy], fill="#9aa7bd", width=1.3,
                           dash=(2, 2))

        # ── 캔들
        for i, b in enumerate(bars):
            up = b["close"] >= b["open"]
            color = C_UP if up else C_DOWN
            x = X(i)
            cv.create_line(x, Y(b["high"]), x, Y(b["low"]), fill=color)
            y1 = Y(max(b["open"], b["close"]))
            y2 = Y(min(b["open"], b["close"]))
            cv.create_rectangle(x - bw / 2, y1, x + bw / 2, max(y1 + 1, y2),
                                fill=color, outline=color)

        # ── 이평선
        for arr, color, wd in ((ma5, C_MA5, 1.4), (ma20, C_MA20, 1.6)):
            seg = [(X(i), Y(v)) for i, v in enumerate(arr) if v is not None]
            if len(seg) > 1:
                cv.create_line([c for xy in seg for c in xy], fill=color, width=wd)

        # ── 타점 화살표
        for m in p.get("markers") or []:
            i = m["i"] - s0
            if i < 0 or i >= len(bars):
                continue
            x = X(i)
            if m["kind"] == "buy":
                y = min(padT + price_h - 1, Y(m["y"]) + 11)
                cv.create_text(x, y, text="▲", fill=C_UP, font=(FONT, 9, "bold"))
            elif m["kind"] == "tp":
                y = max(padT + 2, Y(m["y"]) - 12)
                cv.create_text(x, y, text="▼", fill=C_TP, font=(FONT, 9, "bold"))
            else:
                y = max(padT + 2, Y(m["y"]) - 12)
                cv.create_text(x, y, text="▼", fill=C_DOWN, font=(FONT, 9, "bold"))

        # ── 현재가 선
        price = p.get("price")
        if price:
            y = Y(price)
            if padT <= y <= padT + price_h:
                cv.create_line(padL, y, W - padR, y, fill="#b7c2d6", dash=(4, 3))
                cv.create_rectangle(W - padR + 2, y - 8, W - 2, y + 8, fill="#1b2434", outline="")
                cv.create_text(W - padR + 5, y, text=fmt_price(price), fill="#ffffff",
                               font=(FONT, 8, "bold"), anchor="w")

        # ── 범례
        cv.create_text(padL + 4, 6, text="━ MA5", fill=C_MA5, font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 56, 6, text="━ MA20", fill=C_MA20, font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 122, 6, text="▨ 볼린저", fill="#8a94a6", font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 186, 6, text="┈ vol20평균", fill="#9aa7bd", font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 274, 6, text="▲ 매수", fill=C_UP, font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 326, 6, text="▼ 익절", fill=C_TP, font=(FONT, 8, "bold"), anchor="w")
        cv.create_text(padL + 378, 6, text="▼ 매도", fill=C_DOWN, font=(FONT, 8, "bold"), anchor="w")

        # ── 시간축
        tf = p.get("tf", DEFAULT_TF)
        for k in range(5):
            i = int(round((len(bars) - 1) * k / 4))
            if i < 0 or i >= len(bars):
                continue
            try:
                d = datetime.fromtimestamp(bars[i]["ts"], KST)
            except Exception:
                continue
            label = d.strftime("%m.%d") if tf == "1d" else d.strftime("%m.%d %H:%M")
            x = min(W - padR - 26, max(padL + 26, X(i)))
            cv.create_text(x, H - 9, text=label, fill="#8a94a6", font=(FONT, 8))

        # ── 크로스헤어
        if self.cross_idx is not None:
            i = self.cross_idx - s0
            if 0 <= i < len(bars):
                x = X(i)
                cv.create_line(x, padT, x, padT + price_h, fill="#5a6678", dash=(3, 3))
                b = bars[i]
                cv.create_rectangle(x - 30, padT + price_h + 2, x + 30, padT + price_h + 16,
                                    fill="#1b2434", outline="")
                cv.create_text(x, padT + price_h + 9, text=fmt_price(b["close"]),
                               fill="#ffffff", font=(FONT, 8, "bold"))

    def _bar_reason(self, idx) -> str:
        p = self.chart_data
        if not p:
            return ""
        cs = p.get("candles") or []
        if idx is None or idx < 0 or idx >= len(cs):
            return ""
        L = p.get("lines") or {}
        def g(key):
            arr = L.get(key) or []
            return arr[idx] if 0 <= idx < len(arr) else None
        b = cs[idx]
        parts = ["{} 시 {} / 고 {} / 저 {} / 종 {}".format(
            b["t"], fmt_price(b["open"]), fmt_price(b["high"]),
            fmt_price(b["low"]), fmt_price(b["close"]))]
        if g("rsi") is not None:
            parts.append("RSI {:.1f}".format(g("rsi")))
        if g("ma5") and g("ma20"):
            parts.append("MA5 {} {}".format(fmt_price(g("ma5")),
                                           "▲MA20" if g("ma5") >= g("ma20") else "▼MA20"))
        va = (p.get("vol_avg") or [None] * len(cs))
        if idx < len(va) and va[idx]:
            parts.append("거래량 {:.1f}배(20봉평균)".format((b["volume"] or 0) / va[idx]))
        if g("bb_up") and g("bb_dn") and g("bb_up") > g("bb_dn"):
            pos = (b["close"] - g("bb_dn")) / (g("bb_up") - g("bb_dn")) * 100
            parts.append("볼린저 위치 {:.0f}%".format(max(0, min(100, pos))))
        if g("macd") is not None and g("macd_sig") is not None:
            d1 = g("macd") - g("macd_sig")
            prev_m = (L.get("macd") or [])
            prev_s = (L.get("macd_sig") or [])
            d0 = None
            if idx > 0 and prev_m[idx - 1] is not None and prev_s[idx - 1] is not None:
                d0 = prev_m[idx - 1] - prev_s[idx - 1]
            if d1 >= 0:
                parts.append("MACD 골든크로스" if (d0 is not None and d0 < 0) else "MACD 양수")
            else:
                parts.append("MACD 데드크로스" if (d0 is not None and d0 >= 0) else "MACD 음수")
        mk = next((m for m in (p.get("markers") or []) if m["i"] == idx), None)
        if mk:
            parts.append("[{}] {}".format(mk.get("label"), mk.get("reason")))
        return " · ".join(parts)

    # ── 차트 조작 ──
    def _on_press(self, e):
        self.canvas.focus_set()
        _, n, s0, end = self._visible() if self.chart_data else ([], 1, 0, 0)
        self.press = {"x": e.x, "end": end, "moved": False}

    def _on_drag(self, e):
        if not self.press or not self.chart_data:
            return
        cs, n, s0, end = self._visible()
        W = max(1, self.canvas.winfo_width())
        step = max(1.0, (W - 8 - 66) / max(1, n))
        dx = e.x - self.press["x"]
        if abs(dx) > 3:
            self.press["moved"] = True
        moved = int(round(dx / step))
        total = len(cs)
        self.view_end = max(n, min(total, self.press["end"] - moved))
        self.cross_idx = None
        self._draw_chart()

    def _on_release(self, e):
        if not self.press:
            return
        if not self.press.get("moved") and self.chart_data:
            cs, n, s0, end = self._visible()
            W = max(1, self.canvas.winfo_width())
            step = max(1.0, (W - 8 - 66) / max(1, n))
            i = int((e.x - 8) / step)
            if 0 <= i < n:
                self.cross_idx = s0 + i
                self.cross_var.set(self._bar_reason(self.cross_idx))
                self._draw_chart()
        self.press = None

    def _on_motion(self, e):
        if not self.chart_data or self.press:
            return
        cs, n, s0, end = self._visible()
        W = max(1, self.canvas.winfo_width())
        step = max(1.0, (W - 8 - 66) / max(1, n))
        i = int((e.x - 8) / step)
        if 0 <= i < n:
            idx = s0 + i
            if idx != self.cross_idx:
                self.cross_idx = idx
                self.cross_var.set(self._bar_reason(idx))
                self._draw_chart()

    def _clear_cross(self):
        pass

    def pan(self, direction):
        if not self.chart_data:
            return
        cs, n, s0, end = self._visible()
        total = len(cs)
        self.view_end = max(n, min(total, end + int(direction * max(1, n // 3))))
        self.cross_idx = None
        self._draw_chart()

    def goto_latest(self):
        self.view_end = None
        if self.chart_data:
            self.cross_idx = self.chart_data.get("closed_idx")
        self._draw_chart()
        if self.chart_data and self.cross_idx is not None:
            self.cross_var.set(self._bar_reason(self.cross_idx))

    def zoom(self, factor):
        if not self.chart_data:
            return
        self.view_n = int(max(25, min(200, self.view_n * factor)))
        self._draw_chart()

    # ════════════════════════════════════════════════ 자동매매
    def start_clicked(self):
        if self.running:
            return
        st = self._read_settings()
        if st["mode"] == "live":
            if not (st["access_key"] and st["secret_key"]):
                messagebox.showerror("실전매매", "실전매매는 업비트 API 키가 필요합니다.\n"
                                     "[🔑 API 키]에서 먼저 저장해 주세요.")
                return
            if not messagebox.askyesno("실전매매", "실제 돈으로 주문이 나갑니다.\n계속할까요?"):
                return
        if st["target"] == "watch" and not st["watch"]:
            messagebox.showinfo("자동매매", "감시 대상이 '내 추가 종목만'인데 관심 종목이 없습니다.\n"
                                "종목을 추가하거나 다른 감시 대상을 골라 주세요.")
            return
        self._save_ui_settings()
        try:
            self.trader = Trader(st, st["mode"], self.post)
            if st["mode"] == "live":
                self.trader.reconcile_live()
        except Exception as e:
            messagebox.showerror("시작 실패", str(e))
            return
        self.stop_flag.clear()
        self.auto_thread = threading.Thread(target=self._auto_loop, args=(self.trader, st),
                                            daemon=True)
        self.auto_thread.start()
        self._set_running(True)
        self.log("자동매매를 시작했습니다 — {} · {}분봉 · 익절 +{}% / 손절 -{}% · {}마다 점검".format(
            "모의매매" if st["mode"] == "dry" else "실전매매", st["unit"], st["tp"], st["sl"],
            st["interval"].replace("마다", "")))

    def _auto_loop(self, trader, st):
        interval = INTERVAL_LABELS.get(st.get("interval"), 300)
        try:
            while not self.stop_flag.is_set():
                try:
                    trader.cycle(self.stop_flag)
                except UpbitError as e:
                    self.post("log", "점검 중 업비트 오류: {}".format(e))
                except Exception as e:
                    self.post("log", "점검 중 오류: {}".format(e))
                if self.stop_flag.wait(timeout=interval):
                    break
        finally:
            self.post("running", False)

    def stop_clicked(self):
        if not self.running and not self.auto_thread:
            return
        self.stop_flag.set()
        self.log("자동매매를 멈춥니다…")
        self.set_status("중지 중…")

    def _set_running(self, running):
        self.running = running
        if running:
            self.start_btn.configure(bg="#7a8ba6")
            self.stop_btn.configure(state="normal", bg="#d94848")
            self.set_status("자동매매 실행 중")
            self.notebook.select(1)
        else:
            self.start_btn.configure(bg="#128a4b")
            self.stop_btn.configure(state="disabled", bg="#c3ccd9")
            self.set_status("자동매매 중지됨")
            self.auto_thread = None

    def _set_busy(self, busy):
        self.busy = busy
        try:
            self.scan_btn.configure(bg="#7a8ba6" if busy else "#1c6fd6",
                                    state="disabled" if busy else "normal")
        except Exception:
            pass
        if not busy:
            self.scan_btn.configure(bg="#1c6fd6")

    # ════════════════════════════════════════════════ 화면 통신
    def post(self, kind, payload):
        self.q.put((kind, payload))

    def _drain(self):
        try:
            for _ in range(80):
                kind, payload = self.q.get_nowait()
                try:
                    self._handle(kind, payload)
                except Exception as e:
                    traceback.print_exc()
                    self.log("화면 처리 오류: {}".format(e))
        except queue.Empty:
            pass
        finally:
            try:
                self.root.after(120, self._drain)
            except Exception:
                pass

    def _handle(self, kind, payload):
        if kind == "log":
            self.log(payload)
        elif kind == "status":
            self.set_status(payload)
        elif kind == "progress":
            done, total = payload
            self.status_var.set("신호 스캔 중… {}/{}".format(done, total))
        elif kind == "busy":
            self._set_busy(bool(payload))
        elif kind == "scan":
            self._apply_scan(payload)
        elif kind == "chart":
            token, p = payload
            if token != self.chart_token:
                return
            quiet = bool(self.chart_data and self.chart_data.get("market") == p.get("market"))
            self._apply_chart(p, quiet=quiet)
        elif kind == "chart_err":
            self.chart_loading = False
            token, msg = payload
            if token == self.chart_token:
                self.cross_var.set("차트를 불러오지 못했습니다: " + msg)
        elif kind == "badges":
            market, data = payload
            self._apply_badges(market, data)
        elif kind == "timing":
            market, d = payload
            self._apply_timing(market, d)
        elif kind == "positions":
            self._update_positions(payload)
        elif kind == "signals":
            self.recent_signals = payload or []
        elif kind == "running":
            self._set_running(bool(payload))
        elif kind == "watch_find":
            q, markets = payload
            self._handle_watch_add(q, markets)
        elif kind == "update_found":
            self._on_update_found(payload)
        elif kind == "update_applied":
            info, res, restart = payload
            self._on_update_applied(info, res, restart)
        elif kind == "update_none":
            self.update_btn.configure(text="업데이트", bg="#25324a", fg="#dfe7f5",
                                      state="normal")
            if payload:
                self.set_status(payload)
        elif kind == "key_ok":
            try:
                if getattr(self, "key_dialog_status", None) is not None:
                    self.key_dialog_status.configure(text=payload)
            except Exception:
                pass

    def log(self, text):
        ts = now_kst().strftime("%H:%M:%S")
        try:
            self.log_text.configure(state="normal")
            self.log_text.insert("end", "[{}] {}\n".format(ts, text))
            self.log_text.see("end")
            lines = int(self.log_text.index("end-1c").split(".")[0])
            if lines > 600:
                self.log_text.delete("1.0", "{}.0".format(lines - 500))
            self.log_text.configure(state="disabled")
        except Exception:
            pass
        try:
            print("[{}] {}".format(ts, text))
        except Exception:
            pass

    def set_status(self, text):
        self.status_var.set(text)

    # ════════════════════════════════════════════════ 보유 현황
    def _update_positions(self, data):
        rows = data.get("rows") or []
        self.hold_summary_var.set(data.get("summary") or "보유 0종목")
        try:
            self.pos_tree.delete(*self.pos_tree.get_children())
        except Exception:
            return
        for r in rows:
            tag = "up" if (r.get("rate_num") or 0) > 0 else ("down" if (r.get("rate_num") or 0) < 0 else "")
            self.pos_tree.insert("", "end", iid=r["market"],
                                 values=(r["market"], r["volume"], r["entry"], r["price"],
                                         r["rate"], r["eval"]), tags=(tag,) if tag else ())

    def _show_saved_state(self):
        st = load_state()
        sub = st.get(self.mode_var.get()) or {}
        positions = sub.get("positions") or {}
        rows = []
        total = 0.0
        for market, p in positions.items():
            cost = float(p.get("amount_krw") or 0)
            total += cost
            rows.append({"market": market, "volume": fmt_vol(p.get("volume")),
                         "entry": fmt_price(p.get("entry_price")),
                         "price": fmt_price(p.get("entry_price")),
                         "rate": "-", "eval": "{:,.0f}".format(cost),
                         "rate_num": 0})
        mode = "모의" if self.mode_var.get() == "dry" else "실전"
        cash = sub.get("cash_krw")
        if self.mode_var.get() == "dry":
            head = "{}매매 · 보유 {}종목 · 모의잔고 {:,.0f}원".format(mode, len(rows), float(cash or 0))
        else:
            head = "실전매매 · 보유 기록 {}종목 (잔고는 업비트에서 확인)".format(len(rows))
        self.hold_summary_var.set(head)
        try:
            self.pos_tree.delete(*self.pos_tree.get_children())
            for r in rows:
                self.pos_tree.insert("", "end", iid=r["market"],
                                     values=(r["market"], r["volume"], r["entry"], r["price"],
                                             r["rate"], r["eval"]))
        except Exception:
            pass

    def delete_position_clicked(self):
        sel = self.pos_tree.selection()
        if not sel:
            self.set_status("삭제할 보유 기록을 선택하세요")
            return
        market = sel[0]
        if not messagebox.askyesno("기록 삭제", "{} 보유 기록을 지울까요?\n"
                                   "(업비트 실제 잔고는 바뀌지 않습니다)".format(market)):
            return
        st = load_state()
        sub = st.get(self.mode_var.get()) or {}
        (sub.get("positions") or {}).pop(market, None)
        save_state(st)
        self.log("{} 보유 기록을 지웠습니다.".format(market))
        self._show_saved_state()

    def reset_dry_clicked(self):
        if self.mode_var.get() != "dry":
            messagebox.showinfo("모의 기록 초기화", "모의매매 모드에서만 초기화할 수 있습니다.")
            return
        if not messagebox.askyesno("모의 기록 초기화", "모의 잔고와 거래 기록을 처음(100만 원)으로 되돌릴까요?"):
            return
        st = load_state()
        dry = st.setdefault("dry", {})
        dry["positions"] = {}
        dry["history"] = []
        dry["daily"] = {}
        dry["cash_krw"] = DRY_START_KRW
        save_state(st)
        self.state = st
        if self.trader:
            self.trader.state = st
            self.trader.sub = dry
        self.log("모의 기록을 초기화했습니다 (모의잔고 {:,.0f}원).".format(DRY_START_KRW))
        self._show_saved_state()

    # ════════════════════════════════════════════════ 업데이트
    def check_update_silent(self):
        """실행 직후 조용히 새 버전 확인 (오프라인이면 아무 일도 없음)."""
        try:
            threading.Thread(target=self._update_worker, args=(True,), daemon=True).start()
        except Exception:
            pass

    def _update_worker(self, silent):
        try:
            info = fetch_update_info(UPDATE_TIMEOUT)
        except Exception:
            info = None
        if not info:
            if not silent:
                self.post("update_none", "업데이트 확인: 새 버전 정보를 받지 못했습니다(오프라인일 수 있습니다)")
                self.post("log", "업데이트 확인: 새 버전 정보를 받지 못했습니다(오프라인일 수 있습니다).")
            return
        if version_tuple(info.get("version")) <= version_tuple(APP_VERSION):
            if not silent:
                self.post("update_none", "이미 최신 버전입니다 (v{})".format(APP_VERSION))
                self.post("log", "업데이트 확인: 이미 최신 버전입니다 (v{}).".format(APP_VERSION))
            return
        auto = bool((self.cfg.get("settings") or {}).get("auto_update"))
        if auto:
            self.post("log", "새 버전 v{} — 자동 업데이트를 시작합니다.".format(info["version"]))
            res = download_update(info)
            self.post("update_applied", (info, res, False))
        else:
            self.post("update_found", info)

    def check_update_clicked(self):
        if self.update_info:
            self._show_update_dialog(self.update_info)
            return
        self.set_status("업데이트 확인 중…")
        self.update_btn.configure(text="확인 중…", state="disabled")
        threading.Thread(target=self._update_worker, args=(False,), daemon=True).start()

    def _on_update_found(self, info):
        self.update_info = info
        try:
            self.update_btn.configure(text="🔄 새 버전 v{} 업데이트".format(info.get("version")),
                                      bg="#c2740a", fg="#ffffff", state="normal",
                                      activebackground="#a96108")
        except Exception:
            pass
        self.log("새 버전 v{} 이(가) 있습니다 (현재 v{}). [🔄 업데이트]를 누르면 받습니다.".format(
            info.get("version"), APP_VERSION))
        self.set_status("새 버전 v{} 있습니다".format(info.get("version")))
        self._show_update_dialog(info)

    def _on_update_applied(self, info, res, restart):
        if res.get("ok"):
            self.update_info = None
            try:
                self.update_btn.configure(text="업데이트 완료 v{}".format(res.get("version")),
                                          bg="#128a4b", fg="#ffffff", state="normal")
            except Exception:
                pass
            self.log("업데이트 완료: v{} → v{} · 파일 {} · 백업 {}".format(
                APP_VERSION, res.get("version"), res.get("path"), res.get("backup") or "없음"))
            self.set_status("업데이트 완료 — 다시 시작하면 적용됩니다")
            if messagebox.askyesno("업데이트 완료",
                                   "새 버전 v{} 을(를) 받았습니다.\n지금 프로그램을 다시 시작할까요?\n"
                                   "(아니오를 누르면 다음에 켤 때 새 버전으로 실행됩니다)".format(
                                       res.get("version"))):
                self.restart_now()
        else:
            self.log("업데이트 실패: {}".format(res.get("msg")))
            self.set_status("업데이트 실패")
            try:
                self.update_btn.configure(state="normal")
            except Exception:
                pass
            messagebox.showerror("업데이트 실패", str(res.get("msg") or "알 수 없는 오류"))

    def _show_update_dialog(self, info):
        dlg = tk.Toplevel(self.root)
        dlg.title("새 버전 안내")
        dlg.configure(bg=C_CARD)
        dlg.geometry("520x300+{}+{}".format(self.root.winfo_rootx() + 260,
                                            self.root.winfo_rooty() + 160))
        tk.Label(dlg, text="🔄 새 버전 v{} 이(가) 있습니다".format(info.get("version")),
                 bg=C_CARD, fg=C_TEXT, font=(FONT, 12, "bold")).pack(anchor="w", padx=16, pady=(16, 2))
        tk.Label(dlg, text="지금 버전 v{}  →  새 버전 v{}{}".format(
            APP_VERSION, info.get("version"),
            "  ({})".format(info.get("date")) if info.get("date") else ""),
            bg=C_CARD, fg=C_DIM, font=(FONT, 9)).pack(anchor="w", padx=16)
        notes = info.get("notes") or "변경 내용이 따로 적혀 있지 않습니다."
        tk.Label(dlg, text=notes, bg="#f7f9fd", fg=C_TEXT, font=(FONT, 9), justify="left",
                 anchor="nw", wraplength=470, padx=10, pady=8).pack(fill="x", padx=16, pady=10)

        auto_var = tk.BooleanVar(value=bool((self.cfg.get("settings") or {}).get("auto_update")))
        chk = tk.Checkbutton(dlg, text="시작할 때 새 버전을 자동으로 받기", variable=auto_var,
                             bg=C_CARD, activebackground=C_CARD, selectcolor=C_CARD,
                             font=(FONT, 9))

        def toggle_auto():
            st = self.cfg.setdefault("settings", {})
            st["auto_update"] = bool(auto_var.get())
            save_config(self.cfg)
            self.log("자동 업데이트 {}".format("켜짐" if auto_var.get() else "꺼짐"))

        chk.configure(command=toggle_auto)
        chk.pack(anchor="w", padx=14)

        bar = tk.Frame(dlg, bg=C_CARD)
        bar.pack(pady=14)
        def go():
            dlg.destroy()
            self._apply_update(info)
        _button(bar, "지금 업데이트", go, bg="#1c6fd6", fg="#ffffff", hover="#175cb4").pack(side="left", padx=5)
        _button(bar, "나중에", dlg.destroy, bg="#eef2f9").pack(side="left", padx=5)

    def _apply_update(self, info, restart=False):
        self.set_status("새 버전 내려받는 중…")
        try:
            self.update_btn.configure(text="내려받는 중…", state="disabled")
        except Exception:
            pass
        threading.Thread(target=self._apply_update_worker, args=(info, restart), daemon=True).start()

    def _apply_update_worker(self, info, restart):
        res = download_update(info)
        self.post("update_applied", (info, res, restart))

    def restart_now(self):
        self._save_ui_settings()
        self.stop_flag.set()
        try:
            if self.web is not None and self.web.running:
                self.web.stop()
        except Exception:
            pass
        try:
            self.root.destroy()
        except Exception:
            pass
        if not restart_program():
            print("프로그램을 직접 다시 실행해 주세요.")

    # ════════════════════════════════════════════════ 웹서버
    def toggle_web(self):
        if self.web is not None and self.web.running:
            self.web.stop()
            self.web = None
            self.web_btn.configure(text="◎ IP 웹서버 켜기")
            self.web_text_var.set("")
            self.log("IP 웹서버를 껐습니다.")
            self.set_status("웹서버 꺼짐")
            return
        self.hub.cfg = self.cfg
        self.hub.client = self.client
        self.web = WebServer(self.hub, port=self.port, host=self.host)
        self.web.on_error = lambda e: self.post("log", "웹서버 오류: {}".format(e))
        try:
            p = self.web.start()
        except Exception as e:
            self.web = None
            messagebox.showerror("웹서버", "웹서버를 켜지 못했습니다:\n{}".format(e))
            return
        u = self.web.urls()
        self.web_btn.configure(text="◎ 웹서버 끄기")
        self.web_text_var.set("{}  ·  {}".format(u["lan"], u["local"]))
        self.log("IP 웹서버 켜짐 — 폰·다른 PC 브라우저에서 {}".format(u["lan"]))
        self.set_status("웹서버 켜짐 (포트 {})".format(p))

    def copy_web_url(self):
        text = self.web_text_var.get().split("  ·  ")[0].strip()
        if not text:
            return
        try:
            self.root.clipboard_clear()
            self.root.clipboard_append(text)
            self.set_status("웹 주소를 복사했습니다: " + text)
        except Exception:
            pass

    # ════════════════════════════════════════════════ 도움말 · 종료
    def show_help(self):
        dlg = tk.Toplevel(self.root)
        dlg.title("사용법 · {}".format(APP_NAME))
        dlg.configure(bg=C_CARD)
        dlg.geometry("660x560+{}+{}".format(self.root.winfo_rootx() + 160,
                                            self.root.winfo_rooty() + 90))
        txt = (
            "업비트 자동매매 · PC용 사용법\n\n"
            "1) 실행 — 이 파일 하나만 더블클릭. 설치·pip 없음.\n"
            "   기본은 모의매매라서 실제 돈이 나가지 않습니다.\n\n"
            "2) 신호 겹침 점수 (0~4)\n"
            "   · 기본 매수신호 = VWMA 5/20 골든크로스 + 거래량 1.5배 + RSI 35~60\n"
            "   · 볼린저밴드(20,2) 하단 터치 후 양봉 반등\n"
            "   · MACD(12,26,9) 골든크로스\n"
            "   · 양봉 수급 급증 = 20봉 평균 거래량의 3배 이상\n"
            "   → 3~4개 겹침 '강력' / 2개 '유망' / 1개 '주의'\n"
            "    목록 위 [강력·유망(2개+)] 필터로 겹친 종목만 볼 수 있습니다.\n\n"
            "3) 차트 — 종목을 누르면 오른쪽에 캔들이 나옵니다.\n"
            "   · 캔들 + 거래량 + 20봉 평균선 + MA5/20 + 볼린저밴드\n"
            "   · ▲ 매수 / ▼ 익절 / ▼ 매도 화살표와 하이라이트 띠\n"
            "   · [LIVE 2초]를 켜면 2초마다 새 봉으로 갱신\n"
            "   · 좌우로 끌거나 ◀▶ [최신], 마우스휠·[+][−] 확대/축소\n"
            "   · 마우스를 올리면 그 봉의 RSI·거래량 배수·볼린저 위치·MACD 사유\n\n"
            "4) 단기 / 중기 / 장기\n"
            "   · 차트 위 [1분][5분][15분] = 단기, [60분][4시간] = 중기, [일봉] = 장기\n"
            "   · 오른쪽 위 배지에 단기·중기·장기 판정과 겹침 점수가 함께 나옵니다.\n\n"
            "5) 매매 타이밍 — 최근 업비트 일봉(요일별 승률)과 60분봉(KST 시간대별\n"
            "   강세)을 실제 데이터로 계산합니다. 유망 시간대·주의 시간대를 참고하세요.\n\n"
            "6) 자동매매 — [자동매매 시작]을 누르면 설정한 봉·익절·손절로 점검합니다.\n"
            "   · 최대 3종목 동시 보유 · 1회 주문금액 · 하루 손실 한도 5만 원\n"
            "   · 진입은 '기본 매수신호'(VWMA 골든크로스+거래량+RSI)가 난 봉에서만 합니다.\n"
            "     겹침 점수(강력·유망)는 진입 전 참고 지표로 함께 로그에 남깁니다.\n"
            "   · 실전매매는 [🔑 API 키]에 업비트 키를 넣고 허용 IP 등록이 필요합니다.\n\n"
            "7) IP 웹서버 — [◎ IP 웹서버 켜기]를 누르면 이 PC가 작은 웹사이트가 됩니다.\n"
            "   화면에 뜬 주소(예: http://192.168.0.12:8586)를 같은 와이파이의 폰·다른 PC\n"
            "   브라우저에 넣으면 스캔·차트·보유현황을 똑같이 볼 수 있습니다.\n"
            "   · 명령줄: python 업비트_자동매매.py --web\n"
            "             python 업비트_자동매매.py --web --port 9000\n"
            "             python 업비트_자동매매.py --web-only  (창 없이 서버만)\n\n"
            "8) 저장 — 관심종목·설정은 settings.json, 보유·거래 기록은 state.json,\n"
            "   API 키는 keys.json 에 이 파일과 같은 폴더에 저장됩니다.\n\n"
            "9) 업데이트 — 켤 때 GitHub(uhu7186-alt/dohu-signals)의 version.json 을 조용히\n"
            "   확인하고, 새 버전이 있으면 상단 [🔄 새 버전 업데이트] 버튼이 켜집니다.\n"
            "   [지금 업데이트]를 누르면 기존 파일을 .bak 으로 남기고 새 파일로 바꾼 뒤\n"
            "   다시 시작할지 물어봅니다. '시작할 때 자동으로 받기'를 켜 두면 묻지 않고\n"
            "   받아 둡니다. 확인만 하려면: python 업비트_자동매매.py --check-update\n\n"
            "※ 이 프로그램은 투자 판단을 도와주는 도구입니다. 코인 가격은 오르내리며\n"
            "   손실이 날 수 있습니다. 신호와 백테스트는 미래 수익을 보장하지 않습니다."
        )
        tk.Label(dlg, text=txt, bg=C_CARD, fg=C_TEXT, font=(FONT, 9), justify="left",
                 anchor="nw", wraplength=610).pack(fill="both", expand=True, padx=16, pady=14)
        _button(dlg, "닫기", dlg.destroy, bg=C_HEAD, fg="#ffffff", size=10,
                padx=18, pady=6, hover="#22304a").pack(pady=(0, 14))

    def on_close(self):
        self.stop_flag.set()
        try:
            if self.web is not None and self.web.running:
                self.web.stop()
        except Exception:
            pass
        self._save_ui_settings()
        try:
            self.root.destroy()
        except Exception:
            pass


def main(argv=None):
    ap = argparse.ArgumentParser(description="업비트 자동매매 · PC용 (단일 파일)")
    ap.add_argument("--web", action="store_true", help="실행과 함께 IP 웹서버를 켭니다")
    ap.add_argument("--web-only", action="store_true", help="창 없이 웹서버만 실행")
    ap.add_argument("--port", type=int, default=8586, help="웹서버 포트 (기본 8586)")
    ap.add_argument("--host", default="0.0.0.0", help="웹서버 바인딩 주소 (기본 0.0.0.0)")
    ap.add_argument("--check-update", action="store_true",
                    help="새 버전이 있는지만 확인하고 끝냅니다")
    args, _unknown = ap.parse_known_args(argv)

    if args.check_update:
        return check_update_cli()

    if args.web_only:
        hub = WebHub(load_config())
        srv = WebServer(hub, port=args.port, host=args.host)
        try:
            srv.start()
        except Exception as e:
            print("웹서버를 켜지 못했습니다:", e)
            return 1
        u = srv.urls()
        print("=" * 62)
        print(" {} v{} 웹서버가 켜졌습니다".format(APP_NAME, APP_VERSION))
        print("  이 PC       : {}".format(u["local"]))
        print("  같은 와이파이: {}".format(u["lan"]))
        print("  끄기: Ctrl+C")
        _new = update_available(fetch_update_info(UPDATE_TIMEOUT))
        if _new:
            print("  새 버전 v{} 이 있습니다 (python {} --check-update)".format(
                _new.get("version"), os.path.basename(APP_PATH)))
        print("=" * 62)
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
        srv.stop()
        return 0

    try:
        if sys.platform == "win32":
            import ctypes
            try:
                ctypes.windll.shcore.SetProcessDpiAwareness(1)
            except Exception:
                try:
                    ctypes.windll.user32.SetProcessDPIAware()
                except Exception:
                    pass
    except Exception:
        pass

    if not TK_OK:
        print("tkinter 가 없어 웹서버 모드로 실행합니다.")
        return main(["--web-only", "--port", str(args.port)])

    try:
        root = tk.Tk()
    except Exception as e:
        print("창을 열 수 없어 웹서버 모드로 실행합니다: {}".format(e))
        return main(["--web-only", "--port", str(args.port)])

    app = App(root, port=args.port, start_web=args.web, host=args.host)
    try:
        root.mainloop()
    except KeyboardInterrupt:
        app.on_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
