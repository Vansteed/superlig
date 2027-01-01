"""Süper Lig Canlı — Sofascore proxy (tek dosyalık, veritabanı/Redis gerektirmez).

Uçlar:
  GET /                                                    -> index.html
  GET /sofa/<yol>                                           -> Sofascore JSON proxy (site içi kısayol)
  GET /api/v1/sofascore/proxy/<yol>                         -> Sofascore JSON proxy (Cloudflare Worker bunu kullanır)
  GET /sofa-img/<tür>/<id>/                                 -> takım/oyuncu/lig görseli (site içi kısayol)
  GET /api/v1/sofascore/image/<tür>/<id>/                   -> görsel proxy
  GET /healthz                                              -> {"status":"ok"} (uyanık tutma pingi)

Veri yolu:
  1) Önce doğrudan Sofascore denenir (curl_cffi): sırayla api.sofascore.com ve
     www.sofascore.com. Bir host 403 "challenge"/engel verirse yalnızca o host
     DIRECT_COOLDOWN süresince atlanır, diğerine geçilir.
  2) İkisi de engelliyse istek Google Çeviri vekili (*.translate.goog) üzerinden çekilir;
     vekil JSON ve görselleri aynen iletir. Aynı anda en fazla RELAY_WORKERS istek
     gider, 429 (hız sınırı) yanıtlarında kısa bekleyip yeniden denenir.
  3) Önbellekteki veri bayatlarsa istemciye hemen eski veri dönülür, tazeleme
     arka planda tek iş parçacığıyla yapılır (stale-while-revalidate).
  Görseller önce doğrudan (img.sofascore.com, sonra api.sofascore.app), olmazsa vekil.

Çalıştırma (yerel test):  python server.py   (port 7860)
Üretim:                   gunicorn -w 1 --threads 8 --timeout 60 -b 0.0.0.0:$PORT server:app
"""

from __future__ import annotations

import gzip
import json
import os
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from curl_cffi import requests as creq
from flask import Flask, Response, request, send_from_directory

BASE_URL = "https://www.sofascore.com/api/v1"
IMAGE_BASE_URL = "https://img.sofascore.com/api/v1"
DIRECT_HOSTS = ("api.sofascore.com", "www.sofascore.com")  # JSON için doğrudan deneme sırası
IMAGE_DIRECT_HOSTS = ("img.sofascore.com", "api.sofascore.app")  # görsel için doğrudan deneme sırası
SAFE_PATH = re.compile(r"^[A-Za-z0-9_\-]+(?:/[A-Za-z0-9_\-]+)*$")
IMAGE_KINDS = {"team", "player", "unique-tournament", "manager", "referee"}
STALE_SECONDS = 6 * 3600
MAX_CACHE_ENTRIES = 800
DIRECT_COOLDOWN = 300.0  # doğrudan Sofascore engellenirse bu kadar saniye tekrar deneme
RELAY_WORKERS = 3  # aynı anda vekile giden en fazla istek (fazlası 429 yiyor)
RELAY_TRIES = 6  # 429 (hız sınırı) bazen birkaç saniye sürer; toplamda ~8 sn bekleyip yeniden dene
RELAY_INTERVAL = 0.55  # vekile istek başlatmaları arasında en az bu kadar sn (IP başına ~2 istek/sn sınırı)
DIRECT_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.sofascore.com/",
    "Origin": "https://www.sofascore.com",
}
LIVE_TYPES = ("inprogress", "halftime")

app = Flask(__name__)

_tls = threading.local()
_cache: dict[str, tuple[float, object, int]] = {}
_lock = threading.Lock()
_refreshing: set[str] = set()
_direct_until = {"json": 0.0, "img": 0.0}
_host_cool = {h: 0.0 for h in DIRECT_HOSTS}  # JSON: host bazlı engel cooldown'u
_img_cool = {h: 0.0 for h in IMAGE_DIRECT_HOSTS}
_direct_state = {"json": "", "img": ""}  # son başarılı veri/görsel kaynağı (healthz için)
_relay_pool = ThreadPoolExecutor(max_workers=RELAY_WORKERS, thread_name_prefix="relay")
_bg_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="refresh")
_pace_lock = threading.Lock()
_pace_next = 0.0


def _pace_wait() -> None:
    """Vekile giden istekleri IP başına izin verilen hızda başlat.

    Google Çeviri vekili IP başına ~2 istek/sn'ye izin veriyor; kısa süreli yoğun
    patlamalar (6+/sn) ise dakikalarca süren 429 cezasına yol açıyor. Bu yüzden
    istek başlangıçlarını RELAY_INTERVAL aralıkla sıraya sokarız.
    """
    global _pace_next
    with _pace_lock:
        now = time.time()
        slot = now if now >= _pace_next else _pace_next
        _pace_next = slot + RELAY_INTERVAL
    delay = slot - time.time()
    if delay > 0:
        time.sleep(delay)


def _relay_session():
    """Google Çeviri vekili için iş parçacığına özel oturum."""
    s = getattr(_tls, "relay", None)
    if s is None:
        s = creq.Session(
            impersonate="chrome",
            headers={"Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"},
        )
        _tls.relay = s
    return s


def _translate_url(url: str, params=None) -> str:
    """https://www.sofascore.com/api/v1/x -> https://www-sofascore-com.translate.goog/api/v1/x?_x_tr_..."""
    sp = urlsplit(url)
    host = sp.netloc.replace(".", "-") + ".translate.goog"
    q = parse_qsl(sp.query, keep_blank_values=True)
    if params:
        q.extend(params.items())
    q.extend(
        [
            ("_x_tr_sl", "auto"),
            ("_x_tr_tl", "en"),
            ("_x_tr_hl", "en"),
            ("_", str(int(time.time() * 1000))),
        ]
    )
    return urlunsplit(("https", host, sp.path, urlencode(q), ""))


def _challenged(r) -> bool:
    return r is not None and r.status_code == 403 and b"challenge" in (r.content or b"")[:200]


def _relay_fetch(url: str, params=None, timeout: float = 15.0):
    """Vekilden veri çek; 429/hata durumunda kısa bekleyip yeniden dene."""
    tu = _translate_url(url, params)
    to = min(timeout, 15.0)
    last = None
    for attempt in range(RELAY_TRIES):
        _pace_wait()
        try:
            r = _relay_session().get(tu, timeout=to)
        except Exception as exc:
            last = exc
            time.sleep(0.4 + 0.3 * attempt + random.random() * 0.15)
            continue
        if r.status_code == 429 or r.status_code >= 500:
            last = r
            time.sleep(0.5 + 0.4 * attempt + random.random() * 0.25)
            continue
        ct = (r.headers.get("content-type") or "").lower()
        if r.status_code == 200 and "text/html" not in ct and r.content:
            return r
        if r.status_code == 404 and "application/json" in ct:
            return r
        last = r
        time.sleep(0.4 + 0.3 * attempt + random.random() * 0.15)
    if isinstance(last, Exception):
        raise last
    if last is None:
        raise RuntimeError("Vekil yanıt vermedi")
    return last


def _direct_ok(r) -> bool:
    """Doğrudan yanıt kullanılabilir mi? (challenge/403/429/5xx veya HTML gövde → hayır)"""
    if r is None or _challenged(r):
        return False
    if r.status_code in (403, 429) or r.status_code >= 500:
        return False
    if r.status_code == 200:
        ct = (r.headers.get("content-type") or "").lower()
        if "json" not in ct and (r.content or b"").lstrip()[:1] not in (b"{", b"["):
            return False
    return True


def _upstream_get(url: str, params=None, timeout: float = 15.0, key: str = "json"):
    """Sofascore'dan veri çek: önce doğrudan hostlar (api → www), engelliyse vekil üzerinden."""
    global _direct_until
    last_exc = None
    if time.time() >= _direct_until[key]:
        tried = False
        for host in DIRECT_HOSTS:
            if time.time() < _host_cool[host]:
                continue
            tried = True
            u = url.replace("https://www.sofascore.com/", "https://" + host + "/", 1)
            try:
                r = creq.get(u, params=params, timeout=min(timeout, 12.0), headers=DIRECT_HEADERS)
            except Exception as exc:
                last_exc = exc
                _host_cool[host] = time.time() + DIRECT_COOLDOWN
                continue
            if _direct_ok(r):
                _host_cool[host] = 0.0  # bu host çalışıyor
                _direct_state[key] = host
                return r
            _host_cool[host] = time.time() + DIRECT_COOLDOWN
        if tried:
            _direct_until[key] = time.time() + DIRECT_COOLDOWN
    fut = _relay_pool.submit(_relay_fetch, url, params, timeout)
    try:
        r = fut.result(timeout=45)
        _direct_state[key] = "relay"
        return r
    except Exception as exc:
        raise last_exc if last_exc is not None else exc


def _ttl(path: str) -> int:
    if path == "sport/football/events/live":
        return 10
    if "/scheduled-events/" in path:
        return 180
    if path.startswith("sport/football/scheduled-tournaments/"):
        return 150
    if path.startswith("sport/football/odds/"):
        return 240
    if "/events/" in path:
        return 30
    if path.endswith("/seasons") or "/standings/" in path or "/top-players/" in path or "/attribute-overviews" in path:
        return 600
    if path.startswith("event/"):
        return 30
    return 120


def _live_ttl(path: str, data, ttl: int) -> int:
    """Canlı maç içeren yanıtların önbellek süresini kısalt."""
    if not isinstance(data, dict):
        return ttl
    evs = data.get("events")
    if isinstance(evs, list):
        for e in evs:
            if isinstance(e, dict) and ((e.get("status") or {}).get("type") in LIVE_TYPES):
                return min(ttl, 20)
    ev = data.get("event")
    if isinstance(ev, dict) and ((ev.get("status") or {}).get("type") in LIVE_TYPES):
        return 15
    return ttl


def _cache_get(key: str):
    with _lock:
        entry = _cache.get(key)
    if not entry:
        return None, 1e9, 0
    return entry[1], time.time() - entry[0], entry[2]


def _cache_set(key: str, value, ttl: int) -> None:
    with _lock:
        if len(_cache) >= MAX_CACHE_ENTRIES and key not in _cache:
            now = time.time()
            for k in list(_cache.keys()):
                if now - _cache[k][0] > STALE_SECONDS:
                    _cache.pop(k, None)
            if len(_cache) >= MAX_CACHE_ENTRIES:
                oldest = sorted(_cache.items(), key=lambda kv: kv[1][0])[:100]
                for k, _ in oldest:
                    _cache.pop(k, None)
        _cache[key] = (time.time(), value, ttl)


def _respond(body: bytes, status: int, ctype: str, cache_control: str) -> Response:
    headers = {
        "Content-Type": ctype,
        "Cache-Control": cache_control,
        "Access-Control-Allow-Origin": "*",
    }
    if len(body) > 1024 and "gzip" in request.headers.get("Accept-Encoding", "").lower():
        body = gzip.compress(body, compresslevel=6)
        headers["Content-Encoding"] = "gzip"
        headers["Vary"] = "Accept-Encoding"
    return Response(body, status=status, headers=headers)


def _json_response(obj, status: int = 200, cache_control: str = "no-store") -> Response:
    body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return _respond(body, status, "application/json; charset=utf-8", cache_control)


@app.get("/healthz")
def healthz():
    return _json_response({"status": "ok", "time": int(time.time()), "v": 7, "json": _direct_state["json"], "img": _direct_state["img"]})


@app.get("/favicon.ico")
def favicon():
    return Response(status=204)


def _refresh_async(key: str, subpath: str, params: dict, ttl: int) -> None:
    """Bayat önbellek girdisini arka planda (tek iş parçacığı) tazele."""
    with _lock:
        if key in _refreshing:
            return
        _refreshing.add(key)

    def job():
        try:
            r = _upstream_get(f"{BASE_URL}/{subpath}", params=params or None, timeout=15, key="json")
            if r.status_code == 200:
                try:
                    data = r.json()
                except Exception:
                    data = None
                if data is not None:
                    _cache_set(key, data, _live_ttl(subpath, data, ttl))
        except Exception:
            pass
        finally:
            with _lock:
                _refreshing.discard(key)

    try:
        _bg_pool.submit(job)
    except Exception:
        with _lock:
            _refreshing.discard(key)


def _proxy(subpath: str) -> Response:
    subpath = subpath.strip("/")
    if not SAFE_PATH.match(subpath):
        return _json_response({"error": {"code": "invalid_path", "message": "Geçersiz yol"}}, 404)

    params = {k: v for k, v in request.args.items() if k != "_"}
    qs = "&".join(f"{k}={v}" for k, v in sorted(params.items()))
    key = "json:" + subpath + ("?" + qs if qs else "")
    ttl = _ttl(subpath)

    cached, age, cttl = _cache_get(key)
    if cached is not None and age < cttl:
        return _json_response(cached, 200, "public, max-age=" + str(cttl))
    if cached is not None and age < STALE_SECONDS:
        # Eski veriyi hemen dön, tazelemeyi arka planda yap.
        _refresh_async(key, subpath, params, ttl)
        return _json_response(cached, 200, "public, max-age=10")

    try:
        r = _upstream_get(f"{BASE_URL}/{subpath}", params=params or None, timeout=15, key="json")
    except Exception as exc:  # ağ hatası
        if cached is not None:
            return _json_response(cached, 200, "public, max-age=30")
        return _json_response(
            {"error": {"code": "upstream_unreachable", "message": str(exc)[:200]}}, 502
        )

    if r.status_code == 200:
        try:
            data = r.json()
        except Exception:
            data = None
        if data is not None:
            new_ttl = _live_ttl(subpath, data, ttl)
            _cache_set(key, data, new_ttl)
            return _json_response(data, 200, "public, max-age=" + str(new_ttl))

    # Sofascore hata verdi (örn. geçici 404/403/5xx): elimizde eski iyi yanıt varsa onu döndür.
    if cached is not None:
        return _json_response(cached, 200, "public, max-age=30")
    ct = (r.headers.get("content-type") or "").lower()
    if r.content and "json" in ct:
        return _respond(r.content, r.status_code, "application/json; charset=utf-8", "no-store")
    # Vekil HTML hata sayfası döndürdüyse (429 vb.) istemciye temiz bir JSON hata ver.
    status = 503 if r.status_code == 429 else 502
    return _json_response({"error": {"code": "upstream_busy", "status": r.status_code}}, status)


@app.get("/api/v1/sofascore/proxy/<path:subpath>")
@app.get("/sofa/<path:subpath>")
def proxy_view(subpath: str):
    return _proxy(subpath)


def _image(kind: str, ident: int) -> Response:
    if kind not in IMAGE_KINDS:
        return Response("Not Found", status=404)
    key = f"img:{kind}:{ident}"
    cached, age, _ = _cache_get(key)
    if cached is not None and age < 86400:
        body, ctype = cached  # type: ignore[misc]
        return _respond(body, 200, ctype, "public, max-age=86400")
    url = f"{IMAGE_BASE_URL}/{kind}/{ident}/image"
    img_headers = {
        "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
        "Referer": "https://www.sofascore.com/",
        "Origin": "https://www.sofascore.com",
    }
    r = None
    if time.time() >= _direct_until["img"]:
        any_ok = False
        for host in IMAGE_DIRECT_HOSTS:
            if time.time() < _img_cool[host]:
                continue
            try:
                rr = creq.get(f"https://{host}/api/v1/{kind}/{ident}/image", timeout=15, headers=img_headers)
            except Exception:
                rr = None
            if rr is not None and rr.status_code == 200 and rr.content and "image" in (rr.headers.get("content-type") or "").lower():
                _img_cool[host] = 0.0
                _direct_state["img"] = host
                r = rr
                any_ok = True
                break
            _img_cool[host] = time.time() + 60.0
        if not any_ok:
            _direct_until["img"] = time.time() + 60.0
    if r is None:
        # Doğrudan görsel hostları çekilemediyse (bazı sunucu IP'leri engelleniyor)
        # vekil üzerinden dene; vekil görselleri de aynen iletir.
        try:
            r = _relay_pool.submit(_relay_fetch, url, None, 15.0).result(timeout=45)
        except Exception:
            r = None
        if r is not None and r.status_code == 200 and r.content and "image" in (r.headers.get("content-type") or "").lower():
            _direct_state["img"] = "relay"
        else:
            r = None
    if r is not None:
        ctype_raw = r.headers.get("content-type") or "image/png"
        cached = (r.content, ctype_raw.split(";")[0])
        _cache_set(key, cached, 86400)
        body, ctype = cached  # type: ignore[misc]
        return _respond(body, 200, ctype, "public, max-age=86400")
    if cached is not None:
        body, ctype = cached  # type: ignore[misc]
        return _respond(body, 200, ctype, "public, max-age=3600")
    return Response("Not Found", status=404)


@app.get("/api/v1/sofascore/image/<kind>/<int:ident>/")
@app.get("/sofa-img/<kind>/<int:ident>/")
def image_view(kind: str, ident: int):
    return _image(kind, ident)


@app.get("/")
@app.get("/index.html")
def index_view():
    return send_from_directory(app.root_path, "index.html", max_age=0)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "7860"))
    app.run(host="0.0.0.0", port=port, threaded=True)
