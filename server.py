"""Süper Lig Canlı — Sofascore proxy (tek dosyalık, veritabanı/Redis gerektirmez).

Uçlar:
  GET /                                                    -> index.html
  GET /sofa/<yol>                                           -> Sofascore JSON proxy (site içi kısayol)
  GET /api/v1/sofascore/proxy/<yol>                         -> Sofascore JSON proxy (Cloudflare Worker bunu kullanır)
  GET /sofa-img/<tür>/<id>/                                 -> takım/oyuncu/lig görseli (site içi kısayol)
  GET /api/v1/sofascore/image/<tür>/<id>/                   -> görsel proxy
  GET /healthz                                              -> {"status":"ok"} (uyanık tutma pingi)

Çalıştırma (yerel test):  python server.py   (port 7860)
Üretim:                   gunicorn -w 1 --threads 4 --timeout 60 -b 0.0.0.0:$PORT server:app
"""

from __future__ import annotations

import gzip
import json
import os
import re
import threading
import time

from curl_cffi import requests as creq
from flask import Flask, Response, request, send_from_directory

BASE_URL = "https://www.sofascore.com/api/v1"
IMAGE_BASE_URL = "https://api.sofascore.app/api/v1"
SAFE_PATH = re.compile(r"^[A-Za-z0-9_\-]+(?:/[A-Za-z0-9_\-]+)*$")
IMAGE_KINDS = {"team", "player", "unique-tournament", "manager", "referee"}
STALE_SECONDS = 6 * 3600
MAX_CACHE_ENTRIES = 600

app = Flask(__name__)

_tls = threading.local()
_cache: dict[str, tuple[float, object]] = {}
_lock = threading.Lock()


PROFILES = ["safari184", "safari180", "chrome", "chrome136", "chrome133a", "firefox135"]
_profile = {"name": "safari184"}


def _session(name: str):
    """Her iş parçacığı için, seçilen tarayıcı taklidiyle bir curl_cffi oturumu."""
    s = getattr(_tls, "session", None)
    if s is None or getattr(_tls, "profile", None) != name:
        s = creq.Session(
            impersonate=name,
            headers={
                "Origin": "https://www.sofascore.com",
                "Referer": "https://www.sofascore.com/",
                "Accept-Language": "tr-TR,tr;q=0.9,en;q=0.8",
            },
        )
        _tls.session = s
        _tls.profile = name
    return s


def _get(url: str, params=None, timeout: float = 25.0):
    """Sofascore'a istek at. 403 'challenge' gelirse farklı tarayıcı taklitlerini dener
    (bazı sunucu IP'lerinde bir profil engellenirken diğeri geçebiliyor) ve çalışanı hatırlar."""
    current = _profile["name"]
    order = [current] + [p for p in PROFILES if p != current]
    last = None
    for name in order:
        try:
            r = _session(name).get(url, params=params, timeout=timeout)
        except Exception as exc:
            last = exc
            continue
        last = r
        challenged = r.status_code == 403 and b"challenge" in (r.content or b"")[:200]
        if not challenged:
            if name != current:
                _profile["name"] = name
            return r
    if isinstance(last, Exception):
        raise last
    return last


def _ttl(path: str) -> int:
    if path == "sport/football/events/live":
        return 10
    if "/events/" in path:
        return 30
    if path.endswith("/seasons") or "/standings/" in path or "/top-players/" in path:
        return 600
    if path.startswith("event/"):
        return 30
    return 60


def _cache_get(key: str):
    with _lock:
        entry = _cache.get(key)
    if not entry:
        return None, 1e9
    return entry[1], time.time() - entry[0]


def _cache_set(key: str, value) -> None:
    with _lock:
        if len(_cache) >= MAX_CACHE_ENTRIES:
            now = time.time()
            for k in list(_cache.keys()):
                if now - _cache[k][0] > STALE_SECONDS:
                    _cache.pop(k, None)
            if len(_cache) >= MAX_CACHE_ENTRIES:
                oldest = sorted(_cache.items(), key=lambda kv: kv[1][0])[:100]
                for k, _ in oldest:
                    _cache.pop(k, None)
        _cache[key] = (time.time(), value)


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
    return _json_response({"status": "ok", "time": int(time.time()), "v": 2})


@app.get("/__diag")
def _diag():
    """Geçici teşhis: hangi başlık/profil kombinasyonu Sofascore'dan 200 alıyor?"""
    out = []
    base = {"Origin": "https://www.sofascore.com", "Referer": "https://www.sofascore.com/", "Accept-Language": "tr-TR,tr;q=0.9,en;q=0.8"}
    xrw = dict(base); xrw["X-Requested-With"] = "XMLHttpRequest"
    xrw_only = {"X-Requested-With": "XMLHttpRequest"}
    xrw_hex = dict(base); xrw_hex["X-Requested-With"] = "a1b2c3d4e5f60718"
    sec = dict(xrw); sec.update({"Accept": "application/json, text/plain, */*", "sec-fetch-dest": "empty", "sec-fetch-mode": "cors", "sec-fetch-site": "same-origin"})
    none_h = {}

    def run(label, imp, headers, warm=False, img=False):
        t0 = time.time()
        try:
            s = creq.Session(impersonate=imp, headers=headers)
            if warm:
                w = s.get("https://www.sofascore.com/", timeout=20)
                try:
                    ck = list(s.cookies.keys())
                except Exception:
                    ck = []
                out.append([label + ":warm", w.status_code, len(w.content), ck, round(time.time() - t0, 2)])
            url = (IMAGE_BASE_URL + "/team/3051/image") if img else (BASE_URL + "/team/3051")
            r = s.get(url, timeout=20)
            try:
                ck2 = list(s.cookies.keys())
            except Exception:
                ck2 = []
            out.append([label, r.status_code, r.content[:70].decode("utf-8", "replace"), ck2, round(time.time() - t0, 2)])
        except Exception as e:
            out.append([label, "ERR", str(e)[:100]])

    run("A_plain_safari184", "safari184", base)
    run("B_xrw_safari184", "safari184", xrw)
    run("C_xrw_chrome", "chrome", xrw)
    run("D_hex_safari184", "safari184", xrw_hex)
    run("E_xrw_only_safari184", "safari184", xrw_only)
    run("F_none_safari184", "safari184", none_h)
    run("G_sec_safari184", "safari184", sec)
    run("H_warm_plain_safari184", "safari184", base, warm=True)
    run("I_warm_xrw_safari184", "safari184", xrw, warm=True)
    run("J_warm_xrw_chrome", "chrome", xrw, warm=True)
    run("K_img_plain", "safari184", base, img=True)
    run("L_img_xrw", "safari184", xrw, img=True)
    for imp in ("safari180", "safari170", "safari155", "chrome136", "chrome133a", "chrome131", "chrome124", "chrome120", "firefox135", "firefox160", "firefox", "edge101", "chrome_android", "safari_ios"):
        run("P_xrw_" + imp, imp, xrw)
    return _json_response({"diag": out})


@app.get("/favicon.ico")
def favicon():
    return Response(status=204)


def _proxy(subpath: str) -> Response:
    subpath = subpath.strip("/")
    if not SAFE_PATH.match(subpath):
        return _json_response({"error": {"code": "invalid_path", "message": "Geçersiz yol"}}, 404)

    params = {k: v for k, v in request.args.items() if k != "_"}
    qs = "&".join(f"{k}={v}" for k, v in sorted(params.items()))
    key = "json:" + subpath + ("?" + qs if qs else "")
    ttl = _ttl(subpath)

    cached, age = _cache_get(key)
    if cached is not None and age < ttl:
        return _json_response(cached, 200, "public, max-age=" + str(ttl))

    try:
        r = _get(f"{BASE_URL}/{subpath}", params=params or None, timeout=25)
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
            _cache_set(key, data)
            return _json_response(data, 200, "public, max-age=" + str(ttl))

    # Sofascore hata verdi (örn. geçici 404/403/5xx): elimizde eski iyi yanıt varsa onu döndür.
    if cached is not None:
        return _json_response(cached, 200, "public, max-age=30")
    return _respond(
        r.content if r.content else b'{"error":{"code":"upstream_error"}}',
        r.status_code,
        "application/json; charset=utf-8",
        "no-store",
    )


@app.get("/api/v1/sofascore/proxy/<path:subpath>")
@app.get("/sofa/<path:subpath>")
def proxy_view(subpath: str):
    return _proxy(subpath)


def _image(kind: str, ident: int) -> Response:
    if kind not in IMAGE_KINDS:
        return Response("Not Found", status=404)
    key = f"img:{kind}:{ident}"
    cached, age = _cache_get(key)
    if cached is None or age > 86400:
        r = None
        try:
            r = _get(f"{IMAGE_BASE_URL}/{kind}/{ident}/image", timeout=20)
        except Exception:
            r = None
        if r is not None and r.status_code == 200 and r.content:
            cached = (r.content, r.headers.get("content-type", "image/png").split(";")[0])
            _cache_set(key, cached)
        elif cached is None:
            return Response("Not Found", status=404)
    body, ctype = cached  # type: ignore[misc]
    return _respond(body, 200, ctype, "public, max-age=86400")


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
