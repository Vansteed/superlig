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
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from curl_cffi import requests as creq
from flask import Flask, Response, request, send_from_directory

BASE_URL = "https://www.sofascore.com/api/v1"
IMAGE_BASE_URL = "https://api.sofascore.app/api/v1"
SAFE_PATH = re.compile(r"^[A-Za-z0-9_\-]+(?:/[A-Za-z0-9_\-]+)*$")
IMAGE_KINDS = {"team", "player", "unique-tournament", "manager", "referee"}
STALE_SECONDS = 6 * 3600
MAX_CACHE_ENTRIES = 600
DIRECT_COOLDOWN = 120.0  # doğrudan Sofascore erişimi engellenirse bu kadar saniye vekile git

app = Flask(__name__)

_tls = threading.local()
_cache: dict[str, tuple[float, object]] = {}
_lock = threading.Lock()


PROFILES = ["safari184", "safari180", "chrome", "chrome136", "chrome133a", "firefox135"]
_profile = {"name": "safari184"}
_direct = {"until": 0.0}  # doğrudan erişim challenge yediyse bu zamana kadar doğrudan denemeyi atla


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


def _relay_session():
    """Google Çeviri vekili için oturum (JSON ve görselleri aynen iletir)."""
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


def _relay_get(url: str, params=None, timeout: float = 25.0):
    """Vekilden yanıt al. Sadece gerçek veri (JSON/görsel) veya kayıt yok (404) ise döndür."""
    rel = _relay_session().get(_translate_url(url, params), timeout=timeout)
    ct = (rel.headers.get("content-type") or "").lower()
    if rel.status_code == 200 and "text/html" not in ct and rel.content:
        return rel
    if rel.status_code == 404 and "application/json" in ct:
        return rel
    return None


def _get(url: str, params=None, timeout: float = 25.0):
    """Sofascore'dan veri çek.

    1) Önce doğrudan dener; 403 'challenge' gelirse farklı tarayıcı taklitlerini dener.
    2) Doğrudan erişim engelliyse (ör. veri merkezi IP'si) DIRECT_COOLDOWN süresince
       doğrudan denemeyi bırakır ve aynı adresi Google Çeviri vekili üzerinden çeker.
    """
    last = None
    if time.time() >= _direct["until"]:
        current = _profile["name"]
        order = [current] + [p for p in PROFILES if p != current]
        for name in order:
            try:
                r = _session(name).get(url, params=params, timeout=timeout)
            except Exception as exc:
                last = exc
                continue
            last = r
            if not _challenged(r):
                if name != current:
                    _profile["name"] = name
                return r
        _direct["until"] = time.time() + DIRECT_COOLDOWN

    for attempt in range(2):
        try:
            rel = _relay_get(url, params, timeout=timeout)
        except Exception as exc:
            rel = None
            if last is None:
                last = exc
        if rel is not None:
            return rel
        if attempt == 0:
            time.sleep(0.25)
    if isinstance(last, Exception):
        raise last
    if last is None:
        raise RuntimeError("Sofascore erişilemedi")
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
    return _json_response({"status": "ok", "time": int(time.time()), "v": 5})


@app.get("/__diag")
def _diag():
    """Geçici teşhis: Varnish challenge'ı aşmanın yolu var mı? (XFF, UA, IPv6)"""
    import socket
    import ssl

    out = []
    url = "https://www.sofascore.com/api/v1/team/3051"

    if request.args.get("t") == "tr2":
        n = int(request.args.get("n", "12"))
        gap = float(request.args.get("gap", "0.05"))
        ids = [3051, 3061, 3052, 3053, 3054, 3055, 3056, 3057, 3058, 3059, 3060, 3063]
        details = []
        t0 = time.time()
        for i in range(n):
            u = "https://www-sofascore-com.translate.goog/api/v1/team/" + str(ids[i % len(ids)]) + "?n=" + str(i) + "&_x_tr_sl=auto&_x_tr_tl=en&_x_tr_hl=en&_=" + str(int(time.time() * 1000))
            attempts = 0
            code = None
            for a in range(5):
                attempts += 1
                try:
                    rr = creq.get(u, timeout=20, impersonate="chrome", headers={"Accept": "*/*"})
                    code = rr.status_code
                except Exception as e:
                    code = "E"
                if code != 429:
                    break
                time.sleep(0.6 + 0.3 * a)
            details.append([code, attempts])
            time.sleep(gap)
        return _json_response({"tr2": details, "elapsed": round(time.time() - t0, 1)})

    if request.args.get("t") == "tr3":
        from concurrent.futures import ThreadPoolExecutor
        n = int(request.args.get("n", "24"))
        th = int(request.args.get("th", "4"))
        ids = [3051, 3061, 3052, 3053, 3054, 3055, 3056, 3057, 3058, 3059, 3060, 3063]

        def fetch(i):
            u = "https://www-sofascore-com.translate.goog/api/v1/team/" + str(ids[i % len(ids)]) + "?n=" + str(i) + "&_x_tr_sl=auto&_x_tr_tl=en&_x_tr_hl=en&_=" + str(int(time.time() * 1000))
            attempts = 0
            code = None
            for a in range(6):
                attempts += 1
                try:
                    rr = creq.get(u, timeout=20, impersonate="chrome", headers={"Accept": "*/*"})
                    code = rr.status_code
                except Exception:
                    code = "E"
                if code != 429:
                    break
                time.sleep(0.6 + 0.3 * a)
            return [code, attempts]

        t0 = time.time()
        with ThreadPoolExecutor(max_workers=th) as ex:
            details = list(ex.map(fetch, range(n)))
        return _json_response({"tr3": details, "elapsed": round(time.time() - t0, 1), "th": th})

    def run(label, headers):
        t0 = time.time()
        try:
            r = creq.get(url, timeout=20, headers=headers)
            out.append([label, r.status_code, r.headers.get("server"), len(r.content), r.content[:50].decode("utf-8", "replace"), round(time.time() - t0, 2)])
        except Exception as e:
            out.append([label, "ERR", str(e)[:90], 0, "", round(time.time() - t0, 2)])

    base = {"Accept": "application/json, text/plain, */*", "Referer": "https://www.sofascore.com/", "Origin": "https://www.sofascore.com"}
    run("plain", dict(base))
    run("ua_googlebot", dict(base, **{"User-Agent": "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"}))
    run("ua_chrome_www", dict(base, **{"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36"}))
    run("xff_tr", dict(base, **{"X-Forwarded-For": "88.230.10.10", "X-Real-IP": "88.230.10.10", "True-Client-IP": "88.230.10.10", "CF-Connecting-IP": "88.230.10.10"}))
    run("xff_google", dict(base, **{"X-Forwarded-For": "66.249.66.1", "X-Real-IP": "66.249.66.1"}))
    run("xff_google2", dict(base, **{"X-Forwarded-For": "74.125.200.1, 66.249.66.1", "Forwarded": "for=66.249.66.1"}))

    # IPv6
    try:
        infos = socket.getaddrinfo("www.sofascore.com", 443, socket.AF_INET6, socket.SOCK_STREAM)
        v6 = sorted({i[4][0] for i in infos})
        out.append(["dns_aaaa", 0, "", len(v6), ",".join(v6)[:120], 0])
    except Exception as e:
        v6 = []
        out.append(["dns_aaaa", "ERR", str(e)[:90], 0, "", 0])
    try:
        s6 = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
        s6.settimeout(8)
        t0 = time.time()
        s6.connect(("2606:4700:4700::1111", 443))
        out.append(["v6_egress_cloudflare", "OK", "", 0, "", round(time.time() - t0, 2)])
        s6.close()
    except Exception as e:
        out.append(["v6_egress_cloudflare", "ERR", str(e)[:90], 0, "", 0])
    if v6:
        try:
            t0 = time.time()
            raw = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            raw.settimeout(10)
            raw.connect((v6[0], 443))
            ctx = ssl.create_default_context()
            ss = ctx.wrap_socket(raw, server_hostname="www.sofascore.com")
            req = "GET /api/v1/team/3051 HTTP/1.1\r\nHost: www.sofascore.com\r\nAccept: application/json\r\nReferer: https://www.sofascore.com/\r\nConnection: close\r\n\r\n"
            ss.sendall(req.encode())
            data = b""
            while len(data) < 4000:
                chunk = ss.recv(4096)
                if not chunk:
                    break
                data += chunk
            head = data.split(b"\r\n\r\n", 1)[0].decode("latin1", "replace").replace("\r\n", " | ")[:220]
            body = data.split(b"\r\n\r\n", 1)[1][:60] if b"\r\n\r\n" in data else b""
            out.append(["v6_fetch", 0, head, len(data), body.decode("utf-8", "replace"), round(time.time() - t0, 2)])
        except Exception as e:
            out.append(["v6_fetch", "ERR", str(e)[:90], 0, "", 0])
    return _json_response({"diag": out, "v": 5})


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
