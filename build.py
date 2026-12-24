"""Сборка телефонной версии: обновляет данные движком и пишет site/data.json. Ключи не нужны.

    python -I build.py            обновить то, что устарело, и собрать
    python -I build.py --all      ещё и радар с подписчиками, не дожидаясь срока
    python -I build.py --no-net   собрать из того, что есть
"""
import json
import re
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import engine as e  # noqa: E402

SITE = HERE / "site"
OLD = e.load(e.F_V, {})
COUNT = {"rss": 0, "api": 0}
AGO = {"second": 1, "minute": 60, "hour": 3600, "day": 86400, "week": 604800, "month": 2629800, "year": 31557600}
MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
rss = e.feed


def page_info(vid):
    """Точное время выхода и тип нового ролика со страницы просмотра: (время | None, шортс? | None)."""
    try:
        w = e.get(f"https://www.youtube.com/watch?v={vid}", 2).decode("utf-8", "replace")
    except Exception:  # noqa: BLE001
        return None, None
    d = re.search(r'"(?:uploadDate|publishDate)":"([^"]+T[^"]+)"', w)
    c = re.search(r'<link rel="canonical" href="([^"]+)"', w)
    return datetime.fromisoformat(d[1]).timestamp() if d else None, "/shorts/" in c[1] if c else None


def api_feed(cid):
    """Запасной источник, когда RSS отвечает 503: список загрузок канала. Свежим роликам берёт точные просмотры."""
    b, rows, now = e.innertube("browse", {"browseId": "VLUU" + cid[2:]}), [], time.time()
    for x in e.walk(b, "lockupViewModel"):
        md = x.get("metadata", {}).get("lockupMetadataViewModel", {})
        texts = [t["content"] for t in e.walk(md.get("metadata", {}), "text") if isinstance(t, dict) and t.get("content")]
        rows.append((x.get("contentId"), md.get("title", {}).get("content", ""), texts, None))
    for x in e.walk(b, "shortsLockupViewModel"):       # канал из одних шортсов: дат в списке нет
        o = x.get("overlayMetadata", {})
        rows.append((next(e.walk(x, "videoId"), None), o.get("primaryText", {}).get("content", ""),
                     [t["content"] for t in e.walk(o, "text") if isinstance(t, dict) and t.get("content")], True))
    out = []
    for vid, title, texts, short in rows[:15]:
        if not vid:
            continue
        o = OLD.get(vid)
        exact, kind = (None, None) if o else page_info(vid)
        p = o["p"] if o else exact or next((d for t in texts if (d := when(t, now))), None)
        views = next((e.num(t) for t in texts if re.search(r"\d.* views?$", t)), None)
        if p is None or now - p < 8 * 86400 or views is None:
            u = e.innertube("updated_metadata", {"videoId": vid})
            n = next((r.get("originalViewCount") for r in e.walk(u, "videoViewCountRenderer")), None)
            views = int(n) if n and n.isdigit() else views
            p = p or next((d for r in e.walk(u, "dateText") if (d := when(r.get("simpleText", ""), now))), None)
        if p is None or views is None:
            continue                      # стрим или премьера
        out.append({"id": vid, "c": cid, "t": title, "p": p, "v": max(views, o["v"] if o else 0),
                    "short": o["short"] if o else bool(kind if kind is not None else short)})
    if not out:
        raise ValueError("пустой список роликов")
    return out


def when(t, now):
    """«3 hours ago» или «Dec 20, 2026» -> время."""
    if m := re.search(r"(\d+) (second|minute|hour|day|week|month|year)s? ago", t):
        return now - int(m[1]) * AGO[m[2]]
    if m := re.search(r"([A-Z][a-z]{2}) (\d{1,2}), (\d{4})", t):
        d = datetime(int(m[3]), MON.index(m[1]) + 1, int(m[2]), 12, tzinfo=timezone.utc).timestamp()
        return min(d, now - 3600)         # точный час неизвестен: берём полдень
    return None


def feed(cid):
    for i in range(2):
        try:
            out = rss(cid)
            COUNT["rss"] += 1
            return out
        except Exception:  # noqa: BLE001
            time.sleep(0.5)
    out = api_feed(cid)
    COUNT["api"] += 1
    return out


def get1(url, tries=3):
    """RSS пробуем один раз: вместо долгих повторов есть запасной источник."""
    return _get(url, 1 if "/feeds/" in url else tries)


_get = e.get
e.get = get1
e.feed = feed


def add_from_list():
    """Каналы из add_channels.txt, по одному в строке."""
    f, m = HERE / "add_channels.txt", e.load(e.F_META, {})
    done, notes = m.get("added_links", []), []
    for s in f.read_text(encoding="utf-8").splitlines():
        s = s.split("#")[0].strip()
        if s and s not in done:
            try:
                notes.append("добавлен " + e.add_channel(s))
                done.append(s)
            except Exception as x:  # noqa: BLE001
                notes.append(f"не вышло {s}: {x}")
    m = e.load(e.F_META, {})
    m["added_links"] = done
    e.save(e.F_META, m)
    return notes


def main():
    t, err = time.time(), ""
    if "--no-net" not in sys.argv:
        e.innertube("browse", {"browseId": "UC_x5XG1OV2P6uZZ5FSM9Ttw"})     # ключ страницы взять до запуска потоков
        for n in add_from_list():
            print(n)
        e.run("feeds")                    # ролики при каждом запуске: «auto» раз в час пропускал бы запуск, пришедший на минуту раньше
        err = e.STATUS["error"]
        e.run("all" if "--all" in sys.argv else "auto")
        err = err or e.STATUS["error"]
    s = e.snapshot()
    s["meta"]["error"] = err
    SITE.mkdir(exist_ok=True)
    (SITE / "data.json").write_text(json.dumps(s, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    m = s["meta"]
    print(f"{time.time() - t:.0f} с, каналов {len(e.channels())}, роликов {len(s['V'])}, источники {COUNT}, "
          f"не ответило {m['feeds_bad']}, радар добавил {m['radar_added']}, ошибка: {err or 'нет'}")
    if err and time.time() - (m["feeds"] or 0) > 6 * 3600:
        sys.exit(1)                       # данные старше 6 часов: пусть GitHub пришлёт письмо


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
