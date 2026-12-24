"""Движок Niche Finder: каналы, ролики, тренды 24/48/72 ч и радар новых каналов. Без API-ключей, только открытые страницы YouTube.

    python -I engine.py feeds | stats | radar | all
Источники: RSS канала (15 последних роликов: точное время и просмотры), страница «О канале» (подписчики, просмотры, число роликов),
поиск YouTube «за эту неделю, по просмотрам» (новые каналы). Всё хранится в data/.
"""
import json
import math
import re
import statistics as st
import sys
import threading
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
DATA = HERE / "data"
F_CH, F_V, F_META = DATA / "channels.json", DATA / "videos.json", DATA / "meta.json"
QUERIES = HERE / "radar_queries.txt"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", "Accept-Language": "en-US,en;q=0.9"}
LOCK = threading.RLock()
STATUS = {"busy": False, "step": "", "done": 0, "total": 0, "error": ""}
WORKERS = 8
KEEP_DAYS = 30
RADAR_MIN_VIEWS = 300_000      # ролик за неделю набрал столько -> смотрим его канал
RADAR_MAX_AGE = 60             # каналу не больше стольких дней
NS = {"a": "http://www.w3.org/2005/Atom", "yt": "http://www.youtube.com/xml/schemas/2015", "m": "http://search.yahoo.com/mrss/"}


# ---------- файлы ----------
def load(p, default):
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else default


def save(p, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False), encoding="utf-8")
    tmp.replace(p)             # запись целиком: обрыв не портит базу


def channels():
    """База: каналы с мака (base_mac.json) + примеры (examples.json) + найденные радаром."""
    if F_CH.exists():
        return load(F_CH, {})
    base, out = load(HERE / "base_mac.json", {}), {}
    for f in ("shorts", "long"):
        for c in base.get(f, []):
            r = out.setdefault(c["id"], {k: c[k] for k in ("id", "t", "h", "a", "s", "v", "n", "d", "lang")} | {"fmt": {}, "seed": False, "src": "mac"})
            r["fmt"][f] = {"ok": c["ok"], "vids": c["vids"]}
            r["seed"] = r["seed"] or c["seed"]
    return out


# ---------- сеть ----------
def get(url, tries=3):
    for i in range(tries):
        try:
            return urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=20).read()
        except Exception:
            if i == tries - 1:
                raise
            time.sleep(1.5 * (i + 1))


_yt = {}


def innertube(ep, body):
    if not _yt:
        h = get("https://www.youtube.com/@YouTube").decode("utf-8", "replace")
        _yt["key"] = re.search(r'"INNERTUBE_API_KEY":"([^"]+)"', h).group(1)
        _yt["ver"] = re.search(r'"INNERTUBE_CLIENT_VERSION":"([^"]+)"', h).group(1)
    body = {"context": {"client": {"clientName": "WEB", "clientVersion": _yt["ver"], "hl": "en", "gl": "US"}}, **body}
    req = urllib.request.Request(f"https://www.youtube.com/youtubei/v1/{ep}?key={_yt['key']}&prettyPrint=false",
                                 data=json.dumps(body).encode(), headers={**UA, "Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(req, timeout=20).read())


def walk(o, k):
    if isinstance(o, dict):
        if k in o:
            yield o[k]
        for v in o.values():
            yield from walk(v, k)
    elif isinstance(o, list):
        for v in o:
            yield from walk(v, k)


def num(t):
    m = re.search(r"([\d.,]+)\s*([KMB])?", t or "")
    return int(float(m.group(1).replace(",", "")) * {"K": 1e3, "M": 1e6, "B": 1e9}.get(m.group(2), 1)) if m else 0


def feed(cid):
    root = ET.fromstring(get(f"https://www.youtube.com/feeds/videos.xml?channel_id={cid}"))
    out = []
    for e in root.findall("a:entry", NS):
        s = e.find(".//m:statistics", NS)
        link = e.find("a:link", NS).get("href", "")
        out.append({"id": e.find("yt:videoId", NS).text, "c": cid, "t": e.find("a:title", NS).text or "",
                    "p": datetime.fromisoformat(e.find("a:published", NS).text).timestamp(),
                    "v": int(s.get("views")) if s is not None else 0, "short": "/shorts/" in link})
    return out


def about(cid):
    b = innertube("browse", {"browseId": cid})
    for e in walk(b, "showEngagementPanelEndpoint"):
        for c in walk(e, "continuationCommand"):
            for a in walk(innertube("browse", {"continuation": c["token"]}), "aboutChannelViewModel"):
                m = next(walk(b, "channelMetadataRenderer"), {})
                av = (m.get("avatar", {}).get("thumbnails") or [{}])[-1].get("url", "")
                return {"s": num(a.get("subscriberCountText")), "v": num(a.get("viewCountText")), "n": num(a.get("videoCountText")),
                        "t": m.get("title"), "h": (m.get("vanityChannelUrl") or "").split("@")[-1], "a": av}
    raise ValueError("нет данных канала")


def pool(step, items, fn):
    """Прогоняет fn по items в WORKERS потоков, ведёт прогресс, возвращает [(item, результат)], ошибки считает."""
    STATUS.update(step=step, done=0, total=len(items))
    res, bad = [], 0

    def one(x):
        try:
            return x, fn(x), None
        except Exception as e:  # noqa: BLE001
            return x, None, e
    with ThreadPoolExecutor(WORKERS) as ex:
        for x, r, e in ex.map(one, items):
            STATUS["done"] += 1
            if e is None:
                res.append((x, r))
            else:
                bad += 1
    if items and bad > len(items) * 0.5:
        raise RuntimeError(f"{step}: YouTube не ответил на {bad} из {len(items)} запросов")
    return res, bad


# ---------- обновление ----------
def merge_feed(vids, items, now):
    for it in items:
        o = vids.get(it["id"], {})
        hist = o.get("hist", [])
        if not hist or now - hist[-1][0] > 1800:
            hist = (hist + [[int(now), it["v"]]])[-40:]
        vids[it["id"]] = {**it, "hist": hist}


def update_feeds():
    ch, now = channels(), time.time()
    res, bad = pool("Ролики каналов", [c for c in ch if not ch[c].get("hide")], feed)
    with LOCK:
        vids = load(F_V, {})
        for _, items in res:
            merge_feed(vids, items, now)
        fresh = {i["id"] for _, items in res for i in items}      # последние 15 каждого канала нужны для его нормы
        vids = {k: v for k, v in vids.items() if k in fresh or now - v["p"] < KEEP_DAYS * 86400}
        save(F_V, vids)
        if not F_CH.exists():
            save(F_CH, ch)
        m = load(F_META, {})
        m.update(feeds=now, feeds_bad=bad)
        save(F_META, m)


def update_stats():
    now = time.time()
    res, bad = pool("Подписчики и просмотры", [c for c, r in channels().items() if not r.get("hide")], about)
    with LOCK:
        ch = channels()
        for cid, a in res:
            c = ch[cid]
            c.update({k: v for k, v in a.items() if v})
            c["hist"] = ([h for h in c.get("hist", []) if now - h[0] < 15 * 86400] + [[int(now), c["v"]]])[-40:]
        save(F_CH, ch)
        m = load(F_META, {})
        m.update(stats=now, stats_bad=bad)
        save(F_META, m)


def first_upload(cid, items, n):
    """Дата первого ролика. Меньше 15 роликов — точно из RSS; иначе самый старый ролик вкладки, иначе None."""
    if n <= len(items):
        return min(i["p"] for i in items)
    for tab in ("shorts", "videos"):
        h = get(f"https://www.youtube.com/channel/{cid}/{tab}").decode("utf-8", "replace")
        m = re.search(r"var ytInitialData = (\{.*?\});</script>", h)
        if not m:
            continue
        d = json.loads(m.group(1))
        chips = [c for c in walk(d, "chipViewModel") if c.get("text") == "Oldest"]
        toks = [t["token"] for c in chips for t in walk(c, "continuationCommand")]
        if not toks:
            continue
        r = innertube("browse", {"continuation": toks[0]})
        ids = [s["entityId"].replace("shorts-shelf-item-", "") for s in walk(r, "shortsLockupViewModel")] or \
              [s["contentId"] for s in walk(r, "lockupViewModel") if s.get("contentId")]
        if ids:
            w = get(f"https://www.youtube.com/watch?v={ids[0]}").decode("utf-8", "replace")
            p = re.search(r'"uploadDate":"([^"]+)"', w) or re.search(r'itemprop="datePublished" content="([^"]+)"', w)
            if p:
                return datetime.fromisoformat(p.group(1)).timestamp()
    return None


def radar():
    qs = [q.split("#")[0].strip() for q in QUERIES.read_text(encoding="utf-8").splitlines()]
    qs = [q for q in qs if q]

    def search(q):
        out = []
        for v in walk(innertube("search", {"query": q, "params": "CAMSAggD"}), "videoRenderer"):   # эта неделя, по просмотрам
            cid = next((b["browseId"] for b in walk(v.get("ownerText", {}), "browseEndpoint")), None)
            views = num(v.get("viewCountText", {}).get("simpleText"))
            if cid and views >= RADAR_MIN_VIEWS:
                out.append((cid, views, v["videoId"], v["title"]["runs"][0]["text"], q))
        return out
    found, _ = pool("Радар: поиск за неделю", qs, search)
    with LOCK:
        ch, m = channels(), load(F_META, {})
    seen = m.get("radar_seen", {})
    now, cand = time.time(), {}
    for _, items in found:
        for x in items:
            if x[0] not in ch and now - seen.get(x[0], 0) > 7 * 86400:
                cand.setdefault(x[0], x)

    def check(cid):
        items = feed(cid)
        if not items:
            return None
        a = about(cid)
        d = first_upload(cid, items, a["n"])
        return a, items, d
    res, _ = pool("Радар: проверка каналов", list(cand), check)
    added = []
    with LOCK:
        ch, vids = channels(), load(F_V, {})
        for cid, r in res:
            seen[cid] = int(now)
            if not r or not r[2] or now - r[2] > RADAR_MAX_AGE * 86400:
                continue
            a, items, d = r
            ch[cid] = make_channel(cid, a, items, d, "radar", cand[cid][4])
            merge_feed(vids, items, now)
            added.append(a["t"])
        save(F_CH, ch)
        save(F_V, vids)
        m = load(F_META, {})
        m.update(radar=now, radar_seen=seen, radar_added=added, radar_checked=len(cand))
        save(F_META, m)
    return added


def make_channel(cid, a, items, d, src, q=""):
    kinds = {}
    for i in items:
        kinds.setdefault("shorts" if i["short"] else "long", []).append(i)
    return {"id": cid, **a, "d": datetime.fromtimestamp(d, timezone.utc).strftime("%Y-%m-%d"), "lang": "", "seed": False, "src": src, "q": q,
            "found": int(time.time()), "hist": [[int(time.time()), a["v"]]],
            "fmt": {k: {"ok": src == "hand", "vids": []} for k in kinds}}


def add_channel(link):
    """Добавить канал руками: ссылка или @handle."""
    m = re.search(r"(UC[\w-]{22})", link)
    if m:
        cid = m.group(1)
    else:
        h = re.search(r"@([^/?\s]+)", link)
        if not h:
            raise ValueError("Нужна ссылка на канал или @имя")
        page = get("https://www.youtube.com/@" + urllib.parse.quote(urllib.parse.unquote(h.group(1)))).decode("utf-8", "replace")
        cid = re.search(r'"externalId":"(UC[\w-]{22})"', page).group(1)
    items, a = feed(cid), about(cid)
    if not items:
        raise ValueError("У канала нет роликов")
    d = first_upload(cid, items, a["n"]) or min(i["p"] for i in items)
    with LOCK:
        ch, vids = channels(), load(F_V, {})
        if cid in ch:
            ch[cid]["seed"] = True
            ch[cid].pop("hide", None)
            for f in ch[cid]["fmt"].values():
                f["ok"] = True
        else:
            ch[cid] = make_channel(cid, a, items, d, "hand") | {"seed": True}
        merge_feed(vids, items, time.time())
        save(F_CH, ch)
        save(F_V, vids)
    return a["t"]


def mark(cid, what):
    with LOCK:
        ch = channels()
        c = ch[cid]
        if what == "hide":
            c["hide"] = True
        else:
            for f in c["fmt"].values():
                f["ok"] = what == "ok"
        save(F_CH, ch)


# ---------- расчёт для интерфейса ----------
STOP = set("""a an the this that these those is are was were be been do does did how why what when where who which if you your youre yours it its it's
to of in on for from with by at and or but not no never can cant can't could would will wont dont don't actually really just only their them they he she his her
my me we i our as so into out up down over under than then there here part ep episode vs most every all more one two new after before about get gets got make makes made
shorts short viral fyp foryou animation animated 3danimation 2danimation 3d 2d ai blender youtube youtubeshorts facts fact video videos trending film movie funny have has
que de la el los las un una por como para en y es se tu no lo del con mas si der die das und ist von zu""".split())


ANIMALS = {k: re.compile(r"(?<![a-zа-яё])(" + v + r")(?![a-zа-яё])", re.I) for k, v in {
    "кролик": "rabbits?|bunn(y|ies)|conejos?|coelhos?|кролик\\w*|зай\\w*", "лиса": "fox(es)?|zorros?|raposas?|lomdi|лис\\w*",
    "хомяк": "hamsters?|хомя\\w*", "собака": "dogs?|pupp(y|ies)|perros?|соба\\w*|щен\\w*", "кот": "cats?|kittens?|gatos?|кот\\w*|кош\\w*",
    "бобёр": "beavers?|bob[rř]\\w*|castor(es)?|боб[рё]\\w*", "волк": "wol(f|ves)|vlk\\w*|lobos?|волк\\w*", "черепаха": "tortoises?|turtles?|tortugas?|черепа\\w*",
    "утка": "ducks?|ducklings?|patos?|утк\\w*|утён\\w*", "курица": "chick(en)?s?|hens?|eggs?|кур\\w*|цыпл\\w*", "пингвин": "penguins?|ping[uü]\\w*|пингвин\\w*",
    "медведь": "bears?|cubs?|osos?|медве\\w*", "панда": "pandas?|панд\\w*", "коза": "goats?|cabras?|коз\\w*", "осёл": "donkeys?|burros?|ос[её]л\\w*",
    "белка": "squirrels?|ardillas?|белк\\w*|белоч\\w*", "сова": "owls?|owlets?|сов[аы]", "ворон": "ravens?|crows?|ворон\\w*", "птица": "birds?|nests?|hummingbirds?|птиц\\w*",
    "рыба": "fish(es)?|goldfish|mudskippers?|рыб\\w*", "змея": "snakes?|rattlesnakes?|cobras?|vipers?|зме\\w*", "крокодил": "crocodiles?|alligators?|gators?|кроко\\w*",
    "орёл": "eagles?|hawks?|falcons?|ор[её]л\\w*|ястреб\\w*", "слон": "elephants?|слон\\w*", "олень": "deers?|fawns?|олен\\w*", "ёж": "hedgehogs?|[её]ж\\w*",
    "выдра": "otters?|выдр\\w*", "енот": "raccoons?|енот\\w*", "морская свинка": "guinea pigs?", "луговая собачка": "prairie dogs?", "сурикат": "meerkats?|сурикат\\w*",
    "осьминог": "octopus(es)?|осьминог\\w*", "акула": "sharks?|акул\\w*", "кит": "whales?|orcas?|кит[ыа]?", "пчела": "bees?|beehives?|hornets?|wasps?|пч[её]л\\w*",
    "муравей": "ants?|мурав\\w*", "паук": "spiders?|паук\\w*", "лошадь": "horses?|foals?|лошад\\w*", "корова": "cows?|calf|calves|коров\\w*", "свинья": "pigs?|piglets?|свин\\w*",
    "лев": "lions?|lioness|льв\\w*", "аксолотль": "axolotls?", "попугай": "parrots?|budgies?|попуга\\w*", "дельфин": "dolphins?|дельфин\\w*"}.items()}
BABY = re.compile(r"(?<![a-z])(bab(y|ies)|pups?|pupp(y|ies)|kittens?|cubs?|chicks?|ducklings?|fawns?|owlets?|foals?|calves|kits|newborns?|mothers?|mom|mum|eggs?|beb[eé]s?|crías?|filhotes?|mamá|bob[rř]át\w*|mláďat\w*)(?![a-z])|детёныш|детеныш|малыш|бобрят", re.I)


def animals(t):
    a = [k for k, r in ANIMALS.items() if r.search(t)]
    if "луговая собачка" in a and "собака" in a and len(re.findall(r"dogs?", t, re.I)) == 1:
        a.remove("собака")
    if "морская свинка" in a and "свинья" in a:
        a.remove("свинья")
    return a


def toks(t):
    out = set()
    for w in re.findall(r"[a-zа-яё0-9']+", t.lower()):
        w = w.replace("'s", "").strip("'")
        if len(w) < 3 or w in STOP:
            continue
        for a, b in (("bunnies", "rabbit"), ("bunny", "rabbit"), ("puppies", "puppy"), ("babies", "baby"), ("kittens", "kitten")):
            w = b if w == a else w
        out.add(w[:-1] if w.endswith("s") and not w.endswith("ss") and len(w) > 4 else w)
    return out


def pct(items, key):
    s = sorted(items, key=key)
    return {x["id"]: i / max(1, len(s) - 1) * 100 for i, x in enumerate(s)}


def snapshot():
    """Всё, что показывает интерфейс: ALL (каналы Shorts/Long, как в версии с мака) и V (ролики за 7 дней с аутлаером)."""
    with LOCK:
        ch, vids, meta = channels(), load(F_V, {}), load(F_META, {})
    now, by = time.time(), {}
    for v in vids.values():
        if v["c"] in ch:
            by.setdefault(v["c"], []).append(v)
    ALL = {"shorts": [], "long": []}
    for cid, c in ch.items():
        if c.get("hide"):
            continue
        age = max(1, int((now - datetime.fromisoformat(c["d"] + "T00:00:00+00:00").timestamp()) / 86400))
        own = by.get(cid, [])
        new7 = sum(v["v"] for v in own if now - v["p"] < 7 * 86400)
        old = [h for h in c.get("hist", []) if 6.5 * 86400 <= now - h[0] <= 9 * 86400]
        # Точный прирост канала за 7 дней появляется через неделю работы. До этого — просмотры роликов, вышедших за 7 дней.
        w7, exact = (c["hist"][-1][1] - old[-1][1], True) if old else (c["v"], True) if age <= 7 else (new7, False)
        for f, x in c["fmt"].items():
            mine = sorted([v for v in own if v["short"] == (f == "shorts")], key=lambda v: -v["v"])
            tops = {v[0]: v for v in x["vids"]}
            merged = [[v["id"], v["t"], v["v"]] for v in mine] + [[i, t[1], num(t[2])] for i, t in tops.items() if i not in {m["id"] for m in mine}]
            merged.sort(key=lambda m: -m[2])
            ALL[f].append({"id": cid, "t": c["t"], "h": c["h"], "a": c["a"], "s": c["s"], "v": c["v"], "n": c["n"], "d": c["d"], "lang": c["lang"],
                           "seed": c["seed"], "ok": x["ok"], "vids": merged[:3], "age": age, "ox": round(c["v"] / max(1, c["n"]) / max(1, c["s"]), 1),
                           "vpd": round(c["v"] / age), "w7": w7, "w7x": exact, "src": c["src"], "found": c.get("found", 0)})
    for f, L in ALL.items():
        a, b, d = pct(L, lambda c: c["vpd"]), pct(L, lambda c: c["ox"]), pct(L, lambda c: c["v"])
        for c in L:
            c["score"] = round(0.45 * a[c["id"]] + 0.35 * b[c["id"]] + 0.20 * d[c["id"]])
        L.sort(key=lambda c: -c["score"])
        for i, c in enumerate(L):
            c["rank"] = i + 1

    # --- ролики ---
    meta_c = {c["id"]: c for f in ("long", "shorts") for c in ALL[f]}
    okc = {(c["id"], f) for f in ALL for c in ALL[f] if c["ok"]}
    out = []
    for cid, own in by.items():
        if cid not in meta_c:
            continue
        c = ch[cid]
        for v in own:
            h = (now - v["p"]) / 3600
            if h > 14 * 24:
                continue
            f = "shorts" if v["short"] else "long"
            peers = [x["v"] for x in own if x["id"] != v["id"] and x["short"] == v["short"] and now - x["p"] > 48 * 3600]
            norm = st.median(peers) if len(peers) >= 4 else None
            vph = v["v"] / max(h, 1)
            hist = [x for x in v["hist"] if v["hist"][-1][0] - x[0] >= 3 * 3600]
            if hist:                                     # скорость сейчас: прирост между двумя замерами
                vph = (v["hist"][-1][1] - hist[-1][1]) / ((v["hist"][-1][0] - hist[-1][0]) / 3600)
            out.append({"id": v["id"], "c": cid, "ct": c["t"], "ch": c["h"], "a": c["a"], "s": c["s"], "t": v["t"], "v": v["v"], "p": v["p"], "h": round(h, 1),
                        "f": f, "ok": (cid, f) in okc, "seed": c["seed"], "new": c["src"] == "radar",
                        "x": round(v["v"] / max(norm, 1), 1) if norm else None, "norm": norm,
                        "an": animals(v["t"]), "baby": bool(BABY.search(v["t"])),
                        "vs": round(v["v"] / max(1, c["s"]), 1), "vph": round(vph), "now": bool(hist)})
    # --- повторы темы: кто выложил первым и сколько каналов повторили (14 дней) ---
    T = {v["id"]: toks(v["t"]) for v in out}
    df = {}
    for s in T.values():
        for w in s:
            df[w] = df.get(w, 0) + 1
    w_ = {k: math.log((len(T) + 1) / n) for k, n in df.items()}
    nrm = {i: math.sqrt(sum(w_[w] ** 2 for w in s)) or 1 for i, s in T.items()}
    idx = {}
    for i, s in T.items():
        for w in s:
            idx.setdefault(w, []).append(i)
    V = {v["id"]: v for v in out}
    for v in out:
        if v["h"] > 7 * 24:
            continue
        dots = {}
        for w in T[v["id"]]:
            if df[w] < 60:
                for j in idx[w]:
                    dots.setdefault(j, set()).add(w)
        sim = []
        for j, common in dots.items():
            o = V[j]
            if o["c"] != v["c"] and len(common) >= 2 and sum(w_[w] ** 2 for w in common) / (nrm[j] * nrm[v["id"]]) >= 0.5:
                sim.append(o)
        if sim:
            first = min(sim + [v], key=lambda o: o["p"])
            v["like"] = [{"id": o["id"], "ct": o["ct"], "v": o["v"], "p": o["p"], "t": o["t"], "f": o["f"]} for o in sorted(sim, key=lambda o: o["p"])[:6]]
            v["first"] = first["id"] == v["id"]
    out = [v for v in out if v["h"] <= 7 * 24]
    # сила ролика: насколько выше своей нормы (или подписчиков, если нормы нет) и сколько набрал в час
    for v in out:
        lift = v["x"] if v["x"] is not None else v["vs"]
        v["pw"] = round(math.log10(max(lift, 0.1) + 1) * 35 + math.log10(max(v["v"], 1)) * 10 + (8 if v["new"] else 0), 1)
    return {"ALL": ALL, "V": out, "meta": {k: meta.get(k) for k in ("feeds", "stats", "radar", "radar_added", "radar_checked", "feeds_bad")}, "now": now}


def run(what="all"):
    """what: feeds | stats | radar | all | auto (auto = только то, что устарело)."""
    if STATUS["busy"]:
        return
    STATUS.update(busy=True, error="")
    try:
        m, now = load(F_META, {}), time.time()
        due = lambda k, hours: what in (k, "all") or (what == "auto" and now - m.get(k, 0) > hours * 3600)  # noqa: E731
        if due("feeds", 1):
            update_feeds()
        if due("radar", 6):
            radar()
        if due("stats", 20):
            update_stats()
    except Exception as e:  # noqa: BLE001
        STATUS["error"] = str(e)[:300]
    finally:
        STATUS.update(busy=False, step="")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    t0 = time.time()
    run(sys.argv[1] if len(sys.argv) > 1 else "all")
    m = load(F_META, {})
    print("ошибка: " + STATUS["error"] if STATUS["error"] else "готово", f"{time.time() - t0:.0f} с, каналов {len(channels())}, радар добавил {m.get('radar_added')}")
