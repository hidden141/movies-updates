"""
Movie News Auto-Post Bot  v2 (Advanced)

Features
- RSS news (Bollywood + Hollywood + South + OTT) -> Gemini rewrite -> Telegram channel(s)
- Smart ranking (trailer/teaser/box office/release date news ko priority)
- Smart duplicate detection (same story alag source se aaye to bhi skip)
- TMDB enrichment: rating, release date, YouTube trailer button
- Auto category + relevance filter (AI), blacklist words
- Multiple channels support
- Weekly "Is Hafte Ki Releases" post (TMDB)
- Admin commands on Telegram (/status /postnow /preview /pause /settimes ...)
- Settings DB me save hoti hain (restart ke baad bhi rehti hain)
- Retry + flood-wait handling, admin ko cycle report, auto DB cleanup
"""
import asyncio
import difflib
import html
import itertools
import json
import logging
import os
import re
import sqlite3
import time
from calendar import timegm
from datetime import datetime, timedelta
from urllib.parse import quote
from zoneinfo import ZoneInfo

import aiohttp
import feedparser
from aiohttp import web
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from dotenv import load_dotenv

load_dotenv()

# ============================ CONFIG ============================
BOT_TOKEN = os.environ["BOT_TOKEN"]
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"]
TMDB_API_KEY = os.getenv("TMDB_API_KEY", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash")
# Model band ho jaye (404) to bot khud agla model try karke yaad rakhta hai
MODEL_CHAIN = ["gemini-3.8-flash", "gemini-3.7-flash", "gemini-3.6-flash", "gemini-3.5-flash",
               "gemini-3.5-flash-lite", "gemini-2.5-flash"]

CHANNEL_IDS = [c.strip() for c in os.getenv("CHANNEL_IDS", os.getenv("CHANNEL_ID", "")).split(",") if c.strip()]
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",")
             if x.lstrip("-").isdigit()}

ENV_LANGUAGE = os.getenv("LANGUAGE", "Hinglish")
ENV_POST_TIMES = os.getenv("POST_TIMES", "13:00,18:00")
ENV_POSTS_PER_SLOT = os.getenv("POSTS_PER_SLOT", "5")
TIMEZONE = os.getenv("TIMEZONE", "Asia/Kolkata")
MAX_AGE_HOURS = int(os.getenv("MAX_AGE_HOURS", "360"))   # 360 = 15 din; isse purani news kabhi post nahi hogi (nayi pehle aati hai)
BOOST_MINUTES = 20   # ranking me 1 boost point = 20 min "fresher" (freshness hamesha upar rehti hai)
# clean = sirf poster + chhota caption + hashtags (comments Telegram ka apna "Leave a comment")
# buttons = purani style (Read More / Trailer / Comments / Share buttons)
POST_STYLE = os.getenv("POST_STYLE", "buttons").lower()
CLEAN = POST_STYLE != "buttons"
KEEPALIVE_URL = os.getenv("RENDER_EXTERNAL_URL", os.getenv("KEEPALIVE_URL", ""))
CATCHUP_HOURS = int(os.getenv("CATCHUP_HOURS", "2"))    # restart par itne ghante se post nahi hui to turant post
CHANNEL_TAG = os.getenv("CHANNEL_TAG", "")
ENABLE_TRAILER = os.getenv("ENABLE_TRAILER", "1") == "1"
WEEKLY_ENABLED = os.getenv("WEEKLY_ENABLED", "1") == "1"
WEEKLY_DAY = os.getenv("WEEKLY_DAY", "fri")
WEEKLY_TIME = os.getenv("WEEKLY_TIME", "09:00")
DB_PATH = os.getenv("DB_PATH", "news.db")
PORT = int(os.getenv("PORT", "10000"))
RUN_KEY = os.getenv("RUN_KEY", "")
# LIVE mode: har LIVE_EVERY_MIN minute me feeds check, nayi news milte hi turant post (24 ghante, quiet hours ignore)
LIVE_MAX_AGE_HOURS = float(os.getenv("LIVE_MAX_AGE_HOURS", "3"))   # live me sirf itni fresh news (purana backlog flood na ho)
LIVE_MAX_PER_CHECK = int(os.getenv("LIVE_MAX_PER_CHECK", "5"))     # ek check me max itni posts (baaki agle check me)

if not CHANNEL_IDS:
    raise SystemExit("CHANNEL_ID ya CHANNEL_IDS set karo (.env)")

DEFAULT_FEEDS = [
    ("Bollywood Hungama", "https://www.bollywoodhungama.com/feed/"),
    ("Pinkvilla", "https://www.pinkvilla.com/feed"),
    ("Koimoi", "https://www.koimoi.com/feed/"),
    ("Variety", "https://variety.com/v/film/feed/"),
    ("Hollywood Reporter", "https://www.hollywoodreporter.com/c/movies/feed/"),
    ("Deadline", "https://deadline.com/category/film/feed/"),
    ("Filmibeat", "https://www.filmibeat.com/rss/filmibeat-fb-all-latest-fb.xml"),
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("movie-news-bot")


class MaskSecrets(logging.Filter):
    def filter(self, record):
        msg = record.getMessage()
        for secret in (BOT_TOKEN, GEMINI_API_KEY, TMDB_API_KEY):
            if secret:
                msg = msg.replace(secret, "***")
        record.msg, record.args = msg, ()
        return True


for _h in logging.getLogger().handlers:
    _h.addFilter(MaskSecrets())

UA = {"User-Agent": "Mozilla/5.0 (compatible; MovieNewsBot/2.1)"}
run_lock = asyncio.Lock()
scheduler = None
TASKS = set()
LAST_RUN = {"time": "-", "summary": "abhi tak koi run nahi hua"}

# ============================ DB + SETTINGS ============================
db = sqlite3.connect(DB_PATH)
db.executescript("""
CREATE TABLE IF NOT EXISTS posted (key TEXT PRIMARY KEY, ts INTEGER);
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS posts (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, source TEXT,
    title TEXT, category TEXT, link TEXT);
""")
db.commit()


def get_setting(key, default=None):
    row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def set_setting(key, value):
    db.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (key, str(value)))
    db.commit()


def valid_time(t: str) -> bool:
    return bool(re.fullmatch(r"([01]?\d|2[0-3]):[0-5]\d", t.strip()))


def cfg_times():
    times = [t.strip() for t in get_setting("post_times", ENV_POST_TIMES).split(",")]
    return [t for t in times if valid_time(t)]


def cfg_every() -> int:
    """Har N ghante posting (0 = band, fixed POST_TIMES use honge)."""
    try:
        return max(0, int(get_setting("every_hours", os.getenv("POST_EVERY_HOURS", "1"))))
    except ValueError:
        return 0


def cfg_live() -> bool:
    """Live mode: nayi news aate hi turant post (har few minute me check)."""
    return get_setting("live", os.getenv("LIVE_MODE", "1")) == "1"


def cfg_live_every() -> int:
    """Live mode me feeds kitne minute me check ho (1-60)."""
    try:
        return min(60, max(1, int(get_setting("live_every_min", os.getenv("LIVE_EVERY_MIN", "5")))))
    except ValueError:
        return 5


def _mins(t: str) -> int:
    h, m = t.split(":")
    return int(h) * 60 + int(m)


def time_in_range(now: str, start: str, end: str) -> bool:
    n, a, b = _mins(now), _mins(start), _mins(end)
    return (a <= n < b) if a <= b else (n >= a or n < b)


def in_quiet() -> bool:
    q = get_setting("quiet", os.getenv("QUIET_HOURS", ""))
    m = re.fullmatch(r"(\d{1,2}:\d{2})-(\d{1,2}:\d{2})", q or "")
    if not m or not (valid_time(m.group(1)) and valid_time(m.group(2))):
        return False
    return time_in_range(datetime.now(ZoneInfo(TIMEZONE)).strftime("%H:%M"), m.group(1), m.group(2))


def cfg_count() -> int:
    try:
        return max(1, int(get_setting("posts_per_slot", ENV_POSTS_PER_SLOT)))
    except ValueError:
        return 5


def current_model() -> str:
    return get_setting("gemini_model", GEMINI_MODEL)


def cfg_lang() -> str:
    return get_setting("language", ENV_LANGUAGE)


def cfg_paused() -> bool:
    return get_setting("paused", "0") == "1"


def cfg_notify() -> bool:
    return get_setting("notify", "1") == "1"


def cfg_blacklist():
    return [w for w in get_setting("blacklist", "").lower().split(",") if w.strip()]


def cfg_feeds():
    raw = get_setting("feeds")
    if raw:
        try:
            return [tuple(x) for x in json.loads(raw)]
        except Exception:
            pass
    env_feeds = os.getenv("FEEDS", "").strip()
    if env_feeds:
        return [tuple(x.split("|", 1)) for x in env_feeds.split(",") if "|" in x]
    return list(DEFAULT_FEEDS)


# ============================ TEXT HELPERS ============================
STOP = {"the", "a", "an", "of", "to", "in", "on", "for", "and", "is", "at", "with", "from",
        "its", "his", "her", "new", "film", "movie", "movies", "first", "look", "has", "have"}
BOOST = {"trailer": 3, "teaser": 3, "box office": 3, "release date": 3, "first look": 2,
         "collection": 2, "announced": 2, "announces": 2, "ott": 2, "day 1": 2, "opening": 2,
         "poster": 1, "review": 1, "cast": 1, "biggest": 1}


def norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip()


def tokens(s: str):
    return {w for w in norm(s).split() if w not in STOP and len(w) > 1}


def similar(a: str, b: str) -> bool:
    ta, tb = tokens(a), tokens(b)
    common = ta & tb
    if len(common) >= 3 and len(common) / len(ta | tb) >= 0.6:
        return True
    return difflib.SequenceMatcher(None, norm(a), norm(b)).ratio() >= 0.85


def rank_key(it) -> float:
    """Latest news pehle; trailer/box-office jaisi news ko thoda sa edge."""
    return it["ts"] + it["score"] * BOOST_MINUTES * 60


UP_RE = re.compile(r"upcoming|coming soon|release date|releasing|to release|will release|set to (release|hit|premiere)|"
                   r"slated|trailer|teaser|first[- ]look|motion poster|announce|ott (release|debut|premiere)|"
                   r"to stream|streaming (on|from)|premiere|go(es)? on floors|shooting (begins|starts|commences)|"
                   r"to hit (theatres|theaters|screens|cinemas)|in (theatres|theaters|cinemas) (from|on)|"
                   r"releases on|release on|sequel|part 2|first poster|cast(ed|ing)? as|\b202[7-9]\b")
STRONG_RE = re.compile(r"trailer|teaser|first[- ]look|release date|upcoming|coming soon|announce")
OLD_RE = re.compile(r"box office|collection|day \d+|review|crosses|crore club|worldwide gross|opening weekend")


def is_upcoming(title: str, summary: str) -> bool:
    """Upcoming-movie news hai? (trailer/teaser/release date/announcement...)"""
    text = (title + " " + summary).lower()
    if not UP_RE.search(text):
        return False
    return bool(STRONG_RE.search(text)) or not OLD_RE.search(title.lower())


def cfg_upcoming() -> bool:
    return get_setting("upcoming_only", os.getenv("UPCOMING_ONLY", "1")) == "1"


def score_item(title: str, summary: str) -> int:
    text = (title + " " + summary).lower()
    return sum(v for k, v in BOOST.items() if k in text)


def clean_text(s: str, limit=1500) -> str:
    s = re.sub(r"<[^>]+>", " ", s or "")
    s = html.unescape(re.sub(r"\s+", " ", s)).strip()
    return s[:limit]


def entry_time(e) -> float:
    t = e.get("published_parsed") or e.get("updated_parsed")
    if not t:
        return 0   # date nahi to news ko fresh nahi maanenge (purani news se bachne ke liye)
    return min(timegm(t), time.time())


def entry_image(e) -> str:
    for key in ("media_content", "media_thumbnail"):
        for m in e.get(key) or []:
            if m.get("url"):
                return m["url"]
    for l in e.get("links", []):
        if l.get("rel") == "enclosure" and "image" in (l.get("type") or ""):
            return l.get("href", "")
    blob = e.get("summary", "") + " ".join(c.get("value", "") for c in e.get("content", []) or [])
    m = re.search(r'<img[^>]+src=["\']([^"\']+)', blob)
    return m.group(1) if m else ""


# ============================ DB HELPERS ============================
def already_posted(*keys) -> bool:
    return any(k and db.execute("SELECT 1 FROM posted WHERE key=?", (k,)).fetchone() for k in keys)


def mark_posted(*keys):
    for k in keys:
        if k:
            db.execute("INSERT OR IGNORE INTO posted VALUES (?,?)", (k, int(time.time())))
    db.commit()


def record_post(item, category):
    db.execute("INSERT INTO posts (ts, source, title, category, link) VALUES (?,?,?,?,?)",
               (int(time.time()), item["source"], item["title"], category or "", item["link"]))
    db.commit()
    mark_posted(item["link"], norm(item["title"]))


def recent_titles(days=16):
    cutoff = int(time.time()) - days * 86400
    return [r[0] for r in db.execute("SELECT title FROM posts WHERE ts>?", (cutoff,))]


def cleanup_db():
    now = int(time.time())
    db.execute("DELETE FROM posted WHERE ts<?", (now - 90 * 86400,))
    db.execute("DELETE FROM posts WHERE ts<?", (now - 120 * 86400,))
    db.commit()
    log.info("DB cleanup done")


# ============================ IMAGES / TMDB ============================
async def og_image(session, url: str) -> str:
    try:
        async with session.get(url, headers=UA, timeout=aiohttp.ClientTimeout(total=15)) as r:
            text = (await r.content.read(200_000)).decode("utf-8", "ignore")
        m = re.search(r'property=["\']og:image["\'][^>]*content=["\']([^"\']+)', text) or \
            re.search(r'content=["\']([^"\']+)["\'][^>]*property=["\']og:image["\']', text)
        return html.unescape(m.group(1)) if m else ""
    except Exception as ex:
        log.warning("og:image fail: %s", ex)
        return ""


async def tmdb_lookup(session, movie: str):
    """Strict match: movie ka rating, release date, poster, trailer. Match na mile to None."""
    if not (TMDB_API_KEY and movie):
        return None
    try:
        async with session.get("https://api.themoviedb.org/3/search/movie",
                               params={"api_key": TMDB_API_KEY, "query": movie},
                               timeout=aiohttp.ClientTimeout(total=15)) as r:
            data = await r.json(content_type=None)
        want = norm(movie)
        best = None
        for res in data.get("results", [])[:8]:
            t, o = norm(res.get("title", "")), norm(res.get("original_title", ""))
            if want in (t, o) or difflib.SequenceMatcher(None, want, t).ratio() >= 0.85:
                best = res
                break
        if not best:
            return None
        info = {
            "id": best["id"],
            "poster": f"https://image.tmdb.org/t/p/w780{best['poster_path']}" if best.get("poster_path") else "",
            "rating": best.get("vote_average") if (best.get("vote_count") or 0) >= 50 else None,
            "date": best.get("release_date") or "",
            "trailer": "",
        }
        if ENABLE_TRAILER:
            async with session.get(f"https://api.themoviedb.org/3/movie/{best['id']}/videos",
                                   params={"api_key": TMDB_API_KEY},
                                   timeout=aiohttp.ClientTimeout(total=15)) as r:
                v = await r.json(content_type=None)
            vids = [x for x in v.get("results", [])
                    if x.get("site") == "YouTube" and x.get("type") in ("Trailer", "Teaser")]
            vids.sort(key=lambda x: (x.get("type") != "Trailer", not x.get("official")))
            if vids:
                info["trailer"] = "https://www.youtube.com/watch?v=" + vids[0]["key"]
        return info
    except Exception as ex:
        log.warning("TMDB fail '%s': %s", movie, ex)
        return None


# ============================ FETCH + RANK NEWS ============================
async def fetch_feed(session, name, url, max_age_hours=None):
    try:
        async with session.get(url, headers=UA, timeout=aiohttp.ClientTimeout(total=20)) as r:
            raw = await r.read()
        feed = feedparser.parse(raw)
        cutoff = time.time() - (max_age_hours or MAX_AGE_HOURS) * 3600
        blacklist = cfg_blacklist()
        items = []
        for e in feed.entries:
            ts, link = entry_time(e), e.get("link", "")
            title = clean_text(e.get("title", ""), 300)
            if not link or not title or ts < cutoff:
                continue
            summary = clean_text(e.get("summary", "") or
                                 " ".join(c.get("value", "") for c in e.get("content", []) or []))
            low = (title + " " + summary).lower()
            if any(w in low for w in blacklist):
                continue
            if cfg_upcoming() and not is_upcoming(title, summary):
                continue
            items.append({"source": name, "title": title, "link": link, "ts": ts,
                          "summary": summary, "image": entry_image(e),
                          "score": score_item(title, summary)})
        log.info("%s: %d fresh items", name, len(items))
        return items
    except Exception as ex:
        log.warning("Feed fail %s: %s", name, ex)
        return []


async def collect_candidates(session, max_age_hours=None):
    results = await asyncio.gather(*(fetch_feed(session, n, u, max_age_hours) for n, u in cfg_feeds()))
    mixed = sorted(itertools.chain.from_iterable(results), key=rank_key, reverse=True)
    seen_titles = recent_titles()
    out = []
    for it in mixed:
        if already_posted(it["link"], norm(it["title"])):
            continue
        if any(similar(it["title"], t) for t in seen_titles):
            continue
        out.append(it)
        seen_titles.append(it["title"])  # isi batch me same story dobara na aaye
    return out


# ============================ AI REWRITE ============================
class GeminiBusy(Exception):
    pass


MODEL_COOLDOWN = {}   # model -> unix time jab tak skip karna hai
DEAD_MODELS = set()   # 404 wale models


async def rewrite(session, item):
    prompt = f"""You are the editor of a Telegram movie news channel.
Write in {cfg_lang()}. Rewrite the news below COMPLETELY in your own words (never copy sentences).
Use only facts present in the input. Do not invent anything. Keep it catchy and easy to read.

Return ONLY valid JSON:
{{"headline": "short catchy headline with 1 emoji",
  "body": "{'1-2 short punchy lines (max 220 characters)' if CLEAN else '2-4 short sentences'}",
  "movie": "main movie name if clearly mentioned else empty string",
  "category": "one of: Bollywood, Hollywood, South, OTT, Other",
  "upcoming": true or false (true if the news is about an UPCOMING / not-yet-released film or series: trailer, teaser, first look, poster, release date, announcement, casting, shooting update, OTT release date; false if it is about an already released film like box office, review, past events),
  "relevant": true or false (false ONLY if the item is not about films, web series, OTT or the film industry),
  "hashtags": ["#MovieNameWithoutSpaces", "#tag2", "#tag3"]}}

TITLE: {item['title']}
SUMMARY: {item['summary']}
"""
    now = time.time()
    order = []
    for m in [current_model(), GEMINI_MODEL] + MODEL_CHAIN:
        if m not in order and m not in DEAD_MODELS:
            order.append(m)
    ready = [m for m in order if MODEL_COOLDOWN.get(m, 0) <= now]
    if not ready:
        wait = int(min(MODEL_COOLDOWN.get(m, 0) for m in order) - now)
        raise GeminiBusy(f"Sab Gemini models cooldown me hain (~{max(wait, 1)}s baad try hoga)")
    last = None
    for model in ready:
        for attempt in range(2):          # same model par sirf 1 retry
            try:
                async with session.post(
                    f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                    headers={"x-goog-api-key": GEMINI_API_KEY},
                    json={"contents": [{"parts": [{"text": prompt}]}],
                          "generationConfig": {"responseMimeType": "application/json", "temperature": 0.7}},
                    timeout=aiohttp.ClientTimeout(total=60),
                ) as r:
                    data = await r.json(content_type=None)
                if "candidates" not in data:
                    err = data.get("error") or {}
                    code = err.get("code")
                    msg = str(err.get("message", ""))
                    last = RuntimeError("Gemini: " + str(data)[:300])
                    if code == 404 or "no longer available" in msg:
                        DEAD_MODELS.add(model)
                        log.warning("Model %s unavailable, trying next", model)
                        break
                    if code == 429:
                        # quota khatam: is model ko kuch der rest do, agle model par jao
                        m = re.search(r"retry in ([\d.]+)s", msg)
                        daily = "PerDay" in str(data) or "per day" in msg.lower()
                        cd = 3600 if daily else (float(m.group(1)) + 2 if m else 90)
                        MODEL_COOLDOWN[model] = time.time() + cd
                        log.warning("Model %s quota hit (429), cooldown %ds, trying next", model, cd)
                        break
                    if code in (500, 503, 504) or err.get("status") in ("UNAVAILABLE", "INTERNAL"):
                        if attempt == 0:
                            await asyncio.sleep(4)
                            continue
                        MODEL_COOLDOWN[model] = time.time() + 120
                        log.warning("Model %s overloaded (%s), trying next", model, code)
                        break
                    raise last
                text = data["candidates"][0]["content"]["parts"][0]["text"]
                text = re.sub(r"^```(?:json)?|```$", "", text.strip(), flags=re.M).strip()
                obj = json.loads(text)
                return obj[0] if isinstance(obj, list) else obj
            except (asyncio.TimeoutError, aiohttp.ClientError) as ex:
                last = ex
                await asyncio.sleep(3)
            except (KeyError, IndexError, ValueError) as ex:   # bad/empty JSON: ek baar aur
                last = ex
    raise GeminiBusy(str(last)[:200] if last else "Gemini unavailable")


# ============================ TELEGRAM ============================
async def tg(session, method, **payload):
    payload = {k: v for k, v in payload.items() if v is not None}
    for attempt in range(3):
        async with session.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", json=payload,
                                timeout=aiohttp.ClientTimeout(total=70)) as r:
            data = await r.json(content_type=None)
        if data.get("ok"):
            return data
        if data.get("error_code") == 429 and attempt < 2:
            wait = (data.get("parameters") or {}).get("retry_after", 5) + 1
            log.warning("Flood wait %ss", wait)
            await asyncio.sleep(min(wait, 60))
            continue
        raise RuntimeError(f"{method}: {data.get('description', data)}")


async def say(session, chat, text, html_mode=False):
    await tg(session, "sendMessage", chat_id=chat, text=text[:4000],
             parse_mode="HTML" if html_mode else None,
             link_preview_options={"is_disabled": True})


async def notify(session, text):
    if not (ADMIN_IDS and cfg_notify()):
        return
    for a in ADMIN_IDS:
        try:
            await say(session, a, text)
        except Exception as ex:
            log.warning("notify fail: %s", ex)


def build_caption(ai, item, info):
    head = html.escape(str(ai.get("headline") or item["title"]))
    raw_body = str(ai.get("body") or "")
    tags = html.escape(" ".join(str(t) for t in (ai.get("hashtags") or [])[:4]))
    meta = []
    if info and info.get("rating"):
        meta.append("⭐ %.1f/10" % info["rating"])
    if info and info.get("date"):
        meta.append("📅 " + html.escape(info["date"]))
    cat = str(ai.get("category") or "")
    if cat and cat.lower() != "other":
        meta.append("🏷 " + html.escape(cat))

    def assemble(body):
        if CLEAN:   # poster-style: headline + short line + hashtags (screenshot jaisa)
            parts = [head + "\n" + html.escape(body), tags, html.escape(CHANNEL_TAG)]
        else:
            parts = ["<b>%s</b>" % head, html.escape(body), "  •  ".join(meta), tags, html.escape(CHANNEL_TAG)]
        return "\n\n".join(p for p in parts if p)

    cap = assemble(raw_body)
    while len(cap) > 1024 and len(raw_body) > 40:   # photo caption limit
        raw_body = raw_body[:-30].rstrip()
        cap = assemble(raw_body + "...")
    return cap


def build_markup(link, trailer="", comment_url=""):
    if CLEAN:
        return None
    row1 = [{"text": "📰 Read More", "url": link}]
    if trailer:
        row1.append({"text": "🎥 Trailer", "url": trailer})
    row2 = []
    if comment_url:
        row2.append({"text": "💬 Comments", "url": comment_url})
    row2.append({"text": "🔗 Share", "url": "https://t.me/share/url?url=" + quote(link, safe="")})
    return {"inline_keyboard": [row1, row2]}


_CHINFO = {}   # channel -> {"id":..., "gid":..., "gname":...}
FWD = {}       # (channel_numeric_id, channel_msg_id) -> (group_id, group_msg_id)


async def channel_info(session, chat_id):
    """Channel ka numeric id + linked discussion group (id, username)."""
    if chat_id not in _CHINFO:
        try:
            r = (await tg(session, "getChat", chat_id=chat_id))["result"]
            info = {"id": r["id"], "gid": r.get("linked_chat_id"), "gname": ""}
            if info["gid"]:
                try:
                    g = (await tg(session, "getChat", chat_id=info["gid"]))["result"]
                    info["gname"] = g.get("username", "")
                except Exception:
                    pass
            else:
                log.warning("%s se discussion group linked nahi hai - Comments button nahi lagega", chat_id)
            _CHINFO[chat_id] = info
        except Exception as ex:
            log.warning("getChat fail %s: %s", chat_id, ex)
            return None
    return _CHINFO[chat_id]


def thread_link(gid, gname, fwd_id) -> str:
    """Discussion group me us post ki copy ka comment thread."""
    if gname:
        return f"https://t.me/{gname}/{fwd_id}?thread={fwd_id}"
    return f"https://t.me/c/{str(gid)[4:]}/{fwd_id}?thread={fwd_id}"


async def find_comment_url(session, ch, msg_id, wait=25) -> str:
    info = await channel_info(session, ch)
    if not info or not info["gid"]:
        return ""
    for _ in range(wait):
        hit = FWD.get((info["id"], msg_id))
        if hit:
            return thread_link(hit[0], info["gname"], hit[1])
        await asyncio.sleep(1)
    log.warning("Discussion group me post ki copy nahi mili (bot ko group me admin banao)")
    return ""


async def send_to_chat(session, chat_id, caption, image, markup):
    """Message bhejta hai aur message_id return karta hai."""
    if image and len(caption) <= 1024:
        try:
            d = await tg(session, "sendPhoto", chat_id=chat_id, photo=image, caption=caption,
                         parse_mode="HTML", reply_markup=markup)
            return d["result"]["message_id"]
        except Exception as ex:
            log.warning("sendPhoto failed, text fallback: %s", ex)
    d = await tg(session, "sendMessage", chat_id=chat_id, text=caption, parse_mode="HTML",
                 reply_markup=markup, link_preview_options={"is_disabled": True})
    return d["result"]["message_id"]


async def prepare_post(session, item):
    ai = await rewrite(session, item)
    if ai.get("relevant") is False:
        return None
    if cfg_upcoming() and ai.get("upcoming") is False:
        return None
    info = await tmdb_lookup(session, str(ai.get("movie") or ""))
    poster = (info or {}).get("poster", "")
    if CLEAN and poster:
        image = poster   # bada vertical poster (TMDB)
    else:
        image = item["image"] or await og_image(session, item["link"]) or poster
    return {"ai": ai,
            "caption": build_caption(ai, item, info),
            "image": image,
            "link": item["link"],
            "trailer": (info or {}).get("trailer", ""),
            "markup": build_markup(item["link"], (info or {}).get("trailer", ""))}


async def publish(session, p) -> bool:
    ok = False
    for ch in CHANNEL_IDS:
        try:
            msg_id = await send_to_chat(session, ch, p["caption"], p["image"], p["markup"])
            ok = True
        except Exception as ex:
            log.error("Post to %s failed: %s", ch, ex)
            continue
        # post ke baad 💬 Comments button jodo (discussion group wali copy ka asli link)
        if not CLEAN:
            async def add_btn(ch=ch, msg_id=msg_id, p=p):
                try:
                    url = await find_comment_url(session, ch, msg_id)
                    if url:
                        await tg(session, "editMessageReplyMarkup", chat_id=ch, message_id=msg_id,
                                 reply_markup=build_markup(p["link"], p["trailer"], url))
                except Exception as ex:
                    log.warning("Comments button add fail %s: %s", ch, ex)
            await add_btn()
    return ok


# ============================ MAIN JOB ============================
async def run_cycle(limit=None, manual=False, live=False):
    if cfg_paused() and not manual:
        log.info("Paused, skipping scheduled cycle")
        return 0
    if run_lock.locked():
        log.info("Cycle already running, skip")
        return 0
    limit = limit or (LIVE_MAX_PER_CHECK if live else cfg_count())
    async with run_lock:
        posted = skipped = failed = attempts = 0
        errors = []
        async with aiohttp.ClientSession() as session:
            candidates = await collect_candidates(session, LIVE_MAX_AGE_HOURS if live else None)
            log.info("%d new candidates%s", len(candidates), " (live)" if live else "")
            for item in candidates:
                if posted >= limit or failed >= 5 or attempts >= limit * 4:
                    break
                attempts += 1
                try:
                    prepared = await prepare_post(session, item)
                    if prepared is None:
                        mark_posted(item["link"], norm(item["title"]))
                        skipped += 1
                        continue
                    if await publish(session, prepared):
                        record_post(item, prepared["ai"].get("category"))
                        posted += 1
                        log.info("Posted (%d/%d): %s", posted, limit, item["title"])
                        await asyncio.sleep(3 if live else 8)
                    else:
                        failed += 1
                except GeminiBusy as ex:
                    failed += 1
                    errors.append(str(ex)[:150])
                    log.warning("Gemini busy, cycle stop (agli baar retry): %s", ex)
                    break
                except Exception as ex:
                    failed += 1
                    errors.append(str(ex)[:150])
                    log.error("Post failed '%s': %s", item["title"], ex)
            summary = f"✅ {posted}/{limit} posted | ⏭ {skipped} skipped | ❌ {failed} failed"
            if errors:
                summary += "\nLast error: " + errors[-1]
            if not candidates:
                summary += "\nKoi nayi news nahi mili (feeds check karo)"
            if live and not (posted or failed or skipped):
                log.info("Live check: kuch naya nahi")   # har 5 min khali report admin ko spam na ho
                return 0
            LAST_RUN.update(time=datetime.now(ZoneInfo(TIMEZONE)).strftime("%d %b %H:%M"), summary=summary)
            await notify(session, ("⚡ Live: " if live else "📊 Cycle report\n") + summary)
        log.info("Cycle done: %s", summary)
        return posted


async def scheduled_slot():
    if in_quiet():
        log.info("Quiet hours, scheduled cycle skip")
        return
    await run_cycle()


async def live_check():
    """Live mode: quiet hours ignore, 24x7 chalta hai. Sirf /pause se ruke."""
    await run_cycle(live=True)


# ============================ WEEKLY RELEASES ============================
LANG_NAMES = {"hi": "Hindi", "te": "Telugu", "ta": "Tamil", "ml": "Malayalam", "kn": "Kannada",
              "en": "English", "bn": "Bengali", "mr": "Marathi", "pa": "Punjabi"}


async def post_weekly(session):
    if not TMDB_API_KEY:
        raise RuntimeError("TMDB_API_KEY set nahi hai")
    today = datetime.now(ZoneInfo(TIMEZONE)).date()
    end = today + timedelta(days=7)
    async with session.get("https://api.themoviedb.org/3/discover/movie", params={
        "api_key": TMDB_API_KEY, "region": "IN", "with_release_type": "2|3",
        "release_date.gte": str(today), "release_date.lte": str(end),
        "sort_by": "popularity.desc", "include_adult": "false"},
            timeout=aiohttp.ClientTimeout(total=20)) as r:
        data = await r.json(content_type=None)
    movies = [m for m in data.get("results", []) if m.get("title")][:8]
    if not movies:
        raise RuntimeError("Is hafte koi release nahi mili")
    lines = ["🎬 <b>Is Hafte Ki Releases</b>", f"<i>{today:%d %b} - {end:%d %b}</i>", ""]
    for m in movies:
        try:
            d = datetime.strptime(m.get("release_date", ""), "%Y-%m-%d").strftime("%a %d %b")
        except ValueError:
            d = m.get("release_date", "")
        code = m.get("original_language", "")
        lines.append(f"📅 {d} • <b>{html.escape(m['title'])}</b> ({LANG_NAMES.get(code, code.upper())})")
    if CHANNEL_TAG:
        lines += ["", html.escape(CHANNEL_TAG)]
    poster = next((f"https://image.tmdb.org/t/p/w780{m['poster_path']}" for m in movies if m.get("poster_path")), "")
    for ch in CHANNEL_IDS:
        await send_to_chat(session, ch, "\n".join(lines), poster, None)


async def scheduled_weekly():
    async with aiohttp.ClientSession() as s:
        try:
            await post_weekly(s)
        except Exception as ex:
            log.error("Weekly post failed: %s", ex)
            await notify(s, "❌ Weekly releases post fail: " + str(ex)[:200])


# ============================ SCHEDULER ============================
def apply_schedule():
    for job in scheduler.get_jobs():
        if job.id.startswith("slot_"):
            job.remove()
    if cfg_live():
        scheduler.add_job(live_check, "interval", minutes=cfg_live_every(), id="slot_live",
                          max_instances=1, coalesce=True, misfire_grace_time=120, replace_existing=True)
        return
    every = cfg_every()
    if every > 0:
        hour = "*" if every == 1 else f"*/{every}"
        scheduler.add_job(scheduled_slot, CronTrigger(hour=hour, minute=0, timezone=TIMEZONE),
                          id="slot_every", misfire_grace_time=900, coalesce=True, replace_existing=True)
        return
    for t in cfg_times():
        hh, mm = t.split(":")
        scheduler.add_job(scheduled_slot, CronTrigger(hour=int(hh), minute=int(mm), timezone=TIMEZONE),
                          id=f"slot_{t}", misfire_grace_time=900, coalesce=True, replace_existing=True)


def next_runs() -> str:
    runs = sorted(j.next_run_time for j in scheduler.get_jobs()
                  if j.id.startswith("slot_") and j.next_run_time)
    return ", ".join(r.strftime("%d %b %H:%M") for r in runs[:3]) or "-"


# ============================ ADMIN COMMANDS ============================
HELP = """🎬 Movie News Bot - Admin Commands

/status - bot ki current state
/postnow [n] - abhi n posts karo
/preview - next post ka preview (sirf aapko dikhega)
/pause , /resume - auto-posting band / chalu
/live on|off - LIVE mode: nayi news aate hi turant post (24 ghante)
/liveevery 5 - live mode me har 5 minute me check (1-60)
/setevery 1 - har 1 ghante posting (off = fixed times)
/settimes 13:00,18:00 - fixed posting time
/quiet 00:00-07:00 - is time posting band (off)
/setcount 5 - har slot me kitni posts
/setlang Hinglish - Hindi / Hinglish / English
/setmodel gemini-3.5-flash - Gemini model badlo
/feeds - feeds ki list
/addfeed Name|url - nayi feed jodo
/delfeed 3 - feed number se hatao
/blacklist word1,word2 - in words wali news skip (clear se reset)
/releases - is hafte ki releases abhi post karo
/upcoming on|off - sirf upcoming movies ki news (default on)
/stats - posting stats
/notify on|off - cycle report on/off
/id - aapka Telegram ID"""


def spawn(coro, chat=None):
    async def runner():
        try:
            await coro
        except Exception as ex:
            log.error("Task error: %s", ex)
            if chat:
                async with aiohttp.ClientSession() as s:
                    await say(s, chat, "❌ Error: " + str(ex)[:300])
    t = asyncio.create_task(runner())
    TASKS.add(t)
    t.add_done_callback(TASKS.discard)


def stats_text() -> str:
    tz = ZoneInfo(TIMEZONE)
    day_start = int(datetime.now(tz).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    week = int(time.time()) - 7 * 86400
    q = lambda sql, *a: db.execute(sql, a).fetchall()
    today = q("SELECT COUNT(*) FROM posts WHERE ts>=?", day_start)[0][0]
    wk = q("SELECT COUNT(*) FROM posts WHERE ts>=?", week)[0][0]
    total = q("SELECT COUNT(*) FROM posts")[0][0]
    src = q("SELECT source, COUNT(*) c FROM posts WHERE ts>=? GROUP BY source ORDER BY c DESC LIMIT 5", week)
    cat = q("SELECT category, COUNT(*) c FROM posts WHERE ts>=? AND category!='' GROUP BY category ORDER BY c DESC", week)
    out = [f"📈 Stats\nAaj: {today} | 7 din: {wk} | Total: {total}"]
    if src:
        out.append("Top sources (7d): " + ", ".join(f"{s} ({c})" for s, c in src))
    if cat:
        out.append("Categories (7d): " + ", ".join(f"{s} ({c})" for s, c in cat))
    return "\n".join(out)


async def cmd_preview(session, chat):
    cands = await collect_candidates(session)
    for item in cands[:4]:
        p = await prepare_post(session, item)
        if p:
            await say(session, chat, "👀 Preview (channel par post nahi hua):")
            await send_to_chat(session, chat, p["caption"], p["image"], p["markup"])
            return
    await say(session, chat, "Preview ke liye koi nayi news nahi mili.")


async def handle_update(session, u):
    m = u.get("message") or {}
    if m.get("is_automatic_forward"):
        o = m.get("forward_origin") or {}
        if o.get("type") == "channel":
            FWD[(o["chat"]["id"], o["message_id"])] = ((m.get("chat") or {}).get("id"), m["message_id"])
            if len(FWD) > 500:
                FWD.pop(next(iter(FWD)))
        return
    text = (m.get("text") or "").strip()
    uid = (m.get("from") or {}).get("id")
    chat = (m.get("chat") or {}).get("id")
    if not text.startswith("/") or not chat:
        return
    cmd, _, arg = text.partition(" ")
    cmd, arg = cmd.split("@")[0].lower(), arg.strip()

    if cmd == "/id":
        return await say(session, chat, f"Aapka Telegram ID: {uid}")
    if uid not in ADMIN_IDS:
        if cmd == "/start":
            await say(session, chat, "🎬 Ye bot channel par movie news post karta hai.")
        return

    if cmd in ("/start", "/help"):
        await say(session, chat, HELP)
    elif cmd == "/status":
        state = "⏸ Paused" if cfg_paused() else "▶️ Running"
        await say(session, chat,
                  f"📊 Status: {state}\nSchedule: {('⚡ LIVE - har %d min check, 24x7' % cfg_live_every()) if cfg_live() else (('Har %d ghante' % cfg_every()) if cfg_every() else ', '.join(cfg_times()))}"
                  f" ({TIMEZONE}) | Quiet: {get_setting('quiet', os.getenv('QUIET_HOURS', '')) or 'off'}\n"
                  f"Posts/slot: {cfg_count()} | Language: {cfg_lang()} | Model: {current_model()}\n"
                  f"Channels: {len(CHANNEL_IDS)} | Feeds: {len(cfg_feeds())}\n"
                  f"Next: {next_runs()}\nLast run ({LAST_RUN['time']}): {LAST_RUN['summary']}\n\n"
                  + stats_text())
    elif cmd == "/postnow":
        n = int(arg) if arg.isdigit() else None
        await say(session, chat, f"🚀 Posting shuru ({n or cfg_count()} posts)...")
        spawn(run_cycle(limit=n, manual=True), chat)
    elif cmd == "/preview":
        spawn(cmd_preview(session, chat), chat)
    elif cmd == "/pause":
        set_setting("paused", "1")
        await say(session, chat, "⏸ Auto-posting pause. /resume se chalu karo.")
    elif cmd == "/resume":
        set_setting("paused", "0")
        await say(session, chat, "▶️ Auto-posting chalu.")
    elif cmd == "/settimes":
        times = [t.strip() for t in arg.split(",") if t.strip()]
        if not times or not all(valid_time(t) for t in times):
            return await say(session, chat, "Format: /settimes 13:00,18:00 (24 ghante, HH:MM)")
        set_setting("post_times", ",".join(times))
        set_setting("every_hours", "0")
        apply_schedule()
        await say(session, chat, f"✅ Times set: {', '.join(times)}\nNext: {next_runs()}")
    elif cmd == "/live":
        if arg.lower() not in ("on", "off"):
            return await say(session, chat, "Format: /live on ya /live off (abhi: %s)" % ("on" if cfg_live() else "off"))
        set_setting("live", "1" if arg.lower() == "on" else "0")
        apply_schedule()
        await say(session, chat, ("⚡ LIVE mode ON: har %d min me check, nayi news turant post (24x7)." % cfg_live_every())
                  if cfg_live() else "LIVE mode OFF: purana schedule wapas.\nNext: " + next_runs())
    elif cmd == "/liveevery":
        if not (arg.isdigit() and 1 <= int(arg) <= 60):
            return await say(session, chat, "Format: /liveevery 5 (minutes, 1 se 60)")
        set_setting("live_every_min", arg)
        apply_schedule()
        await say(session, chat, f"✅ Live check ab har {arg} minute me.")
    elif cmd == "/setevery":
        if arg.lower() == "off":
            set_setting("every_hours", "0")
        elif arg.isdigit() and 1 <= int(arg) <= 12:
            set_setting("every_hours", arg)
        else:
            return await say(session, chat, "Format: /setevery 1 (har 1 ghante) ya /setevery off")
        apply_schedule()
        await say(session, chat, f"✅ Schedule update. Next: {next_runs()}")
    elif cmd == "/quiet":
        ok = re.fullmatch(r"(\d{1,2}:\d{2})-(\d{1,2}:\d{2})", arg)
        if arg.lower() == "off":
            set_setting("quiet", "")
        elif ok and valid_time(ok.group(1)) and valid_time(ok.group(2)):
            set_setting("quiet", arg)
        else:
            return await say(session, chat, "Format: /quiet 00:00-07:00 (is time posting band) ya /quiet off")
        await say(session, chat, "✅ Quiet hours: " + (get_setting("quiet", "") or "off"))
    elif cmd == "/setcount":
        if not (arg.isdigit() and 1 <= int(arg) <= 30):
            return await say(session, chat, "Format: /setcount 5 (1 se 30)")
        set_setting("posts_per_slot", arg)
        await say(session, chat, f"✅ Har slot me {arg} posts.")
    elif cmd == "/setlang":
        if arg.lower() not in ("hindi", "hinglish", "english"):
            return await say(session, chat, "Options: Hindi, Hinglish, English")
        set_setting("language", arg.capitalize())
        await say(session, chat, f"✅ Language: {arg.capitalize()}")
    elif cmd == "/setmodel":
        if not re.fullmatch(r"[a-z0-9.\-]+", arg.lower() or "!"):
            return await say(session, chat, "Format: /setmodel gemini-3.5-flash")
        set_setting("gemini_model", arg.lower())
        await say(session, chat, f"✅ Gemini model: {arg.lower()}")
    elif cmd == "/feeds":
        await say(session, chat, "📰 Feeds:\n" + "\n".join(f"{i}. {n} - {u}" for i, (n, u) in enumerate(cfg_feeds(), 1)))
    elif cmd == "/addfeed":
        if "|" not in arg or not arg.split("|", 1)[1].strip().startswith("http"):
            return await say(session, chat, "Format: /addfeed Name|https://site.com/feed")
        name, url = [x.strip() for x in arg.split("|", 1)]
        feeds = cfg_feeds() + [(name, url)]
        set_setting("feeds", json.dumps(feeds))
        await say(session, chat, f"✅ Feed add hui: {name} (total {len(feeds)})")
    elif cmd == "/delfeed":
        feeds = cfg_feeds()
        if not (arg.isdigit() and 1 <= int(arg) <= len(feeds)):
            return await say(session, chat, "Format: /delfeed 3 (number /feeds se dekho)")
        gone = feeds.pop(int(arg) - 1)
        set_setting("feeds", json.dumps(feeds))
        await say(session, chat, f"🗑 Hata di: {gone[0]}")
    elif cmd == "/blacklist":
        if not arg:
            return await say(session, chat, "Blacklist: " + (", ".join(cfg_blacklist()) or "khali"))
        set_setting("blacklist", "" if arg.lower() == "clear" else arg.lower())
        await say(session, chat, "✅ Blacklist: " + (", ".join(cfg_blacklist()) or "khali"))
    elif cmd == "/releases":
        await say(session, chat, "🎬 Releases post ho rahi hain...")
        spawn(post_weekly(session), chat)
    elif cmd == "/upcoming":
        if arg.lower() not in ("on", "off"):
            return await say(session, chat, "Format: /upcoming on ya /upcoming off (abhi: %s)" % ("on" if cfg_upcoming() else "off"))
        set_setting("upcoming_only", "1" if arg.lower() == "on" else "0")
        await say(session, chat, f"🎬 Sirf upcoming news: {arg.lower()}")
    elif cmd == "/stats":
        await say(session, chat, stats_text())
    elif cmd == "/notify":
        if arg.lower() not in ("on", "off"):
            return await say(session, chat, "Format: /notify on ya /notify off")
        set_setting("notify", "1" if arg.lower() == "on" else "0")
        await say(session, chat, f"🔔 Cycle report: {arg.lower()}")
    else:
        await say(session, chat, "Unknown command. /help dekho.")


async def poll_updates():
    offset = None
    async with aiohttp.ClientSession() as session:
        try:
            await tg(session, "deleteWebhook")
        except Exception as ex:
            log.warning("deleteWebhook: %s", ex)
        log.info("Admin commands active for %d admin(s)", len(ADMIN_IDS))
        while True:
            try:
                data = await tg(session, "getUpdates", offset=offset, timeout=30,
                                allowed_updates=["message"])
                for u in data["result"]:
                    offset = u["update_id"] + 1
                    try:
                        await handle_update(session, u)
                    except Exception as ex:
                        log.error("Command error: %s", ex)
            except Exception as ex:
                log.warning("Polling error: %s", ex)
                await asyncio.sleep(5)


# ============================ WEB (Render health + manual run) ============================
async def health(_):
    return web.Response(text="Movie news bot v2 running")


async def manual_run(request):
    if not RUN_KEY or request.query.get("key") != RUN_KEY:
        return web.Response(status=403, text="forbidden")
    spawn(run_cycle(manual=True))
    return web.Response(text="started")


async def keepalive():
    """Render free plan 15 min idle par sleep ho jata hai -> khud ko ping karke jagaye rakhta hai."""
    if not KEEPALIVE_URL:
        return
    try:
        async with aiohttp.ClientSession() as s:
            await s.get(KEEPALIVE_URL, timeout=aiohttp.ClientTimeout(total=20))
    except Exception as ex:
        log.warning("keepalive fail: %s", ex)


async def catch_up():
    """Bot restart/sleep ke baad: agar kaafi der se post nahi hui to turant ek cycle chalao."""
    await asyncio.sleep(20)
    row = db.execute("SELECT MAX(ts) FROM posts").fetchone()
    last = row[0] or 0
    if cfg_live():
        return   # live job khud 1-2 minute me chal jayegi
    if time.time() - last > CATCHUP_HOURS * 3600 and not in_quiet() and not cfg_paused():
        log.info("Catch-up cycle (last post %.1fh pehle)", (time.time() - last) / 3600)
        await run_cycle()


async def main():
    global scheduler
    scheduler = AsyncIOScheduler(timezone=TIMEZONE)
    apply_schedule()
    if WEEKLY_ENABLED and valid_time(WEEKLY_TIME):
        hh, mm = WEEKLY_TIME.split(":")
        scheduler.add_job(scheduled_weekly, CronTrigger(day_of_week=WEEKLY_DAY, hour=int(hh), minute=int(mm),
                                                        timezone=TIMEZONE),
                          id="weekly", misfire_grace_time=1800, coalesce=True)
    if KEEPALIVE_URL:
        scheduler.add_job(keepalive, "interval", minutes=10, id="keepalive")
    scheduler.add_job(cleanup_db, CronTrigger(hour=3, minute=0, timezone=TIMEZONE), id="cleanup")
    scheduler.start()
    log.info("Scheduler: %s (%s), %d posts/slot", ("LIVE every %dmin" % cfg_live_every()) if cfg_live() else (("every %dh" % cfg_every()) if cfg_every() else cfg_times()), TIMEZONE, cfg_count())

    app = web.Application()
    app.add_routes([web.get("/", health), web.get("/run", manual_run)])
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()

    spawn(catch_up())
    if ADMIN_IDS or not CLEAN:   # buttons style me comment link ke liye updates padhna zaroori hai
        spawn(poll_updates())
        async with aiohttp.ClientSession() as s:
            await notify(s, "🟢 Movie News Bot start ho gaya. /help dekho.")
    else:
        log.info("ADMIN_IDS set nahi hai, admin commands band hain")
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
