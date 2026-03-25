import os
import json
import html
import logging
import asyncio
from datetime import datetime, timedelta, timezone
from typing import Final, Optional, List, Dict, Any, Tuple
from urllib.parse import urlencode, quote_plus

import requests
import feedparser
from dotenv import load_dotenv

try:
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    TELETHON_AVAILABLE = True
except ImportError:
    TELETHON_AVAILABLE = False


load_dotenv()


from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
)

# =========================
# CONFIG
# =========================

BOT_TOKEN: Final = os.getenv("TELEGRAM_BOT_KEY")
BOT_USERNAME: Final = "@israel_iran_war_updates_bot"
ACLED_EMAIL = os.getenv("ACLED_EMAIL")
ACLED_PASSWORD = os.getenv("ACLED_PASSWORD")

def get_access_token():
    url = "https://acleddata.com/oauth/token"
    data = {
        "username": ACLED_EMAIL,
        "password": ACLED_PASSWORD,
        "grant_type": "password",
        "client_id": "acled"
    }

    response = requests.post(url, data=data)
    response.raise_for_status()

    return response.json()

token_data = get_access_token()

ACCESS_TOKEN = token_data["access_token"]
REFRESH_TOKEN = token_data["refresh_token"]

# Telethon user-client credentials (needed to read Telegram channels for video scraping).
# Generate a session string once:
#   python -c "
#   from telethon.sync import TelegramClient; from telethon.sessions import StringSession
#   c = TelegramClient(StringSession(), API_ID, API_HASH); c.start(); print(c.session.save())"
# Then paste the result as TELEGRAM_SESSION_STRING in your .env
TELEGRAM_API_ID: Final = int(os.getenv("TELEGRAM_API_ID", "0"))
TELEGRAM_API_HASH: Final = os.getenv("TELEGRAM_API_HASH", "")
TELEGRAM_SESSION_STRING: Final = os.getenv("TELEGRAM_SESSION_STRING", "")

# Public Telegram war-documentation channels to scrape for relevant short videos.
SOURCE_CHANNELS: Final[List[str]] = [
    "intelslava",       # Intel Slava Z — frontline footage
    "israelwarroom",    # Israel War Room — IDF/interceptions
    "conflictnews",     # Conflict News — multi-theater
    "militarylandnet",  # MilitaryLand.net — analysis + clips
    "warmonitor_",      # War Monitor
    "rybar_en",         # Rybar English — strike footage
]

VIDEO_CACHE_REFRESH_SECONDS: Final = 1800  # refresh channel video cache every 30 min
VIDEOS_PER_CHANNEL: Final = 60             # how many recent messages to scan per channel
VIDEO_MIN_KEYWORD_SCORE: Final = 3         # min keyword hits to consider a match
VIDEO_MIN_TOTAL_SCORE: Final = 6           # min combined score to forward

POLL_SECONDS: Final = 300  # 5 minutes
STATE_FILE: Final = "war_bot_state.json"

TARGET_COUNTRIES = {
    "Israel",
    "Lebanon",
    "Iran",
    "United States",
    "United Arab Emirates",
}

ACTOR_KEYWORDS = [
    "israel",
    "israeli",
    "idf",
    "lebanon",
    "lebanese",
    "hezbollah",
    "iran",
    "iranian",
    "irgc",
    "united states",
    "u.s.",
    "us ",
    "usa",
    "american",
    "united arab emirates",
    "uae",
    "emirati",
]

HIGH_PRIORITY_EVENT_TYPES = {
    "Battles",
    "Explosions/Remote violence",
    "Violence against civilians",
}

HIGH_PRIORITY_SUBEVENTS = {
    "Air/drone strike",
    "Shelling/artillery/missile attack",
    "Attack",
    "Armed clash",
    "Suicide bomb",
    "Remote explosive/landmine/IED",
}

# Add or remove feeds as you like.
# These are only for finding related video/news links to include with alerts.
VIDEO_RSS_FEEDS = [
    "https://www.youtube.com/feeds/videos.xml?channel_id=UCupvZG-5ko_eiXAupbDfxWw",  # CNN
    "https://www.youtube.com/feeds/videos.xml?channel_id=UC16niRr50-MSBwiO3YDb3RA",  # BBC News
    "https://www.youtube.com/feeds/videos.xml?channel_id=UChqUTb7kYRX8-EiaN3XFrSQ",  # AP Archive
    "https://www.youtube.com/feeds/videos.xml?channel_id=UCknLrEdhRCp1aegoMqRaCZg",  # Reuters
]

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

# =========================
# TELEGRAM VIDEO CACHE (Telethon)
# =========================
# Each entry: {"channel": str, "message_id": int, "caption": str, "date": str (ISO)}
_telegram_video_cache: List[Dict[str, Any]] = []
_video_cache_last_updated: Optional[datetime] = None
_telethon_client: Optional[Any] = None  # TelegramClient instance

# =========================
# STATE HELPERS
# =========================

def load_state() -> Dict[str, Any]:
    if not os.path.exists(STATE_FILE):
        return {"seen_ids": [], "subscribers": []}
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"seen_ids": [], "subscribers": []}

def save_state(state: Dict[str, Any]) -> None:
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)

def add_subscriber(chat_id: int) -> None:
    state = load_state()
    subs = set(state.get("subscribers", []))
    subs.add(chat_id)
    state["subscribers"] = list(subs)
    save_state(state)

def remove_subscriber(chat_id: int) -> None:
    state = load_state()
    subs = set(state.get("subscribers", []))
    subs.discard(chat_id)
    state["subscribers"] = list(subs)
    save_state(state)

def is_seen(event_uid: str) -> bool:
    state = load_state()
    return event_uid in set(state.get("seen_ids", []))

def mark_seen_many(event_uids: List[str]) -> None:
    state = load_state()
    seen = set(state.get("seen_ids", []))
    seen.update(event_uids)
    # keep state file from growing forever
    state["seen_ids"] = list(sorted(seen))[-20000:]
    save_state(state)

def get_subscribers() -> List[int]:
    state = load_state()
    return state.get("subscribers", [])

# =========================
# ACLED
# =========================

def acled_fetch_page(page: int = 1) -> List[Dict[str, Any]]:
    """
    Fetch one page from ACLED using OAuth bearer token.
    Uses country filter first, then we additionally filter by actors/notes.
    """
    url = "https://acleddata.com/api/acled/read"

    params = {
        "country": "|".join(sorted(TARGET_COUNTRIES)),
        "event_date": f"{(datetime.now(timezone.utc) - timedelta(days=7)).date()}|{datetime.now(timezone.utc).date()}",
        "event_date_where": "BETWEEN",
        "fields": "data_id|event_id_cnty|event_date|event_type|sub_event_type|country|location|admin1|actor1|actor2|assoc_actor_1|assoc_actor_2|notes|fatalities|latitude|longitude|source|timestamp",
        "page": page,
        "limit": 500,
    }

    headers = {
        "Authorization": f"Bearer {ACCESS_TOKEN}"
    }

    r = requests.get(url, headers=headers, params=params, timeout=30)
    r.raise_for_status()
    payload = r.json()
    return payload.get("data", []) or []

def text_blob(event: Dict[str, Any]) -> str:
    parts = [
        event.get("country", ""),
        event.get("location", ""),
        event.get("admin1", ""),
        event.get("actor1", ""),
        event.get("actor2", ""),
        event.get("assoc_actor_1", ""),
        event.get("assoc_actor_2", ""),
        event.get("notes", ""),
        event.get("source", ""),
    ]
    return " | ".join(str(x) for x in parts if x).lower()

def related_to_targets(event: Dict[str, Any]) -> bool:
    if event.get("country") in TARGET_COUNTRIES:
        return True
    blob = text_blob(event)
    return any(k in blob for k in ACTOR_KEYWORDS)

def event_uid(event: Dict[str, Any]) -> str:
    return str(
        event.get("event_id_cnty")
        or event.get("data_id")
        or f"{event.get('event_date')}-{event.get('country')}-{event.get('location')}-{event.get('actor1')}-{event.get('actor2')}"
    )

def severity_score(event: Dict[str, Any]) -> int:
    score = 0

    event_type = (event.get("event_type") or "").strip()
    sub_event = (event.get("sub_event_type") or "").strip()
    fatalities = int(event.get("fatalities") or 0)
    notes = (event.get("notes") or "").lower()

    if event_type in HIGH_PRIORITY_EVENT_TYPES:
        score += 3
    if sub_event in HIGH_PRIORITY_SUBEVENTS:
        score += 4
    if fatalities >= 1:
        score += 2
    if fatalities >= 10:
        score += 3
    if any(x in notes for x in ["missile", "drone", "airstrike", "rocket", "strike", "explosion", "intercept"]):
        score += 2
    if any(x in notes for x in ["tehran", "beirut", "tel aviv", "jerusalem", "haifa", "isfahan", "natanz", "golan"]):
        score += 1

    return score

def is_major_escalation(event: Dict[str, Any]) -> bool:
    return severity_score(event) >= 6

def fetch_recent_filtered_events(max_pages: int = 5) -> List[Dict[str, Any]]:
    all_events: List[Dict[str, Any]] = []

    for page in range(1, max_pages + 1):
        rows = acled_fetch_page(page)
        if not rows:
            break
        filtered = [e for e in rows if related_to_targets(e)]
        all_events.extend(filtered)
        if len(rows) < 500:
            break

    # newest first
    def parse_ts(e: Dict[str, Any]) -> int:
        try:
            return int(e.get("timestamp") or 0)
        except Exception:
            return 0

    all_events.sort(key=parse_ts, reverse=True)
    return all_events

# =========================
# VIDEO / NEWS ENRICHMENT
# =========================

def make_search_terms(event: Dict[str, Any]) -> List[str]:
    terms = []
    for field in ["country", "location", "actor1", "actor2", "sub_event_type"]:
        value = (event.get(field) or "").strip()
        if value:
            terms.append(value)
    notes = (event.get("notes") or "").strip()
    if notes:
        # only a short piece to keep search broad
        terms.append(" ".join(notes.split()[:8]))
    return terms

def score_feed_entry(entry: Any, terms: List[str]) -> int:
    hay = f"{getattr(entry, 'title', '')} {getattr(entry, 'summary', '')}".lower()
    score = 0
    for term in terms:
        t = term.lower()
        if t and t in hay:
            score += 2
    # preferred video-ish words
    for k in ["iran", "israel", "lebanon", "hezbollah", "strike", "missile", "drone", "war"]:
        if k in hay:
            score += 1
    return score

def find_related_video_links(event: Dict[str, Any], max_links: int = 2) -> List[str]:
    terms = make_search_terms(event)
    candidates = []

    for feed_url in VIDEO_RSS_FEEDS:
        try:
            feed = feedparser.parse(feed_url)
            for entry in feed.entries[:25]:
                s = score_feed_entry(entry, terms)
                if s > 0 and getattr(entry, "link", None):
                    candidates.append((s, entry.link, getattr(entry, "title", "video")))
        except Exception as ex:
            logger.warning("Failed parsing feed %s: %s", feed_url, ex)

    candidates.sort(key=lambda x: x[0], reverse=True)

    seen = set()
    links = []
    for _, link, _title in candidates:
        if link not in seen:
            seen.add(link)
            links.append(link)
        if len(links) >= max_links:
            break

    return links

# =========================
# TELEGRAM VIDEO ENRICHMENT (Telethon)
# =========================

async def init_telethon() -> None:
    """Start the Telethon user client if credentials are configured."""
    global _telethon_client
    if not TELETHON_AVAILABLE:
        logger.info("telethon not installed — skipping Telegram video enrichment. Run: pip install telethon")
        return
    if not TELEGRAM_API_ID or not TELEGRAM_API_HASH:
        logger.info("TELEGRAM_API_ID / TELEGRAM_API_HASH not set — skipping Telegram video enrichment.")
        return
    try:
        client = TelegramClient(StringSession(TELEGRAM_SESSION_STRING), TELEGRAM_API_ID, TELEGRAM_API_HASH)
        await client.start()
        _telethon_client = client
        logger.info("Telethon client started.")
    except Exception as ex:
        logger.warning("Could not start Telethon client: %s", ex)


async def shutdown_telethon() -> None:
    global _telethon_client
    if _telethon_client:
        try:
            await _telethon_client.disconnect()
        except Exception:
            pass
        _telethon_client = None


async def refresh_telegram_video_cache() -> None:
    """Fetch recent video messages from SOURCE_CHANNELS and update in-memory cache."""
    global _telegram_video_cache, _video_cache_last_updated
    if not _telethon_client:
        return

    new_cache: List[Dict[str, Any]] = []
    for channel in SOURCE_CHANNELS:
        try:
            async for message in _telethon_client.iter_messages(channel, limit=VIDEOS_PER_CHANNEL):
                # Keep only messages that contain a video/gif document
                is_video = False
                if message.video:
                    is_video = True
                elif message.document:
                    mime = getattr(message.document, "mime_type", "") or ""
                    if "video" in mime or mime == "image/gif":
                        is_video = True
                if not is_video:
                    continue

                caption = (message.text or message.message or "").strip()
                msg_date = message.date
                if msg_date and msg_date.tzinfo is None:
                    msg_date = msg_date.replace(tzinfo=timezone.utc)

                new_cache.append({
                    "channel": channel,
                    "message_id": message.id,
                    "caption": caption,
                    "date": msg_date.isoformat() if msg_date else "",
                })
        except Exception as ex:
            logger.warning("Failed fetching videos from channel %s: %s", channel, ex)

    _telegram_video_cache = new_cache
    _video_cache_last_updated = datetime.now(timezone.utc)
    logger.info("Telegram video cache refreshed: %d clips from %d channels.", len(new_cache), len(SOURCE_CHANNELS))


async def maybe_refresh_video_cache() -> None:
    """Refresh cache only if it is stale or empty."""
    if not _telethon_client:
        return
    if (
        _video_cache_last_updated is None
        or (datetime.now(timezone.utc) - _video_cache_last_updated).total_seconds() > VIDEO_CACHE_REFRESH_SECONDS
    ):
        await refresh_telegram_video_cache()


def extract_event_keywords(event: Dict[str, Any]) -> List[str]:
    """Return a deduplicated list of meaningful keywords derived from the event."""
    keywords: List[str] = []

    for field in ["location", "country", "actor1", "actor2", "sub_event_type"]:
        val = (event.get(field) or "").strip().lower()
        if val and len(val) > 2:
            keywords.extend(val.split())

    notes = (event.get("notes") or "").lower()
    important = [
        "missile", "drone", "airstrike", "rocket", "strike", "explosion",
        "intercept", "impact", "attack", "bombing", "shelling", "artillery",
        "iron dome", "arrow", "patriot", "ballistic", "cruise",
        "tel aviv", "haifa", "jerusalem", "beirut", "tehran", "isfahan",
        "israel", "iran", "lebanon", "hezbollah", "hamas", "idf", "irgc",
        "gaza", "west bank", "golan", "natanz", "houthi", "yemen",
    ]
    for term in important:
        if term in notes:
            keywords.append(term)

    return list(dict.fromkeys(keywords))  # deduplicate, preserve order


def score_telegram_video(video: Dict[str, Any], event: Dict[str, Any]) -> Tuple[int, int]:
    """
    Return (keyword_score, total_score) for how well a cached Telegram video matches the event.
    keyword_score counts direct term matches; total_score adds recency bonus.
    """
    caption = (video.get("caption") or "").lower()
    keywords = extract_event_keywords(event)

    keyword_score = 0
    for kw in keywords:
        if kw and len(kw) > 2 and kw in caption:
            keyword_score += 2

    # bonus for visual/action words that signal actual footage
    for term in ["strike", "missile", "drone", "intercept", "explosion", "impact",
                 "hit", "attack", "bomb", "rocket", "fire", "smoke", "debris"]:
        if term in caption:
            keyword_score += 1

    # recency bonus — prefer very fresh clips
    recency_score = 0
    try:
        video_date = datetime.fromisoformat(video["date"])
        if video_date.tzinfo is None:
            video_date = video_date.replace(tzinfo=timezone.utc)
        age_hours = (datetime.now(timezone.utc) - video_date).total_seconds() / 3600
        if age_hours < 6:
            recency_score = 4
        elif age_hours < 24:
            recency_score = 2
        elif age_hours < 72:
            recency_score = 1
    except Exception:
        pass

    return keyword_score, keyword_score + recency_score


def find_best_telegram_video(event: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Return the cached Telegram video that best matches the event, or None."""
    if not _telegram_video_cache:
        return None

    best: Optional[Dict[str, Any]] = None
    best_total = 0

    for video in _telegram_video_cache:
        kw_score, total = score_telegram_video(video, event)
        if kw_score >= VIDEO_MIN_KEYWORD_SCORE and total >= VIDEO_MIN_TOTAL_SCORE:
            if total > best_total:
                best_total = total
                best = video

    return best


async def forward_telegram_video(bot: Any, chat_id: int, video: Dict[str, Any]) -> None:
    """Forward a cached Telegram video message to a subscriber chat."""
    channel = video["channel"]
    message_id = video["message_id"]
    # Use the channel username with @ prefix for the Telegram Bot API
    from_chat = f"@{channel}" if not channel.startswith("@") else channel
    try:
        await bot.forward_message(
            chat_id=chat_id,
            from_chat_id=from_chat,
            message_id=message_id,
        )
    except Exception as ex:
        logger.warning("Could not forward video from %s msg %s to %s: %s", channel, message_id, chat_id, ex)

# =========================
# FORMATTERS
# =========================

def google_maps_link(lat: Optional[Any], lon: Optional[Any]) -> Optional[str]:
    if lat in (None, "", "None") or lon in (None, "", "None"):
        return None
    return f"https://www.google.com/maps?q={lat},{lon}"

def news_search_link(event: Dict[str, Any]) -> str:
    query = " ".join(make_search_terms(event)[:4])
    return f"https://news.google.com/search?q={quote_plus(query)}"

def format_event_message(event: Dict[str, Any], videos: Optional[List[str]] = None) -> str:
    country = html.escape(str(event.get("country") or "Unknown"))
    event_date = html.escape(str(event.get("event_date") or "Unknown"))
    notes = html.escape(str(event.get("notes") or ""))

    map_url = google_maps_link(event.get("latitude"), event.get("longitude"))
    news_url = news_search_link(event)

    alert_icon = "🚨" if is_major_escalation(event) else "⚠️"

    lines = [
        f"{alert_icon} <b>War Update — {country} ({event_date})</b>",
    ]

    if notes:
        lines.append(notes[:800])

    links = []
    if map_url:
        links.append(f'<a href="{html.escape(map_url)}">Map</a>')
    links.append(f'<a href="{html.escape(news_url)}">News search</a>')

    if videos:
        for i, v in enumerate(videos[:2], start=1):
            links.append(f'<a href="{html.escape(v)}">Video {i}</a>')

    lines.append(" | ".join(links))
    return "\n".join(lines)

# =========================
# BOT COMMANDS
# =========================

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat:
        add_subscriber(update.effective_chat.id)
    await update.message.reply_text(
        "ok! will begin sending updates as soon as they appear\n\n"
        "Commands:\n"
        "/start - subscribe\n"
        "/stop - unsubscribe\n"
        "/latest - send latest filtered events now\n"
        "/status - show subscriber + state info"
    )

async def stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat:
        remove_subscriber(update.effective_chat.id)
    await update.message.reply_text("Stopped updates for this chat.")

async def status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    state = load_state()
    await update.message.reply_text(
        f"Subscribers: {len(state.get('subscribers', []))}\n"
        f"Seen events cached: {len(state.get('seen_ids', []))}\n"
        f"Polling every {POLL_SECONDS} seconds."
    )

async def latest(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("Checking latest events...")
    try:
        await maybe_refresh_video_cache()
        events = fetch_recent_filtered_events(max_pages=2)[:5]
        if not events:
            await update.message.reply_text("No matching recent events found.")
            return

        for event in events:
            videos = find_related_video_links(event, max_links=2)
            msg = format_event_message(event, videos)
            await update.message.reply_text(msg, parse_mode=ParseMode.HTML, disable_web_page_preview=False)

            # Forward a closely matching Telegram video clip if one exists
            tg_video = find_best_telegram_video(event)
            if tg_video and update.effective_chat:
                await forward_telegram_video(context.bot, update.effective_chat.id, tg_video)
                await asyncio.sleep(0.3)
    except Exception as ex:
        logger.exception("latest failed")
        await update.message.reply_text(f"Error while fetching latest events: {ex}")

# =========================
# BACKGROUND POLLER
# =========================

async def poll_and_broadcast(context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.info("Polling ACLED...")
    subscribers = get_subscribers()
    if not subscribers:
        logger.info("No subscribers, skipping poll.")
        return

    # Refresh Telegram video cache in the background (no-op if still fresh)
    await maybe_refresh_video_cache()

    try:
        events = fetch_recent_filtered_events(max_pages=3)
        new_events = [e for e in events if not is_seen(event_uid(e))]
        if not new_events:
            logger.info("No new events.")
            return

        # prioritize major escalations first
        new_events.sort(key=lambda e: (is_major_escalation(e), severity_score(e)), reverse=True)

        # don't spam too hard in one cycle
        batch = new_events[:10]
        sent_ids = []

        for event in batch:
            videos = find_related_video_links(event, max_links=2)
            msg = format_event_message(event, videos)

            # Find the best matching Telegram video clip for this event (if any)
            tg_video = find_best_telegram_video(event)

            for chat_id in subscribers:
                try:
                    await context.bot.send_message(
                        chat_id=chat_id,
                        text=msg,
                        parse_mode=ParseMode.HTML,
                        disable_web_page_preview=False,
                    )
                    await asyncio.sleep(0.2)

                    # Forward the relevant Telegram video clip right after the alert
                    if tg_video:
                        await forward_telegram_video(context.bot, chat_id, tg_video)
                        await asyncio.sleep(0.2)

                except Exception as ex:
                    logger.warning("Failed sending to %s: %s", chat_id, ex)

            sent_ids.append(event_uid(event))

        if sent_ids:
            mark_seen_many(sent_ids)
            logger.info("Sent %d new events", len(sent_ids))

    except Exception as ex:
        logger.exception("Polling failed: %s", ex)

# =========================
# MAIN
# =========================

async def prime_seen_ids() -> None:
    """On first deploy (empty state), mark all existing events as seen so we don't flood subscribers."""
    state = load_state()
    if state.get("seen_ids"):
        return  # already have history, nothing to do
    logger.info("Fresh state detected — priming seen_ids to suppress backlog...")
    try:
        events = fetch_recent_filtered_events(max_pages=5)
        ids = [event_uid(e) for e in events]
        mark_seen_many(ids)
        logger.info("Primed %d event IDs as seen.", len(ids))
    except Exception as ex:
        logger.warning("Failed to prime seen_ids: %s", ex)


async def on_startup(app: Application) -> None:
    await prime_seen_ids()
    await init_telethon()


async def on_shutdown(app: Application) -> None:
    await shutdown_telethon()


def main() -> None:
    if not BOT_TOKEN or not BOT_TOKEN.strip():
        raise RuntimeError("Set TELEGRAM_BOT_KEY in your .env file.")
    if not ACCESS_TOKEN or not ACCESS_TOKEN.strip():
        raise RuntimeError("Set ACLED_KEY.")
    if ACLED_EMAIL or not ACLED_EMAIL.strip():
        raise RuntimeError("Set ACLED_EMAIL.")

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(on_startup)
        .post_shutdown(on_shutdown)
        .build()
    )

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("stop", stop))
    app.add_handler(CommandHandler("latest", latest))
    app.add_handler(CommandHandler("status", status))

    # run background polling
    app.job_queue.run_repeating(poll_and_broadcast, interval=POLL_SECONDS, first=10)
    logger.info("Bot is running...")
    app.run_polling()

if __name__ == "__main__":
    main()
