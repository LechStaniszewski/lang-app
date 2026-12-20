import asyncio
import csv
import hashlib
import hmac
import io
import json
import os
import random
import re
import secrets
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional
from urllib import error as urlerror
from urllib import request as urlrequest

from dotenv import load_dotenv
from fastapi import Cookie, Depends, FastAPI, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field
import websockets

load_dotenv(override=False)
app = FastAPI()

GEMINI_API_KEY = (os.getenv("GEMINI_API_KEY") or "").strip()
GEMINI_LIVE_MODEL = (os.getenv("GEMINI_LIVE_MODEL") or "models/gemini-live-1").strip()
GEMINI_CHECK_MODEL = (os.getenv("GEMINI_CHECK_MODEL") or "gemini-2.5-flash").strip()
GEMINI_LIVE_URL = (
    "wss://generativelanguage.googleapis.com/ws/"
    "google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
    f"?key={GEMINI_API_KEY}"
)
DB_PATH = Path(os.getenv("TUTOR_DB_PATH", "tutor.db"))
APP_VERSION = (os.getenv("APP_VERSION") or "1.1.5").strip()
DEFAULT_UI_LANGUAGE = (os.getenv("UI_LANGUAGE") or "en").strip().lower()
if DEFAULT_UI_LANGUAGE not in {"en", "fr", "de", "es"}:
    DEFAULT_UI_LANGUAGE = "en"
LANGUAGE_NAMES = {"en": "English", "fr": "French", "de": "German", "es": "Spanish"}
DEFAULT_LEARNING_LANGUAGE = (os.getenv("LEARNING_LANGUAGE") or "en").strip().lower()
if DEFAULT_LEARNING_LANGUAGE not in LANGUAGE_NAMES:
    DEFAULT_LEARNING_LANGUAGE = "en"
UI_TRANSLATIONS = json.loads(
    (Path(__file__).parent / "translations" / "ui.json").read_text(encoding="utf-8")
)
LEARNING_CONTENT = json.loads(
    (Path(__file__).parent / "translations" / "learning_content.json").read_text(encoding="utf-8")
)
VOCAB_TEST_CATALOG = json.loads(
    (Path(__file__).parent / "translations" / "vocabulary_test_content.json").read_text(encoding="utf-8")
)["categories"]
for vocab_category in VOCAB_TEST_CATALOG:
    for vocab_subcategory in vocab_category["subcategories"]:
        vocab_subcategory["words"] = [
            {
                "id": f"{vocab_category['id']}_{vocab_subcategory['id']}_{index}",
                "term": entry.split("|", 1)[0].strip(),
                "hint": entry.split("|", 1)[1].strip(),
            }
            for index, entry in enumerate(vocab_subcategory["words"], start=1)
        ]
if (
    len(VOCAB_TEST_CATALOG) != 10
    or any(len(category["subcategories"]) != 10 for category in VOCAB_TEST_CATALOG)
    or any(
        len(subcategory["words"]) != 10
        for category in VOCAB_TEST_CATALOG
        for subcategory in category["subcategories"]
    )
):
    raise ValueError("Vocabulary test content must contain 10 categories, 100 subcategories, and 1,000 words.")
VOCAB_TEST_WORDS = [
    word
    for category in VOCAB_TEST_CATALOG
    for subcategory in category["subcategories"]
    for word in subcategory["words"]
]
if len({word["term"].casefold() for word in VOCAB_TEST_WORDS}) != 1000:
    raise ValueError("Vocabulary test terms must be unique.")
ADMIN_USERS = {
    u.strip().lower()
    for u in os.getenv("ADMIN_USERS", "").split(",")
    if u.strip()
}
TRUST_INGRESS_USER = os.getenv("TRUST_INGRESS_USER", "false").strip().lower() in ("1", "true", "yes", "on")
INGRESS_TRUSTED_IPS = {
    ip.strip()
    for ip in os.getenv("INGRESS_TRUSTED_IPS", "172.30.32.2").split(",")
    if ip.strip()
}
SESSION_COOKIE = "tutor_session"
SESSION_TTL_DAYS = 30

INGRESS_PREFIX_RE = re.compile(r"^/api/hassio_ingress/[^/]+")

FEATURE_LABELS = {
    "voice_session": "Voice Tutoring Sessions",
    "grammar_drill": "Grammar Drill",
    "pronunciation_drill": "Pronunciation Drill (Live)",
    "error_drill": "Eliminate Errors Drill",
    "vocab_drill": "Vocabulary Drill (Live)",
    "pronunciation_check": "Pronunciation Checks",
    "vocab_check": "Vocabulary Checks",
    "vocabulary_test": "Vocabulary Category Tests",
    "error_review": "Error Reviews",
    "errors_export_csv": "CSV Error Exports",
    "errors_clear": "Error History Clears",
    "login": "Logins",
    "register": "Account Registrations",
    "logout": "Logouts",
}


class IngressPathMiddleware:
    """Normalize Ingress paths and double slashes for HTTP and WebSocket scopes."""

    def __init__(self, asgi_app):
        self.app = asgi_app

    async def __call__(self, scope, receive, send):
        scope_type = scope.get("type")
        if scope_type not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return

        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}
        prefix = (headers.get("x-forwarded-prefix") or headers.get("x-ingress-path") or "").strip()
        if prefix:
            scope["root_path"] = prefix.rstrip("/")

        raw_path = scope.get("path") or ""
        path = INGRESS_PREFIX_RE.sub("", raw_path)
        path = re.sub(r"/{2,}", "/", path)
        if not path:
            path = "/"
        if not path.startswith("/"):
            path = "/" + path

        if path != raw_path:
            scope["path"] = path
            scope["raw_path"] = path.encode("latin-1")

        if scope_type != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_404_log(message):
            if message.get("type") == "http.response.start" and message.get("status") == 404:
                print(
                    f"[404] {scope.get('method', '?')} raw_path={raw_path!r} normalized={path!r} "
                    f"host={headers.get('host', '')!r} x-forwarded-prefix={headers.get('x-forwarded-prefix', '')!r} "
                    f"x-ingress-path={headers.get('x-ingress-path', '')!r}"
                )
            await send(message)

        await self.app(scope, receive, send_with_404_log)


app.add_middleware(IngressPathMiddleware)

LEVEL_LABELS = {
    1: "A1 · Absolute Beginner",
    2: "A1+ · Elementary",
    3: "A2 · Pre-Intermediate",
    4: "A2+ · Lower Intermediate",
    5: "B1 · Intermediate",
    6: "B1+ · Upper-Intermediate",
    7: "B2 · Strong B2",
    8: "B2+/C1 · Advanced",
    9: "C1 · Fluent / Academic",
    10: "C2 · Near-Native",
}

PRONUNCIATION_DRILL_BANK = {
    "foundation": [
        {
            "sentence": "Thirty-three thick books sit on the third shelf.",
            "ipa": "/ˈθɜː.ti θriː θɪk bʊks sɪt ɒn ðə θɜːd ʃelf/",
            "focus": "Voiceless /θ/ vs voiced /ð/ and short /ɪ/ vs /iː/.",
        },
        {
            "sentence": "Please leave the receipt on the table before three.",
            "ipa": "/pliːz liːv ðə rɪˈsiːt ɒn ðə ˈteɪ.bəl bɪˈfɔː θriː/",
            "focus": "Long /iː/ vowels and silent letters in 'receipt'.",
        },
        {
            "sentence": "We took a shortcut through the park this morning.",
            "ipa": "/wiː tʊk ə ˈʃɔːt.kʌt θruː ðə pɑːk ðɪs ˈmɔː.nɪŋ/",
            "focus": "Clean word boundaries and /θ/ in 'through' and 'this'.",
        },
    ],
    "intermediate": [
        {
            "sentence": "The itinerary had a three-hour layover after the detour.",
            "ipa": "/ði aɪˈtɪn.ər.ər.i hæd ə θriː aʊər ˈleɪ.oʊ.vər ˈɑːf.tər ðə ˈdiː.tʊər/",
            "focus": "Word stress on 'itinerary' and 'layover' plus /θ/.",
        },
        {
            "sentence": "That intermittent draft caused a bottleneck in the system.",
            "ipa": "/ðæt ˌɪn.təˈmɪt.ənt drɑːft kɔːzd ə ˈbɒt.əl.nek ɪn ðə ˈsɪs.təm/",
            "focus": "Consonant clusters and crisp final stops.",
        },
        {
            "sentence": "Could you send a quick update before five o'clock?",
            "ipa": "/kʊd juː send ə kwɪk ʌpˈdeɪt bɪˈfɔː faɪv əˈklɒk/",
            "focus": "Connected speech and unstressed function words.",
        },
    ],
    "advanced": [
        {
            "sentence": "In hindsight, that pragmatic workaround carried a subtle caveat.",
            "ipa": "/ɪn ˈhaɪnd.saɪt ðæt præɡˈmæt.ɪk ˈwɜːk.ə.raʊnd ˈkær.id ə ˈsʌt.əl ˈkæv.i.æt/",
            "focus": "Silent /b/ in 'subtle', linking, and primary stress.",
        },
        {
            "sentence": "The telemetry logs corroborate our hypothesis without ambiguity.",
            "ipa": "/ðə təˈlem.ə.tri lɒɡz kəˈrɒb.ə.reɪt ˈaʊər haɪˈpɒθ.ə.sɪs wɪˈðaʊt ˌæm.bɪˈɡjuː.ə.ti/",
            "focus": "Multi-syllable stress shifts and voiced /ð/ in 'without'.",
        },
        {
            "sentence": "As a rule of thumb, idempotent retries prevent duplicate side effects.",
            "ipa": "/æz ə ruːl əv θʌm ˌaɪ.demˈpoʊ.tənt ˈriː.traɪz prɪˈvent ˈdjuː.plɪ.kət saɪd ɪˈfekts/",
            "focus": "Reduction of 'of' and crisp /θ/ in 'thumb'.",
        },
    ],
}

VOCAB_BANKS_BY_BAND = {
    "foundation": {
        "band_label": "Levels 1–3 (A1–A2)",
        "modules": {
            "daily_routines": {
                "title": "Daily Routines & Time",
                "description": "Everyday schedules, habits, and simple time expressions.",
                "words": [
                    {"id": "dr_1", "term": "schedule", "ipa": "/ˈʃed.juːl/", "definition": "A plan of events or tasks and when they happen.", "example": "My morning schedule is busy on Mondays."},
                    {"id": "dr_2", "term": "rarely", "ipa": "/ˈreə.li/", "definition": "Not often; only a few times.", "example": "I rarely drink coffee after 6 p.m."},
                    {"id": "dr_3", "term": "errand", "ipa": "/ˈer.ənd/", "definition": "A short trip to do a specific task.", "example": "I need to run a quick errand downtown."},
                    {"id": "dr_4", "term": "delay", "ipa": "/dɪˈleɪ/", "definition": "A period of waiting when something is late.", "example": "There was a ten-minute delay on the bus."},
                ],
            },
            "travel_basics": {
                "title": "Travel & Directions",
                "description": "Tickets, routes, asking for help, and basic transit.",
                "words": [
                    {"id": "tb_1", "term": "platform", "ipa": "/ˈplæt.fɔːm/", "definition": "The raised area at a station where trains stop.", "example": "The train leaves from platform three."},
                    {"id": "tb_2", "term": "receipt", "ipa": "/rɪˈsiːt/", "definition": "A paper or digital proof that you paid.", "example": "Can I get a receipt for the taxi?"},
                    {"id": "tb_3", "term": "shortcut", "ipa": "/ˈʃɔːt.kʌt/", "definition": "A faster route than the usual way.", "example": "We took a shortcut through the park."},
                    {"id": "tb_4", "term": "fare", "ipa": "/feər/", "definition": "The money you pay to ride a bus, train, or taxi.", "example": "The ticket fare went up this year."},
                ],
            },
        },
    },
    "intermediate": {
        "band_label": "Levels 4–7 (B1–B2)",
        "modules": {
            "travel": {
                "title": "Travel & Transit",
                "description": "Bookings, delays, navigation, tolls, and polite requests.",
                "words": [
                    {"id": "tr_1", "term": "layover", "ipa": "/ˈleɪ.oʊ.vər/", "definition": "A short stay between flights at another airport.", "example": "We have a two-hour layover in Vienna."},
                    {"id": "tr_2", "term": "itinerary", "ipa": "/aɪˈtɪn.ər.ər.i/", "definition": "A planned route or schedule for a trip.", "example": "Can you share the final itinerary for the ski trip?"},
                    {"id": "tr_3", "term": "detour", "ipa": "/ˈdiː.tʊər/", "definition": "A longer route taken to avoid roadwork or tolls.", "example": "We took a detour to avoid the highway toll."},
                    {"id": "tr_4", "term": "refund", "ipa": "/ˈriː.fʌnd/", "definition": "Money returned after canceling or returning something.", "example": "They issued a full refund for the delayed train."},
                ],
            },
            "work_tech": {
                "title": "Work & Tech Systems",
                "description": "Incident triage, trade-offs, diagnostics, and status updates.",
                "words": [
                    {"id": "wt_1", "term": "bottleneck", "ipa": "/ˈbɒt.əl.nek/", "definition": "A point of congestion that slows down a system.", "example": "Disk I/O became the main bottleneck during peak load."},
                    {"id": "wt_2", "term": "workaround", "ipa": "/ˈwɜːk.ə.raʊnd/", "definition": "A temporary method to bypass a bug or limitation.", "example": "We deployed a workaround until the patch arrives."},
                    {"id": "wt_3", "term": "trade-off", "ipa": "/ˈtreɪd.ɒf/", "definition": "A compromise between two competing qualities.", "example": "Lower latency was a trade-off against higher cost."},
                    {"id": "wt_4", "term": "fallback", "ipa": "/ˈfɔːl.bæk/", "definition": "A backup plan or secondary mechanism.", "example": "If the live stream drops, use the REST fallback."},
                ],
            },
            "health_home": {
                "title": "Home & Maintenance",
                "description": "Repairs, heating, tools, warranties, and troubleshooting.",
                "words": [
                    {"id": "hh_1", "term": "draft", "ipa": "/drɑːft/", "definition": "An unwanted current of cool air in a room.", "example": "You can feel a draft near the old window frame."},
                    {"id": "hh_2", "term": "sealant", "ipa": "/ˈsiː.lənt/", "definition": "Substance used to close gaps and prevent leaks.", "example": "Apply weatherproof sealant around the flashing."},
                    {"id": "hh_3", "term": "intermittent", "ipa": "/ˌɪn.təˈmɪt.ənt/", "definition": "Stopping and starting at irregular intervals.", "example": "The tailgate has an intermittent stop issue."},
                    {"id": "hh_4", "term": "warranty", "ipa": "/ˈwɒr.ən.ti/", "definition": "Written guarantee of repair or replacement.", "example": "Is the inverter still covered by warranty?"},
                ],
            },
        },
    },
    "advanced": {
        "band_label": "Levels 8–10 (C1–C2)",
        "modules": {
            "nuance_argument": {
                "title": "Nuance & Argumentation",
                "description": "Hedging, caveats, precision, and executive phrasing.",
                "words": [
                    {"id": "na_1", "term": "caveat", "ipa": "/ˈkæv.i.æt/", "definition": "A warning or condition attached to a statement.", "example": "That latency figure comes with a hardware caveat."},
                    {"id": "na_2", "term": "corroborate", "ipa": "/kəˈrɒb.ə.reɪt/", "definition": "Confirm or support a claim with evidence.", "example": "The sensor logs corroborate your diagnosis."},
                    {"id": "na_3", "term": "pragmatic", "ipa": "/præɡˈmæt.ɪk/", "definition": "Focused on practical results rather than theory.", "example": "A PWA is a pragmatic choice without Xcode."},
                    {"id": "na_4", "term": "ambiguity", "ipa": "/ˌæm.bɪˈɡjuː.ə.ti/", "definition": "Uncertainty from having more than one possible meaning.", "example": "Strict schemas remove ambiguity in tool calls."},
                ],
            },
            "idioms_precision": {
                "title": "Idioms & Precision",
                "description": "High-register collocations and concise operational idioms.",
                "words": [
                    {"id": "ip_1", "term": "rule of thumb", "ipa": "/ruːl əv θʌm/", "definition": "A practical, approximate guideline.", "example": "As a rule of thumb, test one variable at a time."},
                    {"id": "ip_2", "term": "in hindsight", "ipa": "/ɪn ˈhaɪnd.saɪt/", "definition": "Understanding a past event only after it happens.", "example": "In hindsight, we should have logged raw events."},
                    {"id": "ip_3", "term": "stopgap", "ipa": "/ˈstɒp.ɡæp/", "definition": "A temporary measure until a permanent fix is ready.", "example": "Manual restarts were only a stopgap."},
                    {"id": "ip_4", "term": "idempotent", "ipa": "/ˌaɪ.demˈpoʊ.tənt/", "definition": "Producing the same result if repeated multiple times.", "example": "Retry handlers should be idempotent."},
                ],
            },
        },
    },
}


def get_band_key(level: int) -> str:
    if level <= 3:
        return "foundation"
    if level <= 7:
        return "intermediate"
    return "advanced"


def get_learning_band(level: int, learning_language: str = "en") -> dict:
    language = normalize_language(learning_language)
    bands = VOCAB_BANKS_BY_BAND if language == "en" else LEARNING_CONTENT[language]
    return bands[get_band_key(clamp_level(level, 5))]


def get_modules_for_level(level: int, learning_language: str = "en") -> dict:
    return get_learning_band(level, learning_language)["modules"]


def find_vocab_word(module_key: str, word_id: str, learning_language: str = "en") -> Optional[dict]:
    language = normalize_language(learning_language)
    bands = VOCAB_BANKS_BY_BAND if language == "en" else LEARNING_CONTENT[language]
    for band in bands.values():
        mod = band["modules"].get(module_key)
        if mod:
            for w in mod["words"]:
                if w["id"] == word_id:
                    return w
    return None


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso_now() -> str:
    return now_utc().isoformat()


def clamp_level(value: object, default: int = 5) -> int:
    try:
        num = int(value)
    except (TypeError, ValueError):
        return default
    return max(1, min(10, num))


def normalize_language(value: object, default: str = "en") -> str:
    language = str(value or default).strip().lower()
    return language if language in LANGUAGE_NAMES else default


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with get_db() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                created_at TEXT NOT NULL,
                last_seen_at TEXT
            );

            CREATE TABLE IF NOT EXISTS sessions (
                token TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                expires_at TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS error_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                original TEXT NOT NULL,
                correction TEXT NOT NULL,
                explanation TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'grammar',
                ipa_hint TEXT NOT NULL DEFAULT '',
                learning_language TEXT NOT NULL DEFAULT 'en',
                level INTEGER NOT NULL DEFAULT 5,
                grammar_focus INTEGER NOT NULL DEFAULT 6,
                pronunciation_focus INTEGER NOT NULL DEFAULT 6,
                review_count INTEGER NOT NULL DEFAULT 0,
                streak INTEGER NOT NULL DEFAULT 0,
                mastered INTEGER NOT NULL DEFAULT 0,
                next_review_at TEXT,
                created_at TEXT NOT NULL,
                last_reviewed_at TEXT
            );

            CREATE TABLE IF NOT EXISTS vocab_progress (
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                module_key TEXT NOT NULL,
                word_id TEXT NOT NULL,
                learning_language TEXT NOT NULL DEFAULT 'en',
                mastery_score INTEGER NOT NULL DEFAULT 0,
                verified_checks INTEGER NOT NULL DEFAULT 0,
                last_feedback TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL,
                PRIMARY KEY (user_id, word_id)
            );

            CREATE TABLE IF NOT EXISTS vocabulary_test_sessions (
                id TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                category_key TEXT NOT NULL,
                questions_json TEXT NOT NULL,
                started_at TEXT NOT NULL,
                completed_at TEXT,
                duration_sec REAL,
                correct INTEGER,
                total INTEGER,
                level INTEGER
            );
            CREATE INDEX IF NOT EXISTS idx_vocabulary_test_user_category
                ON vocabulary_test_sessions(user_id, category_key, completed_at);

            CREATE TABLE IF NOT EXISTS usage_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
                feature TEXT NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                duration_sec REAL,
                created_at TEXT NOT NULL,
                learning_language TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_usage_events_feature ON usage_events(feature);
            CREATE INDEX IF NOT EXISTS idx_usage_events_user ON usage_events(user_id);
            CREATE INDEX IF NOT EXISTS idx_usage_events_created ON usage_events(created_at);

            CREATE TABLE IF NOT EXISTS tutor_sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                level INTEGER NOT NULL DEFAULT 5,
                grammar_focus INTEGER NOT NULL DEFAULT 6,
                pronunciation_focus INTEGER NOT NULL DEFAULT 6,
                learning_language TEXT NOT NULL DEFAULT 'en',
                drills_triggered INTEGER NOT NULL DEFAULT 0,
                errors_logged INTEGER NOT NULL DEFAULT 0,
                audio_chunks_in INTEGER NOT NULL DEFAULT 0,
                audio_chunks_out INTEGER NOT NULL DEFAULT 0,
                started_at TEXT NOT NULL,
                ended_at TEXT,
                duration_sec REAL
            );
            CREATE INDEX IF NOT EXISTS idx_tutor_sessions_user ON tutor_sessions(user_id);
            CREATE INDEX IF NOT EXISTS idx_tutor_sessions_started ON tutor_sessions(started_at);
            """
        )
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(vocab_progress)").fetchall()}
        if "verified_checks" not in cols:
            conn.execute("ALTER TABLE vocab_progress ADD COLUMN verified_checks INTEGER NOT NULL DEFAULT 0")
        if "last_feedback" not in cols:
            conn.execute("ALTER TABLE vocab_progress ADD COLUMN last_feedback TEXT NOT NULL DEFAULT ''")
        if "learning_language" not in cols:
            conn.execute("ALTER TABLE vocab_progress ADD COLUMN learning_language TEXT NOT NULL DEFAULT 'en'")
        error_cols = {r["name"] for r in conn.execute("PRAGMA table_info(error_logs)").fetchall()}
        if "learning_language" not in error_cols:
            conn.execute("ALTER TABLE error_logs ADD COLUMN learning_language TEXT NOT NULL DEFAULT 'en'")
        session_cols = {r["name"] for r in conn.execute("PRAGMA table_info(tutor_sessions)").fetchall()}
        if "learning_language" not in session_cols:
            conn.execute("ALTER TABLE tutor_sessions ADD COLUMN learning_language TEXT NOT NULL DEFAULT 'en'")
        event_cols = {r["name"] for r in conn.execute("PRAGMA table_info(usage_events)").fetchall()}
        if "learning_language" not in event_cols:
            conn.execute("ALTER TABLE usage_events ADD COLUMN learning_language TEXT")
        user_cols = {r["name"] for r in conn.execute("PRAGMA table_info(users)").fetchall()}
        if "last_seen_at" not in user_cols:
            conn.execute("ALTER TABLE users ADD COLUMN last_seen_at TEXT")


def record_usage(
    user_id: Optional[int],
    feature: str,
    detail: str = "",
    duration_sec: Optional[float] = None,
    learning_language: Optional[str] = None,
) -> None:
    ts = iso_now()
    try:
        with get_db() as conn:
            conn.execute(
                "INSERT INTO usage_events (user_id, feature, detail, duration_sec, created_at, learning_language) VALUES (?, ?, ?, ?, ?, ?)",
                (user_id, feature, str(detail)[:200], duration_sec, ts, normalize_language(learning_language) if learning_language else None),
            )
            if user_id is not None:
                conn.execute("UPDATE users SET last_seen_at = ? WHERE id = ?", (ts, user_id))
    except sqlite3.Error as exc:
        print(f"Usage logging error: {exc}")


def touch_user(user_id: int) -> None:
    try:
        with get_db() as conn:
            conn.execute("UPDATE users SET last_seen_at = ? WHERE id = ?", (iso_now(), user_id))
    except sqlite3.Error:
        pass


def is_admin_user(user: dict) -> bool:
    username = str(user.get("username") or "").strip().lower()
    if ADMIN_USERS:
        return username in ADMIN_USERS
    with get_db() as conn:
        row = conn.execute("SELECT MIN(id) AS min_id FROM users").fetchone()
    return bool(row and row["min_id"] is not None and user.get("id") == row["min_id"])


def start_tutor_session_record(user_id: int, meta: dict) -> int:
    with get_db() as conn:
        cur = conn.execute(
            """
            INSERT INTO tutor_sessions (user_id, level, grammar_focus, pronunciation_focus, learning_language, started_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                user_id,
                clamp_level(meta.get("level"), 5),
                clamp_level(meta.get("grammar_focus"), 6),
                clamp_level(meta.get("pronunciation_focus"), 6),
                normalize_language(meta.get("learning_language")),
                iso_now(),
            ),
        )
        return int(cur.lastrowid)


def finish_tutor_session_record(
    session_id: int,
    user_id: int,
    started_at: datetime,
    stats: dict,
) -> None:
    duration = max(0.0, round((now_utc() - started_at).total_seconds(), 2))
    try:
        with get_db() as conn:
            conn.execute(
                """
                UPDATE tutor_sessions
                SET ended_at = ?, duration_sec = ?, drills_triggered = ?,
                    errors_logged = ?, audio_chunks_in = ?, audio_chunks_out = ?
                WHERE id = ?
                """,
                (
                    iso_now(),
                    duration,
                    stats.get("drills", 0),
                    stats.get("errors", 0),
                    stats.get("audio_in", 0),
                    stats.get("audio_out", 0),
                    session_id,
                ),
            )
    except sqlite3.Error as exc:
        print(f"Tutor session update error: {exc}")
    record_usage(
        user_id,
        "voice_session",
        f"lvl={stats.get('level', 5)} drills={stats.get('drills', 0)} errors={stats.get('errors', 0)}",
        duration_sec=duration,
        learning_language=stats.get("learning_language"),
    )


@app.on_event("startup")
def on_startup() -> None:
    init_db()


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000)
    return f"{salt}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        salt, expected_hex = stored.split("$", 1)
    except ValueError:
        return False
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000)
    return hmac.compare_digest(digest.hex(), expected_hex)


def get_user_by_token(token: Optional[str]) -> Optional[dict]:
    if not token:
        return None
    with get_db() as conn:
        row = conn.execute(
            """
            SELECT u.id, u.username, s.expires_at
            FROM sessions s
            JOIN users u ON u.id = s.user_id
            WHERE s.token = ?
            """,
            (token,),
        ).fetchone()
        if not row:
            return None
        if datetime.fromisoformat(row["expires_at"]) <= now_utc():
            conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
            return None
        return {"id": row["id"], "username": row["username"]}


def is_secure_request(request: Request) -> bool:
    forwarded_proto = request.headers.get("x-forwarded-proto", "")
    if forwarded_proto:
        first_proto = forwarded_proto.split(",")[0].strip().lower()
        return first_proto == "https"
    return request.url.scheme == "https"


def get_or_create_ingress_user(username: str) -> dict:
    clean_name = re.sub(r"[^a-z0-9._-]", "_", username.strip().lower()).strip("_")[:40]
    if len(clean_name) < 2:
        clean_name = "ha_user"
    with get_db() as conn:
        row = conn.execute("SELECT id, username FROM users WHERE username = ?", (clean_name,)).fetchone()
        if row:
            return {"id": row["id"], "username": row["username"], "ingress_user": True}
        random_pw_hash = hash_password(secrets.token_urlsafe(32))
        cur = conn.execute(
            "INSERT INTO users (username, password_hash, created_at) VALUES (?, ?, ?)",
            (clean_name, random_pw_hash, iso_now()),
        )
        return {"id": int(cur.lastrowid), "username": clean_name, "ingress_user": True}


def get_trusted_ingress_user(headers, client_host: Optional[str]) -> Optional[dict]:
    if not TRUST_INGRESS_USER or not client_host or client_host not in INGRESS_TRUSTED_IPS:
        return None
    remote_user = (headers.get("x-remote-user-name") or headers.get("x-remote-user") or "").strip()
    if not remote_user:
        return None
    return get_or_create_ingress_user(remote_user)


def require_user(
    request: Request,
    session_token: Optional[str] = Cookie(default=None, alias=SESSION_COOKIE),
) -> dict:
    client_host = request.client.host if request.client else None
    ingress_user = get_trusted_ingress_user(request.headers, client_host)
    if ingress_user:
        touch_user(ingress_user["id"])
        return {**ingress_user, "is_admin": is_admin_user(ingress_user)}
    user = get_user_by_token(session_token)
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    touch_user(user["id"])
    return {**user, "is_admin": is_admin_user(user)}


def require_admin(user: dict = Depends(require_user)) -> dict:
    if not user.get("is_admin"):
        raise HTTPException(status_code=403, detail="Admin access required")
    return user


class AuthPayload(BaseModel):
    username: str = Field(min_length=2, max_length=40)
    password: str = Field(min_length=4, max_length=128)


class ErrorReviewPayload(BaseModel):
    outcome: str = Field(pattern="^(again|good|mastered)$")


class VocabCheckPayload(BaseModel):
    module_key: str
    word_id: str
    learning_language: str = "en"
    attempt: str = Field(min_length=2, max_length=500)


class VocabularyTestStartPayload(BaseModel):
    category_key: str = Field(pattern=r"^[a-z0-9_]{1,60}$")


class VocabularyTestFinishPayload(BaseModel):
    session_id: str = Field(min_length=32, max_length=100)
    answers: dict[str, str] = Field(min_length=1, max_length=20)


class PronunciationCheckPayload(BaseModel):
    target_sentence: str = Field(min_length=2, max_length=500)
    attempt: str = Field(min_length=1, max_length=500)
    learning_language: str = "en"
    pass_threshold: int = Field(default=90, ge=70, le=100)


def set_session_cookie(response: Response, user_id: int, secure: bool = False) -> None:
    token = secrets.token_urlsafe(32)
    expires = now_utc() + timedelta(days=SESSION_TTL_DAYS)
    with get_db() as conn:
        conn.execute(
            "INSERT INTO sessions (token, user_id, expires_at, created_at) VALUES (?, ?, ?, ?)",
            (token, user_id, expires.isoformat(), iso_now()),
        )
    response.set_cookie(
        key=SESSION_COOKIE,
        value=token,
        httponly=True,
        samesite="lax",
        secure=secure,
        max_age=SESSION_TTL_DAYS * 86400,
        path="/",
    )


@app.post("/api/auth/register")
def register(payload: AuthPayload, request: Request, response: Response) -> dict:
    username = payload.username.strip().lower()
    if len(username) < 2:
        raise HTTPException(status_code=400, detail="Username must be at least 2 characters.")
    ts = iso_now()
    with get_db() as conn:
        existing = conn.execute("SELECT id FROM users WHERE username = ?", (username,)).fetchone()
        if existing:
            raise HTTPException(status_code=409, detail="That username is already taken. Try logging in.")
        cur = conn.execute(
            "INSERT INTO users (username, password_hash, created_at, last_seen_at) VALUES (?, ?, ?, ?)",
            (username, hash_password(payload.password), ts, ts),
        )
        user_id = cur.lastrowid
    set_session_cookie(response, user_id, secure=is_secure_request(request))
    record_usage(user_id, "register")
    user_info = {"id": user_id, "username": username}
    return {**user_info, "is_admin": is_admin_user(user_info)}


@app.post("/api/auth/login")
def login(payload: AuthPayload, request: Request, response: Response) -> dict:
    username = payload.username.strip().lower()
    with get_db() as conn:
        row = conn.execute(
            "SELECT id, username, password_hash FROM users WHERE username = ?",
            (username,),
        ).fetchone()
        if not row or not verify_password(payload.password, row["password_hash"]):
            raise HTTPException(status_code=401, detail="Invalid username or password.")
    set_session_cookie(response, row["id"], secure=is_secure_request(request))
    record_usage(row["id"], "login")
    user_info = {"id": row["id"], "username": row["username"]}
    return {**user_info, "is_admin": is_admin_user(user_info)}


@app.post("/api/auth/logout")
def logout(
    request: Request,
    response: Response,
    session_token: Optional[str] = Cookie(default=None, alias=SESSION_COOKIE),
) -> dict:
    user = get_user_by_token(session_token)
    if session_token:
        with get_db() as conn:
            conn.execute("DELETE FROM sessions WHERE token = ?", (session_token,))
    if user:
        record_usage(user["id"], "logout")
    response.delete_cookie(SESSION_COOKIE, path="/", secure=is_secure_request(request))
    return {"ok": True}


@app.get("/api/auth/me")
def me(user: dict = Depends(require_user)) -> dict:
    return user


@app.get("/api/health")
def health() -> dict:
    return {"status": "ok"}


def save_error_to_db(user_id: int, error_data: dict, meta: dict) -> int:
    original = str(error_data.get("original") or "").strip()
    correction = str(error_data.get("correction") or "").strip()
    explanation = str(error_data.get("explanation") or error_data.get("explanation_pl") or "").strip()
    category = str(error_data.get("category") or "grammar").strip()
    ipa_hint = str(error_data.get("ipa_hint") or "").strip()
    ts = iso_now()
    with get_db() as conn:
        cur = conn.execute(
            """
            INSERT INTO error_logs (
                user_id, original, correction, explanation, category, ipa_hint,
                learning_language, level, grammar_focus, pronunciation_focus, next_review_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                user_id,
                original,
                correction,
                explanation,
                category,
                ipa_hint,
                normalize_language(meta.get("learning_language")),
                clamp_level(meta.get("level"), 5),
                clamp_level(meta.get("grammar_focus"), 6),
                clamp_level(meta.get("pronunciation_focus"), 6),
                ts,
                ts,
            ),
        )
        return int(cur.lastrowid)


@app.get("/api/errors")
def list_errors(
    limit: int = 100,
    only_unmastered: bool = False,
    learning_language: str = "en",
    user: dict = Depends(require_user),
) -> dict:
    safe_limit = max(1, min(limit, 500))
    where = "WHERE user_id = ? AND learning_language = ?"
    params: list = [user["id"], normalize_language(learning_language)]
    if only_unmastered:
        where += " AND mastered = 0"
    with get_db() as conn:
        rows = conn.execute(
            f"""
            SELECT id, original, correction, explanation, category, ipa_hint,
                   learning_language, level, grammar_focus, pronunciation_focus, review_count,
                   streak, mastered, next_review_at, created_at, last_reviewed_at
            FROM error_logs
            {where}
            ORDER BY mastered ASC, id DESC
            LIMIT ?
            """,
            (*params, safe_limit),
        ).fetchall()
    items = [dict(r) for r in rows]
    unmastered_count = sum(1 for x in items if not x["mastered"])
    return {"count": len(items), "unmastered_count": unmastered_count, "items": items}


@app.get("/api/errors/export.csv")
def export_errors_csv(learning_language: str = "en", user: dict = Depends(require_user)) -> PlainTextResponse:
    learning_language = normalize_language(learning_language)
    with get_db() as conn:
        rows = conn.execute(
            """
            SELECT id, category, original, correction, ipa_hint, explanation,
                   learning_language, level, review_count, streak, mastered, created_at
            FROM error_logs
            WHERE user_id = ? AND learning_language = ?
            ORDER BY id DESC
            """,
            (user["id"], learning_language),
        ).fetchall()
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["id", "category", "original", "correction", "ipa_hint", "explanation", "learning_language", "level", "reviews", "streak", "mastered", "created_at"])
    for r in rows:
        writer.writerow([r[k] for k in r.keys()])
    record_usage(user["id"], "errors_export_csv", f"rows={len(rows)}", learning_language=learning_language)
    return PlainTextResponse(
        content=buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="tutor_errors.csv"'},
    )


@app.delete("/api/errors")
def clear_errors(learning_language: str = "en", user: dict = Depends(require_user)) -> dict:
    learning_language = normalize_language(learning_language)
    with get_db() as conn:
        cur = conn.execute("DELETE FROM error_logs WHERE user_id = ? AND learning_language = ?", (user["id"], learning_language))
    record_usage(user["id"], "errors_clear", f"deleted={cur.rowcount}", learning_language=learning_language)
    return {"deleted": cur.rowcount}


@app.post("/api/errors/{error_id}/review")
def review_error(
    error_id: int,
    payload: ErrorReviewPayload,
    user: dict = Depends(require_user),
) -> dict:
    with get_db() as conn:
        row = conn.execute(
            "SELECT id, category, review_count, streak, mastered, learning_language FROM error_logs WHERE id = ? AND user_id = ?",
            (error_id, user["id"]),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Error entry not found")

        review_count = row["review_count"] + 1
        if payload.outcome == "again":
            streak = 0
            mastered = 0
            next_review = now_utc() + timedelta(hours=2)
        elif payload.outcome == "good":
            streak = row["streak"] + 1
            mastered = 1 if streak >= 2 else 0
            next_review = now_utc() + timedelta(days=2 if mastered else 1)
        else:
            streak = max(row["streak"] + 1, 3)
            mastered = 1
            next_review = now_utc() + timedelta(days=7)

        ts = iso_now()
        conn.execute(
            """
            UPDATE error_logs
            SET review_count = ?, streak = ?, mastered = ?, next_review_at = ?, last_reviewed_at = ?
            WHERE id = ? AND user_id = ?
            """,
            (review_count, streak, mastered, next_review.isoformat(), ts, error_id, user["id"]),
        )
    record_usage(
        user["id"],
        "error_review",
        f"{row['category']}:{payload.outcome}",
        learning_language=row["learning_language"],
    )
    return {
        "id": error_id,
        "review_count": review_count,
        "streak": streak,
        "mastered": mastered,
        "next_review_at": next_review.isoformat(),
    }


def mastery_rating_label(pct: float, checked_words: int, total_words: int) -> str:
    if checked_words == 0:
        return "Unchecked"
    if pct >= 85 and checked_words == total_words:
        return "Verified Mastered"
    if pct >= 65:
        return "Proficient"
    if pct >= 35:
        return "Developing"
    return "Needs Practice"


@app.get("/api/vocab/modules")
def get_vocab_modules(
    level: int = 5,
    learning_language: str = "en",
    user: dict = Depends(require_user),
) -> dict:
    lvl = clamp_level(level, 5)
    learning_language = normalize_language(learning_language)
    band = get_learning_band(lvl, learning_language)
    modules_cfg = band["modules"]

    with get_db() as conn:
        rows = conn.execute(
            "SELECT word_id, mastery_score, verified_checks, last_feedback, updated_at FROM vocab_progress WHERE user_id = ? AND learning_language = ?",
            (user["id"], learning_language),
        ).fetchall()
    progress_map = {r["word_id"]: dict(r) for r in rows}

    modules_out = []
    for key, mod in modules_cfg.items():
        words_out = []
        scores = []
        checked_words = 0
        for w in mod["words"]:
            prog = progress_map.get(
                w["id"],
                {"mastery_score": 0, "verified_checks": 0, "last_feedback": "", "updated_at": None},
            )
            scores.append(prog["mastery_score"])
            if prog["verified_checks"] > 0:
                checked_words += 1
            words_out.append({**w, **prog})
        pct = round(sum(scores) / max(1, len(scores)), 1)
        modules_out.append(
            {
                "key": key,
                "title": mod["title"],
                "description": mod["description"],
                "mastery_pct": pct,
                "checked_words": checked_words,
                "total_words": len(mod["words"]),
                "rating": mastery_rating_label(pct, checked_words, len(mod["words"])),
                "words": words_out,
            }
        )
    return {"level": lvl, "learning_language": learning_language, "band_label": band["band_label"], "modules": modules_out}


def _vocab_test_category(category_key: str) -> Optional[dict]:
    return next((category for category in VOCAB_TEST_CATALOG if category["id"] == category_key), None)


def _vocab_test_level(accuracy: float) -> int:
    return max(1, min(10, int((accuracy + 9) // 10)))


def _vocab_test_progress(conn: sqlite3.Connection, user_id: int) -> list[dict]:
    rows = conn.execute(
        """
        SELECT category_key, COUNT(*) AS tests,
               COALESCE(SUM(correct), 0) AS correct,
               COALESCE(SUM(total), 0) AS questions,
               COALESCE(SUM(duration_sec), 0) AS duration_sec,
               MAX(completed_at) AS last_test_at
        FROM vocabulary_test_sessions
        WHERE user_id = ? AND completed_at IS NOT NULL
        GROUP BY category_key
        """,
        (user_id,),
    ).fetchall()
    progress_by_category = {row["category_key"]: row for row in rows}

    progress = []
    for category in VOCAB_TEST_CATALOG:
        row = progress_by_category.get(category["id"])
        questions = int(row["questions"] or 0) if row else 0
        correct = int(row["correct"] or 0) if row else 0
        accuracy = round(correct / questions * 100, 1) if questions else 0.0
        level = _vocab_test_level(accuracy) if questions else 0
        progress.append(
            {
                "category_key": category["id"],
                "title": category["title"],
                "subcategory_count": len(category["subcategories"]),
                "word_count": sum(len(subcategory["words"]) for subcategory in category["subcategories"]),
                "tests": int(row["tests"] or 0) if row else 0,
                "questions_answered": questions,
                "correct_answers": correct,
                "accuracy": accuracy,
                "level": level,
                "time_spent_sec": round(float(row["duration_sec"] or 0), 1) if row else 0.0,
                "last_test_at": row["last_test_at"] if row else None,
            }
        )
    return progress


def _normalize_test_answer(value: str) -> str:
    return " ".join(re.sub(r"[^\w\s]", " ", value.casefold(), flags=re.UNICODE).split())


def _vocab_test_accepted_terms(hint: str) -> set[str]:
    normalized_hint = _normalize_test_answer(hint)
    return {
        _normalize_test_answer(word["term"])
        for word in VOCAB_TEST_WORDS
        if _normalize_test_answer(word["hint"]) == normalized_hint
    }


@app.get("/api/vocabulary-test/catalog")
def get_vocabulary_test_catalog(user: dict = Depends(require_user)) -> dict:
    with get_db() as conn:
        progress = _vocab_test_progress(conn, user["id"])
        history_rows = conn.execute(
            """
            SELECT substr(completed_at, 1, 10) AS day, category_key,
                   COUNT(*) AS tests, SUM(correct) AS correct, SUM(total) AS questions,
                   COALESCE(SUM(duration_sec), 0) AS duration_sec
            FROM vocabulary_test_sessions
            WHERE user_id = ? AND completed_at IS NOT NULL
            GROUP BY day, category_key
            ORDER BY day
            """,
            (user["id"],),
        ).fetchall()
    return {
        "categories": [
            {
                "id": category["id"],
                "title": category["title"],
                "subcategories": [
                    {
                        "id": subcategory["id"],
                        "title": subcategory["title"],
                        "words": len(subcategory["words"]),
                    }
                    for subcategory in category["subcategories"]
                ],
            }
            for category in VOCAB_TEST_CATALOG
        ],
        "progress": progress,
        "history": [
            {
                "date": row["day"],
                "category_key": row["category_key"],
                "tests": int(row["tests"] or 0),
                "correct_answers": int(row["correct"] or 0),
                "questions_answered": int(row["questions"] or 0),
                "accuracy": round(int(row["correct"] or 0) / int(row["questions"] or 1) * 100, 1),
                "time_spent_sec": round(float(row["duration_sec"] or 0), 1),
            }
            for row in history_rows
        ],
    }


@app.post("/api/vocabulary-test/start")
def start_vocabulary_test(
    payload: VocabularyTestStartPayload,
    user: dict = Depends(require_user),
) -> dict:
    category = _vocab_test_category(payload.category_key)
    if not category:
        raise HTTPException(status_code=404, detail="Vocabulary category not found.")

    questions = []
    for subcategory in category["subcategories"]:
        word = random.choice(subcategory["words"])
        questions.append(
            {
                "id": word["id"],
                "subcategory": subcategory["title"],
                "hint": word["hint"],
                "term": word["term"],
            }
        )
    random.shuffle(questions)
    session_id = secrets.token_urlsafe(24)
    started_at = iso_now()
    with get_db() as conn:
        conn.execute(
            """
            INSERT INTO vocabulary_test_sessions (id, user_id, category_key, questions_json, started_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (session_id, user["id"], category["id"], json.dumps(questions, ensure_ascii=False), started_at),
        )
    return {
        "session_id": session_id,
        "category_key": category["id"],
        "category_title": category["title"],
        "questions": [
            {"id": question["id"], "subcategory": question["subcategory"], "hint": question["hint"]}
            for question in questions
        ],
    }


@app.post("/api/vocabulary-test/finish")
def finish_vocabulary_test(
    payload: VocabularyTestFinishPayload,
    user: dict = Depends(require_user),
) -> dict:
    if any(len(answer) > 100 for answer in payload.answers.values()):
        raise HTTPException(status_code=422, detail="Answers must be 100 characters or fewer.")
    with get_db() as conn:
        session = conn.execute(
            """
            SELECT category_key, questions_json, started_at
            FROM vocabulary_test_sessions
            WHERE id = ? AND user_id = ? AND completed_at IS NULL
            """,
            (payload.session_id, user["id"]),
        ).fetchone()
        if not session:
            raise HTTPException(status_code=404, detail="Active vocabulary test not found.")
        questions = json.loads(session["questions_json"])
        expected_ids = {question["id"] for question in questions}
        if set(payload.answers) != expected_ids:
            raise HTTPException(status_code=422, detail="Submit one answer for every test question.")

        results = []
        correct = 0
        for question in questions:
            accepted_terms = _vocab_test_accepted_terms(question["hint"])
            is_correct = _normalize_test_answer(payload.answers[question["id"]]) in accepted_terms
            correct += int(is_correct)
            results.append(
                {
                    "id": question["id"],
                    "hint": question["hint"],
                    "answer": question["term"],
                    "correct": is_correct,
                }
            )
        total = len(questions)
        accuracy = round(correct / total * 100, 1)
        level = _vocab_test_level(accuracy)
        started_at = datetime.fromisoformat(session["started_at"])
        duration_sec = round(max(0.0, min(3600.0, (now_utc() - started_at).total_seconds())), 1)
        completed_at = iso_now()
        updated = conn.execute(
            """
            UPDATE vocabulary_test_sessions
            SET completed_at = ?, duration_sec = ?, correct = ?, total = ?, level = ?
            WHERE id = ? AND user_id = ? AND completed_at IS NULL
            """,
            (completed_at, duration_sec, correct, total, level, payload.session_id, user["id"]),
        )
        if updated.rowcount != 1:
            raise HTTPException(status_code=409, detail="This vocabulary test has already been completed.")
        progress = _vocab_test_progress(conn, user["id"])

    record_usage(
        user["id"],
        "vocabulary_test",
        f"{session['category_key']}:{correct}/{total}",
        duration_sec=duration_sec,
        learning_language="en",
    )
    category_progress = next(item for item in progress if item["category_key"] == session["category_key"])
    return {
        "correct": correct,
        "total": total,
        "accuracy": accuracy,
        "duration_sec": duration_sec,
        "level": category_progress["level"],
        "results": results,
    }


def grade_vocab_attempt_fallback(word: dict, attempt: str, learning_language: str) -> tuple[int, bool, str]:
    token_pattern = r"[^\W_]+"
    term_tokens = {t for t in re.findall(token_pattern, word["term"].lower(), flags=re.UNICODE) if len(t) > 2}
    attempt_tokens = set(re.findall(token_pattern, attempt.lower(), flags=re.UNICODE))
    def_tokens = {t for t in re.findall(token_pattern, word["definition"].lower(), flags=re.UNICODE) if len(t) > 3}

    has_term = bool(term_tokens.intersection(attempt_tokens))
    overlap = len(def_tokens.intersection(attempt_tokens))
    long_enough = len(attempt.split()) >= 4
    score = 15 + (45 if has_term else 0) + (20 if overlap >= 1 else 0) + (15 if long_enough else 0)
    score = min(100, score)
    passed = score >= 65
    templates = {
        "en": ("Verified usage of '{term}' in context (offline check).", "Include '{term}' clearly in a full sentence matching: {definition}"),
        "fr": ("L’emploi de « {term} » dans son contexte est vérifié (contrôle hors ligne).", "Employez clairement « {term} » dans une phrase complète correspondant à cette définition : {definition}"),
        "de": ("Die Verwendung von „{term}“ im Zusammenhang wurde offline geprüft.", "Verwenden Sie „{term}“ in einem vollständigen Satz, der zu dieser Definition passt: {definition}"),
        "es": ("Uso de «{term}» en contexto verificado (comprobación sin conexión).", "Incluye «{term}» claramente en una frase completa que corresponda a esta definición: {definition}"),
    }
    good, retry = templates[normalize_language(learning_language)]
    feedback = (good if passed else retry).format(term=word["term"], definition=word["definition"])
    return score, passed, feedback


def grade_vocab_attempt(word: dict, attempt: str, learning_language: str) -> tuple[int, bool, str]:
    if not GEMINI_API_KEY:
        return grade_vocab_attempt_fallback(word, attempt, learning_language)

    prompt = (
        f"Grade this {LANGUAGE_NAMES[learning_language]} vocabulary recall check strictly as JSON with keys "
        '{"score": 0-100, "passed": true/false, "feedback": "short actionable note"}. '
        f"Write the feedback in {LANGUAGE_NAMES[learning_language]}. "
        f"Target word: {word['term']} ({word['ipa']})\n"
        f"Definition: {word['definition']}\n"
        f"Reference example: {word['example']}\n"
        f"Learner attempt: {attempt}"
    )
    body = json.dumps(
        {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        }
    ).encode("utf-8")
    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{GEMINI_CHECK_MODEL}:generateContent?key={GEMINI_API_KEY}"
    )
    req = urlrequest.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlrequest.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        text = payload["candidates"][0]["content"]["parts"][0]["text"]
        parsed = json.loads(text)
        score = max(0, min(100, int(parsed.get("score", 0))))
        passed = bool(parsed.get("passed", score >= 65))
        feedback = str(parsed.get("feedback") or "").strip() or grade_vocab_attempt_fallback(word, attempt, learning_language)[2]
        return score, passed, feedback
    except (urlerror.URLError, TimeoutError, KeyError, ValueError, TypeError, json.JSONDecodeError):
        return grade_vocab_attempt_fallback(word, attempt, learning_language)


@app.post("/api/vocab/check")
def check_vocab(payload: VocabCheckPayload, user: dict = Depends(require_user)) -> dict:
    learning_language = normalize_language(payload.learning_language)
    word = find_vocab_word(payload.module_key, payload.word_id, learning_language)
    if not word:
        raise HTTPException(status_code=404, detail="Vocabulary item not found")

    attempt = payload.attempt.strip()
    check_score, passed, feedback = grade_vocab_attempt(word, attempt, learning_language)

    with get_db() as conn:
        row = conn.execute(
            "SELECT mastery_score, verified_checks FROM vocab_progress WHERE user_id = ? AND word_id = ? AND learning_language = ?",
            (user["id"], payload.word_id, learning_language),
        ).fetchone()
        prev_score = row["mastery_score"] if row else 0
        prev_checks = row["verified_checks"] if row else 0

        if prev_checks == 0:
            new_score = check_score
        else:
            new_score = round(prev_score * 0.45 + check_score * 0.55)
        new_score = max(0, min(100, int(new_score)))
        new_checks = prev_checks + 1
        ts = iso_now()

        conn.execute(
            """
            INSERT INTO vocab_progress (user_id, module_key, word_id, learning_language, mastery_score, verified_checks, last_feedback, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(user_id, word_id) DO UPDATE SET
                mastery_score = excluded.mastery_score,
                verified_checks = excluded.verified_checks,
                last_feedback = excluded.last_feedback,
                updated_at = excluded.updated_at
            """,
            (user["id"], payload.module_key, payload.word_id, learning_language, new_score, new_checks, feedback, ts),
        )
    record_usage(
        user["id"],
        "vocab_check",
        f"{payload.module_key}:{payload.word_id}:{'passed' if passed else 'failed'}:{check_score}",
        learning_language=learning_language,
    )
    return {
        "word_id": payload.word_id,
        "check_score": check_score,
        "passed": passed,
        "feedback": feedback,
        "mastery_score": new_score,
        "verified_checks": new_checks,
    }


def pick_pronunciation_drill(level: int, index: int = 0, learning_language: str = "en") -> dict:
    learning_language = normalize_language(learning_language)
    band_key = get_band_key(clamp_level(level, 5))
    bank = PRONUNCIATION_DRILL_BANK if learning_language == "en" else LEARNING_CONTENT[learning_language]["pronunciation"]
    items = bank[band_key]
    item = items[index % len(items)]
    return {"band": band_key, "index": index % len(items), "learning_language": learning_language, **item}


def grade_pronunciation_fallback(target: str, attempt: str, threshold: int, learning_language: str) -> tuple[int, bool, str]:
    token_pattern = r"[^\W_']+(?:'[^\W_']+)*"
    target_tokens = re.findall(token_pattern, target.lower(), flags=re.UNICODE)
    attempt_tokens = re.findall(token_pattern, attempt.lower(), flags=re.UNICODE)
    if not target_tokens:
        return 0, False, {
            "en": "No target words found.",
            "fr": "Aucun mot cible trouvé.",
            "de": "Keine Zielwörter gefunden.",
            "es": "No se encontraron palabras objetivo.",
        }[normalize_language(learning_language)]

    target_set = set(target_tokens)
    attempt_set = set(attempt_tokens)
    overlap = len(target_set.intersection(attempt_set)) / len(target_set)
    order_matches = sum(1 for i, tok in enumerate(target_tokens) if i < len(attempt_tokens) and attempt_tokens[i] == tok)
    order_ratio = order_matches / len(target_tokens)
    score = round((overlap * 0.55 + order_ratio * 0.45) * 100)
    score = max(0, min(100, score))
    passed = score >= threshold
    missing = [t for t in target_tokens if t not in attempt_set]
    notes = {
        "en": ("Near-perfect match. Ready for the next sentence.", "Repeat again focusing on missing/unclear words: {words}.", "Repeat again with cleaner word order and stronger stress."),
        "fr": ("Correspondance presque parfaite. Vous pouvez passer à la phrase suivante.", "Répétez en faisant attention aux mots absents ou peu clairs : {words}.", "Répétez en soignant l’ordre des mots et l’accentuation."),
        "de": ("Fast perfekt. Sie können mit dem nächsten Satz weitermachen.", "Wiederholen Sie den Satz und achten Sie besonders auf diese fehlenden oder unklaren Wörter: {words}.", "Wiederholen Sie den Satz mit klarerer Wortfolge und Betonung."),
        "es": ("Casi perfecto. Puedes pasar a la siguiente frase.", "Repite la frase y presta atención a estas palabras que faltan o no están claras: {words}.", "Repite la frase con un orden más claro y mejor acentuación."),
    }
    good_note, missing_note, retry_note = notes[normalize_language(learning_language)]
    note = good_note if passed else missing_note.format(words=", ".join(missing[:4])) if missing else retry_note
    return score, passed, note


def grade_pronunciation_attempt(target: str, attempt: str, threshold: int, learning_language: str) -> tuple[int, bool, str, str]:
    learning_language = normalize_language(learning_language)
    bank = PRONUNCIATION_DRILL_BANK if learning_language == "en" else LEARNING_CONTENT[learning_language]["pronunciation"]
    drill_meta = next((d for b in bank.values() for d in b if d["sentence"] == target), None)
    default_ipa = drill_meta["ipa"] if drill_meta else ""

    if not GEMINI_API_KEY:
        score, passed, note = grade_pronunciation_fallback(target, attempt, threshold, learning_language)
        return score, passed, note, default_ipa

    prompt = (
        f"Score how accurately this learner repetition matches the target {LANGUAGE_NAMES[learning_language]} sentence (pass threshold: {threshold}/100). "
        f"Write concise feedback in {LANGUAGE_NAMES[learning_language]}. "
        "Return strict JSON: "
        '{"score": 0-100, "passed": true/false, "ipa": "/.../", "feedback": "concise coaching note"}. '
        f"Target: {target}\nAttempt: {attempt}"
    )
    body = json.dumps(
        {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        }
    ).encode("utf-8")
    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{GEMINI_CHECK_MODEL}:generateContent?key={GEMINI_API_KEY}"
    )
    req = urlrequest.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlrequest.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        text = payload["candidates"][0]["content"]["parts"][0]["text"]
        parsed = json.loads(text)
        score = max(0, min(100, int(parsed.get("score", 0))))
        passed = bool(parsed.get("passed", score >= threshold))
        ipa = str(parsed.get("ipa") or default_ipa).strip()
        feedback = str(parsed.get("feedback") or "").strip() or "Repeat until it is crisp."
        return score, passed, feedback, ipa
    except (urlerror.URLError, TimeoutError, KeyError, ValueError, TypeError, json.JSONDecodeError):
        score, passed, note = grade_pronunciation_fallback(target, attempt, threshold, learning_language)
        return score, passed, note, default_ipa


@app.get("/api/pronunciation/next")
def next_pronunciation_drill(
    level: int = 5,
    index: int = 0,
    learning_language: str = "en",
    user: dict = Depends(require_user),
) -> dict:
    return pick_pronunciation_drill(clamp_level(level, 5), max(0, index), normalize_language(learning_language))


@app.post("/api/pronunciation/check")
def check_pronunciation(payload: PronunciationCheckPayload, user: dict = Depends(require_user)) -> dict:
    target = payload.target_sentence.strip()
    attempt = payload.attempt.strip()
    learning_language = normalize_language(payload.learning_language)
    score, passed, feedback, ipa = grade_pronunciation_attempt(target, attempt, payload.pass_threshold, learning_language)
    if not passed:
        save_error_to_db(
            user["id"],
            {
                "original": attempt,
                "correction": target,
                "explanation": f"Pronunciation drill ({score}/{payload.pass_threshold}): {feedback}",
                "category": "pronunciation",
                "ipa_hint": ipa,
            },
            {"level": 5, "grammar_focus": 5, "pronunciation_focus": 10, "learning_language": learning_language},
        )
    record_usage(
        user["id"],
        "pronunciation_check",
        f"{'passed' if passed else 'failed'}:{score}",
        learning_language=learning_language,
    )
    return {
        "score": score,
        "passed": passed,
        "ipa": ipa,
        "feedback": feedback,
        "next_action": "next_sentence" if passed else "repeat_until_perfect",
    }


def _safe_avg(values: list) -> float:
    return round(sum(values) / len(values), 1) if values else 0.0


def _collect_admin_overview() -> dict:
    now = now_utc()
    cutoff_24h = (now - timedelta(hours=24)).isoformat()
    cutoff_7d = (now - timedelta(days=7)).isoformat()
    now_iso = now.isoformat()
    days = [(now - timedelta(days=i)).date().isoformat() for i in range(29, -1, -1)]

    with get_db() as conn:
        user_rows = conn.execute(
            "SELECT id, username, created_at, last_seen_at FROM users ORDER BY id ASC"
        ).fetchall()
        min_user_id = user_rows[0]["id"] if user_rows else None

        active_sess_map = {
            r["user_id"]: r["cnt"]
            for r in conn.execute(
                "SELECT user_id, COUNT(*) AS cnt FROM sessions WHERE expires_at > ? GROUP BY user_id",
                (now_iso,),
            ).fetchall()
        }

        tutor_sess_by_user = {
            r["user_id"]: dict(r)
            for r in conn.execute(
                """
                SELECT user_id,
                       COUNT(*) AS cnt,
                       COALESCE(SUM(duration_sec), 0) AS total_sec,
                       COALESCE(SUM(drills_triggered), 0) AS drills
                FROM tutor_sessions
                GROUP BY user_id
                """
            ).fetchall()
        }

        err_by_user = {
            r["user_id"]: dict(r)
            for r in conn.execute(
                """
                SELECT user_id,
                       COUNT(*) AS total,
                       COALESCE(SUM(mastered), 0) AS mastered,
                       COALESCE(SUM(review_count), 0) AS reviews
                FROM error_logs
                GROUP BY user_id
                """
            ).fetchall()
        }

        vocab_by_user = {
            r["user_id"]: dict(r)
            for r in conn.execute(
                """
                SELECT user_id,
                       COALESCE(SUM(verified_checks), 0) AS checks,
                       COALESCE(AVG(mastery_score), 0) AS avg_mastery
                FROM vocab_progress
                GROUP BY user_id
                """
            ).fetchall()
        }
        vocabulary_test_rows = conn.execute(
            """
            SELECT s.user_id, u.username, s.category_key, COUNT(*) AS tests,
                   COALESCE(SUM(s.correct), 0) AS correct,
                   COALESCE(SUM(s.total), 0) AS questions,
                   COALESCE(SUM(s.duration_sec), 0) AS duration_sec,
                   MAX(s.completed_at) AS last_test_at
            FROM vocabulary_test_sessions s
            JOIN users u ON u.id = s.user_id
            WHERE s.completed_at IS NOT NULL
            GROUP BY s.user_id, s.category_key
            ORDER BY u.username, s.category_key
            """
        ).fetchall()
        vocabulary_test_daily_rows = conn.execute(
            """
            SELECT substr(completed_at, 1, 10) AS day, category_key,
                   COUNT(*) AS tests, SUM(correct) AS correct, SUM(total) AS questions,
                   COALESCE(SUM(duration_sec), 0) AS duration_sec
            FROM vocabulary_test_sessions
            WHERE completed_at >= ? AND completed_at IS NOT NULL
            GROUP BY day, category_key
            ORDER BY day, category_key
            """,
            (days[0],),
        ).fetchall()

        events_by_user = {
            r["user_id"]: dict(r)
            for r in conn.execute(
                """
                SELECT user_id,
                       COUNT(*) AS total,
                       SUM(CASE WHEN feature = 'pronunciation_check' THEN 1 ELSE 0 END) AS pron_checks,
                       SUM(CASE WHEN feature = 'pronunciation_check' AND detail LIKE 'passed:%' THEN 1 ELSE 0 END) AS pron_passed,
                       SUM(CASE WHEN feature IN ('grammar_drill','pronunciation_drill','error_drill','vocab_drill') THEN 1 ELSE 0 END) AS drills
                FROM usage_events
                WHERE user_id IS NOT NULL
                GROUP BY user_id
                """
            ).fetchall()
        }

        feature_rows = conn.execute(
            """
            SELECT feature,
                   COUNT(*) AS count,
                   COUNT(DISTINCT user_id) AS unique_users,
                   SUM(CASE WHEN created_at >= ? THEN 1 ELSE 0 END) AS events_7d,
                   COUNT(DISTINCT CASE WHEN created_at >= ? THEN user_id END) AS users_7d,
                   MAX(created_at) AS last_used_at
            FROM usage_events
            GROUP BY feature
            ORDER BY count DESC, feature ASC
            """,
            (cutoff_7d, cutoff_7d),
        ).fetchall()

        err_cat_rows = conn.execute(
            """
            SELECT category,
                   COUNT(*) AS total,
                   COALESCE(SUM(mastered), 0) AS mastered
            FROM error_logs
            GROUP BY category
            ORDER BY total DESC
            """
        ).fetchall()

        err_lvl_rows = conn.execute(
            """
            SELECT level, COUNT(*) AS count
            FROM error_logs
            GROUP BY level
            ORDER BY level ASC
            """
        ).fetchall()

        vocab_mod_rows = conn.execute(
            """
            SELECT module_key,
                   COUNT(DISTINCT user_id) AS learners,
                   COALESCE(SUM(verified_checks), 0) AS total_checks,
                   COALESCE(AVG(mastery_score), 0) AS avg_mastery
            FROM vocab_progress
            GROUP BY module_key
            ORDER BY total_checks DESC, module_key ASC
            """
        ).fetchall()

        language_sessions = {
            r["learning_language"]: dict(r)
            for r in conn.execute(
                """
                SELECT learning_language, COUNT(*) AS sessions,
                       COALESCE(SUM(duration_sec), 0) AS total_sec,
                       COALESCE(AVG(level), 0) AS avg_level,
                       COALESCE(AVG(grammar_focus), 0) AS avg_grammar_focus,
                       COALESCE(AVG(pronunciation_focus), 0) AS avg_pronunciation_focus,
                       COALESCE(SUM(drills_triggered), 0) AS drills,
                       COALESCE(SUM(errors_logged), 0) AS session_errors
                FROM tutor_sessions GROUP BY learning_language
                """
            ).fetchall()
        }
        language_errors = {
            r["learning_language"]: dict(r)
            for r in conn.execute(
                """
                SELECT learning_language, COUNT(*) AS total,
                       COALESCE(SUM(mastered), 0) AS mastered,
                       COALESCE(SUM(review_count), 0) AS reviews,
                       SUM(CASE WHEN category = 'grammar' THEN 1 ELSE 0 END) AS grammar_total,
                       SUM(CASE WHEN category = 'grammar' AND mastered = 1 THEN 1 ELSE 0 END) AS grammar_mastered
                FROM error_logs GROUP BY learning_language
                """
            ).fetchall()
        }
        language_vocab = {
            r["learning_language"]: dict(r)
            for r in conn.execute(
                """
                SELECT learning_language, COUNT(DISTINCT user_id) AS learners,
                       COALESCE(SUM(verified_checks), 0) AS checks,
                       COALESCE(AVG(mastery_score), 0) AS avg_mastery
                FROM vocab_progress GROUP BY learning_language
                """
            ).fetchall()
        }
        language_events = {
            r["learning_language"]: dict(r)
            for r in conn.execute(
                """
                SELECT learning_language,
                       COUNT(DISTINCT user_id) AS learners,
                       SUM(CASE WHEN feature = 'pronunciation_check' THEN 1 ELSE 0 END) AS pron_checks,
                       SUM(CASE WHEN feature = 'pronunciation_check' AND detail LIKE 'passed:%' THEN 1 ELSE 0 END) AS pron_passed,
                       SUM(CASE WHEN feature = 'vocab_check' THEN 1 ELSE 0 END) AS vocab_events,
                       SUM(CASE WHEN feature = 'vocab_check' AND detail LIKE '%:passed:%' THEN 1 ELSE 0 END) AS vocab_passed,
                       SUM(CASE WHEN feature = 'error_review' THEN 1 ELSE 0 END) AS error_reviews
                FROM usage_events WHERE learning_language IS NOT NULL
                GROUP BY learning_language
                """
            ).fetchall()
        }
        user_language_sessions = {
            (r["user_id"], r["learning_language"]): dict(r)
            for r in conn.execute(
                """
                SELECT user_id, learning_language, COUNT(*) AS sessions,
                       COALESCE(SUM(duration_sec), 0) AS total_sec,
                       COALESCE(AVG(level), 0) AS avg_level,
                       COALESCE(AVG(grammar_focus), 0) AS avg_grammar_focus,
                       COALESCE(AVG(pronunciation_focus), 0) AS avg_pronunciation_focus,
                       COALESCE(SUM(drills_triggered), 0) AS drills,
                       COALESCE(SUM(errors_logged), 0) AS session_errors
                FROM tutor_sessions
                GROUP BY user_id, learning_language
                """
            ).fetchall()
        }
        user_language_errors = {
            (r["user_id"], r["learning_language"]): dict(r)
            for r in conn.execute(
                """
                SELECT user_id, learning_language, COUNT(*) AS total,
                       COALESCE(SUM(mastered), 0) AS mastered,
                       COALESCE(SUM(review_count), 0) AS reviews,
                       SUM(CASE WHEN category = 'grammar' THEN 1 ELSE 0 END) AS grammar_total,
                       SUM(CASE WHEN category = 'grammar' AND mastered = 1 THEN 1 ELSE 0 END) AS grammar_mastered
                FROM error_logs
                GROUP BY user_id, learning_language
                """
            ).fetchall()
        }
        user_language_vocab = {
            (r["user_id"], r["learning_language"]): dict(r)
            for r in conn.execute(
                """
                SELECT user_id, learning_language,
                       COALESCE(SUM(verified_checks), 0) AS checks,
                       COALESCE(AVG(mastery_score), 0) AS avg_mastery
                FROM vocab_progress
                GROUP BY user_id, learning_language
                """
            ).fetchall()
        }
        user_language_events = {
            (r["user_id"], r["learning_language"]): dict(r)
            for r in conn.execute(
                """
                SELECT user_id, learning_language,
                       SUM(CASE WHEN feature = 'pronunciation_check' THEN 1 ELSE 0 END) AS pron_checks,
                       SUM(CASE WHEN feature = 'pronunciation_check' AND detail LIKE 'passed:%' THEN 1 ELSE 0 END) AS pron_passed,
                       SUM(CASE WHEN feature = 'error_review' THEN 1 ELSE 0 END) AS error_reviews
                FROM usage_events
                WHERE learning_language IS NOT NULL AND user_id IS NOT NULL
                GROUP BY user_id, learning_language
                """
            ).fetchall()
        }
        language_learner_rows = conn.execute(
            """
            SELECT learning_language, user_id FROM tutor_sessions
            UNION SELECT learning_language, user_id FROM error_logs
            UNION SELECT learning_language, user_id FROM vocab_progress
            UNION SELECT learning_language, user_id FROM usage_events WHERE learning_language IS NOT NULL
            """
        ).fetchall()
        language_learners = {}
        for r in language_learner_rows:
            if r["learning_language"] and r["user_id"] is not None:
                language_learners.setdefault(r["learning_language"], set()).add(r["user_id"])
        user_language_rows = conn.execute(
            """
            SELECT user_id, learning_language FROM tutor_sessions
            UNION SELECT user_id, learning_language FROM error_logs
            UNION SELECT user_id, learning_language FROM vocab_progress
            UNION SELECT user_id, learning_language FROM usage_events WHERE learning_language IS NOT NULL
            """
        ).fetchall()
        user_languages = {}
        for r in user_language_rows:
            if r["learning_language"]:
                user_languages.setdefault(r["user_id"], set()).add(r["learning_language"])
        usernames_by_id = {row["id"]: row["username"] for row in user_rows}
        user_learning_languages = []
        for user_id, languages in sorted(user_languages.items()):
            if user_id not in usernames_by_id:
                continue
            for code in sorted(languages):
                key = (user_id, code)
                sessions = user_language_sessions.get(key, {})
                errors = user_language_errors.get(key, {})
                vocab = user_language_vocab.get(key, {})
                events = user_language_events.get(key, {})
                pron_checks = int(events.get("pron_checks") or 0)
                pron_passed = int(events.get("pron_passed") or 0)
                grammar_total = int(errors.get("grammar_total") or 0)
                grammar_mastered = int(errors.get("grammar_mastered") or 0)
                user_learning_languages.append(
                    {
                        "user_id": user_id,
                        "username": usernames_by_id[user_id],
                        "code": code,
                        "name": LANGUAGE_NAMES.get(code, code),
                        "learners": 1,
                        "sessions": int(sessions.get("sessions") or 0),
                        "voice_minutes": round(float(sessions.get("total_sec") or 0) / 60.0, 1),
                        "avg_level": round(float(sessions["avg_level"]), 1) if sessions.get("sessions") else None,
                        "avg_grammar_focus": (
                            round(float(sessions["avg_grammar_focus"]), 1) if sessions.get("sessions") else None
                        ),
                        "avg_pronunciation_focus": (
                            round(float(sessions["avg_pronunciation_focus"]), 1)
                            if sessions.get("sessions")
                            else None
                        ),
                        "drills": int(sessions.get("drills") or 0),
                        "session_errors": int(sessions.get("session_errors") or 0),
                        "errors": int(errors.get("total") or 0),
                        "errors_mastered": int(errors.get("mastered") or 0),
                        "grammar_errors": grammar_total,
                        "grammar_mastered": grammar_mastered,
                        "grammar_mastery_rate": (
                            round(grammar_mastered / grammar_total * 100.0, 1) if grammar_total else None
                        ),
                        "error_reviews": int(errors.get("reviews") or events.get("error_reviews") or 0),
                        "vocab_checks": int(vocab.get("checks") or 0),
                        "vocab_avg_mastery": (
                            round(float(vocab.get("avg_mastery") or 0), 1) if vocab.get("checks") else None
                        ),
                        "pronunciation_checks": pron_checks,
                        "pronunciation_passed": pron_passed,
                        "pronunciation_pass_rate": (
                            round(pron_passed / pron_checks * 100.0, 1) if pron_checks else None
                        ),
                    }
                )

        level_rows = conn.execute(
            """
            SELECT level, COUNT(*) AS sessions,
                   COALESCE(AVG(duration_sec), 0) AS avg_sec,
                   COALESCE(SUM(duration_sec), 0) AS total_sec,
                   COALESCE(AVG(grammar_focus), 0) AS grammar_focus,
                   COALESCE(AVG(pronunciation_focus), 0) AS pronunciation_focus,
                   COALESCE(SUM(drills_triggered), 0) AS drills,
                   COALESCE(SUM(errors_logged), 0) AS errors
            FROM tutor_sessions GROUP BY level ORDER BY level
            """
        ).fetchall()
        practice_rows = conn.execute(
            """
            SELECT feature,
                   COUNT(*) AS attempts,
                   SUM(CASE WHEN detail LIKE 'passed:%' OR detail LIKE '%:passed:%' THEN 1 ELSE 0 END) AS passed,
                   COUNT(DISTINCT user_id) AS learners,
                   MAX(created_at) AS last_used_at
            FROM usage_events
            WHERE feature IN ('vocab_check', 'pronunciation_check', 'error_review')
            GROUP BY feature ORDER BY feature
            """
        ).fetchall()

        daily_events_rows = conn.execute(
            """
            SELECT substr(created_at, 1, 10) AS day,
                   COUNT(*) AS events,
                   COUNT(DISTINCT user_id) AS active_users,
                   SUM(CASE WHEN feature IN ('grammar_drill','pronunciation_drill','error_drill','vocab_drill') THEN 1 ELSE 0 END) AS drills,
                   SUM(CASE WHEN feature = 'vocab_check' THEN 1 ELSE 0 END) AS vocab_checks,
                   SUM(CASE WHEN feature = 'pronunciation_check' THEN 1 ELSE 0 END) AS pronunciation_checks,
                   SUM(CASE WHEN feature = 'pronunciation_check' AND detail LIKE 'passed:%' THEN 1 ELSE 0 END) AS pronunciation_passed,
                   SUM(CASE WHEN feature = 'error_review' THEN 1 ELSE 0 END) AS error_reviews
            FROM usage_events
            WHERE created_at >= ?
            GROUP BY day
            """,
            (days[0],),
        ).fetchall()
        daily_sessions_rows = conn.execute(
            """
            SELECT substr(started_at, 1, 10) AS day,
                   COUNT(*) AS voice_sessions,
                   COALESCE(SUM(duration_sec), 0) AS voice_seconds,
                   COALESCE(SUM(drills_triggered), 0) AS session_drills
            FROM tutor_sessions
            WHERE started_at >= ?
            GROUP BY day
            """,
            (days[0],),
        ).fetchall()
        daily_errors_rows = conn.execute(
            """
            SELECT substr(created_at, 1, 10) AS day,
                   COUNT(*) AS errors_logged,
                   COALESCE(SUM(mastered), 0) AS errors_mastered
            FROM error_logs
            WHERE created_at >= ?
            GROUP BY day
            """,
            (days[0],),
        ).fetchall()
        daily_language_sessions_rows = conn.execute(
            """
            SELECT user_id, substr(started_at, 1, 10) AS day, learning_language,
                   COALESCE(SUM(duration_sec), 0) AS voice_seconds
            FROM tutor_sessions
            WHERE started_at >= ?
            GROUP BY user_id, day, learning_language
            """,
            (days[0],),
        ).fetchall()
        daily_skill_event_rows = conn.execute(
            """
            SELECT user_id, substr(created_at, 1, 10) AS day, learning_language, feature, detail
            FROM usage_events
            WHERE created_at >= ?
              AND learning_language IS NOT NULL
              AND feature IN ('vocab_check', 'pronunciation_check', 'error_review')
            """,
            (days[0],),
        ).fetchall()

        totals_row = conn.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM sessions WHERE expires_at > ?) AS active_sessions,
                (SELECT COUNT(*) FROM tutor_sessions) AS total_voice_sessions,
                (SELECT COUNT(*) FROM tutor_sessions WHERE ended_at IS NOT NULL) AS completed_voice_sessions,
                (SELECT COUNT(*) FROM tutor_sessions WHERE started_at >= ?) AS voice_sessions_24h,
                (SELECT COUNT(*) FROM tutor_sessions WHERE started_at >= ?) AS voice_sessions_7d,
                (SELECT COALESCE(SUM(duration_sec), 0) FROM tutor_sessions) AS total_voice_sec,
                (SELECT COALESCE(AVG(duration_sec), 0) FROM tutor_sessions WHERE duration_sec IS NOT NULL) AS avg_voice_sec,
                (SELECT COALESCE(SUM(drills_triggered), 0) FROM tutor_sessions) AS total_drills,
                (SELECT COUNT(*) FROM users WHERE created_at >= ?) AS registrations_7d,
                (SELECT COUNT(*) FROM error_logs) AS total_errors,
                (SELECT COALESCE(SUM(mastered), 0) FROM error_logs) AS mastered_errors,
                (SELECT COALESCE(SUM(review_count), 0) FROM error_logs) AS total_error_reviews,
                (SELECT COALESCE(SUM(verified_checks), 0) FROM vocab_progress) AS total_vocab_checks,
                (SELECT COALESCE(AVG(mastery_score), 0) FROM vocab_progress) AS avg_vocab_mastery,
                (SELECT COUNT(*) FROM usage_events) AS total_events,
                (SELECT COUNT(*) FROM usage_events WHERE created_at >= ?) AS events_24h,
                (SELECT COUNT(*) FROM usage_events WHERE created_at >= ?) AS events_7d,
                (SELECT COUNT(*) FROM usage_events WHERE feature = 'pronunciation_check') AS pron_total,
                (SELECT COUNT(*) FROM usage_events WHERE feature = 'pronunciation_check' AND detail LIKE 'passed:%') AS pron_passed
            """,
            (now_iso, cutoff_24h, cutoff_7d, cutoff_7d, cutoff_24h, cutoff_7d),
        ).fetchone()

        recent_sess_rows = conn.execute(
            """
            SELECT ts.id, u.username, ts.level, ts.grammar_focus, ts.pronunciation_focus, ts.learning_language,
                   ts.drills_triggered, ts.errors_logged, ts.audio_chunks_in, ts.audio_chunks_out,
                   ts.started_at, ts.ended_at, ts.duration_sec
            FROM tutor_sessions ts
            JOIN users u ON u.id = ts.user_id
            ORDER BY ts.id DESC
            LIMIT 25
            """
        ).fetchall()

        recent_evt_rows = conn.execute(
            """
            SELECT e.id, COALESCE(u.username, '(deleted)') AS username,
                   e.feature, e.detail, e.duration_sec, e.created_at, e.learning_language
            FROM usage_events e
            LEFT JOIN users u ON u.id = e.user_id
            ORDER BY e.id DESC
            LIMIT 50
            """
        ).fetchall()

    users_out = []
    vocabulary_test_by_user = {}
    for row in vocabulary_test_rows:
        stats = vocabulary_test_by_user.setdefault(row["user_id"], {"tests": 0, "duration_sec": 0.0})
        stats["tests"] += int(row["tests"] or 0)
        stats["duration_sec"] += float(row["duration_sec"] or 0)
    active_24h = 0
    active_7d = 0
    for u in user_rows:
        uid = u["id"]
        last_seen = u["last_seen_at"] or u["created_at"]
        if last_seen and last_seen >= cutoff_24h:
            active_24h += 1
        if last_seen and last_seen >= cutoff_7d:
            active_7d += 1
        ts_stat = tutor_sess_by_user.get(uid, {})
        er_stat = err_by_user.get(uid, {})
        vb_stat = vocab_by_user.get(uid, {})
        test_stat = vocabulary_test_by_user.get(uid, {})
        ev_stat = events_by_user.get(uid, {})
        pron_c = int(ev_stat.get("pron_checks") or 0)
        pron_p = int(ev_stat.get("pron_passed") or 0)
        u_is_admin = (u["username"].lower() in ADMIN_USERS) if ADMIN_USERS else (uid == min_user_id)
        users_out.append(
            {
                "id": uid,
                "username": u["username"],
                "is_admin": u_is_admin,
                "created_at": u["created_at"],
                "last_seen_at": u["last_seen_at"],
                "learning_languages": sorted(user_languages.get(uid, set())),
                "active_sessions": int(active_sess_map.get(uid, 0)),
                "voice_sessions": int(ts_stat.get("cnt") or 0),
                "voice_minutes": round(float(ts_stat.get("total_sec") or 0) / 60.0, 1),
                "drills_total": int(ev_stat.get("drills") or ts_stat.get("drills") or 0),
                "errors_total": int(er_stat.get("total") or 0),
                "errors_mastered": int(er_stat.get("mastered") or 0),
                "errors_reviews": int(er_stat.get("reviews") or 0),
                "vocab_checks": int(vb_stat.get("checks") or 0),
                "vocab_avg_mastery": round(float(vb_stat.get("avg_mastery") or 0), 1),
                "vocabulary_tests": int(test_stat.get("tests") or 0),
                "vocabulary_test_minutes": round(float(test_stat.get("duration_sec") or 0) / 60.0, 1),
                "pron_checks": pron_c,
                "pron_pass_rate": round((pron_p / pron_c) * 100.0, 1) if pron_c else 0.0,
                "total_events": int(ev_stat.get("total") or 0),
            }
        )

    ev_map = {r["day"]: r for r in daily_events_rows}
    ss_map = {r["day"]: r for r in daily_sessions_rows}
    er_map = {r["day"]: r for r in daily_errors_rows}
    daily_activity = [
        {
            "date": d,
            "events": int(ev_map[d]["events"]) if d in ev_map else 0,
            "active_users": int(ev_map[d]["active_users"]) if d in ev_map else 0,
            "voice_sessions": int(ss_map[d]["voice_sessions"]) if d in ss_map else 0,
            "voice_minutes": round(float(ss_map[d]["voice_seconds"] or 0) / 60.0, 1) if d in ss_map else 0,
            "drills": (int(ev_map[d]["drills"] or 0) if d in ev_map else 0) + (int(ss_map[d]["session_drills"] or 0) if d in ss_map else 0),
            "errors_logged": int(er_map[d]["errors_logged"]) if d in er_map else 0,
            "errors_mastered": int(er_map[d]["errors_mastered"] or 0) if d in er_map else 0,
            "vocab_checks": int(ev_map[d]["vocab_checks"] or 0) if d in ev_map else 0,
            "pronunciation_checks": int(ev_map[d]["pronunciation_checks"] or 0) if d in ev_map else 0,
            "pronunciation_passed": int(ev_map[d]["pronunciation_passed"] or 0) if d in ev_map else 0,
            "error_reviews": int(ev_map[d]["error_reviews"] or 0) if d in ev_map else 0,
        }
        for d in days
    ]

    learning_languages = []
    for code, name in LANGUAGE_NAMES.items():
        sessions = language_sessions.get(code, {})
        errors = language_errors.get(code, {})
        vocab = language_vocab.get(code, {})
        events = language_events.get(code, {})
        pron_checks = int(events.get("pron_checks") or 0)
        pron_passed = int(events.get("pron_passed") or 0)
        learning_languages.append(
            {
                "code": code,
                "name": name,
                "learners": len(language_learners.get(code, set())),
                "sessions": int(sessions.get("sessions") or 0),
                "voice_minutes": round(float(sessions.get("total_sec") or 0) / 60.0, 1),
                "avg_level": round(float(sessions["avg_level"]), 1) if sessions.get("sessions") else None,
                "avg_grammar_focus": round(float(sessions["avg_grammar_focus"]), 1) if sessions.get("sessions") else None,
                "avg_pronunciation_focus": round(float(sessions["avg_pronunciation_focus"]), 1) if sessions.get("sessions") else None,
                "drills": int(sessions.get("drills") or 0),
                "session_errors": int(sessions.get("session_errors") or 0),
                "errors": int(errors.get("total") or 0),
                "errors_mastered": int(errors.get("mastered") or 0),
                "grammar_errors": int(errors.get("grammar_total") or 0),
                "grammar_mastered": int(errors.get("grammar_mastered") or 0),
                "grammar_mastery_rate": (
                    round(int(errors.get("grammar_mastered") or 0) / int(errors.get("grammar_total") or 1) * 100.0, 1)
                    if errors.get("grammar_total")
                    else None
                ),
                "error_reviews": int(errors.get("reviews") or events.get("error_reviews") or 0),
                "vocab_checks": int(vocab.get("checks") or 0),
                "vocab_avg_mastery": round(float(vocab.get("avg_mastery") or 0), 1) if vocab.get("checks") else None,
                "pronunciation_checks": pron_checks,
                "pronunciation_passed": pron_passed,
                "pronunciation_pass_rate": round((pron_passed / pron_checks) * 100.0, 1) if pron_checks else None,
            }
        )

    daily_skill_stats = {}
    user_daily_skill_stats = {}
    for row in daily_skill_event_rows:
        key = (row["day"], row["learning_language"])
        stats = daily_skill_stats.setdefault(
            key,
            {
                "vocabulary_scores": [],
                "grammar_reviews": 0,
                "grammar_passed": 0,
                "pronunciation_scores": [],
                "vocabulary_checks": 0,
                "pronunciation_checks": 0,
            },
        )
        user_stats = None
        if row["user_id"] is not None:
            user_key = (row["user_id"], row["day"], row["learning_language"])
            user_stats = user_daily_skill_stats.setdefault(
                user_key,
                {
                    "vocabulary_scores": [],
                    "grammar_reviews": 0,
                    "grammar_passed": 0,
                    "pronunciation_scores": [],
                    "vocabulary_checks": 0,
                    "pronunciation_checks": 0,
                },
            )
        detail = str(row["detail"] or "")
        for target in (stats, user_stats):
            if target is None:
                continue
            if row["feature"] == "vocab_check":
                target["vocabulary_checks"] += 1
                try:
                    target["vocabulary_scores"].append(int(detail.rsplit(":", 1)[-1]))
                except ValueError:
                    pass
            elif row["feature"] == "pronunciation_check":
                target["pronunciation_checks"] += 1
                try:
                    target["pronunciation_scores"].append(int(detail.rsplit(":", 1)[-1]))
                except ValueError:
                    pass
            elif row["feature"] == "error_review":
                category, separator, outcome = detail.partition(":")
                if separator and category == "grammar":
                    target["grammar_reviews"] += 1
                    if outcome in {"good", "mastered"}:
                        target["grammar_passed"] += 1

    daily_language_minutes = {}
    user_daily_language_minutes = {}
    for row in daily_language_sessions_rows:
        key = (row["day"], row["learning_language"])
        minutes = float(row["voice_seconds"] or 0) / 60.0
        daily_language_minutes[key] = daily_language_minutes.get(key, 0.0) + minutes
        if row["user_id"] is not None:
            user_key = (row["user_id"], row["day"], row["learning_language"])
            user_daily_language_minutes[user_key] = minutes
    daily_language_minutes = {key: round(value, 1) for key, value in daily_language_minutes.items()}
    user_daily_language_minutes = {
        key: round(value, 1) for key, value in user_daily_language_minutes.items()
    }
    active_language_codes = sorted(
        {language for _, language in daily_skill_stats}
        | {language for _, language in daily_language_minutes}
    )
    daily_language_progress = []
    for language in active_language_codes:
        for day in days:
            stats = daily_skill_stats.get((day, language), {})
            vocabulary_scores = stats.get("vocabulary_scores", [])
            pronunciation_scores = stats.get("pronunciation_scores", [])
            grammar_reviews = int(stats.get("grammar_reviews") or 0)
            daily_language_progress.append(
                {
                    "date": day,
                    "language": language,
                    "vocabulary_score": _safe_avg(vocabulary_scores) if vocabulary_scores else None,
                    "vocabulary_checks": int(stats.get("vocabulary_checks") or 0),
                    "grammar_pass_rate": (
                        round(int(stats.get("grammar_passed") or 0) / grammar_reviews * 100.0, 1)
                        if grammar_reviews
                        else None
                    ),
                    "grammar_reviews": grammar_reviews,
                    "pronunciation_score": _safe_avg(pronunciation_scores) if pronunciation_scores else None,
                    "pronunciation_checks": int(stats.get("pronunciation_checks") or 0),
                    "speaking_minutes": daily_language_minutes.get((day, language), 0),
                }
            )

    user_daily_language_progress = []
    user_active_language_pairs = sorted(
        {(user_id, language) for user_id, _, language in user_daily_skill_stats}
        | {(user_id, language) for user_id, _, language in user_daily_language_minutes}
    )
    for user_id, language in user_active_language_pairs:
        for day in days:
            stats = user_daily_skill_stats.get((user_id, day, language), {})
            vocabulary_scores = stats.get("vocabulary_scores", [])
            pronunciation_scores = stats.get("pronunciation_scores", [])
            grammar_reviews = int(stats.get("grammar_reviews") or 0)
            user_daily_language_progress.append(
                {
                    "user_id": user_id,
                    "username": usernames_by_id.get(user_id, ""),
                    "date": day,
                    "language": language,
                    "vocabulary_score": _safe_avg(vocabulary_scores) if vocabulary_scores else None,
                    "vocabulary_checks": int(stats.get("vocabulary_checks") or 0),
                    "grammar_pass_rate": (
                        round(int(stats.get("grammar_passed") or 0) / grammar_reviews * 100.0, 1)
                        if grammar_reviews
                        else None
                    ),
                    "grammar_reviews": grammar_reviews,
                    "pronunciation_score": _safe_avg(pronunciation_scores) if pronunciation_scores else None,
                    "pronunciation_checks": int(stats.get("pronunciation_checks") or 0),
                    "speaking_minutes": user_daily_language_minutes.get((user_id, day, language), 0),
                }
            )

    level_breakdown = [
        {
            "level": int(r["level"]),
            "sessions": int(r["sessions"]),
            "avg_minutes": round(float(r["avg_sec"] or 0) / 60.0, 1),
            "total_minutes": round(float(r["total_sec"] or 0) / 60.0, 1),
            "grammar_focus": round(float(r["grammar_focus"] or 0), 1),
            "pronunciation_focus": round(float(r["pronunciation_focus"] or 0), 1),
            "drills": int(r["drills"] or 0),
            "errors": int(r["errors"] or 0),
        }
        for r in level_rows
    ]
    practice_outcomes = [
        {
            "feature": r["feature"],
            "attempts": int(r["attempts"] or 0),
            "passed": int(r["passed"] or 0),
            "pass_rate": round((int(r["passed"] or 0) / int(r["attempts"] or 1)) * 100.0, 1),
            "learners": int(r["learners"] or 0),
            "last_used_at": r["last_used_at"],
        }
        for r in practice_rows
    ]
    vocabulary_test_by_category = {
        row["id"]: {"tests": 0, "questions": 0, "correct": 0, "duration_sec": 0.0, "learners": set()}
        for row in VOCAB_TEST_CATALOG
    }
    vocabulary_test_user_categories = []
    for row in vocabulary_test_rows:
        questions = int(row["questions"] or 0)
        correct = int(row["correct"] or 0)
        accuracy = round(correct / questions * 100, 1) if questions else 0.0
        category_stats = vocabulary_test_by_category.setdefault(
            row["category_key"],
            {"tests": 0, "questions": 0, "correct": 0, "duration_sec": 0.0, "learners": set()},
        )
        category_stats["tests"] += int(row["tests"] or 0)
        category_stats["questions"] += questions
        category_stats["correct"] += correct
        category_stats["duration_sec"] += float(row["duration_sec"] or 0)
        category_stats["learners"].add(row["user_id"])
        vocabulary_test_user_categories.append(
            {
                "user_id": row["user_id"],
                "username": row["username"],
                "category_key": row["category_key"],
                "category": _vocab_test_category(row["category_key"])["title"],
                "tests": int(row["tests"] or 0),
                "questions_answered": questions,
                "accuracy": accuracy,
                "level": _vocab_test_level(accuracy) if questions else 0,
                "time_spent_sec": round(float(row["duration_sec"] or 0), 1),
                "last_test_at": row["last_test_at"],
            }
        )
    vocabulary_test_categories = []
    for category in VOCAB_TEST_CATALOG:
        stats = vocabulary_test_by_category[category["id"]]
        questions = stats["questions"]
        accuracy = round(stats["correct"] / questions * 100, 1) if questions else 0.0
        vocabulary_test_categories.append(
            {
                "category_key": category["id"],
                "category": category["title"],
                "learners": len(stats["learners"]),
                "tests": stats["tests"],
                "questions_answered": questions,
                "accuracy": accuracy,
                "level": _vocab_test_level(accuracy) if questions else 0,
                "time_spent_sec": round(stats["duration_sec"], 1),
            }
        )
    vocabulary_test_daily_progress = [
        {
            "date": row["day"],
            "category_key": row["category_key"],
            "category": _vocab_test_category(row["category_key"])["title"],
            "tests": int(row["tests"] or 0),
            "accuracy": round(int(row["correct"] or 0) / int(row["questions"] or 1) * 100, 1),
            "correct_answers": int(row["correct"] or 0),
            "questions_answered": int(row["questions"] or 0),
            "time_spent_sec": round(float(row["duration_sec"] or 0), 1),
        }
        for row in vocabulary_test_daily_rows
    ]

    pron_total = int(totals_row["pron_total"] or 0)
    pron_passed = int(totals_row["pron_passed"] or 0)
    total_errors = int(totals_row["total_errors"] or 0)
    mastered_errors = int(totals_row["mastered_errors"] or 0)
    db_size = DB_PATH.stat().st_size if DB_PATH.exists() else 0

    return {
        "summary": {
            "total_users": len(user_rows),
            "active_users_24h": active_24h,
            "active_users_7d": active_7d,
            "active_sessions": int(totals_row["active_sessions"] or 0),
            "total_voice_sessions": int(totals_row["total_voice_sessions"] or 0),
            "completed_voice_sessions": int(totals_row["completed_voice_sessions"] or 0),
            "voice_sessions_24h": int(totals_row["voice_sessions_24h"] or 0),
            "voice_sessions_7d": int(totals_row["voice_sessions_7d"] or 0),
            "total_voice_minutes": round(float(totals_row["total_voice_sec"] or 0) / 60.0, 1),
            "avg_voice_session_sec": round(float(totals_row["avg_voice_sec"] or 0), 1),
            "total_drills": int(totals_row["total_drills"] or 0),
            "registrations_7d": int(totals_row["registrations_7d"] or 0),
            "total_errors": total_errors,
            "mastered_errors": mastered_errors,
            "unmastered_errors": max(0, total_errors - mastered_errors),
            "total_error_reviews": int(totals_row["total_error_reviews"] or 0),
            "total_vocab_checks": int(totals_row["total_vocab_checks"] or 0),
            "avg_vocab_mastery": round(float(totals_row["avg_vocab_mastery"] or 0), 1),
            "total_vocabulary_tests": sum(category["tests"] for category in vocabulary_test_categories),
            "total_vocabulary_test_minutes": round(
                sum(category["time_spent_sec"] for category in vocabulary_test_categories) / 60.0, 1
            ),
            "total_pronunciation_checks": pron_total,
            "pronunciation_pass_rate": round((pron_passed / pron_total) * 100.0, 1) if pron_total else 0.0,
            "total_usage_events": int(totals_row["total_events"] or 0),
            "events_24h": int(totals_row["events_24h"] or 0),
            "events_7d": int(totals_row["events_7d"] or 0),
        },
        "features": [
            {
                "feature": r["feature"],
                "label": FEATURE_LABELS.get(r["feature"], r["feature"].replace("_", " ").title()),
                "count": int(r["count"]),
                "unique_users": int(r["unique_users"]),
                "events_7d": int(r["events_7d"] or 0),
                "users_7d": int(r["users_7d"] or 0),
                "last_used_at": r["last_used_at"],
            }
            for r in feature_rows
        ],
        "error_categories": [
            {
                "category": r["category"],
                "total": int(r["total"]),
                "mastered": int(r["mastered"]),
                "unmastered": max(0, int(r["total"]) - int(r["mastered"])),
            }
            for r in err_cat_rows
        ],
        "error_levels": [{"level": int(r["level"]), "count": int(r["count"])} for r in err_lvl_rows],
        "vocab_modules": [
            {
                "module_key": r["module_key"],
                "learners": int(r["learners"]),
                "total_checks": int(r["total_checks"]),
                "avg_mastery": round(float(r["avg_mastery"] or 0), 1),
            }
            for r in vocab_mod_rows
        ],
        "vocabulary_test_categories": vocabulary_test_categories,
        "vocabulary_test_user_categories": vocabulary_test_user_categories,
        "vocabulary_test_daily_progress": vocabulary_test_daily_progress,
        "learning_languages": learning_languages,
        "daily_language_progress": daily_language_progress,
        "user_learning_languages": user_learning_languages,
        "user_daily_language_progress": user_daily_language_progress,
        "level_breakdown": level_breakdown,
        "practice_outcomes": practice_outcomes,
        "daily_activity": daily_activity,
        "users": users_out,
        "recent_sessions": [dict(r) for r in recent_sess_rows],
        "recent_events": [dict(r) for r in recent_evt_rows],
        "system": {
            "app_version": APP_VERSION,
            "db_path": str(DB_PATH),
            "db_size_bytes": db_size,
            "gemini_configured": bool(GEMINI_API_KEY),
            "gemini_live_model": GEMINI_LIVE_MODEL,
            "gemini_check_model": GEMINI_CHECK_MODEL,
            "trust_ingress_user": TRUST_INGRESS_USER,
            "admin_mode": "configured" if ADMIN_USERS else "first_user",
            "server_time_utc": now_iso,
        },
    }


@app.get("/api/admin/overview")
def admin_overview(admin: dict = Depends(require_admin)) -> dict:
    return _collect_admin_overview()


@app.get("/api/admin/export.csv")
def admin_export_csv(admin: dict = Depends(require_admin)) -> PlainTextResponse:
    overview = _collect_admin_overview()
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "id",
            "username",
            "is_admin",
            "created_at",
            "last_seen_at",
            "active_sessions",
            "voice_sessions",
            "voice_minutes",
            "drills_total",
            "errors_total",
            "errors_mastered",
            "errors_reviews",
            "vocab_checks",
            "vocab_avg_mastery",
            "pron_checks",
            "pron_pass_rate",
            "total_events",
        ]
    )
    for u in overview["users"]:
        writer.writerow(
            [
                u["id"],
                u["username"],
                u["is_admin"],
                u["created_at"],
                u["last_seen_at"] or "",
                u["active_sessions"],
                u["voice_sessions"],
                u["voice_minutes"],
                u["drills_total"],
                u["errors_total"],
                u["errors_mastered"],
                u["errors_reviews"],
                u["vocab_checks"],
                u["vocab_avg_mastery"],
                u["pron_checks"],
                u["pron_pass_rate"],
                u["total_events"],
            ]
        )
    return PlainTextResponse(
        content=buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="tutor_admin_users.csv"'},
    )


def build_grammar_drill_prompt(
    level: int,
    grammar_focus: int,
    pronunciation_focus: int,
    learning_language: str = "en",
) -> str:
    learning_language = normalize_language(learning_language)
    level_desc = LEVEL_LABELS.get(level, f"Level {level}/10")
    return (
        f"Start a short {LANGUAGE_NAMES[learning_language]} grammar drill for a student at level {level}/10 ({level_desc}). "
        f"Use grammar_focus={grammar_focus}/10 and pronunciation_focus={pronunciation_focus}/10. "
        "Give ONE concise grammar rule suitable for this level, 2 brief examples, "
        "and 1 quick fill-in-the-blank or spoken check question. "
        "Keep it under 30 seconds of speech, then invite the student into a short conversation using that structure."
    )


def build_pronunciation_drill_prompt(level: int, index: int = 0, learning_language: str = "en") -> str:
    learning_language = normalize_language(learning_language)
    drill = pick_pronunciation_drill(level, index, learning_language)
    return (
        f"Start a strict REPEAT-UNTIL-PERFECT pronunciation drill in {LANGUAGE_NAMES[learning_language]}. "
        f"Target sentence: \"{drill['sentence']}\" (IPA: {drill['ipa']}). "
        f"Focus: {drill['focus']} "
        "Read the sentence clearly once, then ask the student to repeat it. "
        "Do NOT move to a new sentence until the student repeats it accurately with crisp stress and articulation; "
        "if not yet perfect, log the issue via `log_language_error` (category='pronunciation') and ask them to try again."
    )


def build_error_drill_prompt(user_id: int, level: int, learning_language: str = "en") -> str:
    learning_language = normalize_language(learning_language)
    with get_db() as conn:
        rows = conn.execute(
            """
            SELECT original, correction, category
            FROM error_logs
            WHERE user_id = ? AND mastered = 0 AND learning_language = ?
            ORDER BY review_count ASC, id DESC
            LIMIT 5
            """,
            (user_id, learning_language),
        ).fetchall()
    if not rows:
        return build_grammar_drill_prompt(level, 7, 7, learning_language)
    lines = "\n".join(f"- [{r['category']}] '{r['original']}' -> '{r['correction']}'" for r in rows)
    return (
        f"Run a focused error-elimination drill in {LANGUAGE_NAMES[learning_language]} for a student at level {level}/10. "
        "Have the student practice fixing these past mistakes one by one in short spoken turns, "
        "giving brief IPA/grammar feedback after each attempt:\n"
        f"{lines}"
    )


def build_vocab_drill_prompt(module_key: str, level: int, learning_language: str = "en") -> str:
    learning_language = normalize_language(learning_language)
    mod = get_modules_for_level(level, learning_language).get(module_key)
    if not mod:
        bands = VOCAB_BANKS_BY_BAND if learning_language == "en" else LEARNING_CONTENT[learning_language]
        for band in bands.values():
            if module_key in band["modules"]:
                mod = band["modules"][module_key]
                break
    if not mod:
        return build_grammar_drill_prompt(level, 6, 6, learning_language)
    terms = ", ".join(w["term"] for w in mod["words"])
    return (
        f"Run a {LANGUAGE_NAMES[learning_language]} vocabulary coaching session for topic '{mod['title']}' at level {level}/10. "
        f"Target words: {terms}. "
        "Introduce 2 target words with IPA and example sentences, then ask the student to use them in a natural sentence."
    )


def build_setup_message(
    level: int,
    grammar_focus: int,
    pronunciation_focus: int,
    learning_language: str = "en",
    support_language: str = "en",
) -> dict:
    learning_language = normalize_language(learning_language)
    support_language = normalize_language(support_language)
    level_desc = LEVEL_LABELS.get(level, f"Level {level}/10")
    instructions = (
        f"You are an encouraging, structured {LANGUAGE_NAMES[learning_language]} teacher tutoring a student at level {level}/10 ({level_desc}). "
        f"The language being learned is {LANGUAGE_NAMES[learning_language]}. Conduct lessons, practice, examples, and conversation in that language. "
        f"Use {LANGUAGE_NAMES[support_language]} only for brief explanations when helpful, especially at beginner levels. "
        f"Calibration sliders (1-10): teaching_level={level}, grammar_focus={grammar_focus}, pronunciation_focus={pronunciation_focus}. "
        "Structure sessions with a concise grammar/vocabulary focus followed by natural conversation. "
        f"- Grammar (strictness {grammar_focus}/10): catch glaring grammar errors and recast naturally. "
        f"- Pronunciation (strictness {pronunciation_focus}/10): catch glaring pronunciation errors with IPA cues. "
        "Whenever you spot a glaring grammar, pronunciation, vocabulary, or phrasing mistake, "
        "silently call `log_language_error` in parallel with your spoken response."
    )
    return {
        "setup": {
            "model": GEMINI_LIVE_MODEL,
            "generationConfig": {"responseModalities": ["AUDIO"]},
            "systemInstruction": {"parts": [{"text": instructions}]},
            "tools": [
                {
                    "functionDeclarations": [
                        {
                            "name": "log_language_error",
                            "description": "Log a glaring grammar, pronunciation, vocabulary, or phrasing mistake.",
                            "parameters": {
                                "type": "OBJECT",
                                "properties": {
                                    "original": {"type": "STRING"},
                                    "correction": {"type": "STRING"},
                                    "explanation": {"type": "STRING"},
                                    "category": {
                                        "type": "STRING",
                                        "enum": ["grammar", "pronunciation", "vocabulary", "phrasing"],
                                    },
                                    "ipa_hint": {"type": "STRING"},
                                },
                                "required": ["original", "correction", "explanation", "category"],
                            },
                        }
                    ]
                }
            ],
        }
    }


ICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">
  <rect width="512" height="512" rx="112" fill="#0f172a"/>
  <circle cx="256" cy="216" r="84" fill="#38bdf8"/>
  <path d="M148 232a108 108 0 0 0 216 0" fill="none" stroke="#e2e8f0" stroke-width="28" stroke-linecap="round"/>
  <line x1="256" y1="340" x2="256" y2="416" stroke="#e2e8f0" stroke-width="28" stroke-linecap="round"/>
  <line x1="196" y1="416" x2="316" y2="416" stroke="#e2e8f0" stroke-width="28" stroke-linecap="round"/>
</svg>"""

MANIFEST_JSON = {
    "name": "English Tutor",
    "short_name": "Tutor",
    "start_url": "./",
    "scope": "./",
    "display": "standalone",
    "background_color": "#0f172a",
    "theme_color": "#0f172a",
    "icons": [{"src": "./icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any maskable"}],
}

SW_JS = """const CACHE_NAME = "tutor-pwa-v15";
const ASSETS = ["./", "./manifest.json", "./icon.svg"];
self.addEventListener("install", (e) => { e.waitUntil(caches.open(CACHE_NAME).then((c) => c.addAll(ASSETS))); self.skipWaiting(); });
self.addEventListener("activate", (e) => { e.waitUntil(caches.keys().then((ks) => Promise.all(ks.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))))); self.clients.claim(); });
self.addEventListener("fetch", (e) => {
  const u = new URL(e.request.url);
  if (u.pathname.includes("/ws/") || u.pathname.includes("/api/")) return;
  e.respondWith(fetch(e.request).catch(() => caches.match(e.request)));
});"""

PWA_HTML = """<!doctype html>
<html lang="__DEFAULT_UI_LANGUAGE__">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover" />
  <meta name="theme-color" content="#0f172a" />
  <meta name="apple-mobile-web-app-capable" content="yes" />
  <link rel="manifest" href="manifest.json" />
  <link rel="icon" type="image/svg+xml" href="icon.svg" />
  <title>English Tutor</title>
  <style>
    :root { color-scheme: dark; --bg:#0f172a; --panel:#1e293b; --line:#334155; --accent:#38bdf8; --muted:#94a3b8; }
    * { box-sizing: border-box; }
    body { margin:0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; background:radial-gradient(750px 360px at 100% -10%,rgba(56,189,248,.14),transparent 65%),radial-gradient(600px 320px at -15% 28%,rgba(99,102,241,.12),transparent 70%),var(--bg); color:#f8fafc; padding:28px 36px; max-width:1600px; margin-inline:auto; min-height:100vh; }
    .row { display:flex; gap:8px; flex-wrap:wrap; align-items:center; margin-bottom:12px; }
    .between { justify-content:space-between; }
    button, input, select { border-radius:12px; border:1px solid #334155; padding:11px 13px; font-size:14px; background:#1e293b; color:#f8fafc; }
    button { border:0; background:#38bdf8; color:#0f172a; font-weight:650; cursor:pointer; transition:transform .16s ease,filter .16s ease,box-shadow .16s ease; }
    button:hover:not(:disabled) { filter:brightness(1.08); transform:translateY(-1px); }
    button:active:not(:disabled) { transform:translateY(0) scale(.98); }
    button:disabled { opacity:.5; cursor:not-allowed; }
    button.secondary { background:#334155; color:#f8fafc; }
    button.stop { background:#ef4444; color:#fff; }
    button.good { background:#22c55e; color:#052e16; }
    button:focus-visible, summary:focus-visible, a:focus-visible, input:focus-visible, select:focus-visible { outline:3px solid rgba(56,189,248,.7); outline-offset:2px; }
    .tabs button { background:#1e293b; color:#cbd5e1; border:1px solid #334155; }
    .tabs button.active { background:#38bdf8; color:#0f172a; border-color:#38bdf8; box-shadow:0 6px 20px rgba(56,189,248,.18); }
    .panel, .card { background:rgba(30,41,59,.92); border:1px solid #334155; border-radius:16px; padding:14px; margin-bottom:12px; box-shadow:0 8px 28px rgba(2,6,23,.12); }
    .pill { display:inline-flex; align-items:center; gap:6px; padding:5px 10px; border-radius:999px; font-size:12px; background:#0f172a; color:#cbd5e1; border:1px solid #334155; }
    .pill.live { color:#4ade80; border-color:#166534; }
    .err-banner { background:#450a0a; border:1px solid #991b1b; color:#fecaca; padding:10px 12px; border-radius:10px; font-size:13px; }
    .orig { text-decoration:line-through; color:#94a3b8; }
    .fix { color:#4ade80; font-weight:600; margin-top:2px; }
    .ipa { color:#fbbf24; font-size:13px; margin-top:3px; }
    .exp { color:#cbd5e1; font-size:13px; margin-top:4px; }
    .muted { color:#94a3b8; font-size:13px; }
    .bar-bg { height:8px; background:#0f172a; border-radius:999px; overflow:hidden; margin:8px 0; }
    .bar-fill { height:100%; background:#38bdf8; transition:width .25s ease; }
    .word-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(260px,1fr)); gap:10px; }
    .slider-grid { display:grid; gap:10px; }
    .slider-top { display:flex; justify-content:space-between; font-size:14px; margin-bottom:4px; }
    pre { background:#020617; border:1px solid #1e293b; border-radius:12px; padding:12px; font-size:12px; max-height:220px; overflow:auto; white-space:pre-wrap; }
    .kpi-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(160px,1fr)); gap:10px; margin-bottom:12px; }
    .kpi { background:#1e293b; border:1px solid #334155; border-radius:12px; padding:12px; }
    .kpi-lbl { color:#94a3b8; font-size:12px; margin-bottom:4px; }
    .kpi-val { font-size:22px; font-weight:700; color:#f8fafc; }
    .kpi-sub { color:#94a3b8; font-size:11px; margin-top:2px; }
    .two-col { display:grid; grid-template-columns:repeat(auto-fit,minmax(300px,1fr)); gap:12px; }
    .hbar-row { margin-bottom:8px; }
    .hbar-top { display:flex; justify-content:space-between; font-size:13px; margin-bottom:3px; gap:8px; }
    .hbar-bg { height:8px; background:#0f172a; border-radius:999px; overflow:hidden; }
    .hbar-fill { height:100%; background:#38bdf8; border-radius:999px; }
    .hbar-fill.green { background:#22c55e; }
    .hbar-fill.amber { background:#f59e0b; }
    .spark { display:flex; align-items:flex-end; gap:4px; height:110px; padding-top:8px; }
    .spark-col { flex:1; display:flex; flex-direction:column; align-items:center; height:100%; justify-content:flex-end; min-width:0; }
    .spark-bar { width:100%; background:#38bdf8; border-radius:4px 4px 0 0; min-height:2px; }
    .spark-lbl { font-size:10px; color:#64748b; margin-top:4px; }
    .trend-chart { display:block; width:100%; height:auto; }
    .trend-legend { display:flex; flex-wrap:wrap; gap:12px; margin:4px 0 8px; }
    .trend-legend-item { display:inline-flex; align-items:center; gap:5px; font-size:12px; color:#cbd5e1; }
    .trend-legend-dot { width:9px; height:9px; border-radius:50%; display:inline-block; }
    .table-wrap { overflow-x:auto; }
    table { width:100%; border-collapse:collapse; font-size:13px; }
    th, td { text-align:left; padding:8px 10px; border-bottom:1px solid #334155; white-space:nowrap; }
    th { color:#94a3b8; font-weight:600; font-size:12px; }
    tr:last-child td { border-bottom:0; }
    .badge-admin { color:#fbbf24; border-color:#92400e; }
    .badge-warn { color:#fca5a5; border-color:#991b1b; }
    .hidden { display:none; }
    .language-picker { display:block; margin-bottom:8px; }
    .language-picker.hidden { display:none; }
    .language-picker label { color:#94a3b8; font-size:13px; }
    .language-settings-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:10px; padding:12px 4px 2px; }
    .language-settings-grid label { display:grid; gap:5px; }
    details > summary { cursor:pointer; list-style:none; user-select:none; }
    details > summary::-webkit-details-marker { display:none; }
    details > summary::after { content:"+"; float:right; color:#7dd3fc; font-size:18px; line-height:1; }
    details[open] > summary::after { content:"−"; }
    .disclosure { background:rgba(30,41,59,.8); border:1px solid #334155; border-radius:14px; padding:12px 14px; }
    .disclosure > summary { min-height:24px; font-weight:600; color:#e2e8f0; }
    .app-header { position:relative; }
    .app-header #whoAmI { display:inline-flex; align-items:center; gap:8px; }
    .app-header #whoAmI::before { content:""; width:9px; height:9px; border-radius:50%; background:#4ade80; box-shadow:0 0 12px rgba(74,222,128,.7); }
    .session-hero { position:relative; display:grid; grid-template-columns:82px 1fr; gap:16px; align-items:center; overflow:hidden; padding:18px; border-radius:20px; background:linear-gradient(120deg,rgba(8,47,73,.92),rgba(30,41,59,.96) 58%,rgba(49,46,129,.45)); border:1px solid rgba(125,211,252,.22); }
    .session-hero::after { content:""; position:absolute; width:210px; height:210px; right:-100px; top:-140px; border-radius:50%; background:rgba(56,189,248,.1); filter:blur(4px); pointer-events:none; }
    .voice-orb { position:relative; display:grid; place-items:center; width:76px; height:76px; border-radius:50%; background:radial-gradient(circle at 38% 30%,#7dd3fc,#0284c7 48%,#312e81 100%); box-shadow:0 0 0 8px rgba(56,189,248,.08),0 0 34px rgba(56,189,248,.24); }
    .voice-orb::before { content:""; position:absolute; inset:-7px; border:1px solid rgba(125,211,252,.45); border-radius:50%; animation:orb-pulse 3s ease-out infinite; }
    .voice-bars { display:flex; align-items:center; gap:3px; height:28px; }
    .voice-bars i { display:block; width:3px; height:8px; border-radius:4px; background:#fff; opacity:.9; animation:voice-wave .9s ease-in-out infinite alternate; }
    .voice-bars i:nth-child(2),.voice-bars i:nth-child(6) { animation-delay:.18s; }
    .voice-bars i:nth-child(3),.voice-bars i:nth-child(5) { animation-delay:.34s; }
    .voice-bars i:nth-child(4) { animation-delay:.5s; }
    .session-hero.is-live .voice-orb { box-shadow:0 0 0 10px rgba(74,222,128,.1),0 0 40px rgba(74,222,128,.34); }
    .session-hero.is-live .voice-orb::before { border-color:rgba(74,222,128,.75); animation-duration:1.6s; }
    .session-hero.is-live .voice-bars i { background:#dcfce7; animation-duration:.48s; }
    .session-copy strong { display:block; font-size:18px; margin-bottom:4px; }
    .session-copy .muted { margin-bottom:12px; }
    .session-start { min-height:48px; min-width:190px; padding:12px 20px; box-shadow:0 8px 24px rgba(56,189,248,.2); }
    .tutor-tools { margin:10px 0 12px; }
    .tutor-tools > summary,.history-tools > summary { min-height:24px; }
    .lesson-settings { margin-top:10px; }
    .lesson-settings > summary { display:flex; align-items:center; justify-content:space-between; gap:12px; }
    .lesson-settings > summary::after { margin-left:auto; }
    .lesson-settings #lvlLbl { color:#7dd3fc; font-size:13px; font-weight:500; text-align:right; }
    .live-corrections { margin-top:18px; }
    .live-corrections > summary { font-size:18px; font-weight:700; margin-bottom:0; }
    .live-corrections[open] > summary { margin-bottom:12px; }
    .transcript-details { margin-top:18px; }
    .admin-summary { margin-top:8px; }
    .vocab-test-category-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:10px; }
    .vocab-test-category { display:flex; align-items:flex-start; gap:10px; padding:12px; background:#0f172a; border:1px solid #334155; border-radius:12px; }
    .vocab-test-category input { width:18px; height:18px; margin:2px 0 0; flex:none; }
    .vocab-test-question-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:10px; }
    .vocab-test-question { padding:12px; background:#0f172a; border:1px solid #334155; border-radius:12px; }
    .vocab-test-prompt { min-height:130px; display:flex; flex-direction:column; justify-content:center; gap:12px; }
    .vocab-test-voice-controls { display:flex; flex-wrap:wrap; gap:8px; margin-top:14px; }
    .test-result-good { border-color:#166534; }
    .test-result-bad { border-color:#991b1b; }
    .desktop-notice { display:none; align-items:center; gap:20px; max-width:620px; min-height:220px; margin:12vh auto 0; padding:28px; }
    .desktop-notice-icon { display:grid; place-items:center; flex:none; width:72px; height:72px; border:1px solid rgba(125,211,252,.35); border-radius:20px; color:#7dd3fc; background:linear-gradient(145deg,rgba(56,189,248,.18),rgba(99,102,241,.16)); }
    .desktop-notice h2 { margin:0 0 8px; font-size:22px; }
    .desktop-notice p { margin:0; line-height:1.55; }
    @keyframes voice-wave { from { transform:scaleY(.5); } to { transform:scaleY(1.65); } }
    @keyframes orb-pulse { 0% { transform:scale(.92); opacity:.75; } 80%,100% { transform:scale(1.28); opacity:0; } }
    @media (max-width:900px) {
      body { padding:12px; }
      body.admin-mode #authBox, body.admin-mode #appBox { display:none !important; }
      body.admin-mode .desktop-notice { display:flex; min-height:calc(100vh - 24px); margin:0 auto; }
      .language-settings-grid { grid-template-columns:1fr; }
      .vocab-test-category-grid,.vocab-test-question-grid { grid-template-columns:1fr; }
      #tab-vocabtest .row { align-items:stretch; }
      #tab-vocabtest button { min-height:46px; }
    }
    @media (prefers-reduced-motion: reduce) {
      *,*::before,*::after { scroll-behavior:auto !important; animation-duration:.01ms !important; animation-iteration-count:1 !important; transition-duration:.01ms !important; }
    }
  </style>
</head>
<body>
  <div id="desktopNotice" class="panel desktop-notice" role="status">
    <div class="desktop-notice-icon" aria-hidden="true">
      <svg viewBox="0 0 48 48" width="42" height="42" fill="none" stroke="currentColor" stroke-width="2">
        <rect x="5" y="7" width="38" height="27" rx="3"></rect><path d="M17 41h14M24 34v7M13 14h22M13 20h15"></path>
      </svg>
    </div>
    <div>
      <h2 data-i18n="Desktop admin console">Desktop admin console</h2>
      <p class="muted" data-i18n="This admin dashboard is designed for a computer screen. Open it on a desktop or laptop to continue.">This admin dashboard is designed for a computer screen. Open it on a desktop or laptop to continue.</p>
    </div>
  </div>
  <div id="authBox" class="panel" style="max-width:480px;margin:32px auto;">
    <h2 style="margin:0 0 6px;" data-i18n="English Tutor">English Tutor</h2>
    <p class="muted" style="margin:0 0 12px;" data-i18n="Sign in to start a voice tutoring session and continue your learning.">Sign in to start a voice tutoring session and continue your learning.</p>
    <form id="authForm" class="slider-grid">
      <input id="authUser" data-i18n-placeholder="Username (2+ chars)" placeholder="Username (2+ chars)" autocomplete="username" required />
      <input id="authPass" type="password" data-i18n-placeholder="Password (4+ chars)" placeholder="Password (4+ chars)" autocomplete="current-password" required />
      <div class="row" style="margin:0;">
        <button id="loginBtn" type="submit" data-i18n="Login">Login</button>
        <button id="regBtn" class="secondary" type="button" data-i18n="Create Account">Create Account</button>
      </div>
    </form>
    <div id="authMsg" class="err-banner hidden" style="margin-top:10px;"></div>
    <p id="httpsHint" class="muted hidden" style="margin:10px 0 0;" data-i18n="Tip: browsers require HTTPS (or localhost) for microphone access. For voice sessions, open via Home Assistant Ingress over HTTPS or your reverse proxy.">Tip: browsers require HTTPS (or localhost) for microphone access. For voice sessions, open via Home Assistant Ingress over HTTPS or your reverse proxy.</p>
  </div>

  <div id="appBox" class="hidden">
    <div class="row between panel app-header" style="padding:10px 14px;">
      <div class="row" style="margin:0;">
        <strong id="whoAmI"></strong>
        <span id="statusPill" class="pill hidden" data-i18n="Ready">Ready</span>
        <span id="duePill" class="pill hidden">0 due errors</span>
      </div>
      <button id="logoutBtn" class="secondary" type="button" data-i18n="Logout">Logout</button>
    </div>

    <details id="languageSettings" class="language-picker disclosure hidden">
      <summary data-i18n="Language settings">Language settings</summary>
      <div class="language-settings-grid">
        <label for="languageSelect"><span data-i18n="Language">Language</span>
          <select id="languageSelect" aria-label="Language" data-i18n-aria-label="Language">
            <option value="en">English</option><option value="fr">Français</option><option value="de">Deutsch</option><option value="es">Español</option>
          </select>
        </label>
        <label for="learningLanguageSelect"><span data-i18n="Learning language">Learning language</span>
          <select id="learningLanguageSelect" aria-label="Learning language" data-i18n-aria-label="Learning language">
            <option value="en">English</option><option value="fr">Français</option><option value="de">Deutsch</option><option value="es">Español</option>
          </select>
        </label>
      </div>
    </details>

    <nav class="row tabs hidden" aria-label="Main navigation">
      <button data-tab="tutor" class="active" type="button" aria-current="page"><svg class="tab-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M12 3a7 7 0 0 0-7 7v3a3 3 0 0 0 3 3h1v-6H6"/><path d="M12 3a7 7 0 0 1 7 7v3a3 3 0 0 1-3 3h-1v-6h3"/><path d="M9 19h6"/></svg><span data-i18n="Tutor">Tutor</span></button>
      <button data-tab="errors" type="button"><svg class="tab-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M12 3 20 6v5c0 5-3.4 8.3-8 10-4.6-1.7-8-5-8-10V6l8-3Z"/><path d="m9 12 2 2 4-4"/></svg><span data-i18n="Errors & Drills">Errors & Drills</span></button>
      <button data-tab="vocab" type="button"><svg class="tab-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M4 5.5A2.5 2.5 0 0 1 6.5 3H20v16H6.5A2.5 2.5 0 0 0 4 21V5.5Z"/><path d="M4 17a2.5 2.5 0 0 1 2.5-2.5H20M8 7h8"/></svg><span data-i18n="Vocabulary">Vocabulary</span></button>
      <button data-tab="vocabtest" type="button"><svg class="tab-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M5 4h14v16H5z"/><path d="m8 10 2 2 4-4M8 16h8"/></svg><span data-i18n="Vocabulary Test">Vocabulary Test</span></button>
      <button id="adminTabBtn" data-tab="admin" class="hidden" type="button"><svg class="tab-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M4 19V5M4 19h17"/><path d="m7 15 4-4 3 2 6-7"/></svg><span data-i18n="Admin">Admin</span></button>
    </nav>

    <section id="tab-tutor" class="hidden">
      <div id="voiceHero" class="session-hero">
        <div class="voice-orb" aria-hidden="true"><div class="voice-bars"><i></i><i></i><i></i><i></i><i></i><i></i><i></i></div></div>
        <div class="session-copy">
          <strong data-i18n="Ready to practice?">Ready to practice?</strong>
          <div class="muted" data-i18n="Speak naturally. Your tutor will listen and guide you.">Speak naturally. Your tutor will listen and guide you.</div>
          <button id="toggleBtn" class="session-start" type="button" data-i18n="Start Session">Start Session</button>
        </div>
      </div>
      <details class="disclosure tutor-tools">
        <summary data-i18n="More practice">More practice</summary>
        <div class="row" style="margin:12px 0 0;">
          <button id="drillBtn" class="secondary" type="button" data-i18n="Grammar Drill">Grammar Drill</button>
          <button id="pronDrillBtn" class="secondary" type="button" data-i18n="Perfect Pronunciation">Perfect Pronunciation</button>
          <button id="errDrillBtn" class="secondary" type="button" data-i18n="Eliminate Errors Drill">Eliminate Errors Drill</button>
          <button id="openVocabPracticeBtn" class="secondary" type="button" data-i18n="Open Vocabulary Practice">Open Vocabulary Practice</button>
          <button id="openVocabTestBtn" class="secondary" type="button" data-i18n="Configure Vocabulary Test">Configure Vocabulary Test</button>
          <button id="clearLiveBtn" class="secondary" type="button" data-i18n="Clear Live Fixes">Clear Live Fixes</button>
        </div>
      </details>
      <details class="panel lesson-settings">
        <summary><span data-i18n="Lesson settings">Lesson settings</span><span id="lvlLbl">5 · B1 · Intermediate</span></summary>
        <div class="slider-grid" style="margin-top:14px;">
          <div>
            <div class="slider-top"><strong data-i18n="Teaching Level">Teaching Level</strong></div>
            <input id="lvl" type="range" min="1" max="10" value="5" style="width:100%" />
          </div>
          <div>
            <div class="slider-top"><strong data-i18n="Grammar Focus">Grammar Focus</strong><span id="grLbl">6 / 10</span></div>
            <input id="gr" type="range" min="1" max="10" value="6" style="width:100%" />
          </div>
          <div>
            <div class="slider-top"><strong data-i18n="Pronunciation Focus">Pronunciation Focus</strong><span id="prLbl">6 / 10</span></div>
            <input id="pr" type="range" min="1" max="10" value="6" style="width:100%" />
          </div>
        </div>
      </details>

      <div id="pronBox" class="panel hidden">
        <div class="row between" style="margin-bottom:6px;">
          <strong data-i18n="Perfect Pronunciation Loop (Repeat Until Perfect)">Perfect Pronunciation Loop (Repeat Until Perfect)</strong>
          <span id="pronStatePill" class="pill">Attempt 0 · Target 90%</span>
        </div>
        <div id="pronSentence" style="font-size:17px;font-weight:600;color:#f8fafc;"></div>
        <div id="pronIpa" class="ipa"></div>
        <div id="pronFocus" class="muted" style="margin-top:4px;"></div>
        <div class="row" style="margin-top:10px;margin-bottom:6px;">
          <input id="pronAttempt" data-i18n-placeholder="Type or paste what you said to verify..." placeholder="Type or paste what you said to verify..." style="flex:1;min-width:200px;" />
          <button id="pronCheckBtn" type="button" data-i18n="Verify Attempt">Verify Attempt</button>
          <button id="pronNextBtn" class="secondary" type="button" data-i18n="Next Sentence">Next Sentence</button>
        </div>
        <div id="pronFeedback" class="muted" data-i18n="Repeat the sentence aloud (and/or verify) until it reaches 90%+.">Repeat the sentence aloud (and/or verify) until it reaches 90%+.</div>
      </div>

      <div id="sessionAlert" class="err-banner hidden" style="margin-bottom:12px;"></div>

      <details id="liveFixDetails" class="disclosure live-corrections">
        <summary data-i18n="Live Corrections">Live Corrections</summary>
        <div id="liveFixes" style="margin-top:12px;"><p class="muted" data-i18n="Corrections from your current session will appear here without interrupting speech.">Corrections from your current session will appear here without interrupting speech.</p></div>
      </details>

      <details class="disclosure transcript-details">
        <summary data-i18n="Session transcript">Session transcript</summary>
        <pre id="log" style="margin-top:12px;"></pre>
      </details>
    </section>

    <section id="tab-errors" class="hidden">
      <div class="row between panel" style="padding:10px 14px;">
        <div class="row" style="margin:0;">
          <button id="refreshErrBtn" class="secondary" type="button" data-i18n="Reload">Reload</button>
          <label class="muted"><input id="onlyUnmastered" type="checkbox" checked /> <span data-i18n="Only unmastered">Only unmastered</span></label>
        </div>
        <details class="disclosure history-tools">
          <summary data-i18n="History actions">History actions</summary>
          <div class="row" style="margin:10px 0 0;">
            <a id="exportCsvLink" href="api/errors/export.csv" style="text-decoration:none;"><button class="secondary" type="button" data-i18n="Export CSV">Export CSV</button></a>
            <button id="clearHistoryBtn" class="stop" type="button" data-i18n="Delete History">Delete History</button>
          </div>
        </details>
      </div>
      <div id="errorHistory"></div>
    </section>

    <section id="tab-vocab" class="hidden">
      <div class="row between panel" style="padding:10px 14px;">
        <div>
          <strong id="vocabBandLabel" data-i18n="Level Topics">Level Topics</strong>
          <div class="muted" data-i18n="Automatically generated from your Teaching Level. Mastery updates only after a verified recall check.">Automatically generated from your Teaching Level. Mastery updates only after a verified recall check.</div>
        </div>
        <button id="regenVocabBtn" class="secondary" type="button" data-i18n="Generate for Level">Generate for Level</button>
      </div>
      <div id="vocabModules"></div>
    </section>

    <div id="adminAccessDenied" class="panel hidden" role="status">
      <strong data-i18n="Administrator access required">Administrator access required</strong>
      <p class="muted" style="margin-bottom:0;" data-i18n="This account is not allowed to view the admin dashboard. Ask an administrator to add your username to admin_users.">This account is not allowed to view the admin dashboard. Ask an administrator to add your username to admin_users.</p>
    </div>

    <section id="tab-vocabtest" class="hidden">
      <div class="panel">
        <div class="row between" style="margin-bottom:8px;">
          <div>
            <h1 style="font-size:24px;margin:0 0 5px;" data-i18n="Voice vocabulary test">Voice vocabulary test</h1>
            <p class="muted" style="margin:0;" data-i18n="Listen to each Polish clue, then say the English word aloud. No typing is used. Every category test has 10 questions from different subcategories.">Listen to each Polish clue, then say the English word aloud. No typing is used. Every category test has 10 questions from different subcategories.</p>
            <p class="muted" style="margin:5px 0 0;" data-i18n="Category level is a 1–10 estimate based on test accuracy, not a formal CEFR placement.">Category level is a 1–10 estimate based on test accuracy, not a formal CEFR placement.</p>
          </div>
          <span id="vocabTestBankCount" class="pill"></span>
        </div>
        <div class="row" style="margin:14px 0 8px;">
          <label><input id="vocabTestSelectAll" type="checkbox" checked /> <span data-i18n="Select all categories">Select all categories</span></label>
          <span id="vocabTestSelectionCount" class="muted"></span>
        </div>
        <div id="vocabTestCategories" class="vocab-test-category-grid"></div>
        <div class="row" style="margin-top:14px;">
          <button id="startVocabTestBtn" type="button" data-i18n="Start selected tests">Start selected tests</button>
          <span id="vocabTestAlert" class="err-banner hidden" role="alert"></span>
        </div>
      </div>

      <div id="vocabTestSession" class="panel hidden">
        <div class="row between" style="margin-bottom:12px;">
          <div>
            <span id="vocabTestQueueLabel" class="pill"></span>
            <h2 id="vocabTestCategoryTitle" style="margin:8px 0 0;"></h2>
          </div>
          <span id="vocabTestTimer" class="pill" aria-live="off">00:00</span>
        </div>
        <div id="vocabTestQuestions" class="vocab-test-question-grid"></div>
        <div id="vocabTestVoiceControls" class="vocab-test-voice-controls">
          <button id="repeatVocabPromptBtn" class="secondary" type="button" data-i18n="Hear Polish clue">Hear Polish clue</button>
          <button id="recordVocabAnswerBtn" type="button" data-i18n="Speak answer" disabled>Speak answer</button>
          <button id="skipVocabQuestionBtn" class="secondary" type="button" data-i18n="Skip question">Skip question</button>
          <button id="nextVocabQuestionBtn" type="button" data-i18n="Next question" disabled>Next question</button>
          <button id="cancelVocabTestBtn" class="secondary" type="button" data-i18n="Stop test">Stop test</button>
        </div>
        <p id="vocabTestVoiceStatus" class="muted" role="status" aria-live="polite"></p>
        <div id="vocabTestResult" class="hidden" aria-live="polite"></div>
      </div>

      <details class="panel" open>
        <summary style="font-weight:700;" data-i18n="Your category progress">Your category progress</summary>
        <div id="vocabTestProgress" class="vocab-test-category-grid" style="margin-top:12px;"></div>
      </details>
      <details class="panel">
        <summary style="font-weight:700;" data-i18n="Progress over time">Progress over time</summary>
        <div id="vocabTestTrend" style="margin-top:10px;"></div>
      </details>
    </section>


    <section id="tab-admin" class="hidden">
      <div class="row between panel" style="padding:10px 14px;">
        <div class="row" style="margin:0;">
          <strong data-i18n="Admin Dashboard">Admin Dashboard</strong>
          <span id="adminSysPill" class="pill" data-i18n="Loading...">Loading...</span>
        </div>
        <div class="row" style="margin:0;">
          <button id="refreshAdminBtn" class="secondary" type="button" data-i18n="Reload">Reload</button>
          <label class="muted"><input id="adminAutoRefresh" type="checkbox" /> <span data-i18n="Auto (30s)">Auto (30s)</span></label>
          <a id="exportAdminCsvLink" href="api/admin/export.csv" style="text-decoration:none;"><button class="secondary" type="button" data-i18n="Export Users CSV">Export Users CSV</button></a>
        </div>
      </div>
      <div id="adminAlert" class="err-banner hidden" style="margin-bottom:12px;"></div>
      <div id="adminKpis" class="kpi-grid"></div>

      <div class="two-col">
        <div class="panel">
          <div class="row between" style="margin-bottom:8px;"><strong data-i18n="Feature Usage">Feature Usage</strong><span class="muted" data-i18n="All-time events">All-time events</span></div>
          <div id="adminFeatures"></div>
        </div>
        <div class="panel">
          <div class="row between" style="margin-bottom:8px;"><strong data-i18n="Daily Activity (Last 30 Days)">Daily Activity (Last 30 Days)</strong><span class="muted" data-i18n="Tracked events">Tracked events</span></div>
          <div id="adminDailyChart"></div>
        </div>
      </div>

      <div class="panel">
        <div class="row between" style="margin-bottom:8px;">
          <strong data-i18n="Vocabulary test by category">Vocabulary test by category</strong>
          <span class="muted" data-i18n="Estimated level, accuracy, and time">Estimated level, accuracy, and time</span>
        </div>
        <p class="muted" style="margin:0 0 8px;" data-i18n="Category level is a 1–10 estimate based on test accuracy, not a formal CEFR placement.">Category level is a 1–10 estimate based on test accuracy, not a formal CEFR placement.</p>
        <div class="row between" style="margin-bottom:6px;">
          <span class="muted" data-i18n="Progress over time">Progress over time</span>
          <select id="adminVocabularyTestTrendFilter" aria-label="Vocabulary category trend" data-i18n-aria-label="Vocabulary category trend">
            <option value="" data-i18n="All categories">All categories</option>
          </select>
        </div>
        <div id="adminVocabularyTestTrend"></div>
        <div class="table-wrap" id="adminVocabularyTestCategories"></div>
        <details style="margin-top:12px;">
          <summary class="muted" data-i18n="Learner category details">Learner category details</summary>
          <div class="table-wrap" id="adminVocabularyTestUsers" style="margin-top:10px;"></div>
        </details>
      </div>

      <div class="two-col">
        <div class="panel">
          <div class="row between" style="margin-bottom:8px;"><strong data-i18n="Errors by Category">Errors by Category</strong><span class="muted" data-i18n="Mastered vs total">Mastered vs total</span></div>
          <div id="adminErrorCats"></div>
        </div>
        <div class="panel">
          <div class="row between" style="margin-bottom:8px;"><strong data-i18n="Vocabulary Modules">Vocabulary Modules</strong><span class="muted" data-i18n="Checks & avg mastery">Checks & avg mastery</span></div>
          <div id="adminVocabMods"></div>
        </div>
      </div>

      <div class="panel">
        <div class="row between" style="margin-bottom:8px;">
          <strong data-i18n="Learning by Language">Learning by Language</strong>
          <span class="muted" data-i18n="Current skill indicators">Current skill indicators</span>
        </div>
        <div id="adminLanguageTable" class="table-wrap"></div>
        <div class="muted" style="margin-top:8px;" data-i18n="Speaking time measures practice duration, not an assessed fluency score.">Speaking time measures practice duration, not an assessed fluency score.</div>
      </div>

      <div class="panel">
        <div class="row between" style="margin-bottom:8px;">
          <strong data-i18n="Learning Progress (Last 30 Days)">Learning Progress (Last 30 Days)</strong>
          <span class="muted" data-i18n="Scores and speaking time by language">Scores and speaking time by language</span>
        </div>
        <div id="adminLearningProgress" class="two-col"></div>
      </div>

      <div class="panel">
        <div class="row between" style="margin-bottom:10px;">
          <div>
            <strong data-i18n="Per-user learning details">Per-user learning details</strong>
            <div class="muted" data-i18n="Choose a user to review their individual learning statistics.">Choose a user to review their individual learning statistics.</div>
          </div>
          <label class="muted" for="adminUserDetailSelect">
            <span data-i18n="Select user">Select user</span>
            <select id="adminUserDetailSelect" style="margin-left:6px;min-width:180px;"></select>
          </label>
        </div>
        <h3 id="adminUserDetailTitle" style="margin:8px 0;"></h3>
        <div id="adminUserDetailSummary" class="kpi-grid"></div>
        <div class="two-col" style="margin-top:12px;">
          <div class="panel">
            <strong data-i18n="Learning by Language">Learning by Language</strong>
            <div id="adminUserLanguageTable" class="table-wrap" style="margin-top:8px;"></div>
          </div>
          <div class="panel">
            <strong data-i18n="Vocabulary test by category">Vocabulary test by category</strong>
            <div id="adminUserVocabularyCategories" class="table-wrap" style="margin-top:8px;"></div>
          </div>
        </div>
        <div class="panel">
          <strong data-i18n="Learning Progress (Last 30 Days)">Learning Progress (Last 30 Days)</strong>
          <div id="adminUserLearningProgress" class="two-col" style="margin-top:8px;"></div>
        </div>
      </div>

      <div class="panel">
        <div class="row between" style="margin-bottom:8px;"><strong data-i18n="All Users">All Users</strong><span id="adminUserCount" class="muted"></span></div>
        <div class="table-wrap" id="adminUsersTable"></div>
      </div>

      <div class="panel">
        <div class="row between" style="margin-bottom:8px;"><strong data-i18n="Recent Voice Sessions">Recent Voice Sessions</strong><span class="muted" data-i18n="Latest 25">Latest 25</span></div>
        <div class="table-wrap" id="adminSessionsTable"></div>
      </div>

      <div class="panel">
        <div class="row between" style="margin-bottom:8px;">
          <strong data-i18n="Recent Activity Log">Recent Activity Log</strong>
          <input id="adminEvtFilter" data-i18n-placeholder="Filter by user or feature..." placeholder="Filter by user or feature..." style="padding:6px 10px;font-size:13px;min-width:200px;" />
        </div>
        <div class="table-wrap" id="adminEventsTable"></div>
      </div>

      <div class="panel">
        <strong style="display:block;margin-bottom:8px;" data-i18n="System Info">System Info</strong>
        <div id="adminSystemInfo" class="muted"></div>
      </div>
    </section>
  </div>

<script>
const LEVEL_MAP = {
  1:"A1 · Absolute Beginner", 2:"A1+ · Elementary", 3:"A2 · Pre-Intermediate",
  4:"A2+ · Lower Intermediate", 5:"B1 · Intermediate", 6:"B1+ · Upper-Intermediate",
  7:"B2 · Strong B2", 8:"B2+/C1 · Advanced", 9:"C1 · Fluent / Academic", 10:"C2 · Near-Native"
};
const LANGUAGE_LABELS = {en:"English", fr:"Français", de:"Deutsch", es:"Español"};
const UI_TRANSLATIONS = __UI_TRANSLATIONS_JSON__;
const DEFAULT_LANGUAGE = "__DEFAULT_UI_LANGUAGE__";
const DEFAULT_LEARNING_LANGUAGE = "__DEFAULT_LEARNING_LANGUAGE__";
const LANGUAGE_STORAGE_KEY = "english-tutor-ui-language";
const LEARNING_LANGUAGE_STORAGE_KEY = "english-tutor-learning-language";
let currentLanguage = ["en", "fr", "de", "es"].includes(localStorage.getItem(LANGUAGE_STORAGE_KEY))
  ? localStorage.getItem(LANGUAGE_STORAGE_KEY)
  : DEFAULT_LANGUAGE;
let currentLearningLanguage = ["en", "fr", "de", "es"].includes(localStorage.getItem(LEARNING_LANGUAGE_STORAGE_KEY))
  ? localStorage.getItem(LEARNING_LANGUAGE_STORAGE_KEY)
  : DEFAULT_LEARNING_LANGUAGE;
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
let ws=null, inCtx=null, playCtx=null, stream=null, proc=null, srcNode=null, nextTime=0, running=false, pendingCmd=null, hasLiveFix=false;
let pronIndex=0, pronAttempts=0, currentPronDrill=null, adminTimer=null, adminLastEvents=[], adminVocabularyTestDailyRows=[];
let vocabTestQueue=[], vocabTestIndex=0, vocabTestSessionId=null, vocabTestTimer=null, vocabTestStartedAt=0;
let vocabTestQuestions=[], vocabTestQuestionIndex=0, vocabTestAnswers={}, vocabRecognition=null, vocabSpeechUtterance=null;

function tr(key, values={}) {
  let value = UI_TRANSLATIONS[currentLanguage]?.[key] ?? key;
  for (const [name, replacement] of Object.entries(values)) value = value.replaceAll(`{${name}}`, String(replacement));
  return value;
}

function applyLanguage() {
  document.documentElement.lang = currentLanguage;
  document.title = tr("English Tutor");
  $("languageSelect").value = currentLanguage;
  $("learningLanguageSelect").value = currentLearningLanguage;
  document.querySelectorAll("[data-i18n]").forEach((el) => { el.textContent = tr(el.dataset.i18n); });
  document.querySelectorAll("[data-i18n-placeholder]").forEach((el) => { el.placeholder = tr(el.dataset.i18nPlaceholder); });
  document.querySelectorAll("[data-i18n-aria-label]").forEach((el) => { el.setAttribute("aria-label", tr(el.dataset.i18nAriaLabel)); });
  syncSliders();
  if (running) {
    $("toggleBtn").textContent = tr("Stop Session");
    setStatus(tr("Connected · Listening"), true);
  } else if (ws) {
    setStatus(tr("Stopped"), false);
  }
  if (currentPronDrill) {
    $("pronIpa").textContent = `${tr("IPA")}: ${currentPronDrill.ipa}`;
    $("pronFocus").textContent = `${tr("Focus")}: ${currentPronDrill.focus}`;
    $("pronStatePill").textContent = tr("Attempt {count} · Target 90%", {count:pronAttempts});
  }
  if (!$("tab-admin").classList.contains("hidden")) loadAdmin();
}

$("languageSelect").onchange = () => {
  currentLanguage = $("languageSelect").value;
  localStorage.setItem(LANGUAGE_STORAGE_KEY, currentLanguage);
  applyLanguage();
  sendLanguageSettings();
};
$("learningLanguageSelect").onchange = async () => {
  currentLearningLanguage = $("learningLanguageSelect").value;
  localStorage.setItem(LEARNING_LANGUAGE_STORAGE_KEY, currentLearningLanguage);
  sendLanguageSettings();
  if (!$("appBox").classList.contains("hidden")) {
    loadErrors();
    loadVocab();
  }
  if (!$("pronBox").classList.contains("hidden")) {
    const drill = await loadPronunciationDrill(true);
    if (running) sendCmd({type:"pronunciation_drill", level:+$("lvl").value, index:pronIndex, sentence:drill.sentence});
  }
};
applyLanguage();

const BASE_PATH = (() => {
  let p = location.pathname;
  for (const suffix of ["/test", "/index.html", "/admin"]) {
    if (p.endsWith(suffix)) { p = p.slice(0, -suffix.length); break; }
  }
  if (!p.endsWith("/")) p += "/";
  return p;
})();
function isLocalHomeAssistantIngress(){
  return location.origin === "http://homeassistant.local:8123"
    && /^\/[a-f0-9]{8}_english_tutor(?:\/|$)/i.test(location.pathname);
}
const apiUrl = (path) => `${BASE_PATH}${String(path).replace(/^\\/+/, "")}`;
const wsUrl = (path) => {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  return `${proto}//${location.host}${apiUrl(path)}`;
};
if ($("exportCsvLink")) $("exportCsvLink").href = apiUrl("api/errors/export.csv");
if ($("exportAdminCsvLink")) $("exportAdminCsvLink").href = apiUrl("api/admin/export.csv");
if (!window.isSecureContext && $("httpsHint")) $("httpsHint").classList.remove("hidden");

function log(m){ $("log").textContent += m + "\\n"; $("log").scrollTop = $("log").scrollHeight; }
function setStatus(text, live=false){ $("statusPill").textContent = text; $("statusPill").classList.toggle("live", live); }
function showSessionAlert(msg){ const el=$("sessionAlert"); if(!msg){ el.classList.add("hidden"); el.textContent=""; } else { el.textContent=msg; el.classList.remove("hidden"); } }
function showAuthError(msg){ const el=$("authMsg"); el.textContent=msg; el.classList.remove("hidden"); }

function formatApiError(raw){
  try {
    const parsed = JSON.parse(raw);
    if (typeof parsed.detail === "string") return tr(parsed.detail);
    if (Array.isArray(parsed.detail)) {
      return parsed.detail.map((d) => `${Array.isArray(d.loc)?d.loc[d.loc.length-1]:"field"}: ${tr(d.msg)}`).join(" · ");
    }
  } catch {}
  return raw || tr("Request failed");
}

async function api(path, opts={}){
  const r = await fetch(apiUrl(path), { headers:{"Content-Type":"application/json"}, ...opts });
  const text = await r.text();
  if (!r.ok) throw new Error(formatApiError(text));
  return text ? JSON.parse(text) : {};
}

const TAB_NAMES = ["tutor", "errors", "vocab", "vocabtest", "admin"];
let displayedUser=null, currentAdminDashboard=null;

function showTab(tab, scroll=false){
  document.querySelectorAll(".tabs button").forEach((button) => {
    const active = button.dataset.tab === tab;
    button.classList.toggle("active", active);
    if (active) button.setAttribute("aria-current", "page");
    else button.removeAttribute("aria-current");
  });
  TAB_NAMES.forEach((name) => $(`tab-${name}`).classList.toggle("hidden", name !== tab));
  if (tab === "errors") loadErrors();
  if (tab === "vocab") loadVocab();
  if (tab === "vocabtest") loadVocabularyTest();
  if (tab === "admin") loadAdmin();
  if (scroll){
    window.scrollTo({
      top:0,
      behavior:matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth",
    });
  }
}

function updateLoggedInView(force=false){
  if (!displayedUser) return;
  const showAdminDashboard = !!displayedUser.is_admin
    && isLocalHomeAssistantIngress()
    && !window.matchMedia("(max-width:900px)").matches;
  const viewChanged = force || showAdminDashboard !== currentAdminDashboard;
  currentAdminDashboard = showAdminDashboard;
  document.body.classList.toggle("admin-mode", showAdminDashboard);
  document.body.classList.toggle("learner-mode", !showAdminDashboard);
  $("adminTabBtn").classList.toggle("hidden", !showAdminDashboard);
  $("languageSettings").classList.toggle("hidden", showAdminDashboard);
  if (viewChanged){
    if (showAdminDashboard){
      document.querySelector(".tabs").classList.add("hidden");
      showTab("admin");
      if ($("adminAutoRefresh").checked && !adminTimer) adminTimer = setInterval(loadAdmin, 30000);
    } else {
      if (adminTimer){ clearInterval(adminTimer); adminTimer = null; }
      document.querySelector(".tabs").classList.remove("hidden");
      showTab("tutor");
    }
  }
}

function showLoggedIn(user){
  $("authMsg").classList.add("hidden");
  $("authBox").classList.add("hidden");
  $("appBox").classList.remove("hidden");
  $("whoAmI").textContent = user.username;
  if (user.ingress_user) $("logoutBtn").classList.add("hidden");
  else $("logoutBtn").classList.remove("hidden");
  $("adminAccessDenied").classList.add("hidden");
  displayedUser = user;
  updateLoggedInView(true);
}

window.addEventListener("resize", () => updateLoggedInView());

async function checkMe(){
  const r = await fetch(apiUrl("api/auth/me"));
  if (r.ok) showLoggedIn(await r.json());
}

async function submitAuth(mode){
  const username = $("authUser").value.trim();
  const password = $("authPass").value;
  if (username.length < 2) return showAuthError(tr("Username must be at least 2 characters."));
  if (password.length < 4) return showAuthError(tr("Password must be at least 4 characters."));
  $("authMsg").classList.add("hidden");
  try {
    const data = await api(`/api/auth/${mode}`, { method:"POST", body:JSON.stringify({ username, password }) });
    showLoggedIn(data);
  } catch(e){ showAuthError(e.message); }
}

$("authForm").onsubmit = (e) => { e.preventDefault(); submitAuth("login"); };
$("regBtn").onclick = () => submitAuth("register");
$("logoutBtn").onclick = async () => { await api("/api/auth/logout", { method:"POST" }); location.reload(); };

document.querySelectorAll(".tabs button").forEach((button) => {
  button.onclick = () => showTab(button.dataset.tab, true);
});
$("openVocabPracticeBtn").onclick = () => showTab("vocab", true);
$("openVocabTestBtn").onclick = () => showTab("vocabtest", true);

function syncSliders(){
  const l = +$("lvl").value;
  $("lvlLbl").textContent = `${l} · ${tr(LEVEL_MAP[l] || "")}`;
  $("grLbl").textContent = `${$("gr").value} / 10`;
  $("prLbl").textContent = `${$("pr").value} / 10`;
}
["lvl","gr","pr"].forEach((k) => { $(k).oninput = syncSliders; });
syncSliders();

$("clearLiveBtn").onclick = () => {
  hasLiveFix = false;
  $("liveFixes").innerHTML = `<p class="muted">${esc(tr("Cleared live fixes for this session."))}</p>`;
};

function addLiveFix(d){
  if (!hasLiveFix) { $("liveFixes").innerHTML = ""; hasLiveFix = true; }
  $("liveFixDetails").open = true;
  const div = document.createElement("div");
  div.className = "card";
  div.innerHTML = `<span class="pill">${esc(d.category || "correction")}</span>`
    + `<div class="orig" style="margin-top:6px;">${esc(d.original)}</div><div class="fix">${esc(d.correction)}</div>`
    + (d.ipa_hint ? `<div class="ipa">${tr("IPA")}: ${esc(d.ipa_hint)}</div>` : "")
    + `<div class="exp">${esc(d.explanation)}</div>`;
  $("liveFixes").prepend(div);
}

function sendCmd(obj){
  if (!ws || ws.readyState !== 1) return false;
  ws.send(JSON.stringify(obj));
  return true;
}

function sendLanguageSettings(){
  if (ws && ws.readyState === 1) {
    sendCmd({type:"learning_language_change", learning_language:currentLearningLanguage, support_language:currentLanguage});
  }
}

function setButtonsBusy(busy){
  $("drillBtn").disabled = busy;
  $("pronDrillBtn").disabled = busy;
  $("errDrillBtn").disabled = busy;
}

async function loadPronunciationDrill(resetAttempts=true){
  const lvl = +$("lvl").value;
  const drill = await api(`/api/pronunciation/next?level=${lvl}&index=${pronIndex}&learning_language=${currentLearningLanguage}`);
  currentPronDrill = drill;
  if (resetAttempts) pronAttempts = 0;
  $("pronBox").classList.remove("hidden");
  $("pronSentence").textContent = drill.sentence;
  $("pronIpa").textContent = `${tr("IPA")}: ${drill.ipa}`;
  $("pronFocus").textContent = `${tr("Focus")}: ${drill.focus}`;
  $("pronStatePill").textContent = tr("Attempt {count} · Target 90%", {count:pronAttempts});
  $("pronFeedback").textContent = tr("Repeat the sentence aloud (and/or verify) until it reaches 90%+, then move on.");
  return drill;
}

async function startSession(cmd=null){
  showSessionAlert("");
  if (!window.isSecureContext || !navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
    showSessionAlert(tr("Microphone access requires HTTPS (or localhost). Open this app via Home Assistant Ingress over HTTPS or through your HTTPS reverse proxy."));
    return;
  }
  pendingCmd = cmd;
  setButtonsBusy(true);
  const initialLearningLanguage = currentLearningLanguage;
  const initialSupportLanguage = currentLanguage;
  const q = new URLSearchParams({
    level:$("lvl").value,
    grammar_focus:$("gr").value,
    pronunciation_focus:$("pr").value,
    learning_language:initialLearningLanguage,
    support_language:initialSupportLanguage,
  });
  ws = new WebSocket(wsUrl(`ws/tutor?${q}`));
  playCtx = new AudioContext({ sampleRate: 24000 });
  nextTime = playCtx.currentTime;

  ws.onopen = () => {
    setStatus(tr("Connected · Listening"), true);
    $("voiceHero").classList.add("is-live");
    if (initialLearningLanguage !== currentLearningLanguage || initialSupportLanguage !== currentLanguage) sendLanguageSettings();
    setButtonsBusy(false);
    if (pendingCmd) { const c = pendingCmd; pendingCmd = null; setTimeout(() => sendCmd(c), 250); }
  };
  ws.onclose = (ev) => {
    if (ev.code !== 1000 && !running) showSessionAlert(tr("Connection closed ({code}). Check your Gemini API quota/billing.", {code:ev.code}));
    stopSession();
  };
  ws.onmessage = (e) => {
    const msg = JSON.parse(e.data);
    if (msg.type === "error") { showSessionAlert(msg.message); log("ERR: " + msg.message); }
    if (msg.type === "error_correction") { addLiveFix(msg.data||{}); loadErrors(); }
    if (msg.type === "transcript") log("AI: " + msg.text);
    if (msg.type === "audio") {
      const raw = Uint8Array.from(atob(msg.payload), (c) => c.charCodeAt(0));
      const pcm = new Int16Array(raw.buffer);
      const buf = playCtx.createBuffer(1, pcm.length, 24000);
      const ch = buf.getChannelData(0);
      for (let i=0;i<pcm.length;i++) ch[i] = pcm[i]/32768;
      const src = playCtx.createBufferSource();
      src.buffer = buf; src.connect(playCtx.destination);
      nextTime = Math.max(nextTime, playCtx.currentTime); src.start(nextTime); nextTime += buf.duration;
    }
  };

  try {
    stream = await navigator.mediaDevices.getUserMedia({ audio: true });
    inCtx = new AudioContext({ sampleRate: 16000 });
    srcNode = inCtx.createMediaStreamSource(stream);
    proc = inCtx.createScriptProcessor(2048, 1, 1);
    proc.onaudioprocess = (ev) => {
      if (!running || !ws || ws.readyState !== 1) return;
      const f32 = ev.inputBuffer.getChannelData(0);
      const i16 = new Int16Array(f32.length);
      for (let i=0;i<f32.length;i++) i16[i] = Math.max(-32768, Math.min(32767, f32[i]*32768));
      const bytes = new Uint8Array(i16.buffer);
      let bin = ""; for (let i=0;i<bytes.length;i++) bin += String.fromCharCode(bytes[i]);
      ws.send(JSON.stringify({ type:"audio", payload:btoa(bin) }));
    };
    srcNode.connect(proc); proc.connect(inCtx.destination);
    running = true;
    $("toggleBtn").textContent = tr("Stop Session");
    $("toggleBtn").classList.add("stop");
  } catch (e) {
    showSessionAlert(tr("Microphone access failed: {message}", {message:e.message}));
    stopSession();
  }
}

function stopSession(){
  running = false; pendingCmd = null; setButtonsBusy(false);
  $("voiceHero").classList.remove("is-live");
  $("toggleBtn").textContent = tr("Start Session"); $("toggleBtn").classList.remove("stop"); setStatus(tr("Stopped"), false);
  try{proc?.disconnect();}catch{} try{srcNode?.disconnect();}catch{} try{stream?.getTracks().forEach(t=>t.stop());}catch{}
  try{inCtx?.close();}catch{} try{playCtx?.close();}catch{} try{ws?.close(1000);}catch{}
}

$("toggleBtn").onclick = () => running ? stopSession() : startSession(null);
$("drillBtn").onclick = () => {
  const cmd = {type:"grammar_drill", level:+$("lvl").value, grammar_focus:+$("gr").value, pronunciation_focus:+$("pr").value};
  if (!sendCmd(cmd)) startSession(cmd);
};
$("pronDrillBtn").onclick = async () => {
  const drill = await loadPronunciationDrill(true);
  const cmd = {type:"pronunciation_drill", level:+$("lvl").value, index:pronIndex, sentence:drill.sentence};
  if (!sendCmd(cmd)) startSession(cmd);
};
$("pronCheckBtn").onclick = async () => {
  if (!currentPronDrill) await loadPronunciationDrill(true);
  const attempt = ($("pronAttempt").value || "").trim();
  if (!attempt) return;
  pronAttempts += 1;
  const res = await api("/api/pronunciation/check", {
    method: "POST",
    body: JSON.stringify({ target_sentence: currentPronDrill.sentence, attempt, pass_threshold: 90, learning_language:currentLearningLanguage }),
  });
  $("pronStatePill").textContent = tr("Attempt {count} · Score {score}%", {count:pronAttempts, score:res.score});
  $("pronFeedback").textContent = `${res.passed ? tr("PERFECT — ") : tr("REPEAT — ")}${res.feedback}`;
  if (res.passed) {
    pronIndex += 1;
    loadErrors();
  } else {
    sendCmd({type:"pronunciation_drill", level:+$("lvl").value, index:pronIndex, sentence:currentPronDrill.sentence});
    loadErrors();
  }
};
$("pronNextBtn").onclick = async () => {
  pronIndex += 1;
  const drill = await loadPronunciationDrill(true);
  sendCmd({type:"pronunciation_drill", level:+$("lvl").value, index:pronIndex, sentence:drill.sentence});
};
$("errDrillBtn").onclick = () => {
  const cmd = {type:"error_drill", level:+$("lvl").value};
  if (!sendCmd(cmd)) startSession(cmd);
};

async function loadErrors(){
  const only = $("onlyUnmastered").checked ? "1" : "0";
  $("exportCsvLink").href = apiUrl(`api/errors/export.csv?learning_language=${currentLearningLanguage}`);
  const data = await api(`/api/errors?only_unmastered=${only}&learning_language=${currentLearningLanguage}`);
  $("duePill").textContent = tr("{count} due errors", {count:data.unmastered_count});
  $("errorHistory").innerHTML = data.items.map((it) => `
    <div class="card">
      <div class="row between" style="margin-bottom:6px;">
        <span class="pill">${esc(it.category)} · ${tr("streak")} ${it.streak}</span>
        <span class="muted">${tr(it.mastered ? "Mastered" : "Needs review")}</span>
      </div>
      <div class="orig">${esc(it.original)}</div>
      <div class="fix">${esc(it.correction)}</div>
      ${it.ipa_hint ? `<div class="ipa">${tr("IPA")}: ${esc(it.ipa_hint)}</div>` : ""}
      <div class="exp">${esc(it.explanation)}</div>
      <div class="row" style="margin-top:10px;margin-bottom:0;">
        <button class="secondary" onclick="reviewErr(${it.id},'again')">${tr("Again")}</button>
        <button onclick="reviewErr(${it.id},'good')">${tr("Good")}</button>
        <button class="good" onclick="reviewErr(${it.id},'mastered')">${tr("Mastered")}</button>
      </div>
    </div>
  `).join("") || `<div class="panel muted">${esc(tr("No error records match this filter."))}</div>`;
}

window.reviewErr = async (id, outcome) => { await api(`/api/errors/${id}/review`, {method:"POST", body:JSON.stringify({outcome})}); loadErrors(); };
$("refreshErrBtn").onclick = loadErrors;
$("onlyUnmastered").onchange = loadErrors;
$("clearHistoryBtn").onclick = async () => {
  if (!confirm(tr("Delete saved error history for this learning language?"))) return;
  await api(`/api/errors?learning_language=${currentLearningLanguage}`, { method:"DELETE" });
  loadErrors();
};

async function loadVocab(){
  const lvl = +$("lvl").value;
  const data = await api(`/api/vocab/modules?level=${lvl}&learning_language=${currentLearningLanguage}`);
  $("vocabBandLabel").textContent = tr("Topics for {band}", {band:data.band_label});
  $("vocabModules").innerHTML = data.modules.map((m) => `
    <div class="panel">
      <div class="row between">
        <div>
          <strong>${esc(m.title)}</strong> <span class="pill">${esc(tr(m.rating))} · ${m.mastery_pct}% (${m.checked_words}/${m.total_words} ${tr("checked")})</span>
          <div class="muted" style="margin-top:4px;">${esc(m.description)}</div>
        </div>
        <button class="secondary" onclick="drillVocab('${esc(m.key)}')">${tr("Practice in Tutor")}</button>
      </div>
      <div class="bar-bg"><div class="bar-fill" style="width:${m.mastery_pct}%"></div></div>
      <div class="word-grid">
        ${m.words.map((w) => `
          <div class="card" style="margin:0;">
            <div><strong>${esc(w.term)}</strong> <span class="ipa">${esc(w.ipa)}</span></div>
            <div class="exp">${esc(w.definition)}</div>
            <div class="muted" style="margin-top:6px;">${tr("Verified mastery")}: ${w.mastery_score}% (${w.verified_checks} ${tr("checks")})</div>
            <div class="row" style="margin-top:8px;margin-bottom:4px;">
              <input id="chk_${w.id}" placeholder="${esc(tr("Write a sentence using '{word}'...", {word:w.term}))}" style="flex:1;min-width:160px;" />
              <button onclick="checkVocab('${m.key}','${w.id}')">${tr("Check")}</button>
            </div>
            <div id="fb_${w.id}" class="muted">${w.last_feedback ? esc(w.last_feedback) : esc(tr("No check yet."))}</div>
          </div>
        `).join("")}
      </div>
    </div>
  `).join("");
}

$("regenVocabBtn").onclick = loadVocab;

function formatTestDuration(seconds){
  const total = Math.max(0, Math.floor(seconds || 0));
  return `${String(Math.floor(total / 60)).padStart(2, "0")}:${String(total % 60).padStart(2, "0")}`;
}

function renderVocabTestProgress(progress){
  $("vocabTestProgress").innerHTML = progress.map((item) => `
    <div class="vocab-test-category">
      <div style="width:100%;">
        <div class="row between" style="margin:0 0 6px;">
          <strong>${esc(item.title)}</strong>
          <span class="pill">${item.level ? `L${item.level}` : esc(tr("Not started"))}</span>
        </div>
        <div class="muted">${item.accuracy}% ${tr("accuracy")} · ${item.questions_answered} ${tr("words tested")} · ${formatTestDuration(item.time_spent_sec)} ${tr("spent")}</div>
        <div class="bar-bg"><div class="bar-fill" style="width:${item.accuracy}%"></div></div>
        <div class="muted">${item.tests} ${tr("tests")} · ${esc(item.level ? tr("Vocabulary level {level}/10", {level:item.level}) : tr("Not started"))}</div>
      </div>
    </div>
  `).join("");
}

function renderVocabTestTrend(history){
  const byDate = new Map();
  for (const item of history){
    const stats = byDate.get(item.date) || {correct:0, questions:0, seconds:0};
    stats.correct += item.correct_answers;
    stats.questions += item.questions_answered;
    stats.seconds += item.time_spent_sec;
    byDate.set(item.date, stats);
  }
  const points = [...byDate.entries()].sort(([a],[b]) => a.localeCompare(b)).slice(-30);
  if (!points.length){
    $("vocabTestTrend").innerHTML = `<p class="muted">${esc(tr("Complete a category test to start your progress chart."))}</p>`;
    return;
  }
  $("vocabTestTrend").innerHTML = `<div class="spark" role="img" aria-label="${esc(tr("Daily vocabulary accuracy for the last 30 days"))}">`
    + points.map(([date, stats]) => {
      const accuracy = stats.questions ? Math.round(stats.correct / stats.questions * 100) : 0;
      const height = Math.max(3, accuracy);
      return `<div class="spark-col" title="${esc(tr("{date}: {accuracy}% accuracy, {minutes} minutes", {date, accuracy, minutes:(stats.seconds/60).toFixed(1)}))}"><div class="spark-bar" style="height:${height}%;opacity:${stats.questions ? 1 : 0.25}"></div><div class="spark-lbl">${esc(date.slice(5))}</div></div>`;
    }).join("")
    + `</div><div class="muted">${esc(tr("Daily accuracy; hover a bar for accuracy and time spent."))}</div>`;
}

function updateVocabTestSelectionCount(){
  const checks = [...$("vocabTestCategories").querySelectorAll('input[type="checkbox"]')];
  const selected = checks.filter((check) => check.checked).length;
  $("vocabTestSelectionCount").textContent = tr("{selected} of {total} selected", {selected, total:checks.length});
  $("vocabTestSelectAll").checked = checks.length > 0 && selected === checks.length;
  $("vocabTestSelectAll").indeterminate = selected > 0 && selected < checks.length;
}

async function fetchVocabularyTest(preserveSelection=true){
  const existingChecks = $("vocabTestCategories").querySelectorAll('input[type="checkbox"]');
  const hasExistingSelection = preserveSelection && existingChecks.length > 0;
  const previouslySelected = hasExistingSelection
    ? new Set([...existingChecks].filter((check) => check.checked).map((check) => check.value))
    : null;
  const data = await api("api/vocabulary-test/catalog");
  $("vocabTestBankCount").textContent = tr("{words} words · {subcategories} subcategories", {
    words:data.categories.reduce((total, category) => total + category.subcategories.reduce((sum, subcategory) => sum + subcategory.words, 0), 0),
    subcategories:data.categories.reduce((total, category) => total + category.subcategories.length, 0),
  });
  $("vocabTestCategories").innerHTML = data.categories.map((category) => {
    const progress = data.progress.find((item) => item.category_key === category.id);
    const selected = previouslySelected ? previouslySelected.has(category.id) : true;
    return `<label class="vocab-test-category" for="vocab_category_${esc(category.id)}">
      <input id="vocab_category_${esc(category.id)}" type="checkbox" value="${esc(category.id)}" ${selected ? "checked" : ""} />
      <span><strong>${esc(category.title)}</strong><span class="muted" style="display:block;margin-top:3px;">${category.subcategories.length} ${tr("subcategories")} · ${category.subcategories.reduce((sum, subcategory) => sum + subcategory.words, 0)} ${tr("words")} · ${progress?.tests || 0} ${tr("tests")}</span></span>
    </label>`;
  }).join("");
  $("vocabTestCategories").onchange = updateVocabTestSelectionCount;
  $("vocabTestSelectAll").onchange = () => {
    $("vocabTestCategories").querySelectorAll('input[type="checkbox"]').forEach((check) => { check.checked = $("vocabTestSelectAll").checked; });
    updateVocabTestSelectionCount();
  };
  updateVocabTestSelectionCount();
  renderVocabTestProgress(data.progress);
  renderVocabTestTrend(data.history);
}

function showVocabTestAlert(message){
  const alert = $("vocabTestAlert");
  alert.textContent = message || "";
  alert.classList.toggle("hidden", !message);
}

function vocabRecognitionConstructor(){
  return window.SpeechRecognition || window.webkitSpeechRecognition;
}

function vocabVoiceSupportError(){
  if (!window.isSecureContext) return tr("Spoken vocabulary tests require HTTPS or localhost.");
  if (!window.speechSynthesis || !window.SpeechSynthesisUtterance) return tr("This browser does not support spoken clues.");
  if (!vocabRecognitionConstructor()) return tr("This browser does not support speech recognition. Use a recent version of Chrome or Edge.");
  return "";
}

function vocabVoiceLocale(language){
  return {en:"en-US", fr:"fr-FR", de:"de-DE", es:"es-ES"}[language] || "en-US";
}

function speakVocabText(text, language, onend=()=>{}){
  if (!window.speechSynthesis || !window.SpeechSynthesisUtterance){
    showVocabTestAlert(tr("This browser does not support spoken clues."));
    return false;
  }
  const utterance = new SpeechSynthesisUtterance(text);
  utterance.lang = language;
  utterance.voice = window.speechSynthesis.getVoices().find((voice) => voice.lang.toLowerCase().startsWith(language.toLowerCase())) || null;
  utterance.onend = () => {
    if (vocabSpeechUtterance === utterance) vocabSpeechUtterance = null;
    onend();
  };
  utterance.onerror = (event) => {
    if (vocabSpeechUtterance === utterance) vocabSpeechUtterance = null;
    showVocabTestAlert(tr("Speech playback failed. Check your device audio and try again."));
    $("vocabTestVoiceStatus").textContent = tr("Speech playback failed. Check your device audio and try again.");
    console.warn("Vocabulary speech playback failed:", event.error);
  };
  vocabSpeechUtterance = utterance;
  window.speechSynthesis.speak(utterance);
  return true;
}

function stopVocabTestAudio(){
  if (vocabRecognition){
    const recognition = vocabRecognition;
    vocabRecognition = null;
    recognition.onstart = null;
    recognition.onresult = null;
    recognition.onerror = null;
    recognition.onend = null;
    try {
      recognition.abort();
    } catch (error) {
      console.warn("Vocabulary speech recognition could not be stopped:", error);
    }
  }
  if (vocabSpeechUtterance){
    vocabSpeechUtterance.onend = null;
    vocabSpeechUtterance.onerror = null;
    vocabSpeechUtterance = null;
  }
  window.speechSynthesis?.cancel();
}

function speakVocabPrompt(){
  const question = vocabTestQuestions[vocabTestQuestionIndex];
  if (!question) return;
  stopVocabTestAudio();
  $("repeatVocabPromptBtn").disabled = true;
  $("recordVocabAnswerBtn").disabled = true;
  $("vocabTestVoiceStatus").textContent = tr("Speaking the Polish clue...");
  if (!speakVocabText(question.hint, "pl-PL", () => {
    $("repeatVocabPromptBtn").disabled = false;
    $("recordVocabAnswerBtn").disabled = false;
    $("vocabTestVoiceStatus").textContent = tr("Now say the English word aloud.");
  })){
    $("repeatVocabPromptBtn").disabled = false;
  }
}

function renderVocabTestQuestion(){
  const question = vocabTestQuestions[vocabTestQuestionIndex];
  $("vocabTestQuestions").innerHTML = `<div class="vocab-test-question vocab-test-prompt">
    <span class="pill">${esc(tr("Question {current} of {total}", {current:vocabTestQuestionIndex+1, total:vocabTestQuestions.length}))}</span>
    <strong>${esc(question.subcategory)}</strong>
    <span class="muted">${esc(tr("Listen to the Polish clue and say the English word aloud. Your answer will not be shown as text."))}</span>
  </div>`;
  $("repeatVocabPromptBtn").disabled = false;
  $("recordVocabAnswerBtn").disabled = true;
  $("skipVocabQuestionBtn").classList.remove("hidden");
  $("nextVocabQuestionBtn").disabled = true;
  $("nextVocabQuestionBtn").textContent = tr(vocabTestQuestionIndex + 1 === vocabTestQuestions.length ? "Finish category" : "Next question");
  $("vocabTestVoiceStatus").classList.remove("hidden");
  $("vocabTestVoiceStatus").textContent = tr("Press Hear Polish clue to begin.");
}

async function submitCurrentVocabTest(){
  if (!vocabTestSessionId) return;
  const answers = Object.fromEntries(vocabTestQuestions.map((question) => [question.id, vocabTestAnswers[question.id] || ""]));
  $("nextVocabQuestionBtn").disabled = true;
  $("recordVocabAnswerBtn").disabled = true;
  $("skipVocabQuestionBtn").disabled = true;
  try {
    const result = await api("api/vocabulary-test/finish", {
      method:"POST",
      body:JSON.stringify({session_id:vocabTestSessionId, answers}),
    });
    vocabTestSessionId = null;
    clearInterval(vocabTestTimer);
    $("vocabTestQuestions").innerHTML = "";
    $("vocabTestVoiceControls").classList.add("hidden");
    $("vocabTestVoiceStatus").classList.add("hidden");
    $("vocabTestResult").classList.remove("hidden");
    $("vocabTestResult").innerHTML = `<div class="panel">
      <strong>${esc(tr("{correct} of {total} correct · {accuracy}%", {correct:result.correct, total:result.total, accuracy:result.accuracy}))}</strong>
      <span class="pill">${esc(tr("Vocabulary level {level}/10", {level:result.level}))}</span>
      <span class="pill">${formatTestDuration(result.duration_sec)} ${tr("spent")}</span>
      <p class="muted">${esc(tr("Listen to your score and missed words."))}</p>
      <button id="hearVocabTestResultsBtn" type="button">${esc(tr("Hear results"))}</button>
      <button id="continueVocabTestBtn" type="button" style="margin-left:8px;">${esc(tr(vocabTestIndex + 1 < vocabTestQueue.length ? "Next category" : "Finish tests"))}</button>
    </div>`;
    $("hearVocabTestResultsBtn").onclick = () => speakVocabTestResult(result);
    $("continueVocabTestBtn").onclick = () => {
      stopVocabTestAudio();
      vocabTestIndex += 1;
      startNextVocabTest();
    };
    await loadVocabularyTest(true);
  } catch (error) {
    showVocabTestAlert(error.message);
    $("nextVocabQuestionBtn").disabled = false;
  } finally {
    $("skipVocabQuestionBtn").disabled = false;
  }
}

function speakVocabTestResult(result){
  stopVocabTestAudio();
  const queue = [{
    text:tr("{correct} of {total} correct · {accuracy}%", {correct:result.correct, total:result.total, accuracy:result.accuracy})
      + `. ${tr("Vocabulary level {level}/10", {level:result.level})}. ${formatTestDuration(result.duration_sec)} ${tr("spent")}.`,
    language:vocabVoiceLocale(currentLanguage),
  }];
  for (const item of result.results.filter((answer) => !answer.correct)){
    queue.push({text:item.hint, language:"pl-PL"}, {text:item.answer, language:"en-US"});
  }
  const playNext = () => {
    const item = queue.shift();
    if (item) speakVocabText(item.text, item.language, playNext);
    else $("vocabTestVoiceStatus").textContent = tr("Results finished.");
  };
  $("vocabTestVoiceStatus").classList.remove("hidden");
  $("vocabTestVoiceStatus").textContent = tr("Speaking your results...");
  playNext();
}

function startVocabAnswerRecognition(){
  const question = vocabTestQuestions[vocabTestQuestionIndex];
  const Recognition = vocabRecognitionConstructor();
  if (!question || !Recognition) {
    showVocabTestAlert(vocabVoiceSupportError() || tr("Speech recognition is not available."));
    return;
  }
  stopVocabTestAudio();
  const recognition = new Recognition();
  let captured = false;
  recognition.lang = "en-US";
  recognition.continuous = false;
  recognition.interimResults = false;
  recognition.maxAlternatives = 1;
  recognition.onstart = () => {
    $("recordVocabAnswerBtn").disabled = true;
    $("repeatVocabPromptBtn").disabled = true;
    $("skipVocabQuestionBtn").disabled = true;
    $("nextVocabQuestionBtn").disabled = true;
    $("vocabTestVoiceStatus").textContent = tr("Listening. Say the English word now.");
  };
  recognition.onresult = (event) => {
    const transcript = [...event.results].filter((item) => item.isFinal).map((item) => item[0]?.transcript || "").join(" ").trim();
    if (!transcript) return;
    captured = true;
    vocabTestAnswers[question.id] = transcript;
    $("nextVocabQuestionBtn").disabled = false;
    $("skipVocabQuestionBtn").classList.add("hidden");
    $("vocabTestVoiceStatus").textContent = tr("Answer recorded. Speak again to replace it, or continue.");
  };
  recognition.onerror = (event) => {
    if (event.error === "aborted") return;
    const message = event.error === "not-allowed" || event.error === "service-not-allowed"
      ? tr("Microphone access was denied. Allow microphone access and try again.")
      : tr("Speech was not recognized. Please try again.");
    showVocabTestAlert(message);
    $("vocabTestVoiceStatus").textContent = message;
  };
  recognition.onend = () => {
    if (vocabRecognition === recognition) vocabRecognition = null;
    $("recordVocabAnswerBtn").disabled = false;
    $("repeatVocabPromptBtn").disabled = false;
    $("skipVocabQuestionBtn").disabled = false;
    $("nextVocabQuestionBtn").disabled = !Object.prototype.hasOwnProperty.call(vocabTestAnswers, question.id);
    if (!captured && Object.prototype.hasOwnProperty.call(vocabTestAnswers, question.id)){
      $("vocabTestVoiceStatus").textContent = tr("No new speech captured. Your previous answer is still saved.");
    } else if (!captured){
      $("vocabTestVoiceStatus").textContent = tr("No speech captured. Speak again or skip this question.");
    }
  };
  vocabRecognition = recognition;
  try {
    recognition.start();
  } catch (error) {
    vocabRecognition = null;
    $("recordVocabAnswerBtn").disabled = false;
    $("repeatVocabPromptBtn").disabled = false;
    $("skipVocabQuestionBtn").disabled = false;
    showVocabTestAlert(tr("Speech recognition could not start. Check microphone permissions and try again."));
    console.warn("Vocabulary speech recognition could not start:", error);
  }
}

async function startNextVocabTest(){
  if (vocabTestIndex >= vocabTestQueue.length){
    $("vocabTestSession").classList.add("hidden");
    $("startVocabTestBtn").disabled = false;
    await loadVocabularyTest();
    return;
  }
  const categoryKey = vocabTestQueue[vocabTestIndex];
  try {
    const session = await api("api/vocabulary-test/start", {
      method:"POST",
      body:JSON.stringify({category_key:categoryKey}),
    });
    vocabTestSessionId = session.session_id;
    vocabTestQuestions = session.questions;
    vocabTestQuestionIndex = 0;
    vocabTestAnswers = {};
    vocabTestStartedAt = Date.now();
    $("vocabTestCategoryTitle").textContent = session.category_title;
    $("vocabTestQueueLabel").textContent = tr("Category {current} of {total}", {current:vocabTestIndex+1, total:vocabTestQueue.length});
    $("vocabTestVoiceControls").classList.remove("hidden");
    $("vocabTestVoiceStatus").classList.remove("hidden");
    $("vocabTestResult").classList.add("hidden");
    $("vocabTestSession").classList.remove("hidden");
    $("startVocabTestBtn").disabled = true;
    showVocabTestAlert("");
    renderVocabTestQuestion();
    if (vocabTestTimer) clearInterval(vocabTestTimer);
    const updateTimer = () => { $("vocabTestTimer").textContent = formatTestDuration((Date.now() - vocabTestStartedAt) / 1000); };
    updateTimer();
    vocabTestTimer = setInterval(updateTimer, 1000);
    $("vocabTestSession").scrollIntoView({behavior:matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth"});
  } catch (error) {
    showVocabTestAlert(error.message);
    $("startVocabTestBtn").disabled = false;
  }
}

async function loadVocabularyTest(){
  try {
    await fetchVocabularyTest(true);
  } catch (error) {
    showVocabTestAlert(error.message);
  }
}

$("startVocabTestBtn").onclick = () => {
  showVocabTestAlert("");
  const supportError = vocabVoiceSupportError();
  if (supportError){
    showVocabTestAlert(supportError);
    return;
  }
  vocabTestQueue = [...$("vocabTestCategories").querySelectorAll('input[type="checkbox"]:checked')].map((check) => check.value);
  if (!vocabTestQueue.length){
    showVocabTestAlert(tr("Choose at least one category."));
    return;
  }
  vocabTestIndex = 0;
  startNextVocabTest();
};

$("repeatVocabPromptBtn").onclick = speakVocabPrompt;
$("recordVocabAnswerBtn").onclick = startVocabAnswerRecognition;
$("skipVocabQuestionBtn").onclick = () => {
  const question = vocabTestQuestions[vocabTestQuestionIndex];
  if (!question) return;
  vocabTestAnswers[question.id] = "";
  $("skipVocabQuestionBtn").classList.add("hidden");
  $("nextVocabQuestionBtn").disabled = false;
  $("vocabTestVoiceStatus").textContent = tr("Question skipped.");
};
$("nextVocabQuestionBtn").onclick = () => {
  if ($("nextVocabQuestionBtn").disabled) return;
  stopVocabTestAudio();
  if (vocabTestQuestionIndex + 1 < vocabTestQuestions.length){
    vocabTestQuestionIndex += 1;
    renderVocabTestQuestion();
  } else {
    submitCurrentVocabTest();
  }
};
$("cancelVocabTestBtn").onclick = () => {
  stopVocabTestAudio();
  vocabTestSessionId = null;
  clearInterval(vocabTestTimer);
  $("vocabTestSession").classList.add("hidden");
  $("startVocabTestBtn").disabled = false;
};

window.checkVocab = async (module_key, word_id) => {
  const input = $(`chk_${word_id}`);
  const attempt = (input?.value || "").trim();
  if (attempt.length < 2) return;
  const res = await api("/api/vocab/check", {
    method: "POST",
    body: JSON.stringify({ module_key, word_id, attempt, learning_language:currentLearningLanguage }),
  });
  await loadVocab();
  const fb = $(`fb_${word_id}`);
  if (fb) fb.textContent = `${tr(res.passed ? "Passed" : "Retry")} (${res.check_score}/100): ${res.feedback}`;
};

window.drillVocab = (module_key) => {
  document.querySelector('[data-tab="tutor"]').click();
  const cmd = {type:"vocab_drill", module_key, level:+$("lvl").value};
  if (!sendCmd(cmd)) startSession(cmd);
};

function fmtTime(iso){
  if (!iso) return "—";
  const d = new Date(iso);
  return isNaN(d) ? esc(iso) : d.toLocaleString(currentLanguage);
}
function fmtDur(sec){
  if (sec == null || isNaN(sec)) return "—";
  const s = Math.max(0, Math.round(sec));
  if (s < 60) return tr("{seconds}s", {seconds:s});
  const m = Math.floor(s / 60), r = s % 60;
  return tr("{minutes}m {seconds}s", {minutes:m, seconds:r});
}
function fmtBytes(b){
  if (!b) return "0 B";
  if (b < 1024) return `${b} B`;
  if (b < 1048576) return `${(b / 1024).toFixed(1)} KB`;
  return `${(b / 1048576).toFixed(2)} MB`;
}

function renderAdminEventsTable(){
  const q = ($("adminEvtFilter").value || "").trim().toLowerCase();
  const rows = q
    ? adminLastEvents.filter((e) => `${e.username} ${e.feature} ${e.detail}`.toLowerCase().includes(q))
    : adminLastEvents;
  $("adminEventsTable").innerHTML = rows.length
    ? `<table><thead><tr><th>${tr("Time")}</th><th>${tr("User")}</th><th>${tr("Feature")}</th><th>${tr("Detail")}</th><th>${tr("Duration")}</th></tr></thead><tbody>`
      + rows.map((e) => `<tr><td>${fmtTime(e.created_at)}</td><td>${esc(e.username)}</td><td><span class="pill">${esc(e.feature)}</span></td><td class="muted">${esc(e.detail || "—")}</td><td>${e.duration_sec != null ? fmtDur(e.duration_sec) : "—"}</td></tr>`).join("")
      + `</tbody></table>`
    : `<p class="muted" style="margin:0;">${esc(tr("No tracked activity events yet."))}</p>`;
}

function renderAdminLanguageTable(languages, containerId="adminLanguageTable", includeLearners=true){
  const learnerHeader = includeLearners ? `<th>${tr("Learners")}</th>` : "";
  const learnerCell = (language) => includeLearners ? `<td>${language.learners}</td>` : "";
  $(containerId).innerHTML = languages.length
    ? `<table><thead><tr>
        <th>${tr("Language")}</th>${learnerHeader}<th>${tr("Voice Sessions")}</th>
        <th>${tr("Speaking Time")}</th><th>${tr("Avg. Tutor Level / Focus")}</th><th>${tr("Grammar Error Mastery")}</th>
        <th>${tr("Vocabulary Mastery")}</th><th>${tr("Pronunciation Pass Rate")}</th>
      </tr></thead><tbody>`
      + languages.map((language) => `<tr>
          <td><strong>${esc(LANGUAGE_LABELS[language.code] || language.name)}</strong></td>
          ${learnerCell(language)}
          <td>${language.sessions}</td>
          <td>${language.voice_minutes} ${tr("min")}</td>
          <td>${language.avg_level == null ? "—" : `L${language.avg_level} · G${language.avg_grammar_focus}/P${language.avg_pronunciation_focus}`}</td>
          <td>${language.grammar_mastery_rate == null ? "—" : `${language.grammar_mastery_rate}% (${language.grammar_mastered}/${language.grammar_errors})`}</td>
          <td>${language.vocab_avg_mastery == null ? "—" : `${language.vocab_avg_mastery}% (${language.vocab_checks} ${tr("checks")})`}</td>
          <td>${language.pronunciation_pass_rate == null ? "—" : `${language.pronunciation_pass_rate}% (${language.pronunciation_checks})`}</td>
        </tr>`).join("")
      + `</tbody></table>`
    : `<p class="muted" style="margin:0;">${esc(tr("No language-specific learning data yet."))}</p>`;
}

function renderAdminSkillTrend(points){
  const width = 720, height = 180, left = 34, right = 8, top = 10, bottom = 28;
  const plotWidth = width - left - right, plotHeight = height - top - bottom;
  const series = [
    {key:"vocabulary_score", label:tr("Vocabulary score"), color:"#38bdf8"},
    {key:"grammar_pass_rate", label:tr("Grammar review success"), color:"#22c55e"},
    {key:"pronunciation_score", label:tr("Pronunciation score"), color:"#f59e0b"},
  ];
  const x = (index) => left + (points.length <= 1 ? plotWidth / 2 : index * plotWidth / (points.length - 1));
  const y = (value) => top + (100 - value) * plotHeight / 100;
  let svg = `<svg class="trend-chart" viewBox="0 0 ${width} ${height}" role="img" aria-label="${esc(tr("Daily learning scores from 0 to 100 percent"))}">`;
  for (const value of [0, 50, 100]){
    const py = y(value);
    svg += `<line x1="${left}" y1="${py}" x2="${width-right}" y2="${py}" stroke="#334155" stroke-width="1"/>`;
    svg += `<text x="${left-6}" y="${py+4}" fill="#94a3b8" font-size="10" text-anchor="end">${value}</text>`;
  }
  for (const item of series){
    let segment = [];
    const flush = () => {
      if (segment.length > 1) svg += `<polyline points="${segment.join(" ")}" fill="none" stroke="${item.color}" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"/>`;
      segment = [];
    };
    points.forEach((point, index) => {
      const value = point[item.key];
      if (typeof value !== "number"){ flush(); return; }
      const px = x(index), py = y(value);
      segment.push(`${px},${py}`);
      svg += `<circle cx="${px}" cy="${py}" r="2.7" fill="${item.color}"><title>${esc(tr("{date}: {value}%", {date:point.date, value}))}</title></circle>`;
    });
    flush();
  }
  for (const index of [0, Math.floor((points.length - 1) / 2), points.length - 1]){
    if (index >= 0 && points[index]){
      svg += `<text x="${x(index)}" y="${height-7}" fill="#94a3b8" font-size="10" text-anchor="middle">${esc(points[index].date.slice(5))}</text>`;
    }
  }
  svg += `</svg>`;
  const legend = series.map((item) => `<span class="trend-legend-item"><i class="trend-legend-dot" style="background:${item.color}"></i>${esc(item.label)}</span>`).join("");
  return `<div class="trend-legend">${legend}</div>${svg}`;
}

function renderAdminVocabularyTestTrend(rows, categoryKey=""){
  const byDate = new Map();
  for (const row of rows.filter((item) => !categoryKey || item.category_key === categoryKey)){
    const stats = byDate.get(row.date) || {correct:0, questions:0, tests:0, seconds:0};
    stats.correct += row.correct_answers;
    stats.questions += row.questions_answered;
    stats.tests += row.tests;
    stats.seconds += row.time_spent_sec;
    byDate.set(row.date, stats);
  }
  const points = [...byDate.entries()].sort(([a],[b]) => a.localeCompare(b)).slice(-30);
  if (!points.length) return `<p class="muted">${esc(tr("No category tests completed yet."))}</p>`;
  return `<div class="spark" role="img" aria-label="${esc(tr("Daily vocabulary accuracy for the last 30 days"))}">`
    + points.map(([date, stats]) => {
      const accuracy = stats.questions ? Math.round(stats.correct / stats.questions * 100) : 0;
      const height = Math.max(3, accuracy);
      return `<div class="spark-col" title="${esc(tr("{date}: {accuracy}% accuracy, {tests} tests, {minutes} minutes", {date, accuracy, tests:stats.tests, minutes:(stats.seconds/60).toFixed(1)}))}"><div class="spark-bar" style="height:${height}%"></div><div class="spark-lbl">${esc(date.slice(5))}</div></div>`;
    }).join("")
    + `</div><div class="muted">${esc(tr("Daily accuracy; hover a bar for test count and time spent."))}</div>`;
}

function renderAdminSpeakingTrend(points){
  const width = 720, height = 110, top = 6, bottom = 22;
  const maxMinutes = Math.max(1, ...points.map((point) => point.speaking_minutes));
  const slot = width / Math.max(1, points.length);
  const barWidth = Math.max(2, slot * 0.68);
  let svg = `<svg class="trend-chart" viewBox="0 0 ${width} ${height}" role="img" aria-label="${esc(tr("Daily speaking practice minutes"))}">`;
  points.forEach((point, index) => {
    const barHeight = (point.speaking_minutes / maxMinutes) * (height - top - bottom);
    const barX = index * slot + (slot - barWidth) / 2;
    const barY = height - bottom - barHeight;
    svg += `<rect x="${barX}" y="${barY}" width="${barWidth}" height="${Math.max(1, barHeight)}" rx="2" fill="#38bdf8" opacity="${point.speaking_minutes ? 1 : 0.2}"><title>${esc(tr("{date}: {minutes} speaking minutes", {date:point.date, minutes:point.speaking_minutes}))}</title></rect>`;
  });
  for (const index of [0, Math.floor((points.length - 1) / 2), points.length - 1]){
    if (index >= 0 && points[index]){
      svg += `<text x="${index * slot + slot / 2}" y="${height-5}" fill="#94a3b8" font-size="10" text-anchor="middle">${esc(points[index].date.slice(5))}</text>`;
    }
  }
  return svg + `</svg>`;
}

function renderAdminLearningProgress(progress, containerId="adminLearningProgress", idPrefix="admin"){
  const grouped = {};
  for (const point of progress){
    if (!grouped[point.language]) grouped[point.language] = [];
    grouped[point.language].push(point);
  }
  const languages = Object.keys(grouped);
  $(containerId).innerHTML = languages.length
    ? languages.map((code) => {
        const label = LANGUAGE_LABELS[code] || code;
        const points = grouped[code];
        return `<div class="panel" style="margin:0;">
          <strong>${esc(tr("Progress in {language}", {language:label}))}</strong>
          <div class="muted" style="margin:4px 0 8px;">${esc(tr("Daily average scores; empty dates indicate no checks."))}</div>
          <div id="${esc(idPrefix)}SkillTrend_${esc(code)}"></div>
          <div class="muted" style="margin-top:8px;">${esc(tr("Speaking practice time (minutes; not an assessed fluency score)"))}</div>
          <div id="${esc(idPrefix)}SpeakingTrend_${esc(code)}"></div>
        </div>`;
      }).join("")
    : `<p class="muted" style="margin:0;">${esc(tr("No learning progress recorded in the last 30 days."))}</p>`;
  for (const code of languages){
    const points = grouped[code];
    $(`${idPrefix}SkillTrend_${code}`).innerHTML = renderAdminSkillTrend(points);
    $(`${idPrefix}SpeakingTrend_${code}`).innerHTML = renderAdminSpeakingTrend(points);
  }
}

function renderAdminUserDetails(data, userId){
  const user = data.users.find((item) => String(item.id) === String(userId));
  if (!user){
    $("adminUserDetailTitle").textContent = "";
    $("adminUserDetailSummary").innerHTML = "";
    renderAdminLanguageTable([], "adminUserLanguageTable", false);
    renderAdminLearningProgress([], "adminUserLearningProgress", "adminUser");
    $("adminUserVocabularyCategories").innerHTML = `<p class="muted">${esc(tr("No category tests completed yet."))}</p>`;
    return;
  }
  $("adminUserDetailTitle").textContent = tr("Learning details for {user}", {user:user.username});
  const metrics = [
    [tr("Active Logins"), user.active_sessions, tr("Valid session tokens")],
    [tr("Voice Sessions"), user.voice_sessions, `${user.voice_minutes} ${tr("min")}`],
    [tr("Drills"), user.drills_total, ""],
    [tr("Errors (M/T)"), `${user.errors_mastered}/${user.errors_total}`, `${user.errors_reviews} ${tr("Reviews")}`],
    [tr("Vocab Checks"), user.vocab_checks, tr("Avg mastery {percent}%", {percent:user.vocab_avg_mastery})],
    [tr("Vocabulary Tests"), user.vocabulary_tests, `${user.vocabulary_test_minutes} ${tr("min")}`],
    [tr("Pron Pass"), user.pron_checks ? `${user.pron_pass_rate}%` : "—", `${user.pron_checks} ${tr("checks")}`],
    [tr("Events"), user.total_events, ""],
  ];
  $("adminUserDetailSummary").innerHTML = metrics.map(([label, value, detail]) => `
    <div class="kpi"><div class="kpi-lbl">${esc(label)}</div><div class="kpi-val">${esc(value)}</div><div class="kpi-sub">${esc(detail)}</div></div>
  `).join("");
  renderAdminLanguageTable(
    data.user_learning_languages.filter((item) => item.user_id === user.id),
    "adminUserLanguageTable",
    false,
  );
  renderAdminLearningProgress(
    data.user_daily_language_progress.filter((item) => item.user_id === user.id),
    "adminUserLearningProgress",
    "adminUser",
  );
  const categories = data.vocabulary_test_user_categories.filter((item) => item.user_id === user.id);
  $("adminUserVocabularyCategories").innerHTML = categories.length
    ? `<table><thead><tr><th>${tr("Category")}</th><th>${tr("Tests")}</th><th>${tr("Words tested")}</th><th>${tr("Accuracy")}</th><th>${tr("Estimated level")}</th><th>${tr("Time spent")}</th><th>${tr("Last test")}</th></tr></thead><tbody>`
      + categories.map((item) => `<tr>
          <td><strong>${esc(item.category)}</strong></td>
          <td>${item.tests}</td>
          <td>${item.questions_answered}</td>
          <td>${item.accuracy}%</td>
          <td>L${item.level}</td>
          <td>${fmtDur(item.time_spent_sec)}</td>
          <td class="muted">${fmtTime(item.last_test_at)}</td>
        </tr>`).join("")
      + `</tbody></table>`
    : `<p class="muted">${esc(tr("No category tests completed yet."))}</p>`;
}

async function loadAdmin(){
  const alertEl = $("adminAlert");
  alertEl.classList.add("hidden");
  try {
    const d = await api("api/admin/overview");
    const s = d.summary;
    const sys = d.system;

    $("adminSysPill").textContent = `v${sys.app_version} · ${fmtBytes(sys.db_size_bytes)} · ${tr(sys.gemini_configured ? "Gemini Ready" : "No Gemini Key")}`;
    $("adminSysPill").classList.toggle("live", sys.gemini_configured);
    $("adminSysPill").classList.toggle("badge-warn", !sys.gemini_configured);

    $("adminKpis").innerHTML = [
      [tr("Users"), s.total_users, tr("{today} active 24h · {week} 7d", {today:s.active_users_24h, week:s.active_users_7d})],
      [tr("Active Logins"), s.active_sessions, tr("Valid session tokens")],
      [tr("Voice Sessions"), s.total_voice_sessions, tr("{minutes} min total · avg {duration}", {minutes:s.total_voice_minutes, duration:fmtDur(s.avg_voice_session_sec)})],
      [tr("Error Logs"), s.total_errors, tr("{mastered} mastered · {due} due · {reviews} reviews", {mastered:s.mastered_errors, due:s.unmastered_errors, reviews:s.total_error_reviews})],
      [tr("Vocab Checks"), s.total_vocab_checks, tr("Avg mastery {percent}%", {percent:s.avg_vocab_mastery})],
      [tr("Vocabulary Tests"), s.total_vocabulary_tests, tr("{minutes} min total", {minutes:s.total_vocabulary_test_minutes})],
      [tr("Pronunciation"), s.total_pronunciation_checks, tr("Pass rate {percent}%", {percent:s.pronunciation_pass_rate})],
      [tr("Tracked Events"), s.total_usage_events, tr("{today} last 24h · {week} last 7d", {today:s.events_24h, week:s.events_7d})],
    ].map(([lbl, val, sub]) => `<div class="kpi"><div class="kpi-lbl">${esc(lbl)}</div><div class="kpi-val">${esc(val)}</div><div class="kpi-sub">${esc(sub)}</div></div>`).join("");

    const maxFeat = Math.max(1, ...d.features.map((f) => f.count));
    $("adminFeatures").innerHTML = d.features.length
      ? d.features.map((f) => `
          <div class="hbar-row">
            <div class="hbar-top"><span>${esc(tr(f.label))}</span><span class="muted">${f.count} · ${f.unique_users} ${tr(f.unique_users === 1 ? "user" : "users")}</span></div>
            <div class="hbar-bg"><div class="hbar-fill" style="width:${Math.round((f.count / maxFeat) * 100)}%"></div></div>
          </div>`).join("")
      : `<p class="muted" style="margin:0;">${esc(tr("No feature events recorded yet. Usage populates automatically as users interact."))}</p>`;

    const maxDay = Math.max(1, ...d.daily_activity.map((x) => x.events));
    $("adminDailyChart").innerHTML = `<div class="spark">`
      + d.daily_activity.map((x, index) => {
          const pct = Math.max(x.events > 0 ? 6 : 2, Math.round((x.events / maxDay) * 100));
          const title = tr("{date}: {events} events, {sessions} voice sessions, {errors} errors, {users} active users", {date:x.date, events:x.events, sessions:x.voice_sessions, errors:x.errors_logged, users:x.active_users});
          const label = index === 0 || index % 5 === 0 || index === d.daily_activity.length - 1 ? x.date.slice(8) : "";
          return `<div class="spark-col" title="${esc(title)}"><div class="spark-bar" style="height:${pct}%;opacity:${x.events > 0 ? 1 : 0.25}"></div><div class="spark-lbl">${esc(label)}</div></div>`;
        }).join("")
      + `</div><div class="muted" style="margin-top:6px;">${esc(tr("Hover bars for events, voice sessions, errors, and active users per day (UTC)."))}</div>`;

    const maxCat = Math.max(1, ...d.error_categories.map((c) => c.total));
    $("adminErrorCats").innerHTML = d.error_categories.length
      ? d.error_categories.map((c) => {
          const pct = Math.round((c.mastered / Math.max(1, c.total)) * 100);
          return `<div class="hbar-row">
            <div class="hbar-top"><span>${esc(tr(c.category))}</span><span class="muted">${c.mastered}/${c.total} ${tr("mastered")} (${pct}%)</span></div>
            <div class="hbar-bg"><div class="hbar-fill amber" style="width:${Math.round((c.total / maxCat) * 100)}%"></div></div>
          </div>`;
        }).join("")
      : `<p class="muted" style="margin:0;">${esc(tr("No logged errors yet."))}</p>`;

    $("adminVocabMods").innerHTML = d.vocab_modules.length
      ? d.vocab_modules.map((m) => `
          <div class="hbar-row">
            <div class="hbar-top"><span>${esc(tr(m.module_key))}</span><span class="muted">${m.total_checks} ${tr("checks")} · ${m.learners} ${tr(m.learners === 1 ? "learner" : "learners")} · ${m.avg_mastery}%</span></div>
            <div class="hbar-bg"><div class="hbar-fill green" style="width:${Math.round(m.avg_mastery)}%"></div></div>
          </div>`).join("")
      : `<p class="muted" style="margin:0;">${esc(tr("No vocabulary checks recorded yet."))}</p>`;

    const selectedTestCategory = $("adminVocabularyTestTrendFilter").value;
    adminVocabularyTestDailyRows = d.vocabulary_test_daily_progress || [];
    $("adminVocabularyTestTrendFilter").innerHTML = `<option value="">${esc(tr("All categories"))}</option>`
      + d.vocabulary_test_categories.map((category) => `<option value="${esc(category.category_key)}">${esc(category.category)}</option>`).join("");
    $("adminVocabularyTestTrendFilter").value = selectedTestCategory;
    $("adminVocabularyTestTrend").innerHTML = renderAdminVocabularyTestTrend(
      adminVocabularyTestDailyRows,
      selectedTestCategory,
    );
    $("adminVocabularyTestCategories").innerHTML = d.vocabulary_test_categories.length
      ? `<table><thead><tr><th>${tr("Category")}</th><th>${tr("Learners")}</th><th>${tr("Tests")}</th><th>${tr("Words tested")}</th><th>${tr("Accuracy")}</th><th>${tr("Estimated level")}</th><th>${tr("Time spent")}</th></tr></thead><tbody>`
        + d.vocabulary_test_categories.map((category) => `<tr>
            <td><strong>${esc(category.category)}</strong></td>
            <td>${category.learners}</td>
            <td>${category.tests}</td>
            <td>${category.questions_answered}</td>
            <td>${category.tests ? `${category.accuracy}%` : "—"}</td>
            <td>${category.level ? `L${category.level}` : "—"}</td>
            <td>${fmtDur(category.time_spent_sec)}</td>
          </tr>`).join("")
        + `</tbody></table>`
      : `<p class="muted">${esc(tr("No category tests completed yet."))}</p>`;
    $("adminVocabularyTestUsers").innerHTML = d.vocabulary_test_user_categories.length
      ? `<table><thead><tr><th>${tr("User")}</th><th>${tr("Category")}</th><th>${tr("Tests")}</th><th>${tr("Words tested")}</th><th>${tr("Accuracy")}</th><th>${tr("Estimated level")}</th><th>${tr("Time spent")}</th><th>${tr("Last test")}</th></tr></thead><tbody>`
        + d.vocabulary_test_user_categories.map((item) => `<tr>
            <td>${esc(item.username)}</td>
            <td>${esc(item.category)}</td>
            <td>${item.tests}</td>
            <td>${item.questions_answered}</td>
            <td>${item.accuracy}%</td>
            <td>L${item.level}</td>
            <td>${fmtDur(item.time_spent_sec)}</td>
            <td class="muted">${fmtTime(item.last_test_at)}</td>
          </tr>`).join("")
        + `</tbody></table>`
      : `<p class="muted">${esc(tr("No category tests completed yet."))}</p>`;

    renderAdminLanguageTable(d.learning_languages || []);
    renderAdminLearningProgress(d.daily_language_progress || []);

    $("adminUserCount").textContent = tr("{count} total", {count:d.users.length});
    $("adminUsersTable").innerHTML = d.users.length
      ? `<table><thead><tr><th>${tr("User")}</th><th>${tr("Role")}</th><th>${tr("Sessions")}</th><th>${tr("Voice")}</th><th>${tr("Drills")}</th><th>${tr("Errors (M/T)")}</th><th>${tr("Reviews")}</th><th>${tr("Vocab Checks")}</th><th>${tr("Vocab Avg")}</th><th>${tr("Vocabulary Tests")}</th><th>${tr("Test time")}</th><th>${tr("Pron Pass")}</th><th>${tr("Events")}</th><th>${tr("Last Seen")}</th></tr></thead><tbody>`
        + d.users.map((u) => `<tr>
            <td><strong>${esc(u.username)}</strong></td>
            <td><span class="pill ${u.is_admin ? "badge-admin" : ""}">${tr(u.is_admin ? "Admin" : "User")}</span></td>
            <td>${u.active_sessions}</td>
            <td>${u.voice_sessions} (${u.voice_minutes}m)</td>
            <td>${u.drills_total}</td>
            <td>${u.errors_mastered}/${u.errors_total}</td>
            <td>${u.errors_reviews}</td>
            <td>${u.vocab_checks}</td>
            <td>${u.vocab_avg_mastery}%</td>
            <td>${u.vocabulary_tests}</td>
            <td>${u.vocabulary_test_minutes}m</td>
            <td>${u.pron_checks ? `${u.pron_pass_rate}% (${u.pron_checks})` : "—"}</td>
            <td>${u.total_events}</td>
            <td class="muted">${fmtTime(u.last_seen_at || u.created_at)}</td>
          </tr>`).join("")
        + `</tbody></table>`
      : `<p class="muted" style="margin:0;">${esc(tr("No users yet."))}</p>`;

    const userDetailSelect = $("adminUserDetailSelect");
    const previousDetailUserId = userDetailSelect.value;
    userDetailSelect.innerHTML = d.users
      .map((user) => `<option value="${user.id}">${esc(user.username)}</option>`)
      .join("");
    const selectedDetailUser = d.users.find((user) => String(user.id) === previousDetailUserId) || d.users[0];
    userDetailSelect.disabled = !selectedDetailUser;
    userDetailSelect.value = selectedDetailUser ? String(selectedDetailUser.id) : "";
    userDetailSelect.onchange = () => renderAdminUserDetails(d, userDetailSelect.value);
    renderAdminUserDetails(d, userDetailSelect.value);

    $("adminSessionsTable").innerHTML = d.recent_sessions.length
      ? `<table><thead><tr><th>${tr("Started")}</th><th>${tr("User")}</th><th>${tr("Level")}</th><th>${tr("Learning")}</th><th>${tr("Duration")}</th><th>${tr("Drills")}</th><th>${tr("Errors")}</th><th>${tr("Audio In/Out")}</th><th>${tr("Status")}</th></tr></thead><tbody>`
        + d.recent_sessions.map((ts) => `<tr>
            <td>${fmtTime(ts.started_at)}</td>
            <td>${esc(ts.username)}</td>
            <td>L${ts.level} (G${ts.grammar_focus}/P${ts.pronunciation_focus})</td>
            <td>${LANGUAGE_LABELS[ts.learning_language] || ts.learning_language}</td>
            <td>${fmtDur(ts.duration_sec)}</td>
            <td>${ts.drills_triggered}</td>
            <td>${ts.errors_logged}</td>
            <td>${ts.audio_chunks_in} / ${ts.audio_chunks_out}</td>
            <td><span class="pill ${ts.ended_at ? "" : "live"}">${tr(ts.ended_at ? "Ended" : "Live")}</span></td>
          </tr>`).join("")
        + `</tbody></table>`
      : `<p class="muted" style="margin:0;">${esc(tr("No voice sessions recorded yet."))}</p>`;

    adminLastEvents = d.recent_events || [];
    renderAdminEventsTable();

    $("adminSystemInfo").innerHTML = [
      `${tr("Database")}: <code>${esc(sys.db_path)}</code> (${fmtBytes(sys.db_size_bytes)})`,
      `${tr("Models")}: live=<code>${esc(sys.gemini_live_model)}</code>, check=<code>${esc(sys.gemini_check_model)}</code>`,
      `${tr("Ingress auto-login")}: <strong>${tr(sys.trust_ingress_user ? "enabled" : "disabled")}</strong>`,
      `${tr("Admin access mode")}: <strong>${tr(sys.admin_mode === "configured" ? "configured (admin_users)" : "first registered user")}</strong>`,
      `${tr("Server UTC")}: ${fmtTime(sys.server_time_utc)}`,
    ].join(" · ");
  } catch (e) {
    alertEl.textContent = tr("Failed to load admin statistics: {message}", {message:e.message});
    alertEl.classList.remove("hidden");
  }
}

$("refreshAdminBtn").onclick = loadAdmin;
$("adminEvtFilter").oninput = renderAdminEventsTable;
$("adminVocabularyTestTrendFilter").onchange = () => {
  $("adminVocabularyTestTrend").innerHTML = renderAdminVocabularyTestTrend(
    adminVocabularyTestDailyRows,
    $("adminVocabularyTestTrendFilter").value,
  );
};
$("adminAutoRefresh").onchange = () => {
  if (adminTimer) { clearInterval(adminTimer); adminTimer = null; }
  if ($("adminAutoRefresh").checked) adminTimer = setInterval(loadAdmin, 30000);
};

if ("serviceWorker" in navigator && !BASE_PATH.includes("/api/hassio_ingress/")) {
  navigator.serviceWorker.register(apiUrl("sw.js"), { scope: BASE_PATH }).catch(() => {});
}
checkMe();
</script>
</body>
</html>"""


@app.get("/manifest.json")
async def get_manifest() -> JSONResponse:
    return JSONResponse(MANIFEST_JSON, media_type="application/manifest+json")


@app.get("/icon.svg")
async def get_icon() -> Response:
    return Response(content=ICON_SVG, media_type="image/svg+xml")


@app.get("/sw.js")
async def get_sw() -> Response:
    return Response(content=SW_JS, media_type="application/javascript")


@app.get("/", response_class=HTMLResponse)
@app.get("/index.html", response_class=HTMLResponse)
@app.get("/test", response_class=HTMLResponse)
@app.get("/admin", response_class=HTMLResponse)
async def get_test_page() -> HTMLResponse:
    page = PWA_HTML.replace("__DEFAULT_UI_LANGUAGE__", DEFAULT_UI_LANGUAGE)
    page = page.replace("__DEFAULT_LEARNING_LANGUAGE__", DEFAULT_LEARNING_LANGUAGE)
    page = page.replace("__UI_TRANSLATIONS_JSON__", json.dumps(UI_TRANSLATIONS, ensure_ascii=False))
    return HTMLResponse(page)


@app.websocket("/ws/tutor")
async def websocket_tutor(client_ws: WebSocket) -> None:
    await client_ws.accept()
    client_host = client_ws.client.host if client_ws.client else None
    user = get_trusted_ingress_user(client_ws.headers, client_host) or get_user_by_token(
        client_ws.cookies.get(SESSION_COOKIE)
    )
    if not user:
        await client_ws.send_json({"type": "error", "message": "Please sign in first"})
        await client_ws.close(code=4401)
        return

    if not GEMINI_API_KEY:
        await client_ws.send_json(
            {
                "type": "error",
                "message": "Missing GEMINI_API_KEY. Set it in the Home Assistant app Configuration tab (or .env for local runs).",
            }
        )
        await client_ws.close(code=1008)
        return

    level = clamp_level(client_ws.query_params.get("level"), 5)
    grammar_focus = clamp_level(client_ws.query_params.get("grammar_focus"), 6)
    pronunciation_focus = clamp_level(client_ws.query_params.get("pronunciation_focus"), 6)
    learning_language = normalize_language(client_ws.query_params.get("learning_language"))
    support_language = normalize_language(client_ws.query_params.get("support_language"))
    session_meta = {
        "level": level,
        "grammar_focus": grammar_focus,
        "pronunciation_focus": pronunciation_focus,
        "learning_language": learning_language,
    }
    setup_message = build_setup_message(level, grammar_focus, pronunciation_focus, learning_language, support_language)

    started_at = now_utc()
    tutor_session_id = start_tutor_session_record(user["id"], session_meta)
    session_stats = {"level": level, "learning_language": learning_language, "drills": 0, "errors": 0, "audio_in": 0, "audio_out": 0}

    try:
        async with websockets.connect(GEMINI_LIVE_URL) as gemini_ws:
            await gemini_ws.send(json.dumps(setup_message))

            async def browser_to_gemini() -> None:
                try:
                    while True:
                        msg = await client_ws.receive_text()
                        data = json.loads(msg)
                        t = data.get("type")
                        if t == "audio":
                            session_stats["audio_in"] += 1
                            await gemini_ws.send(
                                json.dumps(
                                    {
                                        "realtimeInput": {
                                            "mediaChunks": [
                                                {"mimeType": "audio/pcm;rate=16000", "data": data["payload"]}
                                            ]
                                        }
                                    }
                                )
                            )
                        elif t == "learning_language_change":
                            session_meta["learning_language"] = normalize_language(data.get("learning_language"))
                            new_support_language = normalize_language(data.get("support_language"))
                            with get_db() as conn:
                                conn.execute(
                                    "UPDATE tutor_sessions SET learning_language = ? WHERE id = ? AND user_id = ?",
                                    (session_meta["learning_language"], tutor_session_id, user["id"]),
                                )
                            prompt = (
                                f"Change the active lesson now. The language being learned is {LANGUAGE_NAMES[session_meta['learning_language']]} "
                                f"and the learner's support language is {LANGUAGE_NAMES[new_support_language]}. "
                                f"From now on, conduct practice and conversation in {LANGUAGE_NAMES[session_meta['learning_language']]}; "
                                f"use {LANGUAGE_NAMES[new_support_language]} only for brief explanations when helpful."
                            )
                            await gemini_ws.send(
                                json.dumps({"clientContent": {"turns": [{"role": "user", "parts": [{"text": prompt}]}], "turnComplete": True}})
                            )
                        elif t in ("grammar_drill", "pronunciation_drill", "error_drill", "vocab_drill"):
                            lvl = clamp_level(data.get("level"), level)
                            active_language = session_meta["learning_language"]
                            session_stats["drills"] += 1
                            detail = f"lvl={lvl}"
                            if t == "grammar_drill":
                                prompt = build_grammar_drill_prompt(
                                    lvl,
                                    clamp_level(data.get("grammar_focus"), grammar_focus),
                                    clamp_level(data.get("pronunciation_focus"), pronunciation_focus),
                                    active_language,
                                )
                            elif t == "pronunciation_drill":
                                idx = int(data.get("index") or 0)
                                detail = f"lvl={lvl}:idx={idx}"
                                prompt = build_pronunciation_drill_prompt(lvl, idx, active_language)
                            elif t == "error_drill":
                                prompt = build_error_drill_prompt(user["id"], lvl, active_language)
                            else:
                                mod_key = str(data.get("module_key") or "")
                                detail = f"lvl={lvl}:{mod_key}"
                                prompt = build_vocab_drill_prompt(mod_key, lvl, active_language)
                            record_usage(user["id"], t, detail, learning_language=active_language)
                            await gemini_ws.send(
                                json.dumps(
                                    {
                                        "clientContent": {
                                            "turns": [{"role": "user", "parts": [{"text": prompt}]}],
                                            "turnComplete": True,
                                        }
                                    }
                                )
                            )
                except WebSocketDisconnect:
                    pass

            async def gemini_to_browser() -> None:
                async for raw_message in gemini_ws:
                    event = json.loads(raw_message)
                    server_content = event.get("serverContent")
                    if server_content:
                        for part in server_content.get("modelTurn", {}).get("parts", []):
                            inline_data = part.get("inlineData")
                            if inline_data and inline_data.get("mimeType", "").startswith("audio/pcm"):
                                session_stats["audio_out"] += 1
                                await client_ws.send_json({"type": "audio", "payload": inline_data["data"]})
                            if "text" in part:
                                await client_ws.send_json({"type": "transcript", "role": "assistant", "text": part["text"]})

                    tool_call = event.get("toolCall")
                    if tool_call:
                        responses = []
                        for call in tool_call.get("functionCalls", []):
                            if call.get("name") == "log_language_error":
                                args = call.get("args", {})
                                err_id = save_error_to_db(user["id"], args, session_meta)
                                session_stats["errors"] += 1
                                await client_ws.send_json({"type": "error_correction", "data": {"id": err_id, **args}})
                                responses.append({"id": call.get("id"), "name": call.get("name"), "response": {"status": "logged"}})
                        if responses:
                            await gemini_ws.send(json.dumps({"toolResponse": {"functionResponses": responses}}))

            tasks = [asyncio.create_task(browser_to_gemini()), asyncio.create_task(gemini_to_browser())]
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for t in pending:
                t.cancel()
            for t in done:
                if t.exception():
                    print(f"Task error: {t.exception()}")
    except Exception as exc:
        print(f"WebSocket session error: {exc}")
        try:
            await client_ws.send_json({"type": "error", "message": str(exc)})
        except Exception:
            pass
    finally:
        finish_tutor_session_record(tutor_session_id, user["id"], started_at, session_stats)
        try:
            await client_ws.close()
        except Exception:
            pass

