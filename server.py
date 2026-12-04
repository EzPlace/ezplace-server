import asyncio
import base64
import hashlib
import copy
import json
import math
import os
import random
import re
import secrets
import string
import struct
import time
import zlib
import gzip
import array
from datetime import date, datetime, timedelta, timezone
try:
    from zoneinfo import ZoneInfo
    EASTERN_TZ = ZoneInfo("America/New_York")
except Exception:
    EASTERN_TZ = None
from aiohttp import web
import aiohttp
import motor.motor_asyncio

MAX_LOBBIES_PER_USER = 5
MAX_DM_HISTORY = 100
VALID_SIZES = [(256, 256), (512, 512), (1024, 1024), (2048, 2048)]
PUBLIC_LOBBIES = [
    {"name": "OFFICIAL 256x256", "cooldown": 0, "width": 256, "height": 256},
    {"name": "OFFICIAL 512x512", "cooldown": 0, "width": 512, "height": 512},
    {"name": "OFFICIAL 1024x1024", "cooldown": 0, "width": 1024, "height": 1024},
    {"name": "OFFICIAL 2048x2048", "cooldown": 0, "width": 2048, "height": 2048},
]
DEFAULT_COOLDOWN = 0.5
MAX_COOLDOWN = 60
ADMIN_USER = "toothpaste"
ADMIN_USERS = {"toothpaste", "juicebox"}
# Names that grant powers by name alone; nobody may register them (the existing accounts keep working).
RESERVED_USERNAMES = {u.lower() for u in ADMIN_USERS} | {"cleanup"}
LOBBY_TIMEOUT_PUBLIC = 48 * 60 * 60                                        
LOBBY_TIMEOUT_PRIVATE = 168 * 60 * 60                                    
                                                                               
LOBBY_TIMEOUT = LOBBY_TIMEOUT_PRIVATE

def lobby_timeout_for(lobby):
    return LOBBY_TIMEOUT_PUBLIC if lobby.get("public") else LOBBY_TIMEOUT_PRIVATE

MONGO_URI = os.environ.get("MONGODB_URI", "mongodb://localhost:27017/ezplace")
mongo_client = motor.motor_asyncio.AsyncIOMotorClient(MONGO_URI, compressors='zlib', zlibCompressionLevel=6, heartbeatFrequencyMS=60000)
db = mongo_client.get_default_database() if "mongodb.net" in MONGO_URI else mongo_client["ezplace"]

accounts = {}
sessions = {}
captchas = {}
friends_data = {}
dms = {}
dm_last_seen = {}                                                 
bans = []
ip_bans = []
device_bans = []
user_devices = {}
moderators = []
mod_ban_log = []
MOD_BAN_LOG_MAX = 500
vips = []
ranks = {}
name_colors = {}
presence = {}
last_online = {}
reports = []
profile_pictures = {}
REPORTS_MAX = 500
user_ips = {}
fake_admins = []
brush_perms = {}                                                     
clans = {}                                                                                                      
groups = {}                                                          
group_messages = {}
group_last_seen = {}                                                          

                                                                                  
place_bucks = {}
lifetime_pixels = {}
purchases = {}
streaks = {}                                                                   
stay_seconds = {}
IDLE_REWARD_SECONDS = 900
economy_history = []
ECONOMY_SNAPSHOT_INTERVAL = 300
ECONOMY_HISTORY_MAX = 2016
PB_PIXELS_PER_BUCK = 100
SHOP_PRICES = {"vip": 45, "name_color": 30, "custom_rank": 70, "streak_48hr": 1200, "streak_pass": 800}
SHOP_SELL_PRICES = {"streak_pass": 400}
PALETTE_SIZE = 121
STACKABLE_ITEMS = {"streak_pass"}
MAX_CASINO_BET = 5000
PB_TRANSFER_AMOUNT_PER_MIN = 100000
pb_transfer_amount_window = {}
LOBBY_PRICES = {(256, 256): 50, (512, 512): 100, (1024, 1024): 200, (2048, 2048): 400}

ALLOWED_IMAGE_HOSTS = frozenset({"files.catbox.moe", "litter.catbox.moe", "i.imgur.com", "imgur.com"})
def is_safe_image_url(url):
    if not isinstance(url, str) or not url or len(url) > 500: return False
    if any(c in url for c in "\r\n\t\0 "): return False
    try:
        from urllib.parse import urlparse
        p = urlparse(url)
        if p.scheme != "https": return False
        if p.username or p.password: return False
        if not p.path.lower().endswith((".png", ".jpg", ".jpeg", ".gif", ".webp")): return False
        return p.hostname is not None and p.hostname.lower() in ALLOWED_IMAGE_HOSTS
    except: return False
lobbies = {}
clients = {}
social_clients = {}
social_ips = {}

def is_fake_admin(user):
    return user and user.lower() in [f.lower() for f in fake_admins]

def is_admin(user):
    return bool(user) and user.lower() in ADMIN_USERS

def get_friend_data(user):
    if user not in friends_data:
        friends_data[user] = {"friends": [], "incoming": [], "outgoing": []}
    return friends_data[user]

def dm_key(a, b):
    return ":".join(sorted([a.lower(), b.lower()]))

def is_online(username):
    ulow = username.lower()
    for info in clients.values():
        if info and info.get("username", "").lower() == ulow:
            return True
    for u in social_clients.values():
        if u and u.lower() == ulow:
            return True
    return False

def is_banned(username):
    return username.lower() in [b.lower() for b in bans]

def is_ip_banned(request):
    ip = get_client_ip(request)
    return ip in ip_bans

def is_vip(username):
    return username and username.lower() in vips

HEX_COLOR_RE = re.compile(r"^#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6})$")
def is_hex_color(c):
    return isinstance(c, str) and bool(HEX_COLOR_RE.match(c))

def _mentions_discord(label):
    folded = unicodedata.normalize("NFKC", str(label or "")).translate(_CONFUSABLES).upper()
    return "DISCORD" in re.sub(r"[^A-Z]", "", folded)

def get_rank(username):
    if not username:
        return None
    if is_admin(username):
        return {"label": "CREATOR", "color": "rainbow"}
    if is_moderator(username):
        return {"label": "MOD", "color": "mod"}
    rk = ranks.get(username.lower())
    if rk and _mentions_discord(rk.get("label")):
        return None  # only the Discord bridge may carry a DISCORD tag, even for ranks bought before it was reserved
    if rk and not is_hex_color(rk.get("color")):
        rk = dict(rk, color="#daa520")
    return rk

SESSION_TTL = 30 * 24 * 3600
MAX_SESSIONS_PER_USER = 10
session_born = {}
last_pixel_by_user = {}

def new_session(user):
    now = time.time()
    for t in [t for t, b in session_born.items() if now - b > SESSION_TTL]:
        sessions.pop(t, None); session_born.pop(t, None)
    mine = [t for t, u in sessions.items() if u == user]
    if len(mine) >= MAX_SESSIONS_PER_USER:
        mine.sort(key=lambda t: session_born.get(t, 0))
        for t in mine[:len(mine) - MAX_SESSIONS_PER_USER + 1]:
            sessions.pop(t, None); session_born.pop(t, None)
    token = secrets.token_hex(16)
    sessions[token] = user
    session_born[token] = now
    return token

def _session_user(tok):
    u = sessions.get(tok)
    if u and time.time() - session_born.get(tok, time.time()) > SESSION_TTL:
        sessions.pop(tok, None); session_born.pop(tok, None)
        return None
    return u

def get_auth_user(request):
    tok = request.headers.get("Authorization", "")
    u = sessions.get(tok)
    if u and time.time() - session_born.get(tok, time.time()) > SESSION_TTL:
        sessions.pop(tok, None); session_born.pop(tok, None)
        return None
    return u

PROXY_SHARED_SECRET = os.environ.get("PROXY_SHARED_SECRET", "")

def get_client_ip(request):
    # Requests relayed by our own Cloudflare/Deno proxies carry the real visitor IP in X-Client-IP, which is only
    # trusted when the proxy also presents the shared secret. Without it, a forged header is ignored.
    if PROXY_SHARED_SECRET:
        sec = request.headers.get("X-Proxy-Secret", "")
        if sec and secrets.compare_digest(sec.encode(), PROXY_SHARED_SECRET.encode()):
            cip = request.headers.get("X-Client-IP", "").strip()
            if cip and len(cip) <= 64: return cip
    xff = [p.strip() for p in request.headers.get("X-Forwarded-For", "").split(",") if p.strip()]
    return (xff[-1] if xff else "") or request.remote or "unknown"

def lobby_info(lobby, include_code=False):
    info = {
        "id": lobby["id"], "name": lobby["name"], "owner": lobby["owner"],
        "public": lobby["public"], "whitelist_enabled": lobby["whitelist_enabled"],
        "online": sum(1 for w, c in clients.items() if not w.closed and c and c.get("username") and c.get("lobby_id") == lobby["id"]),
        "cooldown": lobby.get("cooldown", DEFAULT_COOLDOWN), "drag_click": lobby_drag_ok(lobby),
        "width": lobby.get("width", 256), "height": lobby.get("height", 256),
        "last_activity": lobby.get("last_activity", time.time()),
        "expires_in": max(0, lobby_timeout_for(lobby) - (time.time() - lobby.get("last_activity", time.time()))) if not lobby["id"].startswith("public_") else None,
    }
    if include_code and lobby.get("code"):
        info["code"] = lobby["code"]
    if include_code:
        info["lobby_bans"] = lobby.get("lobby_bans", [])
    if lobby["whitelist_enabled"]:
        info["whitelist"] = lobby["whitelist"]
    return info

def user_lobby_count(username):
    return sum(1 for l in lobbies.values() if l["owner"] and l["owner"].lower() == username.lower() and not l["id"].startswith("public_"))

def get_leaderboard_top10(lobby):
    pc = lobby.get("pixel_counts", {})
    top = sorted(pc.items(), key=lambda x: x[1], reverse=True)[:10]
    return {
        "entries": [{"name": n, "pixels": c, "online": is_online(n)} for n, c in top],
        "original_owner": lobby.get("original_owner"),
    }

PBKDF2_ITERATIONS = 200_000
MAX_PASSWORD_LEN = 128

import unicodedata
_STAFF_WORDS = {"ADMIN", "ADMINS", "ADMINISTRATOR", "MOD", "MODS", "MODERATOR", "CREATOR", "OWNER", "STAFF", "DEV", "DEVS", "DEVELOPER",
                "SYSTEM", "OFFICIAL", "EZPLACE", "DISCORD", "HELPER", "GM", "VIP"}
_CONFUSABLES = str.maketrans({"А": "A", "В": "B", "Е": "E", "К": "K", "М": "M", "Н": "H", "О": "O", "Р": "P", "С": "C", "Т": "T", "Х": "X", "І": "I", "Ѕ": "S", "Ј": "J",
                              "а": "a", "е": "e", "о": "o", "р": "p", "с": "c", "х": "x", "і": "i", "ѕ": "s", "ј": "j", "у": "y",
                              "Α": "A", "Β": "B", "Ε": "E", "Η": "H", "Ι": "I", "Κ": "K", "Μ": "M", "Ν": "N", "Ο": "O", "Ρ": "P", "Τ": "T", "Υ": "Y", "Χ": "X", "Ζ": "Z",
                              "ο": "o", "ν": "v", "0": "O", "1": "I", "3": "E", "4": "A", "5": "S", "7": "T", "$": "S", "@": "A"})

def clean_label(text):
    """NFKC-normalise and drop control / invisible / bidi characters so labels cannot hide or fake text."""
    t = unicodedata.normalize("NFKC", str(text or ""))
    t = "".join(ch for ch in t if unicodedata.category(ch)[0] != "C")
    return " ".join(t.split())

def label_is_staffy(text):
    folded = clean_label(text).translate(_CONFUSABLES).upper()
    words = [re.sub(r"[^A-Z]", "", w) for w in re.split(r"[^A-Za-z0-9]+", folded) if w]
    joined = re.sub(r"[^A-Z]", "", folded)
    # "DISCORD" is blocked anywhere in a name (even inside a longer word) so nobody can pose as the bridge.
    return joined in _STAFF_WORDS or any(w in _STAFF_WORDS for w in words) or "DISCORD" in joined

def hash_password(password, salt=None):
    if salt is None:
        salt = secrets.token_hex(16)
    return hashlib.pbkdf2_hmac("sha256", password.encode(), salt.encode(), PBKDF2_ITERATIONS).hex(), salt

def verify_password(acc, password):
    """Returns (ok, needs_rehash). Legacy accounts use unsalted-iteration sha256."""
    if not acc or not isinstance(password, str) or len(password) > MAX_PASSWORD_LEN:
        return False, False
    salt = str(acc.get("salt") or "")
    stored = str(acc.get("password_hash") or "")
    if acc.get("algo") == "pbkdf2":
        h, _ = hash_password(password, salt)
        return secrets.compare_digest(h, stored), False
    legacy = hashlib.sha256((salt + password).encode()).hexdigest()
    return secrets.compare_digest(legacy, stored), True

async def ahash_password(password, salt=None):
    return await asyncio.get_event_loop().run_in_executor(None, hash_password, password, salt)

async def averify_password(acc, password):
    return await asyncio.get_event_loop().run_in_executor(None, verify_password, acc, password)

def clean_captchas():
    now = time.time()
    for k in [k for k, v in captchas.items() if v["expires"] < now]:
        del captchas[k]

_last_saved_hash = {}
_last_saved_keys = {}         # (collection, key) -> {top-level key: serialized value} as last written, so only what changed is sent next time
_save_locks = {}
def _safe_field(k):
    return isinstance(k, str) and bool(k) and "." not in k and not k.startswith("$") and chr(0) not in k
async def db_save(collection, key, data):
    """Writes a store to the database. Every byte sent counts against the monthly bandwidth, so:
    - a store that is a dict of players/items is sent as only the entries that changed since the last write (the first write after a start sends everything);
    - anything else is sent whole, but skipped when it is identical to the last write;
    - the bytes are counted per store so the usage meter shows which ones cost the most."""
    lock = _save_locks.setdefault((collection, key), asyncio.Lock())
    async with lock:
        try:
            if isinstance(data, dict) and all(_safe_field(k) for k in data):
                ser = {k: json.dumps(v, sort_keys=True, default=str) for k, v in data.items()}
                prev = _last_saved_keys.get((collection, key))
                if prev is not None:
                    changed = [k for k, v in ser.items() if prev.get(k) != v]
                    gone = [k for k in prev if k not in ser]
                    if not changed and not gone: return
                    upd = {}
                    if changed: upd["$set"] = {f"data.{k}": copy.deepcopy(data[k]) for k in changed}
                    if gone: upd["$unset"] = {f"data.{k}": "" for k in gone}
                    await db[collection].update_one({"_id": key}, upd, upsert=True)
                    _last_saved_keys[(collection, key)] = ser
                    _bw_add("db", f"save {key}", sum(len(ser[k]) + len(k) for k in changed) + 40 * len(gone))
                    return
                await db[collection].update_one({"_id": key}, {"$set": {"data": data}}, upsert=True)
                _last_saved_keys[(collection, key)] = ser
                _bw_add("db", f"save {key}", sum(len(v) + len(k) for k, v in ser.items()))
                return
        except Exception as e:
            print(f"db_save delta path failed for {collection}/{key}: {type(e).__name__}: {e} - writing the whole store", flush=True)
            _last_saved_keys.pop((collection, key), None)
        try:
            blob = json.dumps(data, sort_keys=True, default=str)
            h = hashlib.md5(blob.encode()).digest()
            if _last_saved_hash.get((collection, key)) == h: return
            n = len(blob)
        except Exception:
            h = None; n = 0
        await db[collection].update_one({"_id": key}, {"$set": {"data": data}}, upsert=True)
        if h is not None: _last_saved_hash[(collection, key)] = h
        _bw_add("db", f"save {key}", n)

async def db_load(collection, key):
    doc = await db[collection].find_one({"_id": key})
    return doc["data"] if doc else None

_sessions_saved = None
async def save_sessions():
    global _sessions_saved
    snap = {t: [u, session_born.get(t, time.time())] for t, u in list(sessions.items())}
    if snap == _sessions_saved: return
    if _sessions_saved is None:
        await db_save("store", "sessions", snap)          # first save after a start: write everything (this also drops tokens that expired while the server was off)
    else:
        # afterwards only what changed: a login or logout used to rewrite every session in the database
        sets = {f"data.{t}": v for t, v in snap.items() if _sessions_saved.get(t) != v}
        unsets = {f"data.{t}": "" for t in _sessions_saved if t not in snap}
        upd = {}
        if sets: upd["$set"] = sets
        if unsets: upd["$unset"] = unsets
        await db["store"].update_one({"_id": "sessions"}, upd, upsert=True)
        _last_saved_hash.pop(("store", "sessions"), None); _last_saved_keys.pop(("store", "sessions"), None)
        _bw_add("db", "save sessions (changes only)", 60 * (len(sets) + len(unsets)))
    _sessions_saved = snap
async def sessions_save_loop(app):
    while True:
        await asyncio.sleep(15)
        try: await save_sessions()
        except Exception as e: print("session save failed:", e)
async def save_accounts(): await db_save("store", "accounts", accounts)
async def save_account_one(name):
    """Write one account instead of the whole store (a registration used to rewrite every account). Usernames are letters and digits only, so they are safe as field names."""
    acc = accounts.get(name)
    if acc is None or not str(name).isalnum(): return await save_accounts()
    await db["store"].update_one({"_id": "accounts"}, {"$set": {f"data.{name}": acc}}, upsert=True)
    _last_saved_hash.pop(("store", "accounts"), None); _last_saved_keys.pop(("store", "accounts"), None)
    _bw_add("db", "save account (one)", 400)
async def delete_account_one(name):
    if not str(name).isalnum(): return await save_accounts()
    await db["store"].update_one({"_id": "accounts"}, {"$unset": {f"data.{name}": ""}}, upsert=True)
    _last_saved_hash.pop(("store", "accounts"), None); _last_saved_keys.pop(("store", "accounts"), None)
async def save_friends(): await db_save("store", "friends", friends_data)
async def save_bans(): await db_save("store", "bans", bans)
async def save_ip_bans(): await db_save("store", "ip_bans", ip_bans)
async def save_device_bans(): await db_save("store", "device_bans", device_bans)
async def save_user_devices(): await db_save("store", "user_devices", user_devices)
async def save_moderators(): await db_save("store", "moderators", moderators)
async def save_mod_ban_log(): await db_save("store", "mod_ban_log", mod_ban_log[-MOD_BAN_LOG_MAX:])

def is_device_banned(device_id):
    return bool(device_id) and device_id in device_bans

def is_moderator(user):
    return bool(user) and user.lower() in moderators

def track_user_device(user, device_id):
    if not user or not device_id: return
    user_devices[user.lower()] = device_id

async def save_vips(): await db_save("store", "vips", vips)
async def save_fake_admins(): await db_save("store", "fake_admins", fake_admins)
async def save_brush_perms(): await db_save("store", "brush_perms", brush_perms)
async def save_clans(): await db_save("store", "clans", clans)
async def save_groups(): await db_save("store", "groups", groups)
async def save_group_messages(gid): await db_save("group_messages", gid, group_messages.get(gid, []))

def find_clan_by_member(username):
    if not username: return None
    ulow = username.lower()
    for clan in clans.values():
        if clan.get("status") != "approved": continue
        if clan.get("owner", "").lower() == ulow: return clan
        if any(m.lower() == ulow for m in clan.get("members", [])): return clan
    return None

def get_clan_tag(username):
    """The clan chip shown in chat. Computed live from membership so it's
    independent of the `ranks` dict - a clan member who ALSO has an admin
    rank shows BOTH: [Clan] [AdminRank]."""
    if not username or is_admin(username):
        return None
    clan = find_clan_by_member(username)
    if not clan:
        return None
    ulow = username.lower()
    override = (clan.get("member_ranks") or {}).get(ulow) or {}
    color = override.get("color") or clan.get("color") or "#7c5cfc"
    if not is_hex_color(color): color = "#7c5cfc"
    if _mentions_discord(clan.get("name")):
        return None
    return {"label": clan.get("name") or "", "color": color}

async def apply_clan_rank(username, clan):

                                                       
    return

async def remove_user_clan_rank(username):
    """Strips clan-applied rank tags but preserves anything the user actually paid for.
    custom_rank and VIP are persistent purchases and must survive clan changes."""
    if not username or is_admin(username): return
    ulow = username.lower()
    pu = purchases.get(ulow) or {}
    has_custom_rank = bool(pu.get("custom_rank"))
    has_vip = bool(pu.get("vip"))
    if has_custom_rank:
        pass
    elif has_vip:
        ranks[ulow] = {"label": "VIP", "color": "#daa520"}
    else:
        ranks.pop(ulow, None)
    if has_vip and ulow not in vips:
        vips.append(ulow)
        await save_vips()
    elif not has_vip and ulow in vips:
        vips.remove(ulow)
        await save_vips()
    await save_ranks()

def get_brush_perm(username):
    if not username:
        return {"size": 1, "drag": False}
    if is_admin(username):
        return {"size": 25, "drag": True}
    return brush_perms.get(username.lower(), {"size": 1, "drag": False})

async def save_ranks(): await db_save("store", "ranks", ranks)

async def save_name_colors(): await db_save("store", "name_colors", name_colors)
def get_name_color(username):
    c = name_colors.get((username or "").lower())
    return c if is_hex_color(c) else None
async def save_last_online(): await db_save("store", "last_online", last_online)
async def save_reports(): await db_save("store", "reports", reports[-REPORTS_MAX:])
async def save_profile_pictures(): await db_save("store", "profile_pictures", profile_pictures)
def get_presence(username): return presence.get((username or "").lower()) or None

PRESENCE_ACTIVITIES = {"", "Fishing", "In the casino", "In a lobby", "Playing a minigame", "In EzWorld"}   # fixed list: the client cannot show friends arbitrary text

async def push_friend_presence(user):
    """Push presence state to everyone who has this user as a friend."""
    ulow = user.lower()
    p = presence.get(ulow) or {"afk": False, "since": time.time()}
    payload = {"type": "friend_presence", "user": user, "afk": bool(p.get("afk")), "since": p.get("since", time.time()), "activity": p.get("activity", ""), "online": is_online(user)}
    for friend_user, fd in list(friends_data.items()):
        if user in (fd.get("friends") or []):
            try: await notify_social(friend_user, payload)
            except: pass

async def save_user_ips(): await db_save("store", "user_ips", user_ips)

_last_broadcast_total = None
_last_broadcast_at = 0
async def broadcast_economy_total():
    """Push the new total to every live socket. Skips if total unchanged
    OR if we just broadcast within the last second (anti-spam)."""
    global _last_broadcast_total, _last_broadcast_at
    total = _total_economy_pb()
    now = time.time()
    if total == _last_broadcast_total and now - _last_broadcast_at < 5:
        return
    if now - _last_broadcast_at < 1:
        return
    _last_broadcast_total = total
    _last_broadcast_at = now
    payload = json.dumps({"type": "economy_total", "total": total})
    for ws, info in list(clients.items()):
        if info and not ws.closed:
            try: await ws.send_str(payload)
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and not ws.closed:
            try: await ws.send_str(payload)
            except: pass

async def save_place_bucks():
    await db_save("store", "place_bucks", place_bucks)
    try: await broadcast_economy_total()
    except: pass
async def save_lifetime_pixels(): await db_save("store", "lifetime_pixels", lifetime_pixels)
async def save_purchases(): await db_save("store", "purchases", purchases)
async def save_stay_seconds(): await db_save("store", "stay_seconds", stay_seconds)
async def save_economy_history(): await db_save("store", "economy_history", economy_history)
async def append_economy_point(pt):
    """The history is 2016 points; rewriting all of them every 5 minutes cost ~22 MB a day. Add just the new one (and keep the newest 2016)."""
    try:
        await db["store"].update_one({"_id": "economy_history"}, {"$push": {"data": {"$each": [pt], "$slice": -ECONOMY_HISTORY_MAX}}}, upsert=True)
        _last_saved_hash.pop(("store", "economy_history"), None); _last_saved_keys.pop(("store", "economy_history"), None)
        _bw_add("db", "economy point", 80)
    except Exception as e:
        print("economy point append failed, writing the whole history:", e, flush=True)
        await save_economy_history()

PB_UNLIMITED = 10 ** 9                                                  

def get_pb(user):
    if not user: return 0
    if is_admin(user): return PB_UNLIMITED
    return int(place_bucks.get(user.lower(), 0))
def spend_pb(user, amount):
    """Returns True and deducts if successful. Real admin always succeeds, no deduction."""
    if not user or amount <= 0: return False
    if is_admin(user): return True
    ulow = user.lower()
    bal = int(place_bucks.get(ulow, 0))
    if bal < amount: return False
    place_bucks[ulow] = bal - amount
    return True
MAX_PB_BALANCE = 10 ** 12

def credit_pb(user, amount):
    if not user or amount <= 0 or is_admin(user): return
    ulow = user.lower()
    place_bucks[ulow] = min(int(place_bucks.get(ulow, 0)) + amount, MAX_PB_BALANCE)
def has_purchase(user, item):
    if not user: return False
    if is_admin(user): return True
    return bool((purchases.get(user.lower()) or {}).get(item))

STREAK_REWARD_CAP = 50
STREAK_HEARTBEAT_PERIOD = 30
STREAK_ACTIVE_SECONDS_REQUIRED = 15 * 60
streak_progress = {}

def _local_today_iso(tz_offset_min):
    """JavaScript's getTimezoneOffset returns minutes WEST of UTC (so EST = 300, UTC = 0).
    Local time = UTC - tz_offset_min. Clamps to +-1440 just in case."""
    try: off = int(tz_offset_min)
    except: off = 0
    if off > 720 or off < -840: off = 0
    return (datetime.utcnow() - timedelta(minutes=off)).date().isoformat()

def _local_yesterday_iso(tz_offset_min):
    try: off = int(tz_offset_min)
    except: off = 0
    if off > 720 or off < -840: off = 0
    return (datetime.utcnow() - timedelta(minutes=off) - timedelta(days=1)).date().isoformat()

async def save_streaks(): await db_save("store", "streaks", streaks)

async def save_streak_progress():
    today_iso = date.today().isoformat()
    pruned = {k: v for k, v in streak_progress.items() if isinstance(v, dict) and (v.get("utc_date") == today_iso or v.get("date") == today_iso)}
    await db_save("store", "streak_progress", pruned)

def get_streak(user, tz_offset_min=None):
    """Returns the user's current streak. If their last_date is older than the
    allowed window (yesterday, or day-before-yesterday if they own streak_48hr),
    the streak is considered broken and count returns 0 for display purposes.
    The stored value is left intact so streak_pass can still revive it."""
    if not user: return {"count": 0, "last_date": ""}
    s = streaks.get(user.lower())
    if not s: return {"count": 0, "last_date": ""}
    count = int(s.get("count", 0))
    last_date = s.get("last_date", "")
    if count <= 0 or not last_date:
        return {"count": 0, "last_date": last_date}
    if tz_offset_min is None:
        tz_offset_min = s.get("tz_offset", 0)
    try: off = int(tz_offset_min)
    except: off = 0
    today = _local_today_iso(off)
    pu = purchases.get(user.lower()) or {}
    allowed_days = 2 if pu.get("streak_48hr") else 1
    base = datetime.utcnow() - timedelta(minutes=off)
    valid = {today}
    for i in range(1, allowed_days + 1):
        valid.add((base - timedelta(days=i)).date().isoformat())
    if last_date not in valid:
        # Broken but recoverable via streak_pass. Report both the paused count and
        # the actual stored value so the client can show "your 45 will revive today".
        pu2 = purchases.get(user.lower()) or {}
        return {"count": 0, "last_date": last_date, "broken": True, "prev_count": count, "passes_available": int(pu2.get("streak_pass", 0))}
    return {"count": count, "last_date": last_date}

def get_streak_progress(user):
    if not user or is_admin(user):
        return {"seconds": STREAK_ACTIVE_SECONDS_REQUIRED, "required": STREAK_ACTIVE_SECONDS_REQUIRED, "earned_today": True}
    ulow = user.lower()
    s = streaks.get(ulow) or {}
    p = streak_progress.get(ulow) or {}
    tz = p.get("locked_tz", s.get("tz_offset", 0))
    today = _local_today_iso(tz)
    earned = s.get("last_date") == today
    seconds = int(p.get("seconds", 0)) if p.get("date") == today else 0
    return {"seconds": seconds, "required": STREAK_ACTIVE_SECONDS_REQUIRED, "earned_today": earned}

async def bump_streak(user, tz_offset_min=0):
    """Advance the user's daily streak counter and pay out the PB reward. Caller
    is responsible for ensuring this should fire (e.g. they've put in the
    required active-tab time for today). 'Today' is the user's LOCAL date
    (midnight-to-midnight in their timezone). Respects the 48hr-window and
    streak-pass shop items."""
    if not user or is_admin(user): return 0
    ulow = user.lower()
    today = _local_today_iso(tz_offset_min)
    s = streaks.get(ulow) or {"count": 0, "last_date": ""}
    if s.get("last_date") == today: return 0
    pu = purchases.get(ulow) or {}
    allowed_days = 2 if pu.get("streak_48hr") else 1
    try: off = int(tz_offset_min)
    except: off = 0
    base = datetime.utcnow() - timedelta(minutes=off)
    valid_prior = {(base - timedelta(days=i)).date().isoformat() for i in range(1, allowed_days + 1)}
    used_pass = False
    if s.get("last_date") in valid_prior:
        new_count = int(s.get("count", 0)) + 1
    else:
        passes = int(pu.get("streak_pass", 0))
        if passes > 0 and int(s.get("count", 0)) > 0:
            pu["streak_pass"] = passes - 1
            purchases[ulow] = pu
            await save_purchases()
            new_count = int(s.get("count", 0)) + 1
            used_pass = True
        else:
            new_count = 1
    reward = min(new_count * 2, STREAK_REWARD_CAP)
    try: stored_tz = int(tz_offset_min)
    except: stored_tz = 0
    streaks[ulow] = {"count": new_count, "last_date": today, "last_reward": reward, "tz_offset": stored_tz}
    credit_pb(user, reward)
    await save_place_bucks()
    await save_streaks()
    payload = {"type": "streak_bonus", "count": new_count, "reward": reward, "used_pass": used_pass, "passes_left": int((purchases.get(ulow) or {}).get("streak_pass", 0))}
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == ulow and not ws.closed:
            try: await ws.send_json(payload)
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == ulow and not ws.closed:
            try: await ws.send_json(payload)
            except: pass
    await push_pb_update(user)
    return reward

async def streak_heartbeat_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if is_admin(user):
        return web.json_response({"ok": True, "seconds": STREAK_ACTIVE_SECONDS_REQUIRED, "required": STREAK_ACTIVE_SECONDS_REQUIRED, "earned_today": True})
    try: data = await request.json()
    except: data = {}
    try: tz_offset = int(data.get("tz_offset", 0))
    except: tz_offset = 0
    if tz_offset > 1440 or tz_offset < -1440: tz_offset = 0
    ulow = user.lower()
    mark_active(user)
    utc_today = date.today().isoformat()
    p = streak_progress.get(ulow)
    if not p or p.get("utc_date") != utc_today:
        p = {"date": _local_today_iso(tz_offset), "utc_date": utc_today, "locked_tz": tz_offset, "seconds": 0, "last_hb_ts": 0}
    else:
        if abs(int(p.get("locked_tz", 0)) - tz_offset) > 60:
            tz_offset = int(p.get("locked_tz", 0))
    today = _local_today_iso(tz_offset)
    s = streaks.get(ulow) or {}
    earned_today = s.get("last_date") == today
    if p.get("date") != today:
        p["date"] = today
        p["seconds"] = 0
        p["last_hb_ts"] = 0
    now = time.time()
    if not earned_today and (now - float(p.get("last_hb_ts", 0))) >= (STREAK_HEARTBEAT_PERIOD - 2):
        p["seconds"] = min(int(p["seconds"]) + STREAK_HEARTBEAT_PERIOD, STREAK_ACTIVE_SECONDS_REQUIRED)
        p["last_hb_ts"] = now
        streak_progress[ulow] = p
        await save_streak_progress()
        if p["seconds"] >= STREAK_ACTIVE_SECONDS_REQUIRED:
            await bump_streak(user, tz_offset)
            earned_today = True
    else:
        streak_progress[ulow] = p
    return web.json_response({"ok": True, "seconds": int(p["seconds"]), "required": STREAK_ACTIVE_SECONDS_REQUIRED, "earned_today": earned_today})

async def streak_progress_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    return web.json_response({"ok": True, **get_streak_progress(user)})

user_last_activity = {}
IDLE_REWARD_ACTIVITY_WINDOW = 180

def mark_active(user):
    if not user: return
    user_last_activity[user.lower()] = time.time()

async def push_pb_update(username):
    """Send the current balance/purchases to all live sockets for this user."""
    if not username: return
    payload = {"type": "pb_update", "balance": get_pb(username), "purchases": purchases.get(username.lower()) or {}, "streak": get_streak(username)}
    ulow = username.lower()
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == ulow and not ws.closed:
            try: await ws.send_json(payload)
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == ulow and not ws.closed:
            try: await ws.send_json(payload)
            except: pass

pixel_pb_day = {}
PIXEL_PB_DAILY_CAP = 500

async def award_pixel_placement(username, count=1):
    """Increment lifetime pixel count and credit PlaceBux for each new 100-mark crossed."""
    if not username or count <= 0: return
    mark_active(username)
    ulow = username.lower()
    old = int(lifetime_pixels.get(ulow, 0))
    new = old + count
    lifetime_pixels[ulow] = new
    delta = (new // PB_PIXELS_PER_BUCK) - (old // PB_PIXELS_PER_BUCK)
    if delta > 0:
        day = int(time.time() // 86400)
        rec = pixel_pb_day.get(ulow)
        if not rec or rec[0] != day: rec = [day, 0]
        delta = max(0, min(delta, PIXEL_PB_DAILY_CAP - rec[1]))
        rec[1] += delta; pixel_pb_day[ulow] = rec
    if delta > 0:
        place_bucks[ulow] = int(place_bucks.get(ulow, 0)) + delta
        await save_place_bucks()
        await push_pb_update(username)
    # Pixel-threshold achievements fire only when a boundary is actually crossed.
    try: await check_pixel_thresholds(username)
    except Exception: pass

                                                                                     
dirty_lobbies = set()

def mark_lobby_dirty(lid):
    if lid and lid in lobbies:
        dirty_lobbies.add(lid)

                                                                                           
                                                                                                   
_rate_limits = {}                                            

def check_rate_limit(identity, action, max_count, window_sec):
    if not identity:
        return True
    key = (str(identity).lower()[:64], action)
    now = time.time()
    cutoff = now - window_sec
    timestamps = _rate_limits.setdefault(key, [])
    while timestamps and timestamps[0] < cutoff:
        timestamps.pop(0)
    if len(timestamps) >= max_count:
        return False
    timestamps.append(now)
    return True

def rate_limit_identity(request):
    """Use the username if authenticated, otherwise the client IP, so anonymous abuse is also bounded."""
    return get_auth_user(request) or get_client_ip(request)

TIMELAPSE_WINDOW_SEC = 24 * 60 * 60            
EVENT_STRUCT = struct.Struct('<IHHBB')                                                                                           
EVENT_SIZE = EVENT_STRUCT.size

def append_event(lobby, x, y, new_color, old_color):
    """Append a pixel event to the lobby's timelapse log and prune entries older than 24h."""
    log = lobby.setdefault("events", bytearray())
    now = int(time.time())
    log.extend(EVENT_STRUCT.pack(now, x, y, new_color, old_color))
                                                                          
    cutoff = now - TIMELAPSE_WINDOW_SEC
    drop = 0
    while drop + EVENT_SIZE <= len(log):
        ts, _, _, _, _ = EVENT_STRUCT.unpack_from(log, drop)
        if ts >= cutoff:
            break
        drop += EVENT_SIZE
    if drop > 0:
        del log[:drop]

class PixelAuthors:
    """cell index -> username, kept as 2 bytes per cell plus a name table. A plain dict cost ~100 bytes per painted cell, so one
    fully painted 2048x2048 lobby could use ~400 MB of memory; this uses 8 MB. It behaves like the old dict (get, [], items, len)."""
    __slots__ = ("ids", "names", "index")
    def __init__(self, size):
        self.ids = array.array("H", bytes(2 * max(1, int(size)))); self.names = [""]; self.index = {}
    @classmethod
    def from_dict(cls, d, size):
        pa = cls(max(size, (max(d) + 1) if d else 1))
        for i, n in (d or {}).items(): pa[i] = n
        return pa
    def _grow(self, i): self.ids.extend(array.array("H", bytes(2 * (i + 1 - len(self.ids)))))
    def __setitem__(self, i, name):
        if i >= len(self.ids): self._grow(i)
        k = self.index.get(name)
        if k is None:
            k = len(self.names) if len(self.names) < 65535 else 65535
            if k == len(self.names): self.names.append(name)
            self.index[name] = k
        self.ids[i] = k
    def get(self, i, default=None):
        if 0 <= i < len(self.ids):
            k = self.ids[i]
            if k: return self.names[k] if k < len(self.names) else default
        return default
    def __getitem__(self, i):
        v = self.get(i)
        if v is None: raise KeyError(i)
        return v
    def __len__(self): return sum(1 for k in self.ids if k)
    def __bool__(self): return any(self.ids)
    def items(self):
        for i, k in enumerate(self.ids):
            if k and k < len(self.names): yield i, self.names[k]

def set_pixel_author(lobby, x, y, username):
    """Record the last user to write each cell, for the admin hover-to-see-placer tool. Saved with the lobby (compactly)."""
    lw = lobby.get("width", 256)
    pa = lobby.get("pixel_authors")
    if not isinstance(pa, PixelAuthors):
        pa = PixelAuthors.from_dict(pa if isinstance(pa, dict) else {}, lw * lobby.get("height", 256))
        lobby["pixel_authors"] = pa
    pa[y * lw + x] = username

def get_oldest_event_time(lobby):
    log = lobby.get("events")
    if not log or len(log) < EVENT_SIZE:
        return None
    return EVENT_STRUCT.unpack_from(log, 0)[0]

def pack_pixel_authors(authors):
    """Compactly serialize {pixel_index: username} to bytes: a username table
    plus 6-byte (idx, name_id) records. Stored as its own binary field so even
    a fully-painted 1024x1024 (~6 MB) stays well under Mongo's 16 MB doc limit.
    Never sent to clients, so it doesn't touch Render bandwidth."""
    if not authors:
        return b""
    names, name_idx, recs = [], {}, bytearray()
    for idx, uname in authors.items():
        if not uname:
            continue
        ni = name_idx.get(uname)
        if ni is None:
            if len(names) >= 65535:
                continue
            ni = len(names); name_idx[uname] = ni; names.append(uname)
        recs += struct.pack("<IH", int(idx), ni)
    out = bytearray()
    out += struct.pack("<I", len(names))
    for n in names:
        nb = n.encode("utf-8")[:255]
        out += struct.pack("<H", len(nb)) + nb
    out += struct.pack("<I", len(recs) // 6)
    out += recs
    return bytes(out)

def unpack_pixel_authors(blob, size=0):
    authors = PixelAuthors(size) if size else {}
    if not blob:
        return authors
    try:
        b = bytes(blob); o = 0
        (ncount,) = struct.unpack_from("<I", b, o); o += 4
        names = []
        for _ in range(ncount):
            (ln,) = struct.unpack_from("<H", b, o); o += 2
            names.append(b[o:o+ln].decode("utf-8", "replace")); o += ln
        (rcount,) = struct.unpack_from("<I", b, o); o += 4
        for _ in range(rcount):
            idx, ni = struct.unpack_from("<IH", b, o); o += 6
            if 0 <= ni < len(names):
                authors[idx] = names[ni]
    except Exception:
        pass
    return authors

_lobby_digest = {}            # lobby id -> fingerprint of what the database holds (canvas + history + settings)
_pauthors_saved_at = {}       # lobby id -> when the "who placed each pixel" list was last written
PAUTHORS_SAVE_SECONDS = 6 * 3600

def _lobby_fingerprint(lobby, grid_bytes, events_bytes):
    h = hashlib.md5(); h.update(grid_bytes); h.update(events_bytes)
    meta = {k: v for k, v in lobby.items() if k not in ("grid", "events", "pixel_authors", "last_activity")}
    h.update(json.dumps(meta, sort_keys=True, default=str).encode())
    if not lobby.get("public"): h.update(str(int(lobby.get("last_activity", 0)) // 21600).encode())   # a private lobby's inactivity timer is kept to within 6 hours
    return h.digest()

def _seed_lobby_digests():
    """Right after a start the database holds exactly what was just loaded, so the first save of an unchanged lobby writes nothing."""
    for lid, lobby in lobbies.items():
        try:
            _lobby_digest[lid] = _lobby_fingerprint(lobby, bytes(lobby["grid"]), bytes(lobby.get("events", b"")))
            _pauthors_saved_at[lid] = time.time()
        except Exception: pass

async def save_lobby(lid, force_authors=False):
    lobby = lobbies.get(lid)
    if not lobby:
        return
    data = {k: v for k, v in lobby.items() if k not in ("grid", "events", "pixel_authors")}
    grid_bytes = bytes(lobby["grid"])
    events_bytes = bytes(lobby.get("events", b""))
    fp = _lobby_fingerprint(lobby, grid_bytes, events_bytes)
    if _lobby_digest.get(lid) == fp:                      # nothing changed since the last write (or since it was loaded): send nothing
        dirty_lobbies.discard(lid); return
    # A 2048x2048 canvas is 4 MB raw; stored compressed it is far smaller. (Old rows with raw "grid"/"events"/"pauthors" are still read.)
    send_authors = force_authors or time.time() - _pauthors_saved_at.get(lid, 0) > PAUTHORS_SAVE_SECONDS
    pauthors_bytes = pack_pixel_authors(lobby.get("pixel_authors") or {}) if send_authors else b""
    gz, ez, pz = (await asyncio.get_event_loop().run_in_executor(None, lambda: (zlib.compress(grid_bytes, 6), zlib.compress(events_bytes, 6), zlib.compress(pauthors_bytes, 6) if send_authors else None)))
    sets = {"meta": data, "gridz": gz, "eventsz": ez}
    if send_authors: sets["pauthorsz"] = pz                  # the author list is the largest part and only labels pixels, so it is written a few times a day (and at shutdown)
    await db["lobbies"].update_one({"_id": lid}, {"$set": sets, "$unset": {"grid": "", "events": "", "pauthors": ""}}, upsert=True)
    _lobby_digest[lid] = fp
    if send_authors: _pauthors_saved_at[lid] = time.time()
    _bw_add("db", "lobby canvas", len(gz)); _bw_add("db", "lobby history", len(ez))
    if send_authors: _bw_add("db", "lobby authors", len(pz))
    dirty_lobbies.discard(lid)

async def save_all_lobbies():
    for lid in list(lobbies.keys()):
        try: await save_lobby(lid, force_authors=True)
        except Exception as e: print(f"[save_all_lobbies] {lid} failed: {type(e).__name__}: {e}", flush=True)

lite_mode = False             # admin switch, level 2: also stops cursor sharing and the menu background, slows leaderboard updates, sends a shorter economy graph
emergency_mode = False        # admin switch: no timed saves at all (only on shutdown, or the few immediate ones) to stop all background database traffic
LOBBY_SAVE_SECONDS = 300      # each save writes the whole canvas to the database, which is outgoing data; every 3 minutes is plenty (shutdown still saves everything)
_last_lobby_flush = 0.0
async def flush_dirty_lobbies_loop(app):
    global _last_lobby_flush
    _last_lobby_flush = time.time()
    """Background task: every few minutes, save any lobby that has unsaved pixel changes.
    Worst-case a few minutes of placements lost on a hard crash (rare), but in-memory state
    is authoritative for live clients so nothing visible to users."""
    while True:
        try:
            await asyncio.sleep(LOBBY_SAVE_SECONDS)
            if (lite_mode or emergency_mode) and time.time() - _last_lobby_flush < (3600 if lite_mode else EMERGENCY_LOBBY_SECONDS): continue
            _last_lobby_flush = time.time()
            for lid in list(dirty_lobbies):
                try:
                    await save_lobby(lid)
                except Exception as e:
                    print(f"flush_dirty_lobbies: failed to save {lid}: {e}")
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"flush_dirty_lobbies_loop error: {e}")

def _total_economy_pb():
    accounts_low = {u.lower() for u in accounts.keys()}
    return sum(int(v) for k, v in place_bucks.items() if not is_admin(k) and k in accounts_low)

async def economy_snapshot_loop(app):
    while True:
        try:
            await asyncio.sleep(ECONOMY_SNAPSHOT_INTERVAL)
            economy_history.append({"ts": int(time.time()), "total": _total_economy_pb()})
            if len(economy_history) > ECONOMY_HISTORY_MAX:
                del economy_history[:len(economy_history) - ECONOMY_HISTORY_MAX]
            await append_economy_point(economy_history[-1])
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"economy_snapshot_loop error: {e}")

async def economy_stats_handler(request):
    return web.json_response({"total": _total_economy_pb(), "history": economy_history[-(288 if lite_mode else ECONOMY_HISTORY_MAX):]})

async def idle_reward_loop(app):
    """Every minute, add 60 to each online user's stay_seconds. Credit 1 PB per
    900 (15 min) accumulated. Admins are skipped (unlimited balance anyway).
    stay_seconds is held in memory and only persisted to Mongo every 5 minutes
    (or immediately when a credit fires) - saves ~5x the writes for a doc that
    only matters across restarts. The dict is rewritten in full each time, so
    avoiding 4-of-5 unnecessary saves is a real bandwidth win."""
    save_throttle = 0
    while True:
        try:
            await asyncio.sleep(60)
            online_users = set()
            for info in clients.values():
                if not info: continue
                n = info.get("username")
                if n and not is_admin(n): online_users.add(n)
            for uname in social_clients.values():
                if uname and not is_admin(uname): online_users.add(uname)
            if not online_users:
                save_throttle += 1
                continue
            credited_anything = False
            now_ts = time.time()
            for uname in online_users:
                ulow = uname.lower()
                last_active = user_last_activity.get(ulow, 0)
                if now_ts - last_active > IDLE_REWARD_ACTIVITY_WINDOW:
                    continue
                stay_seconds[ulow] = int(stay_seconds.get(ulow, 0)) + 60
                if stay_seconds[ulow] >= IDLE_REWARD_SECONDS:
                    rewards = stay_seconds[ulow] // IDLE_REWARD_SECONDS
                    stay_seconds[ulow] = stay_seconds[ulow] % IDLE_REWARD_SECONDS
                    credit_pb(uname, rewards)
                    await push_pb_update(uname)
                    credited_anything = True
            save_throttle += 1
            if credited_anything:
                await save_place_bucks()
                await save_stay_seconds()
                save_throttle = 0
            elif save_throttle >= 5:
                await save_stay_seconds()
                save_throttle = 0
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"idle_reward_loop error: {e}")

async def rate_limit_cleanup_loop(app):
    """Periodically prune empty/expired entries from the rate limiter so it doesn't grow unbounded."""
    while True:
        try:
            await asyncio.sleep(300)                   
            now = time.time()
                                                                                                            
            stale_cutoff = now - 3600
            for key in list(_rate_limits.keys()):
                ts = _rate_limits[key]
                while ts and ts[0] < stale_cutoff:
                    ts.pop(0)
                if not ts:
                    _rate_limits.pop(key, None)
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"rate_limit_cleanup_loop error: {e}")

async def delete_lobby_db(lid):
    await db["lobbies"].delete_one({"_id": lid})

async def save_dm(key): await db_save("dms", key, dms.get(key, []))
async def save_dm_last_seen(): await db_save("store", "dm_last_seen", dm_last_seen)

def mark_dm_seen(user, peer):
    ulow = user.lower()
    plow = peer.lower()
    if ulow not in dm_last_seen:
        dm_last_seen[ulow] = {}
    dm_last_seen[ulow][plow] = time.time()

def mark_group_seen(user, gid):
    ulow = (user or "").lower()
    if not ulow or not gid: return
    if ulow not in group_last_seen: group_last_seen[ulow] = {}
    group_last_seen[ulow][gid] = time.time()

async def save_group_last_seen(): await db_save("store", "group_last_seen", group_last_seen)

def get_unread_groups_summary(user):
    """Return a list of {group_id, group_name, count, last_from, last_text, last_time} for groups with unread messages."""
    ulow = (user or "").lower()
    seen_map = group_last_seen.get(ulow, {})
    out = []
    for gid, g in groups.items():
        if ulow not in {m.lower() for m in g.get("members", [])}: continue
        last_seen = seen_map.get(gid, 0)
        msgs = group_messages.get(gid, []) or []
        unread = [m for m in msgs if m.get("from", "").lower() != ulow and m.get("time", 0) > last_seen]
        if not unread: continue
        last = unread[-1]
        out.append({
            "group_id": gid,
            "group_name": g.get("name", ""),
            "count": len(unread),
            "last_from": last.get("from", ""),
            "last_text": last.get("text") or ("[image]" if (last.get("image_url") or last.get("image")) else ""),
            "last_time": last.get("time", 0),
        })
    return out

def get_unread_dm_summary(user):
    """Return a list of {from, count, last_text, last_time} for threads with unread peer messages."""
    ulow = user.lower()
    seen_map = dm_last_seen.get(ulow, {})
                                              
    senders = {}                                                      
    for key, msgs in dms.items():
        parts = key.split(":")
        if ulow not in parts:
            continue
        peer_lower = parts[0] if parts[1] == ulow else parts[1]
        last_seen = seen_map.get(peer_lower, 0)
        unread = [m for m in msgs if m.get("from", "").lower() != ulow and m.get("time", 0) > last_seen]
        if unread:
            last = unread[-1]
            senders[last["from"]] = {
                "from": last["from"],
                "count": len(unread),
                "last_text": last.get("text") or ("[image]" if (last.get("image_url") or last.get("image")) else ""),
                "last_time": last.get("time", 0),
            }
    return list(senders.values())

async def track_ip(username, request):
    ip = get_client_ip(request)
    if ip and username:
        user_ips[username] = ip
        await save_user_ips()

async def load_all_data():
    global accounts, friends_data, bans, ip_bans, vips, ranks, user_ips, fake_admins, brush_perms, clans, groups, group_messages, dms, dm_last_seen, place_bucks, lifetime_pixels, purchases, stay_seconds, streaks

    accounts = await db_load("store", "accounts") or {}
    friends_data = await db_load("store", "friends") or {}
    bans = await db_load("store", "bans") or []
    ip_bans = await db_load("store", "ip_bans") or []
    global device_bans, user_devices, moderators, mod_ban_log
    device_bans = await db_load("store", "device_bans") or []
    user_devices = await db_load("store", "user_devices") or {}
    moderators = await db_load("store", "moderators") or []
    mod_ban_log = await db_load("store", "mod_ban_log") or []
    vips = await db_load("store", "vips") or []
    ranks = await db_load("store", "ranks") or {}
    global name_colors, last_online, reports, profile_pictures
    name_colors = await db_load("store", "name_colors") or {}
    last_online = await db_load("store", "last_online") or {}
    reports = await db_load("store", "reports") or []
    profile_pictures = await db_load("store", "profile_pictures") or {}
    fake_admins = await db_load("store", "fake_admins") or []
    brush_perms = await db_load("store", "brush_perms") or {}
    clans = await db_load("store", "clans") or {}
    groups = await db_load("store", "groups") or {}
    async for doc in db["group_messages"].find():
        group_messages[doc["_id"]] = doc.get("data", [])
    dm_last_seen = await db_load("store", "dm_last_seen") or {}
    global group_last_seen
    group_last_seen = await db_load("store", "group_last_seen") or {}
    place_bucks = await db_load("store", "place_bucks") or {}
    lifetime_pixels = await db_load("store", "lifetime_pixels") or {}
    purchases = await db_load("store", "purchases") or {}
    streaks = await db_load("store", "streaks") or {}
    global streak_progress
    raw_progress = await db_load("store", "streak_progress") or {}
    today_iso = date.today().isoformat()
    streak_progress = {k: v for k, v in raw_progress.items() if isinstance(v, dict) and v.get("date") == today_iso}
    stay_seconds = await db_load("store", "stay_seconds") or {}
    global economy_history
    economy_history = await db_load("store", "economy_history") or []
    user_ips = await db_load("store", "user_ips") or {}
    global fishing, cosmetics_data, fish_market
    fishing = await db_load("store", "fishing") or {}
    fish_market = await db_load("store", "fish_market") or {}
    cosmetics_data = await db_load("store", "cosmetics") or {}
    # logins survive a server restart (they used to live in memory only, so every restart left browsers holding dead tokens)
    _now = time.time()
    for _tok, _e in ((await db_load("store", "sessions")) or {}).items():
        try:
            _u, _born = _e[0], float(_e[1])
            if isinstance(_tok, str) and _u in accounts and _now - _born <= SESSION_TTL:
                sessions[_tok] = _u; session_born[_tok] = _born
        except Exception: pass
    global gd_levels, _gd_levels_max_seen
    gd_levels = await db_load("store", "gd_levels") or {}
    # If primary is empty, try the backup - this catches the case where a bad save
    # (e.g. an aborted transaction, a bug that wrote {} over real data) wiped it.
    if not gd_levels:
        try:
            bak_doc = await db["store"].find_one({"_id": "gd_levels_backup_latest"})
            if bak_doc and bak_doc.get("data"):
                gd_levels = bak_doc["data"]
                print(f"gd_levels: primary empty, RESTORED {len(gd_levels)} levels from backup (ts={bak_doc.get('ts')})")
                await db["store"].update_one({"_id": "gd_levels"}, {"$set": {"data": gd_levels}}, upsert=True)
        except Exception as e:
            print("gd_levels backup restore failed:", e)
    _gd_levels_max_seen = len(gd_levels)
    print(f"gd_levels loaded: {_gd_levels_max_seen} level(s)")
    if gd_levels:
        try: await snapshot_gd_levels_backup()
        except Exception as e: print("initial gd_levels backup snapshot failed:", e)
    global user_achievements, notification_log
    user_achievements = await db_load("store", "user_achievements") or {}
    notification_log = await db_load("store", "notification_log") or {}

    for i, pl in enumerate(PUBLIC_LOBBIES):
        lid = f"public_{i}"
        w, h = pl["width"], pl["height"]
        lobbies[lid] = {
            "id": lid, "name": pl["name"], "owner": "toothpaste", "public": True,
            "code": None, "whitelist_enabled": False, "whitelist": [],
            "grid": bytearray(w * h), "pixel_counts": {},
            "cooldown": pl["cooldown"], "width": w, "height": h
        }

    def _to_bytearray(data):
        if data is None:
            return None

        try:
            return bytearray(data)
        except Exception:
            return None

    async for doc in db["lobbies"].find():
        lid = doc["_id"]
        meta = doc.get("meta", {})
        def _unz(z, raw):
            if z:
                try: return zlib.decompress(bytes(z))
                except Exception: return None
            return raw
        grid_data = _unz(doc.get("gridz"), doc.get("grid"))
        events_data = _unz(doc.get("eventsz"), doc.get("events"))
        grid_ba = _to_bytearray(grid_data)
        events_ba = bytearray(events_data) if events_data else bytearray()
        pauthors = unpack_pixel_authors(_unz(doc.get("pauthorsz"), doc.get("pauthors")), int(meta.get("width", 256)) * int(meta.get("height", 256)))
        if lid.startswith("public_") and lid in lobbies:
            expected_size = lobbies[lid]["width"] * lobbies[lid]["height"]
            if "pixel_counts" in meta:
                lobbies[lid]["pixel_counts"] = meta["pixel_counts"]
            if grid_ba is not None and len(grid_ba) == expected_size:
                lobbies[lid]["grid"] = grid_ba
            lobbies[lid]["events"] = events_ba
            lobbies[lid]["pixel_authors"] = pauthors
        elif lid.startswith("public_") and lid not in lobbies:
            continue
        else:
            lw = meta.get("width", 256)
            lh = meta.get("height", 256)
            meta["grid"] = grid_ba if grid_ba is not None else bytearray(lw * lh)
            meta["events"] = events_ba
            meta["pixel_authors"] = pauthors
            if "pixel_counts" not in meta:
                meta["pixel_counts"] = {}
            if "cooldown" not in meta:
                meta["cooldown"] = DEFAULT_COOLDOWN
            lobbies[lid] = meta

    async for doc in db["dms"].find():
        dms[doc["_id"]] = doc.get("data", [])

    _seed_lobby_digests()
    print(f"Loaded: {len(accounts)} accounts, {len(lobbies)} lobbies, {len(friends_data)} friend entries")

def generate_captcha_svg(text):
    width, height = 200, 70
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">']
    parts.append(f'<rect width="{width}" height="{height}" fill="#0a1a3a"/>')
    for _ in range(6):
        x1, y1 = random.randint(0, width), random.randint(0, height)
        x2, y2 = random.randint(0, width), random.randint(0, height)
        c = f"#{random.randint(30,80):02x}{random.randint(30,80):02x}{random.randint(80,140):02x}"
        parts.append(f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{c}" stroke-width="2"/>')
    for _ in range(40):
        cx, cy = random.randint(0, width), random.randint(0, height)
        c = f"#{random.randint(40,100):02x}{random.randint(40,100):02x}{random.randint(80,160):02x}"
        parts.append(f'<circle cx="{cx}" cy="{cy}" r="{random.uniform(1,3):.1f}" fill="{c}"/>')
    spacing = width / (len(text) + 1)
    fonts = ["serif", "sans-serif", "monospace"]
    for i, ch in enumerate(text):
        x = spacing * (i + 1) + random.uniform(-5, 5)
        y = height / 2 + random.uniform(-8, 8)
        angle = random.uniform(-25, 25)
        size = random.randint(28, 38)
        font = random.choice(fonts)
        sx, sy2 = random.uniform(0.85, 1.15), random.uniform(0.85, 1.15)
        c = f"#{random.randint(180,255):02x}{random.randint(180,255):02x}{random.randint(50,150):02x}"
        parts.append(f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" font-family="{font}" fill="{c}" text-anchor="middle" dominant-baseline="central" transform="rotate({angle:.1f},{x:.1f},{y:.1f}) scale({sx:.2f},{sy2:.2f})">{ch}</text>')
    for _ in range(3):
        x0, y0 = random.randint(0, width), random.randint(0, height)
        cx1, cy1 = random.randint(0, width), random.randint(0, height)
        cx2, cy2 = random.randint(0, width), random.randint(0, height)
        x3, y3 = random.randint(0, width), random.randint(0, height)
        c = f"#{random.randint(60,120):02x}{random.randint(40,80):02x}{random.randint(80,160):02x}"
        parts.append(f'<path d="M{x0},{y0} C{cx1},{cy1} {cx2},{cy2} {x3},{y3}" stroke="{c}" stroke-width="1.5" fill="none"/>')
    parts.append('</svg>')
    return ''.join(parts)

try:
    with open("index.html", "rb") as _f:
        _INDEX_RAW = _f.read()
    _INDEX_ETAG = hashlib.md5(_INDEX_RAW).hexdigest()
    _INDEX_GZ = gzip.compress(_INDEX_RAW, compresslevel=9)
except:
    _INDEX_RAW = b""; _INDEX_GZ = b""; _INDEX_ETAG = ""
# A minified, precompressed copy made by tools/build_index.js; used only when it was built from exactly this index.html.
_MIN_RAW = _MIN_BR = _MIN_GZ = b""
try:
    with open("index.min.meta.json", "r", encoding="utf8") as _f: _meta = json.load(_f)
    if _INDEX_RAW and _meta.get("source_md5") == hashlib.md5(_INDEX_RAW).hexdigest():
        with open("index.min.html", "rb") as _f: _MIN_RAW = _f.read()
        with open("index.min.html.br", "rb") as _f: _MIN_BR = _f.read()
        with open("index.min.html.gz", "rb") as _f: _MIN_GZ = _f.read()
        if len(_MIN_RAW) != _meta.get("min_bytes") or len(_MIN_BR) != _meta.get("br_bytes") or len(_MIN_GZ) != _meta.get("gz_bytes"): raise ValueError("size mismatch")
        print(f"[index] serving the minified page: {len(_MIN_BR)//1024} KB brotli, {len(_MIN_GZ)//1024} KB gzip (source {len(_INDEX_RAW)//1024} KB)", flush=True)
    else:
        raise ValueError("built from a different index.html")
except Exception as _e:
    _MIN_RAW = _MIN_BR = _MIN_GZ = b""
    print(f"[index] minified copy not used ({type(_e).__name__}: {_e}); serving index.html as is", flush=True)
# "no-cache" (not "no-store") lets browsers keep a copy and revalidate with the ETag,
# so repeat visits cost a 304 instead of the full ~700KB page.
_INDEX_HEADERS = {
    "Cache-Control": "no-cache, must-revalidate",
    "ETag": '"' + _INDEX_ETAG + '"',
    "Vary": "Accept-Encoding",
}

async def index_handler(request):
    if _INDEX_ETAG and request.headers.get("If-None-Match", "") == '"' + _INDEX_ETAG + '"':
        return web.Response(status=304, headers=_INDEX_HEADERS)
    if not _INDEX_RAW:
        return web.FileResponse("index.html", headers=_INDEX_HEADERS)
    ae = request.headers.get("Accept-Encoding", "")
    if _MIN_BR and "br" in ae:
        return web.Response(body=_MIN_BR, content_type="text/html", charset="utf-8", headers={**_INDEX_HEADERS, "Content-Encoding": "br"})
    if "gzip" in ae:
        return web.Response(body=_MIN_GZ or _INDEX_GZ, content_type="text/html", charset="utf-8",
                            headers={**_INDEX_HEADERS, "Content-Encoding": "gzip"})
    return web.Response(body=_MIN_RAW or _INDEX_RAW, content_type="text/html", charset="utf-8", headers=_INDEX_HEADERS)

async def version_handler(request):
    return web.json_response({"etag": _INDEX_ETAG}, headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0, private", "Pragma": "no-cache", "Expires": "0"})

async def health_handler(request):

    return web.json_response({"ok": True})

async def captcha_handler(request):
    if not check_rate_limit(get_client_ip(request), "captcha", 20, 60):
        return web.json_response({"error": "Too many captcha requests - slow down."}, status=429)
    clean_captchas()
    if len(captchas) > 5000:
        return web.json_response({"error": "Busy - try again shortly."}, status=503)
    chars = string.ascii_uppercase.replace('O', '').replace('I', '').replace('L', '')
    text = ''.join(random.choices(chars, k=5))
    cid = secrets.token_hex(8)
    captchas[cid] = {"answer": text, "expires": time.time() + 300}
    svg_b64 = base64.b64encode(generate_captcha_svg(text).encode()).decode()
    return web.json_response({"id": cid, "image": f"data:image/svg+xml;base64,{svg_b64}"})

def alt_suspect(request, device_id):
    """Does this look like somebody making another account? Returns why ("device" or "ip"), or None for a first account from a normal connection.
    A device that already has an account is an alt; so is a connection with several accounts, or with several new ones in a day (a school or a family can share one, so they get a captcha, not a ban)."""
    now = time.time()
    if device_id and any(d == device_id for d in user_devices.values()): return "device"
    ip = get_client_ip(request)
    if ip:
        mine = [u for u, i in user_ips.items() if i == ip]
        if len(mine) >= 4: return "ip"
        if sum(1 for u in mine if float((accounts.get(u) or {}).get("created", 0) or 0) > now - 86400) >= 2: return "ip"
    return None

async def register_handler(request):
    data = await request.json()
    if not check_rate_limit(get_client_ip(request), "register", 5, 600):
        return web.json_response({"error": "Too many registration attempts - try again later."}, status=429)
    uname, pwd = str(data.get("username") or "").strip(), data.get("password", "")
    device_id = str(data.get("device_id") or "").strip()[:64]
    try: time_on_page = int(data.get("time_on_page", 0))
    except: time_on_page = 0
    if not uname or not pwd:
        return web.json_response({"error": "Username and password required"}, status=400)
    if len(uname) < 3 or len(uname) > 20 or not uname.isalnum() or not uname.isascii():
        return web.json_response({"error": "Username must be 3-20 letters/numbers (A-Z, 0-9)"}, status=400)
    if uname.lower() in RESERVED_USERNAMES or label_is_staffy(uname):
        return web.json_response({"error": "That username is reserved"}, status=400)
    if len(pwd) < 6:
        return web.json_response({"error": "Password must be at least 6 characters"}, status=400)
    if len(pwd) > MAX_PASSWORD_LEN:
        return web.json_response({"error": f"Password must be at most {MAX_PASSWORD_LEN} characters"}, status=400)
    if is_banned(uname) or is_ip_banned(request):
        return web.json_response({"error": "This account is banned"}, status=403)
    if time_on_page < 1500:
        return web.json_response({"error": "Please wait a moment before submitting"}, status=400)
    why = alt_suspect(request, device_id)
    if why:                                                         # looks like an alt: only then is a captcha needed
        clean_captchas()
        cid = str(data.get("captcha_id") or "")
        if not cid:
            return web.json_response({"error": "We noticed other accounts from this " + ("device" if why == "device" else "connection") + ". Please solve the captcha to make another one.", "captcha_required": True}, status=400)
        cap = captchas.pop(cid, None)
        if not cap or str(data.get("captcha_answer") or "").strip().upper() != cap["answer"]:
            return web.json_response({"error": "Wrong captcha - try the new one", "captcha_required": True}, status=400)
    if uname.lower() in {u.lower() for u in accounts}:
        return web.json_response({"error": "Username already taken"}, status=400)
    pw_hash, salt = await ahash_password(pwd)
    accounts[uname] = {"password_hash": pw_hash, "salt": salt, "algo": "pbkdf2", "created": time.time()}
    await save_account_one(uname)
    token = new_session(uname)
    await track_ip(uname, request)
    if device_id and not is_device_banned(device_id):
        track_user_device(uname, device_id); await save_user_devices()
    return web.json_response({"ok": True, "token": token, "username": uname})

async def auth_suggest_mode_handler(request):
    ip = get_client_ip(request)

    existing = any(v == ip for v in user_ips.values()) if ip else False
    return web.json_response({"mode": "login" if existing else "register"})

async def login_handler(request):
    data = await request.json()
    if not check_rate_limit(get_client_ip(request), "login", 10, 60):
        return web.json_response({"error": "Too many login attempts - try again in a minute."}, status=429)
    uname, pwd = str(data.get("username") or "").strip(), data.get("password", "")
    if not uname or not pwd or not isinstance(pwd, str):
        return web.json_response({"error": "Username and password required"}, status=400)
    if len(uname) > 32:
        return web.json_response({"error": "Invalid username or password"}, status=400)
    if not check_rate_limit(uname.lower() + "|" + get_client_ip(request), "login_user", 15, 300):
        return web.json_response({"error": "Too many login attempts for this account - try again in a few minutes."}, status=429)
    if is_banned(uname) or is_ip_banned(request):
        return web.json_response({"error": "This account is banned"}, status=403)
    found = next((u for u in accounts if u.lower() == uname.lower()), None)
    if not found:
        return web.json_response({"error": "Invalid username or password"}, status=400)
    acc = accounts[found]
    ok, rehash = await averify_password(acc, pwd)
    if not ok:
        return web.json_response({"error": "Invalid username or password"}, status=400)
    if rehash:
        pw_hash, salt = await ahash_password(pwd)
        acc["password_hash"] = pw_hash; acc["salt"] = salt; acc["algo"] = "pbkdf2"
        await save_account_one(found)
    token = new_session(found)
    await track_ip(found, request)
    return web.json_response({"ok": True, "token": token, "username": found})

async def logout_handler(request):
    tok = request.headers.get("Authorization", "")
    sessions.pop(tok, None); session_born.pop(tok, None)
    return web.json_response({"ok": True})

async def lobbies_handler(request):
    return web.json_response({"lobbies": [lobby_info(l) for l in lobbies.values() if l["public"]]})

async def my_lobbies_handler(request):
    user = get_auth_user(request)
    if not user:
        return web.json_response({"error": "Not authenticated"}, status=401)
    mine = [lobby_info(l, True) for l in lobbies.values() if l["owner"] and l["owner"].lower() == user.lower() and not l["id"].startswith("public_")]
    whitelisted = [lobby_info(l) for l in lobbies.values()
                   if not l["id"].startswith("public_") and l.get("whitelist_enabled")
                   and user in l.get("whitelist", []) and (not l["owner"] or l["owner"].lower() != user.lower())]
    return web.json_response({"lobbies": mine, "whitelisted": whitelisted})

def _lobby_readable(request, lobby):
    """Public lobbies are readable by anyone; private ones need a logged-in owner/admin/whitelisted user."""
    if lobby.get("public"): return True
    u = get_auth_user(request)
    if not u: return False
    if is_admin(u) or lobby["owner"].lower() == u.lower(): return True
    return (not lobby.get("whitelist_enabled")) or u in lobby.get("whitelist", [])

_preview_cache = {}          # lobby id -> (built at, gzipped bytes, width, height)
PREVIEW_SIDE = 256
PREVIEW_TTL = 600
def _build_preview(lobby):
    w = int(lobby.get("width", 256)); h = int(lobby.get("height", 256)); grid = lobby["grid"]
    side = PREVIEW_SIDE
    out, ow, oh = None, w, h
    if w > side and h > side:
        bg = max(range(32), key=lambda c: grid.count(c))              # the most common colour is the empty background
        tiles = []
        for ty in range(0, h - side + 1, side):
            for tx in range(0, w - side + 1, side):
                n = 0
                for y in range(ty, ty + side, 4):                      # every 4th row is plenty to find the busy parts
                    n += side - grid[y * w + tx: y * w + tx + side].count(bg)
                tiles.append((n, tx, ty))
        if tiles:
            tiles.sort(reverse=True)
            _, tx, ty = random.choice(tiles[:3])
            out = b"".join(bytes(grid[(ty + y) * w + tx: (ty + y) * w + tx + side]) for y in range(side)); ow = oh = side
    if out is None: out = bytes(grid)
    return gzip.compress(out, 6), ow, oh

async def lobby_preview_handler(request):
    """Lightweight grid snapshot for the homepage's background canvas. Returns
    gzipped raw grid bytes (one palette index per pixel) for one of the public
    lobbies. Browser decompresses via Content-Encoding header. Headers carry
    the width/height. No auth required - public info already exposed via join."""
    if not check_rate_limit(get_client_ip(request), "lobby_preview", 30, 60):
        return web.Response(status=429, text="Slow down")
    lid = request.query.get("id", "public_2")
    lobby = lobbies.get(lid)
    if not lobby or not _lobby_readable(request, lobby):
        return web.Response(status=404, text="Lobby not found")
    if lite_mode:
        return web.Response(status=503, text="Menu background is off to save bandwidth", headers={"Cache-Control": "public, max-age=600"})
    if lobby.get("public"):
        # The menu background only ever shows a small zoomed-in window, so send a 256x256 crop of a busy part of the canvas (compressed, built at most
        # once every 10 minutes) instead of the whole canvas: a 2048x2048 lobby is 4 MB raw.
        now = time.time()
        ent = _preview_cache.get(lid)
        if not ent or now - ent[0] > PREVIEW_TTL:
            gz, ow, oh = await asyncio.get_event_loop().run_in_executor(None, _build_preview, lobby)
            ent = _preview_cache[lid] = (now, gz, ow, oh)
        return web.Response(body=ent[1], headers={"Content-Type": "application/octet-stream", "Content-Encoding": "gzip",
                                                  "X-Width": str(ent[2]), "X-Height": str(ent[3]), "Cache-Control": "public, max-age=300"})
    grid_bytes = bytes(lobby["grid"])
    return web.Response(
        body=grid_bytes,
        headers={
            "Content-Type": "application/octet-stream",
            "X-Width": str(lobby.get("width", 256)),
            "X-Height": str(lobby.get("height", 256)),
            "Cache-Control": "private, no-store",
        }
    )

async def lobby_timelapse_handler(request):
    """Return the raw event log for a lobby (for the last 24h). The client reconstructs the
    start state by reverse-applying events from the current grid, then plays them forward."""
    if not check_rate_limit(rate_limit_identity(request), "lobby_timelapse", 10, 60):
        return web.json_response({"error": "Slow down"}, status=429)
    lid = request.query.get("id", "")
    lobby = lobbies.get(lid)
    if not lobby or not _lobby_readable(request, lobby):
        return web.json_response({"error": "Not found"}, status=404)
    log = lobby.get("events", b"") or b""
    oldest = get_oldest_event_time(lobby)
    now = int(time.time())
    has_full_24h = oldest is not None and (now - oldest) >= TIMELAPSE_WINDOW_SEC - 60                    
    return web.Response(
        body=bytes(log),
        headers={
            "Content-Type": "application/octet-stream",
            "X-Width": str(lobby.get("width", 256)),
            "X-Height": str(lobby.get("height", 256)),
            "X-Now": str(now),
            "X-Oldest": str(oldest) if oldest is not None else "",
            "X-Full-24h": "1" if has_full_24h else "0",
            "X-Event-Count": str(len(log) // EVENT_SIZE),
        }
    )

async def lobby_detail_handler(request):
    user = get_auth_user(request)
    if not user:
        return web.json_response({"error": "Not authenticated"}, status=401)
    lid = request.query.get("id", "")
    lobby = lobbies.get(lid)
    if not lobby:
        return web.json_response({"error": "Not found"}, status=404)
    if lobby["owner"].lower() != user.lower() and not is_admin(user):
        return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"lobby": lobby_info(lobby, True)})

async def create_lobby_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user:
        return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "lobby_create", 3, 60):
        return web.json_response({"error": "Slow down - max 3 lobby creates per minute."}, status=429)
    name = str(data.get("name") or "").strip()[:30]
    is_public = bool(data.get("public", False))
    wl = bool(data.get("whitelist_enabled", False))
    try: cooldown = max(0, min(MAX_COOLDOWN, float(data.get("cooldown", DEFAULT_COOLDOWN))))
    except: cooldown = DEFAULT_COOLDOWN
    try: lw = int(data.get("width", 256))
    except: lw = 256
    try: lh = int(data.get("height", 256))
    except: lh = 256
    if (lw, lh) not in VALID_SIZES:
        lw, lh = 256, 256
    if not name:
        return web.json_response({"error": "Lobby name required"}, status=400)
    if user_lobby_count(user) >= MAX_LOBBIES_PER_USER:
        return web.json_response({"error": f"Max {MAX_LOBBIES_PER_USER} lobbies"}, status=400)
                                                                                
    cost = LOBBY_PRICES.get((lw, lh), 0)
    if cost > 0:
        if not spend_pb(user, cost):
            return web.json_response({"error": f"Need {cost} PlaceBux for a {lw}x{lh} lobby (you have {get_pb(user)})"}, status=400)
        await save_place_bucks()
        await push_pb_update(user)
    lid = secrets.token_hex(6)
    code = secrets.token_hex(4).upper() if not is_public else None
    lobbies[lid] = {
        "id": lid, "name": name, "owner": user, "public": is_public,
        "code": code, "whitelist_enabled": wl,
        "whitelist": [user] if wl else [],
        "grid": bytearray(lw * lh), "pixel_counts": {},
        "cooldown": cooldown, "drag_click": bool(data.get("drag_click", False)), "last_activity": time.time(),
        "width": lw, "height": lh
    }
    await save_lobby(lid)
    try: await unlock_achievement(user, "first_lobby")
    except Exception: pass
    return web.json_response({"ok": True, "lobby": lobby_info(lobbies[lid], True)})

async def delete_lobby_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user:
        return web.json_response({"error": "Not authenticated"}, status=401)
    lid = data.get("lobby_id", "")
    lobby = lobbies.get(lid)
    if not lobby or lid.startswith("public_"):
        return web.json_response({"error": "Not found"}, status=404)
    if lobby["owner"].lower() != user.lower():
        return web.json_response({"error": "Not yours"}, status=403)
    for ws, info in list(clients.items()):
        if info and info.get("lobby_id") == lid:
            try: await ws.send_json({"type": "kicked", "text": "Lobby deleted"}); await ws.close()
            except: pass
    del lobbies[lid]
    await delete_lobby_db(lid)
    return web.json_response({"ok": True})

async def update_lobby_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user:
        return web.json_response({"error": "Not authenticated"}, status=401)
    lid = data.get("lobby_id", "")
    lobby = lobbies.get(lid)
    if not lobby:
        return web.json_response({"error": "Not found"}, status=404)
    if lobby["owner"].lower() != user.lower() and not is_admin(user):
        return web.json_response({"error": "Not yours"}, status=403)
                                                            
    if lid.startswith("public_"):
        if "lobby_unban" in data:
            n = str(data.get("lobby_unban") or "").strip()[:20]
            if n:
                lb = lobby.get("lobby_bans", [])
                lobby["lobby_bans"] = [b for b in lb if b.lower() != n.lower()]
                await save_lobby(lid)
        info = lobby_info(lobby, True)
        info["lobby_bans"] = lobby.get("lobby_bans", [])
        return web.json_response({"ok": True, "lobby": info})
    wl_add = None
    if "add_whitelist" in data:
        n = str(data.get("add_whitelist") or "").strip()[:20]
        if n:
            wl_add = next((u for u in accounts if u.lower() == n.lower()), None)
            if wl_add is None: return web.json_response({"error": f"No player named {n}"}, status=404)
    if "public" in data:
        lobby["public"] = bool(data["public"])
        if lobby["public"]:
            lobby["code"] = None
        elif not lobby["code"]:
            lobby["code"] = secrets.token_hex(4).upper()
    if "whitelist_enabled" in data:
        lobby["whitelist_enabled"] = bool(data["whitelist_enabled"])
        if lobby["whitelist_enabled"] and user not in lobby["whitelist"]: lobby["whitelist"].append(user)
    if wl_add and lobby["whitelist_enabled"]:
        if not any(x.lower() == wl_add.lower() for x in lobby["whitelist"]) and len(lobby["whitelist"]) < 200: lobby["whitelist"].append(wl_add)
    if "remove_whitelist" in data and lobby["whitelist_enabled"]:
        n = str(data.get("remove_whitelist") or "").strip()[:20]
        for x in [x for x in lobby["whitelist"] if x.lower() == n.lower()]:
            if x.lower() != user.lower(): lobby["whitelist"].remove(x)
    if "lobby_unban" in data:
        n = str(data.get("lobby_unban") or "").strip()[:20]
        if n:
            lb = lobby.get("lobby_bans", [])
            lobby["lobby_bans"] = [b for b in lb if b.lower() != n.lower()]
    if "drag_click" in data:
        new_drag = bool(data["drag_click"])
        if new_drag != bool(lobby.get("drag_click", False)):
            lobby["drag_click"] = new_drag
            try: await broadcast_to_lobby(lid, {"type": "lobby_drag", "drag_click": new_drag})
            except Exception: pass
    if "name" in data: lobby["name"] = str(data.get("name") or "").strip()[:30] or lobby["name"]
    await save_lobby(lid)
    await enforce_lobby_access(lid, lobby)
    info = lobby_info(lobby, True)
    info["lobby_bans"] = lobby.get("lobby_bans", [])
    return web.json_response({"ok": True, "lobby": info})

async def join_lobby_by_code_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user:
        return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "join_code", 10, 60) or not check_rate_limit(get_client_ip(request), "join_code_ip", 30, 60):
        return web.json_response({"error": "Too many attempts - wait a minute."}, status=429)
    code = str(data.get("code") or "").strip().upper()
    for lobby in lobbies.values():
        if lobby.get("code") and lobby["code"] == code:
            if lobby["whitelist_enabled"] and user not in lobby["whitelist"]:
                return web.json_response({"error": "Not whitelisted"}, status=403)
            return web.json_response({"ok": True, "lobby": lobby_info(lobby)})
    return web.json_response({"error": "Invalid code"}, status=404)

_user_pixel_totals_cache = {"data": {}, "ts": 0.0}
def compute_user_pixel_totals():
    """Sum pixel_counts across every current lobby, keyed by lowercase name. 30s cache."""
    now = time.time()
    if now - _user_pixel_totals_cache["ts"] < 30 and _user_pixel_totals_cache["data"]:
        return _user_pixel_totals_cache["data"]
    totals = {}
    for lobby in lobbies.values():
        pc = lobby.get("pixel_counts") or {}
        for uname, cnt in pc.items():
            if not isinstance(cnt, (int, float)) or cnt <= 0: continue
            ulow = uname.lower()
            totals[ulow] = totals.get(ulow, 0) + int(cnt)
    _user_pixel_totals_cache["data"] = totals
    _user_pixel_totals_cache["ts"] = now
    return totals

def get_user_pixels(name):
    return int(compute_user_pixel_totals().get(name.lower(), 0))

def get_user_level(name):
    return get_user_pixels(name) // 1000

async def leaderboard_handler(request):
    lid = request.query.get("lobby_id", "")
    lobby = lobbies.get(lid)
    if not lobby or not _lobby_readable(request, lobby):
        return web.json_response({"error": "Not found"}, status=404)
    pc = lobby.get("pixel_counts", {})
    top = sorted(pc.items(), key=lambda x: x[1], reverse=True)[:50]
    return web.json_response({
        "leaderboard": [{"name": n, "pixels": c, "level": get_user_level(n), "online": is_online(n)} for n, c in top],
        "original_owner": lobby.get("original_owner"),
    })

async def friends_list_handler(request):
    user = get_auth_user(request)
    if not user:
        return web.json_response({"error": "Not authenticated"}, status=401)
    fd = get_friend_data(user)
    def friend_entry(f):
        online = is_online(f)
        p = presence.get(f.lower()) or {}
        return {
            "name": f,
            "online": online,
            "afk": bool(p.get("afk")) if online else False,
            "afk_since": p.get("since") if online and p.get("afk") else None,
            "activity": p.get("activity", "") if online and not p.get("afk") else "",
            "last_online": last_online.get(f.lower()),
            "level": get_user_level(f),
        }
    return web.json_response({"friends": [friend_entry(f) for f in fd["friends"]], "incoming": fd["incoming"], "outgoing": fd["outgoing"]})

async def friend_add_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "friend_add", 10, 60):
        return web.json_response({"error": "Too many friend requests - try again in a minute."}, status=429)
    target = str(data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    found = next((u for u in accounts if u.lower() == target.lower()), None)
    if not found: return web.json_response({"error": "User not found"}, status=404)
    if found.lower() == user.lower(): return web.json_response({"error": "Can't add yourself"}, status=400)
    fd, td = get_friend_data(user), get_friend_data(found)
    if found in fd["friends"]: return web.json_response({"error": "Already friends"}, status=400)
    if found in fd["outgoing"]: return web.json_response({"error": "Already sent"}, status=400)
    if user in td["outgoing"]:
        td["outgoing"].remove(user)
        if user in fd["incoming"]: fd["incoming"].remove(user)
        fd["friends"].append(found); td["friends"].append(user)
        await save_friends()
        await push_notification(found, {"type": "friend_accepted", "username": user, "text": f"{user} accepted your friend request"})
        return web.json_response({"ok": True, "accepted": True})
    fd["outgoing"].append(found); td["incoming"].append(user)
    await save_friends()
    await push_notification(found, {"type": "friend_request", "username": user, "text": f"{user} sent you a friend request"})
    return web.json_response({"ok": True, "sent": True})

async def friend_accept_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    target = str(data.get("username") or "").strip()
    fd = get_friend_data(user)
    if target not in fd["incoming"]: return web.json_response({"error": "No request"}, status=400)
    td = get_friend_data(target)
    fd["incoming"].remove(target)
    if user in td["outgoing"]: td["outgoing"].remove(user)
    fd["friends"].append(target); td["friends"].append(user)
    await save_friends()
    await push_notification(target, {"type": "friend_accepted", "username": user, "text": f"You are now friends with {user}"})
    return web.json_response({"ok": True})

async def friend_decline_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    target = str(data.get("username") or "").strip()[:32]
    fd = get_friend_data(user)
    td = friends_data.get(target)  # never create entries for names that are not accounts
    if target in fd["incoming"]: fd["incoming"].remove(target)
    if td is not None and user in td["outgoing"]: td["outgoing"].remove(user)
    await save_friends()
    try:
        await check_friend_achievements(user)
        if target in accounts: await check_friend_achievements(target)
    except Exception: pass
    return web.json_response({"ok": True})

async def friend_remove_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    target = str(data.get("username") or "").strip()[:32]
    fd = get_friend_data(user)
    td = friends_data.get(target)
    if target in fd["friends"]: fd["friends"].remove(target)
    if td is not None and user in td["friends"]: td["friends"].remove(user)
    await save_friends()
    return web.json_response({"ok": True})

async def dm_history_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "dm_history", 120, 60):
        return web.json_response({"error": "Slow down"}, status=429)
    target = request.query.get("with", "")[:32]
    msgs = dms.get(dm_key(user, target), [])[-MAX_DM_HISTORY:]
    peer_last_seen = 0; my_last_seen = 0; peer_viewing = False
    canon = next((u for u in accounts if u.lower() == target.lower()), None) if target else None
    if canon:
        # Opening the history is NOT "seen": the page reports that itself (dm_seen) only while the tab is visible and the person is active.
        my_last_seen = dm_last_seen.get(user.lower(), {}).get(canon.lower(), 0)
        peer_last_seen = dm_last_seen.get(canon.lower(), {}).get(user.lower(), 0)
        peer_viewing = _user_viewing(canon, "dm", user.lower())
    return web.json_response({"messages": msgs, "peer_last_seen": peer_last_seen, "my_last_seen": my_last_seen, "peer_viewing": peer_viewing, "now": time.time()})

async def dm_unread_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    return web.json_response({"senders": get_unread_dm_summary(user)})

async def upload_image_handler(request):
    """Browser-CORS-safe image upload proxy. Forwards the file to catbox.moe and returns the URL.
    The image bytes pass through this server in transit but are NOT stored anywhere - neither on
    disk nor in MongoDB. Only the resulting catbox URL is later persisted in DM/group history."""
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if is_banned(user) or is_ip_banned(request):
        return web.json_response({"error": "Forbidden"}, status=403)
    if not check_rate_limit(user, "upload_image", 10, 60):
        return web.json_response({"error": "Upload rate limit - max 10 images per minute."}, status=429)
    if not check_rate_limit(get_client_ip(request), "upload_image_ip", 20, 60):
        return web.json_response({"error": "Upload rate limit - too many uploads from your IP."}, status=429)
    try:
        reader = await request.multipart()
    except Exception:
        return web.json_response({"error": "Invalid multipart"}, status=400)
    field = await reader.next()
    if field is None or field.name != "file":
        return web.json_response({"error": "Missing file field"}, status=400)
                                                                                          
    MAX = 2 * 1024 * 1024
    chunks = []
    total = 0
    while True:
        chunk = await field.read_chunk(64 * 1024)
        if not chunk: break
        total += len(chunk)
        if total > MAX:
            return web.json_response({"error": "File too large (max 2 MB)"}, status=413)
        chunks.append(chunk)
    data = b"".join(chunks)
    if not data:
        return web.json_response({"error": "Empty file"}, status=400)
    ext = None
    if data[:8] == b"\x89PNG\r\n\x1a\n": ext = "png"
    elif data[:3] == b"\xff\xd8\xff": ext = "jpg"
    elif data[:6] in (b"GIF87a", b"GIF89a"): ext = "gif"
    elif data[:4] == b"RIFF" and data[8:12] == b"WEBP": ext = "webp"
    if not ext:
        return web.json_response({"error": "Only PNG, JPEG, GIF or WebP images are allowed"}, status=400)
    filename = "upload." + ext
                                                                                 
    try:
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            form = aiohttp.FormData()
            form.add_field("reqtype", "fileupload")
            form.add_field("fileToUpload", data, filename=filename, content_type="application/octet-stream")
            async with session.post("https://catbox.moe/user/api.php", data=form) as resp:
                if resp.status != 200:
                    return web.json_response({"error": f"catbox returned {resp.status}"}, status=502)
                url = (await resp.text()).strip()
                if not url.startswith("https://files.catbox.moe/"):
                    return web.json_response({"error": "unexpected upload response: " + url[:100]}, status=502)
                return web.json_response({"url": url})
    except Exception as e:
        return web.json_response({"error": "upload failed"}, status=502)

async def dm_send_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    target = str(data.get("to") or "").strip()
    text = str(data.get("text") or "").strip()[:200]
    image_url = (data.get("image_url") or "").strip()[:500]
    if image_url and not is_safe_image_url(image_url): image_url = ""
    if not target or (not text and not image_url): return web.json_response({"error": "Missing fields"}, status=400)
    if not check_rate_limit(user, "dm", 5, 5):
        return web.json_response({"error": "Rate limited - max 5 DMs per 5 seconds."}, status=429)
    if image_url and not check_rate_limit(user, "dm_image", 5, 60):
        return web.json_response({"error": "Image rate limit - max 5 images per minute."}, status=429)
    fd = get_friend_data(user)
    if target not in fd["friends"]: return web.json_response({"error": "Not friends"}, status=403)
    key = dm_key(user, target)
    msg = {"from": user, "time": time.time()}
    if text: msg["text"] = text
    if image_url: msg["image_url"] = image_url
    dms.setdefault(key, []).append(msg)
    if len(dms[key]) > MAX_DM_HISTORY: dms[key] = dms[key][-MAX_DM_HISTORY:]
    await save_dm(key)
    payload = {"type": "dm", "from": user, "time": msg["time"]}
    if text: payload["text"] = text
    if image_url: payload["image_url"] = image_url
    await notify_social(target, payload)
    # Persist to notification log with a compact preview
    log_payload = {"type": "dm", "from": user, "text": (text[:80] if text else "[image]")}
    push_to_notification_log(target, log_payload)
    await save_notifications()
    try: await unlock_achievement(user, "first_dm")
    except Exception: pass
    return web.json_response({"ok": True})

async def admin_accounts_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    safe = {k: {kk: vv for kk, vv in (v or {}).items() if kk not in ("password_hash", "salt")} for k, v in accounts.items()}
    return web.json_response({"accounts": safe})

async def admin_friends_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"friends": friends_data})

async def admin_lobbies_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    skip = {"grid", "events", "pixel_authors"}
    out = {}
    for lid, l in lobbies.items():
        entry = {k: v for k, v in l.items() if k not in skip}
        entry["grid_bytes"] = len(l.get("grid", b""))
        entry["events_bytes"] = len(l.get("events", b""))
        entry["pixel_authors_count"] = len(l.get("pixel_authors", {}) or {})
        out[lid] = entry
    return web.json_response({"lobbies": out})

async def admin_bans_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"bans": bans})

async def admin_ips_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"ips": user_ips})

async def admin_vips_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"vips": vips})

async def admin_ban_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    if is_admin(target): return web.json_response({"error": "Cannot ban admin"}, status=400)
    if not is_banned(target):
        bans.append(target)
        await save_bans()
    for tok in [t for t, u in sessions.items() if u.lower() == target.lower()]:
        del sessions[tok]
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == target.lower():
            try: await ws.send_json({"type": "kicked", "text": "You have been banned"}); await ws.close()
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == target.lower():
            try: await ws.close()
            except: pass
    return web.json_response({"ok": True, "message": f"Banned {target}"})

async def admin_unban_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    bans[:] = [b for b in bans if b.lower() != target.lower()]
    await save_bans()
    return web.json_response({"ok": True, "message": f"Unbanned {target}"})

async def admin_mod_add_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = (data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    found = next((u for u in accounts if u.lower() == target.lower()), None)
    if not found: return web.json_response({"error": "User not found"}, status=404)
    if is_admin(found): return web.json_response({"error": "Cannot promote the owner"}, status=400)
    if found.lower() not in moderators:
        moderators.append(found.lower())
        await save_moderators()
    try: await notify_social(found, {"type": "mod_status", "is_moderator": True})
    except: pass
    return web.json_response({"ok": True, "message": f"Granted MOD to {found}"})

async def admin_mod_remove_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = (data.get("username") or "").strip().lower()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    moderators[:] = [m for m in moderators if m != target]
    await save_moderators()
    try: await notify_social(target, {"type": "mod_status", "is_moderator": False})
    except: pass
    return web.json_response({"ok": True, "message": f"Revoked MOD from {target}"})

async def admin_mod_list_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"moderators": moderators})

async def admin_mod_ban_log_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"log": mod_ban_log[-100:]})

async def _mod_school_ban_action(moderator_user, target):
    """Soft ban: account banned + push a school_ban event to every live socket of the target so
    their client sets a localStorage flag and redirects. IP and device are NOT touched so other
    people on the same WiFi / Chromebook are unaffected. Also invalidates the user's session
    tokens so refreshing the page can't bypass — any future API call with an old token gets
    rejected, which forces a fresh login (which is also blocked since the username is banned)."""
    found = next((u for u in accounts if u.lower() == target.lower()), None)
    if not found: return None, "User not found"
    if is_admin(found): return None, "Cannot ban the owner"
    if is_moderator(found) and not is_admin(moderator_user): return None, "Cannot ban another moderator"
    if not is_banned(found):
        bans.append(found)
        await save_bans()
    tlow = found.lower()
    for tok in [t for t, u in sessions.items() if u.lower() == tlow]:
        sessions.pop(tok, None)
    payload = {"type": "client_school_ban", "by": moderator_user, "url": "https://www.pornhub.com"}
    booted = 0
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == tlow:
            try: await ws.send_json(payload); await ws.close(); booted += 1
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == tlow:
            try: await ws.send_json(payload); await ws.close(); booted += 1
            except: pass
    entry = {"ts": int(time.time()), "moderator": moderator_user, "target": found, "type": "school_ban", "booted": booted}
    mod_ban_log.append(entry)
    if len(mod_ban_log) > MOD_BAN_LOG_MAX: del mod_ban_log[:len(mod_ban_log) - MOD_BAN_LOG_MAX]
    await save_mod_ban_log()
    return entry, None

async def _mod_regular_ban_action(moderator_user, target):
    """Hard ban: account banned + IP banned + device banned + push client_redirect to Google."""
    found = next((u for u in accounts if u.lower() == target.lower()), None)
    if not found: return None, "User not found"
    if is_admin(found): return None, "Cannot ban the owner"
    if is_moderator(found) and not is_admin(moderator_user): return None, "Cannot ban another moderator"
    if not is_banned(found):
        bans.append(found)
        await save_bans()
    ip = user_ips.get(found)
    if ip and ip not in ip_bans:
        ip_bans.append(ip)
        await save_ip_bans()
    did = user_devices.get(found.lower())
    if did and did not in device_bans:
        device_bans.append(did)
        await save_device_bans()
    tlow = found.lower()
    for tok in [t for t, u in sessions.items() if u.lower() == tlow]:
        sessions.pop(tok, None)
    payload = {"type": "client_redirect", "url": "https://www.pornhub.com"}
    booted = 0
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == tlow:
            try: await ws.send_json(payload); await ws.close(); booted += 1
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == tlow:
            try: await ws.send_json(payload); await ws.close(); booted += 1
            except: pass
    entry = {"ts": int(time.time()), "moderator": moderator_user, "target": found, "type": "regular_ban", "ip": ip, "device_id": did, "booted": booted}
    mod_ban_log.append(entry)
    if len(mod_ban_log) > MOD_BAN_LOG_MAX: del mod_ban_log[:len(mod_ban_log) - MOD_BAN_LOG_MAX]
    await save_mod_ban_log()
    return entry, None

async def _mod_unban_action(moderator_user, target):
    """Reverses both school and regular bans: removes from bans, ip_bans, device_bans
    (using their last-known IP / device id). Idempotent — fine to call on a user that
    isn't banned, returns the entry showing what (if anything) was undone."""
    found = next((u for u in accounts if u.lower() == target.lower()), None)
    if not found: return None, "User not found"
    if is_admin(found): return None, "Cannot unban the owner (not banned anyway)"
    removed_account = False
    removed_ip = None
    removed_device = None
    if found in bans:
        bans.remove(found)
        removed_account = True
        await save_bans()
    ip = user_ips.get(found)
    if ip and ip in ip_bans:
        ip_bans.remove(ip)
        removed_ip = ip
        await save_ip_bans()
    did = user_devices.get(found.lower())
    if did and did in device_bans:
        device_bans.remove(did)
        removed_device = did
        await save_device_bans()
    entry = {"ts": int(time.time()), "moderator": moderator_user, "target": found, "type": "unban",
             "removed_account": removed_account, "removed_ip": removed_ip, "removed_device": removed_device}
    mod_ban_log.append(entry)
    if len(mod_ban_log) > MOD_BAN_LOG_MAX: del mod_ban_log[:len(mod_ban_log) - MOD_BAN_LOG_MAX]
    await save_mod_ban_log()
    return entry, None

async def mod_unban_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not (is_admin(user) or is_moderator(user)):
        return web.json_response({"error": "Forbidden"}, status=403)
    target = (data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    entry, err = await _mod_unban_action(user, target)
    if err: return web.json_response({"error": err}, status=400)
    parts = []
    if entry["removed_account"]: parts.append("account")
    if entry["removed_ip"]: parts.append(f"IP {entry['removed_ip']}")
    if entry["removed_device"]: parts.append("device")
    summary = ", ".join(parts) if parts else "nothing (wasn't banned)"
    return web.json_response({"ok": True, "message": f"Unbanned {entry['target']}: removed {summary}", "entry": entry})

async def mod_school_ban_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not (is_admin(user) or is_moderator(user)):
        return web.json_response({"error": "Forbidden"}, status=403)
    target = (data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    entry, err = await _mod_school_ban_action(user, target)
    if err: return web.json_response({"error": err}, status=400)
    return web.json_response({"ok": True, "message": f"School-banned {entry['target']} (booted {entry['booted']} sockets)", "entry": entry})

async def mod_regular_ban_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not (is_admin(user) or is_moderator(user)):
        return web.json_response({"error": "Forbidden"}, status=403)
    target = (data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    entry, err = await _mod_regular_ban_action(user, target)
    if err: return web.json_response({"error": err}, status=400)
    return web.json_response({"ok": True, "message": f"Regular-banned {entry['target']} (IP+device+account, booted {entry['booted']} sockets)", "entry": entry})

async def admin_device_ban_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target_user = (data.get("username") or "").strip()
    explicit_device = (data.get("device_id") or "").strip()
    device_id = None
    if explicit_device:
        device_id = explicit_device[:64]
    elif target_user:
        device_id = user_devices.get(target_user.lower())
        if not device_id:
            return web.json_response({"error": f"No device recorded for {target_user} - they need to log in once after the feature shipped"}, status=404)
    else:
        return web.json_response({"error": "Username or device_id required"}, status=400)
    if device_id not in device_bans:
        device_bans.append(device_id)
        await save_device_bans()
    booted = 0
    for ws, info in list(clients.items()):
        if info and info.get("device_id") == device_id:
            try: await ws.send_json({"type": "kicked", "text": "This device is banned"}); await ws.close(); booted += 1
            except: pass
    return web.json_response({"ok": True, "device_id": device_id, "booted": booted, "message": f"Device banned ({device_id[:8]}...). Booted {booted} live connection(s)."})

async def admin_device_unban_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target_user = (data.get("username") or "").strip()
    explicit_device = (data.get("device_id") or "").strip()
    device_id = explicit_device or (user_devices.get(target_user.lower()) if target_user else None)
    if not device_id:
        return web.json_response({"error": "Username or device_id required"}, status=400)
    device_bans[:] = [d for d in device_bans if d != device_id]
    await save_device_bans()
    return web.json_response({"ok": True, "message": f"Device unbanned ({device_id[:8]}...)"})

async def admin_device_bans_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    rev = {}
    for ulow, did in user_devices.items():
        rev.setdefault(did, []).append(ulow)
    entries = [{"device_id": d, "users": rev.get(d, [])} for d in device_bans]
    return web.json_response({"device_bans": entries})

async def admin_ipban_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    ip = user_ips.get(target)
    if not ip: return web.json_response({"error": f"No IP found for {target}"}, status=404)
    if ip not in ip_bans:
        ip_bans.append(ip)
        await save_ip_bans()
                                                            
    if not is_banned(target):
        bans.append(target)
        await save_bans()
    for ws, info in list(clients.items()):
        if info and info.get("ip") == ip:
            try: await ws.send_json({"type": "kicked", "text": "You have been IP banned"}); await ws.close()
            except: pass
    for ws in list(social_clients.keys()):
        if social_ips.get(ws) == ip:
            try: await ws.close()
            except: pass
    return web.json_response({"ok": True, "message": f"IP banned {target} ({ip})"})

async def admin_ip_unban_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    ip = str(data.get("ip") or "").strip()
    if not ip: return web.json_response({"error": "IP required"}, status=400)
    ip_bans[:] = [b for b in ip_bans if b != ip]
    await save_ip_bans()
    return web.json_response({"ok": True, "message": f"IP unbanned {ip}"})

async def admin_session_for_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    found = next((u for u in accounts if u.lower() == target.lower()), None)
    if not found: return web.json_response({"error": "Account not found"}, status=404)
    token = new_session(found)
    return web.json_response({"ok": True, "token": token, "username": found})

async def admin_kick_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    kicked = False
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == target.lower():
            try: await ws.send_json({"type": "kicked", "text": "Kicked by admin"}); await ws.close()
            except: pass
            kicked = True
    return web.json_response({"ok": True} if kicked else {"error": "Not online"}, status=200 if kicked else 404)

async def admin_alert_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    text = str(data.get("text") or "").strip()[:500]
    if not target or not text:
        return web.json_response({"error": "Username and message required"}, status=400)
    delivered = 0
    tlow = target.lower()
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == tlow:
            try: await ws.send_json({"type": "client_alert", "text": text}); delivered += 1
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == tlow:
            try: await ws.send_json({"type": "client_alert", "text": text}); delivered += 1
            except: pass
    return web.json_response({"ok": True, "message": f"Alert delivered to {delivered} connection(s) for {target}"} if delivered else {"error": f"{target} is not online"})

async def admin_clear_economy_history_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    global economy_history
    n = len(economy_history)
    economy_history.clear()
    await save_economy_history()
    economy_history.append({"ts": int(time.time()), "total": _total_economy_pb()})
    await save_economy_history()
    return web.json_response({"ok": True, "cleared": n})

async def admin_richest_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    rows = []
    for uname in accounts.keys():
        if is_admin(uname): continue
        ulow = uname.lower()
        bal = int(place_bucks.get(ulow, 0))
        rows.append({"username": uname, "balance": bal, "online": is_online(uname)})
    rows.sort(key=lambda r: r["balance"], reverse=True)
    total = sum(r["balance"] for r in rows)
    return web.json_response({"ok": True, "total": total, "count": len(rows), "rows": rows[:50]})

ADMIN_PB_GRANT_MAX_PER_CALL = 1_000_000
ADMIN_REPLACE_COLOR_MAX_PIXELS = 250_000

async def admin_replace_color_handler(request):
    """Admin tool: within a rectangle on a given lobby's canvas, swap every pixel
    whose color is `from_color` to `to_color`. Broadcasts the resulting pixel
    updates so all connected clients repaint, marks the lobby dirty for persistence."""
    data = await request.json()
    admin_user = get_auth_user(request)
    if not is_admin(admin_user): return web.json_response({"error": "Forbidden"}, status=403)
    lobby_id = (data.get("lobby_id") or "").strip()
    lobby = lobbies.get(lobby_id)
    if not lobby: return web.json_response({"error": "Lobby not found"}, status=404)
    try:
        x1 = int(data.get("x1", 0)); y1 = int(data.get("y1", 0))
        x2 = int(data.get("x2", 0)); y2 = int(data.get("y2", 0))
        from_color = int(data.get("from_color", -1))
        to_color = int(data.get("to_color", -1))
    except: return web.json_response({"error": "Invalid coordinates or color"}, status=400)
    if not (0 <= from_color < PALETTE_SIZE and 0 <= to_color < PALETTE_SIZE):
        return web.json_response({"error": "Color out of palette range"}, status=400)
    if from_color == to_color:
        return web.json_response({"error": "From and to color are the same"}, status=400)
    w, h = lobby.get("width", 256), lobby.get("height", 256)
    xa, xb = max(0, min(x1, x2)), min(w - 1, max(x1, x2))
    ya, yb = max(0, min(y1, y2)), min(h - 1, max(y1, y2))
    if xa > xb or ya > yb:
        return web.json_response({"error": "Selection is outside the canvas"}, status=400)
    area = (xb - xa + 1) * (yb - ya + 1)
    if area > ADMIN_REPLACE_COLOR_MAX_PIXELS:
        return web.json_response({"error": f"Selection too large ({area} px) - cap is {ADMIN_REPLACE_COLOR_MAX_PIXELS}"}, status=400)
    grid = lobby["grid"]
    changes = []
    for y in range(ya, yb + 1):
        row_base = y * w
        for x in range(xa, xb + 1):
            i = row_base + x
            if grid[i] == from_color:
                grid[i] = to_color
                changes.append((x, y))
                set_pixel_author(lobby, x, y, admin_user)
    if changes:
        lobby["last_activity"] = time.time()
        mark_lobby_dirty(lobby_id)
        for (x, y) in changes:
            queue_pixel(lobby_id, x, y, to_color)
    return web.json_response({"ok": True, "changed": len(changes), "area": area, "from": from_color, "to": to_color})

async def admin_pb_grant_handler(request):
    data = await request.json()
    admin_user = get_auth_user(request)
    if not is_admin(admin_user): return web.json_response({"error": "Forbidden"}, status=403)
    target = (data.get("username") or "").strip()
    try: amount = int(data.get("amount", 0))
    except: return web.json_response({"error": "Invalid amount"}, status=400)
    if abs(amount) > ADMIN_PB_GRANT_MAX_PER_CALL:
        return web.json_response({"error": f"Per-call cap is {ADMIN_PB_GRANT_MAX_PER_CALL} $ (use multiple calls for more)"}, status=400)
    if not target: return web.json_response({"error": "Username required"}, status=400)
    found = next((u for u in accounts if u.lower() == target.lower()), None)
    if not found: return web.json_response({"error": "User not found"}, status=404)
    ulow = found.lower()
    before = int(place_bucks.get(ulow, 0))
    if amount > 0:
        credit_pb(found, amount)
    elif amount < 0:
        place_bucks[ulow] = max(0, before + amount)
    after = int(place_bucks.get(ulow, 0))
    await save_place_bucks()
    await push_pb_update(found)
    print(f"[admin_grant] {admin_user} {'+' if amount >= 0 else ''}{amount} -> {found} (was {before}, now {after})")
    return web.json_response({"ok": True, "username": found, "balance": get_pb(found), "delta": after - before})

async def admin_relay_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    text = str(data.get("text") or "").strip()[:200]
    if not target or not text:
        return web.json_response({"error": "Username and text required"}, status=400)
    tlow = target.lower()
    lobby_id = None
    real_name = target
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == tlow:
            lobby_id = info.get("lobby_id"); real_name = info.get("username") or target; break
    if not lobby_id: return web.json_response({"error": f"{target} is not in a lobby"}, status=404)
    lobby = lobbies.get(lobby_id)
    is_owner = bool(lobby and lobby.get("owner") and lobby["owner"].lower() == tlow)
    payload = {"type": "chat", "username": real_name, "text": text, "is_owner": is_owner, "is_vip": is_vip(real_name), "rank": get_rank(real_name), "clan": get_clan_tag(real_name), "name_color": get_name_color(real_name)}
    await broadcast_to_lobby(lobby_id, payload)
    return web.json_response({"ok": True})

async def admin_redirect_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    url = str(data.get("url") or "").strip()[:500]
    if not target or not url:
        return web.json_response({"error": "Username and url required"}, status=400)
                                                                                                                       
    if not (url.startswith("http://") or url.startswith("https://")):
        return web.json_response({"error": "URL must start with http:// or https://"}, status=400)
    delivered = 0
    tlow = target.lower()
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == tlow:
            try: await ws.send_json({"type": "client_redirect", "url": url}); delivered += 1
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == tlow:
            try: await ws.send_json({"type": "client_redirect", "url": url}); delivered += 1
            except: pass
    return web.json_response({"ok": True, "message": f"Redirect sent to {delivered} connection(s) for {target}"} if delivered else {"error": f"{target} is not online"})

async def admin_reset_password_handler(request):
    data = await request.json()
    actor = get_auth_user(request)
    if not is_admin(actor): return web.json_response({"error": "Forbidden"}, status=403)
    target = (data.get("username") or "").strip()
    new_pw = data.get("new_password") or ""
    if not target: return web.json_response({"error": "Username required"}, status=400)
    if len(new_pw) < 4: return web.json_response({"error": "Password must be at least 4 characters"}, status=400)
    found = next((u for u in accounts if u.lower() == target.lower()), None)
    if not found: return web.json_response({"error": f"Account {target} not found"}, status=404)
    pw_hash, salt = await ahash_password(str(new_pw)[:MAX_PASSWORD_LEN])
    accounts[found]["password_hash"] = pw_hash
    accounts[found]["salt"] = salt
    accounts[found]["algo"] = "pbkdf2"
    await save_account_one(found)
    tlow = found.lower()
    revoked = 0
    for tok in [t for t, u in sessions.items() if u.lower() == tlow]:
        sessions.pop(tok, None); revoked += 1
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == tlow:
            try: await ws.send_json({"type": "kicked", "text": "Your password was reset - please log in again"}); await ws.close()
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == tlow:
            try: await ws.close()
            except: pass
    return web.json_response({"ok": True, "username": found, "sessions_revoked": revoked})

async def change_password_handler(request):
    if not check_rate_limit(get_client_ip(request), "change_pw", 5, 300):
        return web.json_response({"error": "Too many attempts - try again in a few minutes"}, status=429)
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    data = await request.json()
    old_pw = data.get("old_password") or ""
    new_pw = data.get("new_password") or ""
    if not old_pw or not new_pw:
        return web.json_response({"error": "Old and new password required"}, status=400)
    if len(new_pw) < 6:
        return web.json_response({"error": "New password must be at least 6 characters"}, status=400)
    if not isinstance(new_pw, str) or len(new_pw) > MAX_PASSWORD_LEN:
        return web.json_response({"error": f"New password must be at most {MAX_PASSWORD_LEN} characters"}, status=400)
    acc = accounts.get(user)
    if not acc: return web.json_response({"error": "Account not found"}, status=404)
    ok, _ = await averify_password(acc, old_pw)
    if not ok:
        return web.json_response({"error": "Current password is incorrect"}, status=400)
    pw_hash, salt = await ahash_password(new_pw)
    accounts[user]["password_hash"] = pw_hash
    accounts[user]["salt"] = salt
    accounts[user]["algo"] = "pbkdf2"
    await save_account_one(user)
    auth_hdr = request.headers.get("Authorization", "")
    keep_tok = auth_hdr if auth_hdr in sessions else None
    ulow = user.lower()
    revoked = 0
    for tok in [t for t, u in sessions.items() if u.lower() == ulow and t != keep_tok]:
        sessions.pop(tok, None); revoked += 1
    return web.json_response({"ok": True, "other_sessions_revoked": revoked})

async def admin_delete_account_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    if is_admin(target): return web.json_response({"error": "Cannot delete admin"}, status=400)
    tlow = target.lower()
    found = next((u for u in accounts if u.lower() == tlow), None)
    if not found:
        return web.json_response({"error": f"Account {target} not found"}, status=404)
                                    
    for tok in [t for t, u in sessions.items() if u.lower() == tlow]:
        del sessions[tok]
    for ws, info in list(clients.items()):
        if info and info.get("username", "").lower() == tlow:
            try: await ws.send_json({"type": "kicked", "text": "Your account was deleted"}); await ws.close()
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == tlow:
            try: await ws.close()
            except: pass
                          
    del accounts[found]
    await delete_account_one(found)
                                                                   
    if found in friends_data:
        del friends_data[found]
    for u, fd in list(friends_data.items()):
        fd["friends"] = [f for f in fd.get("friends", []) if f.lower() != tlow]
        fd["incoming"] = [f for f in fd.get("incoming", []) if f.lower() != tlow]
        fd["outgoing"] = [f for f in fd.get("outgoing", []) if f.lower() != tlow]
    await save_friends()
                                      
    bans[:] = [b for b in bans if b.lower() != tlow]
    await save_bans()
    if tlow in vips:
        vips.remove(tlow)
        await save_vips()
    if tlow in ranks:
        del ranks[tlow]
        await save_ranks()
    if found in user_ips:
        del user_ips[found]
        await save_user_ips()
                                
    owned_lids = [lid for lid, l in list(lobbies.items()) if not lid.startswith("public_") and l.get("owner", "").lower() == tlow]
    for lid in owned_lids:
        for ws, info in list(clients.items()):
            if info and info.get("lobby_id") == lid:
                try: await ws.send_json({"type": "kicked", "text": "Lobby deleted (owner account removed)"}); await ws.close()
                except: pass
        del lobbies[lid]
        await db["lobbies"].delete_one({"_id": lid})
                                                       
    for lid, l in lobbies.items():
        pc = l.get("pixel_counts", {})
        for k in [k for k in pc if k.lower() == tlow]:
            del pc[k]
                                           
    keys_to_delete = [k for k in dms if tlow in k.split(":")]
    for k in keys_to_delete:
        del dms[k]
        await db["dms"].delete_one({"_id": k})
                                                         
    seen_dirty = False
    if tlow in dm_last_seen:
        del dm_last_seen[tlow]
        seen_dirty = True
    for peers in dm_last_seen.values():
        if tlow in peers:
            del peers[tlow]
            seen_dirty = True
    if seen_dirty:
        await save_dm_last_seen()
                                                                                           
    disbanded = 0
    for cid in list(clans.keys()):
        cl = clans[cid]
        if cl.get("owner", "").lower() == tlow:
            for m in cl.get("members", []):
                await remove_user_clan_rank(m)
            del clans[cid]
            disbanded += 1
        else:
            cl["members"] = [m for m in cl.get("members", []) if m.lower() != tlow]
            (cl.get("member_ranks") or {}).pop(tlow, None)
            cl["pending_requests"] = [r for r in cl.get("pending_requests", []) if r.lower() != tlow]
    await save_clans()
                                              
    if tlow in place_bucks: del place_bucks[tlow]; await save_place_bucks()
    if tlow in lifetime_pixels: del lifetime_pixels[tlow]; await save_lifetime_pixels()
    if tlow in purchases: del purchases[tlow]; await save_purchases()
    # Anything keyed by name must go too, or whoever registers this name next inherits it (mod powers, big brush, history...).
    for lst, saver in ((moderators, save_moderators), (fake_admins, save_fake_admins)):
        if any(str(x).lower() == tlow for x in lst):
            lst[:] = [x for x in lst if str(x).lower() != tlow]
            try: await saver()
            except Exception as e: print(f"[delete_account] save failed: {e}", flush=True)
    for store, saver in ((brush_perms, save_brush_perms), (name_colors, save_name_colors), (profile_pictures, save_profile_pictures),
                         (streaks, save_streaks), (fishing, save_fishing), (user_achievements, save_achievements),
                         (notification_log, save_notifications), (user_devices, save_user_devices)):
        dead = [k for k in store if str(k).lower() == tlow]
        if dead:
            for k in dead: del store[k]
            try: await saver()
            except Exception as e: print(f"[delete_account] save failed: {e}", flush=True)
    groups_dirty = False
    for gid in list(groups.keys()):
        g = groups[gid]
        if any(str(m).lower() == tlow for m in g.get("members", [])):
            g["members"] = [m for m in g.get("members", []) if str(m).lower() != tlow]
            groups_dirty = True
            if not g["members"]: del groups[gid]
            elif str(g.get("owner", "")).lower() == tlow: g["owner"] = g["members"][0]
    if groups_dirty:
        try: await save_groups()
        except Exception as e: print(f"[delete_account] groups save failed: {e}", flush=True)
    return web.json_response({"ok": True, "message": f"Deleted account {found} ({len(owned_lids)} lobbies, {len(keys_to_delete)} DM threads, {disbanded} clans disbanded)"})

async def admin_vip_add_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip().lower()
    if target and target not in vips:
        vips.append(target)
        await save_vips()
    return web.json_response({"ok": True, "message": f"Added {target} as VIP"})

async def admin_vip_remove_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip().lower()
    if target in vips:
        vips.remove(target)
        await save_vips()
    return web.json_response({"ok": True, "message": f"Removed {target} from VIP"})

async def admin_rank_set_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    label = str(data.get("label") or "").strip()[:16]
    color = str(data.get("color") or "").strip()[:32] or "#daa520"
    if not is_hex_color(color):
        return web.json_response({"error": "Color must be a hex code like #daa520"}, status=400)
    if not target or not label:
        return web.json_response({"error": "Username and label required"}, status=400)
    if is_admin(target):
        return web.json_response({"error": "Cannot change admin rank"}, status=400)
    tlow = target.lower()
    ranks[tlow] = {"label": label, "color": color}
    if tlow not in vips:
        vips.append(tlow)
        await save_vips()
    await save_ranks()
    return web.json_response({"ok": True, "message": f"Set {target} rank to [{label}]"})

async def admin_rank_remove_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip().lower()
    changed = False
    if target in ranks:
        del ranks[target]
        changed = True
    if target in vips:
        vips.remove(target)
        await save_vips()
        changed = True
    if changed:
        await save_ranks()
    return web.json_response({"ok": True, "message": f"Removed rank from {target}"})

async def admin_ranks_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"ranks": ranks})

CLAN_INACTIVE_DAYS = 7
CLAN_MIN_MEMBERS = 3
CLAN_MIN_MEMBERS_DEADLINE_DAYS = 21

def _clan_people(clan):
    return [clan.get("owner", "")] + list(clan.get("members", []))

def _clan_last_active(clan, now=None):
    now = now or time.time()
    best = float(clan.get("created_at") or now)
    for p in _clan_people(clan):
        if not p: continue
        if is_online(p): return now
        best = max(best, float(last_online.get(p.lower(), 0) or 0))
    return best

def clan_lifecycle_info(clan, now=None):
    now = now or time.time()
    people = [p for p in _clan_people(clan) if p]
    inactive_for = now - _clan_last_active(clan, now)
    age = now - float(clan.get("created_at") or now)
    return {
        "member_count": len(people),
        "needs_members": max(0, CLAN_MIN_MEMBERS - len(people)),
        "member_deadline_in": max(0, CLAN_MIN_MEMBERS_DEADLINE_DAYS * 86400 - age) if len(people) < CLAN_MIN_MEMBERS else None,
        "inactive_for": max(0, inactive_for),
        "inactive_delete_in": max(0, CLAN_INACTIVE_DAYS * 86400 - inactive_for),
        "rules": f"Clans are deleted after {CLAN_INACTIVE_DAYS} days with no member online, or after {CLAN_MIN_MEMBERS_DEADLINE_DAYS // 7} weeks with fewer than {CLAN_MIN_MEMBERS} people.",
    }

async def delete_clan(cid, reason):
    clan = clans.pop(cid, None)
    if not clan: return
    people = [p for p in _clan_people(clan) if p]
    for p in people:
        await remove_user_clan_rank(p)
    await save_clans()
    text = f"Your clan \"{clan.get('name', '')}\" was deleted because {reason}."
    for p in people:
        try: await push_notification(p, {"type": "clan_deleted", "clan_name": clan.get("name", ""), "reason": reason, "text": text})
        except Exception: pass
    print(f"[clans] deleted {clan.get('name','')} ({cid}): {reason}", flush=True)

async def cleanup_clans(app):
    while True:
        await asyncio.sleep(600)
        try:
            now = time.time()
            for cid, clan in list(clans.items()):
                if clan.get("status") == "pending":
                    clan["status"] = "approved"
                    await save_clans()
                    await apply_clan_rank(clan.get("owner", ""), clan)
                info = clan_lifecycle_info(clan, now)
                if info["inactive_delete_in"] <= 0:
                    await delete_clan(cid, f"nobody in the clan was online for {CLAN_INACTIVE_DAYS} days")
                elif info["member_deadline_in"] is not None and info["member_deadline_in"] <= 0:
                    await delete_clan(cid, f"it still had fewer than {CLAN_MIN_MEMBERS} people after {CLAN_MIN_MEMBERS_DEADLINE_DAYS // 7} weeks")
            if prune_all_notifications():
                await save_notifications()
        except Exception as e:
            print(f"[clans] cleanup error: {type(e).__name__}: {e}", flush=True)

async def clans_list_handler(request):
    """Public list of approved clans."""
    out = []
    for clan in clans.values():
        if clan.get("status") != "approved": continue
        out.append({
            "id": clan["id"], "name": clan["name"], "owner": clan["owner"],
            "color": clan["color"], "rank_label": clan["rank_label"],
            "members": clan.get("members", []),
            "member_ranks": clan.get("member_ranks", {}),
            "created_at": clan.get("created_at"),
            **clan_lifecycle_info(clan),
        })
    return web.json_response({"clans": out, "rules": f"Clans are deleted after {CLAN_INACTIVE_DAYS} days with no member online, or after {CLAN_MIN_MEMBERS_DEADLINE_DAYS // 7} weeks with fewer than {CLAN_MIN_MEMBERS} people."})

async def clan_my_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    ulow = user.lower()
    my_clan = None
    pending_owned = None
    join_requests = []                                           
    for clan in clans.values():
        if clan.get("owner", "").lower() == ulow:
            if clan.get("status") == "approved": my_clan = clan
            elif clan.get("status") == "pending": pending_owned = clan
        elif clan.get("status") == "approved" and any(m.lower() == ulow for m in clan.get("members", [])):
            my_clan = clan
        if any(r.lower() == ulow for r in clan.get("pending_requests", [])):
            join_requests.append({"clan_id": clan["id"], "clan_name": clan["name"]})
    return web.json_response({"my_clan": my_clan, "pending_owned": pending_owned, "join_requests": join_requests})

async def clan_create_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "clan_create", 3, 600):
        return web.json_response({"error": "Slow down - too many clan create attempts."}, status=429)
    name = clean_label(data.get("name"))[:30]
    color = str(data.get("color") or "").strip()[:32]
    if not name or not color:
        return web.json_response({"error": "Name and color required"}, status=400)
    if label_is_staffy(name):
        return web.json_response({"error": "That clan name is reserved"}, status=400)
    if not is_hex_color(color):
        return web.json_response({"error": "Color must be a hex code"}, status=400)
    ulow = user.lower()
    for clan in clans.values():
        if clan.get("owner", "").lower() == ulow:
            return web.json_response({"error": "You already have a clan request or approved clan"}, status=400)
    price = SHOP_PRICES["custom_rank"]        # a clan costs the same as a custom rank
    if not spend_pb(user, price):
        return web.json_response({"error": f"Creating a clan costs {price} PlaceBux"}, status=400)
    existing = find_clan_by_member(user)
    if existing and existing.get("owner", "").lower() != ulow:
        existing["members"] = [m for m in existing.get("members", []) if m.lower() != ulow]
        await remove_user_clan_rank(user)
        await save_clans()
    cid = secrets.token_hex(6)

    clans[cid] = {
        "id": cid, "name": name, "owner": user, "color": color, "rank_label": name,
        "status": "approved", "members": [], "pending_requests": [], "created_at": time.time(),
    }
    await save_clans()
    await save_place_bucks(); await push_pb_update(user)
    await apply_clan_rank(user, clans[cid])
    try: await unlock_achievement(user, "clan_member")
    except Exception: pass
    return web.json_response({"ok": True, "message": "Clan created. Players can now request to join.", "clan_id": cid})

async def clan_request_join_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "clan_join", 5, 60):
        return web.json_response({"error": "Too many clan join requests - try again in a minute."}, status=429)
    cid = data.get("clan_id", "")
    clan = clans.get(cid)
    if not clan or clan.get("status") != "approved":
        return web.json_response({"error": "Clan not found"}, status=404)
    ulow = user.lower()
    if clan["owner"].lower() == ulow or any(m.lower() == ulow for m in clan.get("members", [])):
        return web.json_response({"error": "You are already in this clan"}, status=400)
                              
    if find_clan_by_member(user):
        return web.json_response({"error": "Leave your current clan first"}, status=400)
    if any(r.lower() == ulow for r in clan.get("pending_requests", [])):
        return web.json_response({"error": "You already requested to join"}, status=400)
                                                                             
    for other in clans.values():
        if any(r.lower() == ulow for r in other.get("pending_requests", [])):
            return web.json_response({"error": f"You already have a pending request to join '{other.get('name', '')}'. Wait for that to be answered or cancel it first."}, status=400)
    clan.setdefault("pending_requests", []).append(user)
    await save_clans()
                                
    await notify_social(clan["owner"], {"type": "clan_join_request", "clan_id": cid, "clan_name": clan["name"], "requester": user})
    return web.json_response({"ok": True, "message": "Join request sent to clan owner"})

async def clan_handle_request_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    cid = data.get("clan_id", "")
    target = str(data.get("username") or "").strip()
    approve = bool(data.get("approve", False))
    clan = clans.get(cid)
    if not clan: return web.json_response({"error": "Clan not found"}, status=404)
    if clan["owner"].lower() != user.lower() and not is_admin(user):
        return web.json_response({"error": "Only the clan owner can handle requests"}, status=403)
    pr = clan.get("pending_requests", [])
    found = next((r for r in pr if r.lower() == target.lower()), None)
    if not found: return web.json_response({"error": "No such pending request"}, status=404)
    clan["pending_requests"] = [r for r in pr if r.lower() != target.lower()]
    if approve:

        if not find_clan_by_member(found):
            clan.setdefault("members", []).append(found)
            await apply_clan_rank(found, clan)
            try: await unlock_achievement(found, "clan_member")
            except Exception: pass
    await save_clans()
    await notify_social(found, {"type": "clan_request_handled", "clan_name": clan["name"], "approved": approve})
    return web.json_response({"ok": True, "message": ("Approved " if approve else "Rejected ") + found})

async def clan_set_member_rank_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "clan_member_rank", 20, 60):
        return web.json_response({"error": "Too many rank changes - slow down."}, status=429)
    cid = data.get("clan_id", "")
    target = (data.get("username") or "").strip()
    color = (data.get("color") or "").strip()[:32]
    reset = bool(data.get("reset", False))
    clan = clans.get(cid)
    if not clan: return web.json_response({"error": "Clan not found"}, status=404)
    if clan["owner"].lower() != user.lower() and not is_admin(user):
        return web.json_response({"error": "Only the clan owner can change member ranks"}, status=403)
    if not target:
        return web.json_response({"error": "Username required"}, status=400)
    tlow = target.lower()
    is_member = (clan["owner"].lower() == tlow) or any(m.lower() == tlow for m in clan.get("members", []))
    if not is_member:
        return web.json_response({"error": "Target is not a member of this clan"}, status=400)
    member_ranks = clan.setdefault("member_ranks", {})
    if reset:
        member_ranks.pop(tlow, None)
    else:
        if not color:
            return web.json_response({"error": "Provide a color, or reset"}, status=400)
        if not is_hex_color(color):
            return web.json_response({"error": "Color must be a hex code"}, status=400)
        member_ranks[tlow] = {"color": color}
    await save_clans()
                                                                             
    if clan.get("status") == "approved":
                                                                                
        canonical = clan["owner"] if clan["owner"].lower() == tlow else next((m for m in clan.get("members", []) if m.lower() == tlow), target)
        await apply_clan_rank(canonical, clan)
    return web.json_response({"ok": True})

async def clan_update_color_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "clan_update_color", 10, 60):
        return web.json_response({"error": "Too many color changes - slow down."}, status=429)
    cid = data.get("clan_id", "")
    color = (data.get("color") or "").strip()[:32]
    if not is_hex_color(color):
        return web.json_response({"error": "Color must be a hex code"}, status=400)
    clan = clans.get(cid)
    if not clan: return web.json_response({"error": "Clan not found"}, status=404)
    if clan["owner"].lower() != user.lower() and not is_admin(user):
        return web.json_response({"error": "Only the clan owner can change the color"}, status=403)
    clan["color"] = color
    await save_clans()
                                                                                      
    if clan.get("status") == "approved":
        await apply_clan_rank(clan["owner"], clan)
        for m in clan.get("members", []):
            await apply_clan_rank(m, clan)
    return web.json_response({"ok": True})

async def clan_leave_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    clan = find_clan_by_member(user)
    if not clan: return web.json_response({"error": "Not in a clan"}, status=400)
    ulow = user.lower()
    if clan["owner"].lower() == ulow:
                                                                     
        for m in clan.get("members", []):
            await remove_user_clan_rank(m)
        await remove_user_clan_rank(clan["owner"])
        del clans[clan["id"]]
    else:
        clan["members"] = [m for m in clan.get("members", []) if m.lower() != ulow]
        await remove_user_clan_rank(user)
    await save_clans()
    return web.json_response({"ok": True})

async def clan_transfer_owner_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    cid = data.get("clan_id", "")
    target = (data.get("username") or "").strip()
    clan = clans.get(cid)
    if not clan: return web.json_response({"error": "Clan not found"}, status=404)
    if clan["owner"].lower() != user.lower() and not is_admin(user):
        return web.json_response({"error": "Only the clan owner can transfer ownership"}, status=403)
    if not target: return web.json_response({"error": "Username required"}, status=400)
    tlow = target.lower()
    if tlow == clan["owner"].lower():
        return web.json_response({"error": "That user is already the owner"}, status=400)
    member = next((m for m in clan.get("members", []) if m.lower() == tlow), None)
    if not member:
        return web.json_response({"error": "New owner must be a current clan member"}, status=400)
    old_owner = clan["owner"]
    clan["members"] = [m for m in clan.get("members", []) if m.lower() != tlow]
    clan["members"].append(old_owner)
    clan["owner"] = member
    await save_clans()
    await notify_social(member, {"type": "clan_owner_transferred", "clan_name": clan["name"], "by": old_owner})
    return web.json_response({"ok": True, "message": f"Ownership transferred to {member}"})

async def admin_clans_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"clans": list(clans.values())})

async def admin_clan_disband_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    cid = data.get("clan_id", "")
    clan = clans.get(cid)
    if not clan: return web.json_response({"error": "Clan not found"}, status=404)
    await delete_clan(cid, "it was disbanded by an admin")
    return web.json_response({"ok": True})

async def groups_my_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    ulow = user.lower()
    out = []
    for g in groups.values():
        if any(m.lower() == ulow for m in g.get("members", [])):
            out.append({"id": g["id"], "name": g["name"], "owner": g["owner"], "members": g["members"]})
    return web.json_response({"groups": out})

# Which chat each social socket is actively looking at (tab visible and not AFK): ("dm", peer_lower) or ("group", group_id).
viewing_by_ws = {}
def _user_viewing(user, kind, key):
    ul = (user or "").lower()
    for w, v in list(viewing_by_ws.items()):
        u = social_clients.get(w)
        if u and u.lower() == ul and v == (kind, key): return True
    return False

async def _notify_viewing(user, kind, key, state):
    """Tell the other side(s) of a chat that this user started/stopped looking at it."""
    if kind == "dm":
        peer = next((u for u in accounts if u.lower() == key), None)
        if peer: await notify_social(peer, {"type": "viewing_update", "kind": "dm", "user": user, "viewing": state})
    else:
        g = groups.get(key)
        if g:
            for m in list(g.get("members", [])):
                if m.lower() != user.lower():
                    await notify_social(m, {"type": "viewing_update", "kind": "group", "group_id": key, "user": user, "viewing": state})

async def group_rename_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "group_rename", 10, 60): return web.json_response({"error": "Slow down"}, status=429)
    try: data = await request.json()
    except Exception: return web.json_response({"error": "Bad JSON"}, status=400)
    if not isinstance(data, dict): return web.json_response({"error": "Bad payload"}, status=400)
    g = groups.get(str(data.get("group_id") or ""))
    if not g: return web.json_response({"error": "Group not found"}, status=404)
    if user.lower() not in [m.lower() for m in g.get("members", [])]: return web.json_response({"error": "Not a member"}, status=403)
    name = " ".join(str(data.get("name") or "").split())[:30]
    if not name: return web.json_response({"error": "Group name required"}, status=400)
    g["name"] = name
    await save_groups()
    for m in list(g.get("members", [])):
        await notify_social(m, {"type": "group_renamed", "group_id": g["id"], "name": name, "by": user})
    return web.json_response({"ok": True, "name": name})

async def group_create_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "group_create", 5, 300):
        return web.json_response({"error": "Too many groups created - try again later."}, status=429)
    name = str(data.get("name") or "").strip()[:30]
    invitees = data.get("members", [])
    if not name: return web.json_response({"error": "Group name required"}, status=400)
    if not isinstance(invitees, list): invitees = []
    fd = get_friend_data(user)
    friend_set = {f.lower() for f in fd["friends"]}
    members = [user]
    for u in invitees[:19]:                                          
        if not isinstance(u, str): continue
        if u.lower() in friend_set and u.lower() != user.lower() and u not in members:
            members.append(u)
    gid = secrets.token_hex(6)
    groups[gid] = {"id": gid, "name": name, "owner": user, "members": members, "created_at": time.time()}
    await save_groups()
                                
    for m in members:
        if m.lower() != user.lower():
            await notify_social(m, {"type": "group_added", "group_id": gid, "group_name": name, "by": user})
    return web.json_response({"ok": True, "group_id": gid})

async def group_messages_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    gid = request.query.get("id", "")
    g = groups.get(gid)
    if not g: return web.json_response({"error": "Group not found"}, status=404)
    if user.lower() not in [m.lower() for m in g.get("members", [])]:
        return web.json_response({"error": "Not a member"}, status=403)
    ul = user.lower()
    my_last_seen = group_last_seen.get(ul, {}).get(gid, 0)
    seen = {m: group_last_seen.get(m.lower(), {}).get(gid, 0) for m in g["members"] if m.lower() != ul}
    viewers = [m for m in g["members"] if m.lower() != ul and _user_viewing(m, "group", gid)]
    return web.json_response({"messages": group_messages.get(gid, [])[-MAX_DM_HISTORY:], "members": g["members"], "owner": g["owner"], "name": g["name"],
                              "my_last_seen": my_last_seen, "seen": seen, "viewers": viewers, "now": time.time()})

async def group_leave_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    gid = data.get("group_id", "")
    g = groups.get(gid)
    if not g: return web.json_response({"error": "Group not found"}, status=404)
    ulow = user.lower()
    g["members"] = [m for m in g.get("members", []) if m.lower() != ulow]
    if not g["members"] or g["owner"].lower() == ulow:
                                                      
        del groups[gid]
        group_messages.pop(gid, None)
        await db["group_messages"].delete_one({"_id": gid})
        await save_groups()
                                                           
        for m in g.get("members", []):
            await notify_social(m, {"type": "group_dissolved", "group_id": gid, "group_name": g["name"]})
        return web.json_response({"ok": True, "dissolved": True})
    await save_groups()
    return web.json_response({"ok": True})

async def group_add_member_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    gid = data.get("group_id", "")
    target = str(data.get("username") or "").strip()
    g = groups.get(gid)
    if not g: return web.json_response({"error": "Group not found"}, status=404)
    if g["owner"].lower() != user.lower(): return web.json_response({"error": "Only the owner can add"}, status=403)
    if not target: return web.json_response({"error": "Username required"}, status=400)
    fd = get_friend_data(user)
    if target not in fd["friends"]: return web.json_response({"error": "You can only add friends"}, status=400)
    if target.lower() in [m.lower() for m in g["members"]]: return web.json_response({"error": "Already a member"}, status=400)
    if len(g["members"]) >= 20: return web.json_response({"error": "Group is full (20 max)"}, status=400)
    g["members"].append(target)
    await save_groups()
    await notify_social(target, {"type": "group_added", "group_id": gid, "group_name": g["name"], "by": user})
    return web.json_response({"ok": True})

async def me_handler(request):
    """Current user's balance, purchases, lifetime pixels. Real admin reports unlimited.
    If the user is banned, returns 403 with school_ban: true so the client redirects."""
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if is_banned(user):
        return web.json_response({"error": "Banned", "school_ban": True, "url": "https://www.pornhub.com"}, status=403)
    return web.json_response({
        "username": user,
        "balance": get_pb(user),
        "unlimited": bool(is_admin(user)),
        "purchases": purchases.get(user.lower()) or {},
        "lifetime_pixels": get_user_pixels(user),
        "streak": get_streak(user),
        "streak_progress": get_streak_progress(user),
        "is_moderator": bool(is_moderator(user)),
        "is_admin": bool(is_admin(user)),
        "name_color": get_name_color(user),
        "prices": {"shop": SHOP_PRICES, "lobby": {f"{w}x{h}": p for (w, h), p in LOBBY_PRICES.items()}, "pixels_per_buck": PB_PIXELS_PER_BUCK},
    })

async def shop_buy_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "shop_buy", 10, 60):
        return web.json_response({"error": "Too many purchases - slow down."}, status=429)
    item = (data.get("item") or "").strip()
    if item not in SHOP_PRICES:
        return web.json_response({"error": "Unknown item"}, status=400)
                                                                                     
    if item == "custom_rank":
        label = clean_label(data.get("label"))[:16]
        color = (data.get("color") or "").strip()[:32]
        if not label:
            return web.json_response({"error": "Rank label required"}, status=400)
        if label_is_staffy(label) and not is_admin(user):
            return web.json_response({"error": "That label is reserved"}, status=400)
        if not is_hex_color(color):
            return web.json_response({"error": "Color must be a hex code"}, status=400)
        first_time = not has_purchase(user, "custom_rank")
        if first_time:
            price = SHOP_PRICES["custom_rank"]
            if not spend_pb(user, price):
                return web.json_response({"error": f"Not enough PlaceBux (need {price})"}, status=400)
            purchases.setdefault(user.lower(), {})["custom_rank"] = True
            await save_purchases()
            await save_place_bucks()
        ranks[user.lower()] = {"label": label, "color": color}
        await save_ranks()
        await push_pb_update(user)
        return web.json_response({"ok": True, "balance": get_pb(user), "purchases": purchases.get(user.lower()) or {}})
    if item == "name_color":
        color = (data.get("color") or "").strip()[:32]
        if not is_hex_color(color):
            return web.json_response({"error": "Color must be a hex code"}, status=400)
        first_time = not has_purchase(user, "name_color")
        if first_time:
            price = SHOP_PRICES["name_color"]
            if not spend_pb(user, price):
                return web.json_response({"error": f"Not enough PlaceBux (need {price})"}, status=400)
            purchases.setdefault(user.lower(), {})["name_color"] = True
            await save_purchases()
            await save_place_bucks()
        name_colors[user.lower()] = color
        await save_name_colors()
        await push_pb_update(user)
        return web.json_response({"ok": True, "balance": get_pb(user), "purchases": purchases.get(user.lower()) or {}, "name_color": color})
    stackable = item in STACKABLE_ITEMS
    if not stackable and has_purchase(user, item):
        return web.json_response({"error": "You already own that"}, status=400)
    price = SHOP_PRICES[item]
    if not spend_pb(user, price):
        return web.json_response({"error": f"Not enough PlaceBux (need {price})"}, status=400)
    pu = purchases.setdefault(user.lower(), {})
    if stackable:
        pu[item] = int(pu.get(item, 0)) + 1
    else:
        pu[item] = True
    await save_purchases()
    await save_place_bucks()
                           
    if item == "vip":
        if user.lower() not in vips:
            vips.append(user.lower())
            await save_vips()
        if not has_purchase(user, "custom_rank"):
            ranks[user.lower()] = {"label": "VIP", "color": "#daa520"}
            await save_ranks()
    await push_pb_update(user)
    try:
        if item == "vip": await unlock_achievement(user, "vip")
        elif item == "custom_rank": await unlock_achievement(user, "custom_rank")
    except Exception: pass
    return web.json_response({"ok": True, "balance": get_pb(user), "purchases": pu})

async def shop_sell_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "shop_sell", 10, 60):
        return web.json_response({"error": "Too many sells - slow down."}, status=429)
    item = (data.get("item") or "").strip()
    if item not in SHOP_SELL_PRICES:
        return web.json_response({"error": "That item isn't sellable"}, status=400)
    ulow = user.lower()
    pu = purchases.setdefault(ulow, {})
    if item in STACKABLE_ITEMS:
        have = int(pu.get(item, 0))
        if have <= 0: return web.json_response({"error": "You don't have any to sell"}, status=400)
        pu[item] = have - 1
        if pu[item] <= 0: del pu[item]
    else:
        if not pu.get(item): return web.json_response({"error": "You don't own that"}, status=400)
        del pu[item]
    refund = SHOP_SELL_PRICES[item]
    credit_pb(user, refund)
    await save_purchases()
    await save_place_bucks()
    await push_pb_update(user)
    return web.json_response({"ok": True, "balance": get_pb(user), "purchases": purchases.get(ulow) or {}, "refund": refund, "item": item})

async def pb_transfer_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    target = (data.get("to") or "").strip()
    try:
        amount = int(data.get("amount", 0))
    except: return web.json_response({"error": "Invalid amount"}, status=400)
    if amount <= 0: return web.json_response({"error": "Amount must be at least 1"}, status=400)
    if not target: return web.json_response({"error": "Recipient required"}, status=400)
    if target.lower() == user.lower(): return web.json_response({"error": "you can't give money to yourself, you're not a bank"}, status=400)
    found = next((u for u in accounts if u.lower() == target.lower()), None)
    if not found: return web.json_response({"error": "User not found"}, status=404)
                                                                   
    if not check_rate_limit(user, "pb_transfer_count", 5, 60):
        return web.json_response({"error": "Too many transfers - try again later."}, status=429)
    ulow = user.lower()
    now_ts = time.time()
    bucket = pb_transfer_amount_window.setdefault(ulow, [])
    bucket[:] = [(t, a) for (t, a) in bucket if now_ts - t < 60]
    spent_last_min = sum(a for (_, a) in bucket)
    if spent_last_min + amount > PB_TRANSFER_AMOUNT_PER_MIN:
        remaining = max(0, PB_TRANSFER_AMOUNT_PER_MIN - spent_last_min)
        return web.json_response({"error": f"Transfer cap is {PB_TRANSFER_AMOUNT_PER_MIN} $/min. You can send {remaining} more this minute."}, status=429)
    if not spend_pb(user, amount):
        return web.json_response({"error": "Not enough PlaceBux"}, status=400)
    bucket.append((now_ts, amount))
    credit_pb(found, amount)
    await save_place_bucks()
    await push_pb_update(user)
    await push_pb_update(found)
    await notify_social(found, {"type": "pb_received", "from": user, "amount": amount})
    return web.json_response({"ok": True, "balance": get_pb(user)})

async def _casino_open(request, rate_key):
    """Auth, bet validation, rate limit, deduct. Hard-capped at MAX_CASINO_BET
    to prevent compound-jackpot inflation exploits. Rate limited per game key
    (default 60 plays/minute) to prevent scripted spam."""
    data = await request.json()
    user = get_auth_user(request)
    if not user: return None, web.json_response({"error": "Not authenticated"}, status=401)
    try: amount = int(data.get("amount", 0))
    except: return None, web.json_response({"error": "Invalid bet"}, status=400)
    if amount < 1:
        return None, web.json_response({"error": "Bet must be at least 1 $"}, status=400)
    if amount > MAX_CASINO_BET:
        return None, web.json_response({"error": f"Max bet is {MAX_CASINO_BET} $"}, status=400)
    if rate_key and (not check_rate_limit(user, rate_key, 20, 60) or not check_rate_limit(user, "casino_all", 40, 60)):
        return None, web.json_response({"error": "Slow down - too many plays this minute."}, status=429)
    if not spend_pb(user, amount):
        return None, web.json_response({"error": "Not enough PlaceBux"}, status=400)
    return (user, amount, data), None

async def _casino_payout(user, winnings):
    if winnings > 0:
        credit_pb(user, winnings)
    await save_place_bucks()
    await push_pb_update(user)

CASINO_BROADCAST_MIN = 1000

async def broadcast_casino_result(user, game, bet, winnings, detail=""):
    """Post a system chat line only if the net swing is at least
    CASINO_BROADCAST_MIN PB. Small wins/losses don't spam the channel."""
    if not user: return
    net = winnings - bet
    if abs(net) < CASINO_BROADCAST_MIN: return
    if net > 0:
        text = f"{user} won {net} $ at {game}"
    else:
        text = f"{user} lost {-net} $ at {game}"
    if detail:
        text += f" - {detail}"
    ulow = user.lower()
    seen = set()
    for info in clients.values():
        if not info: continue
        if info.get("username", "").lower() != ulow: continue
        lid = info.get("lobby_id")
        if lid and lid not in seen:
            seen.add(lid)
            await broadcast_to_lobby(lid, {"type": "system", "text": text})

async def casino_slots_handler(request):
    res, err = await _casino_open(request, "casino_slots")
    if err: return err
    user, amount, _ = res
    symbols = ["7", "X", "A", "B", "C"]
    spin = [secrets.choice(symbols) for _ in range(3)]
    winnings = 0; outcome = "lose"
    if spin[0] == spin[1] == spin[2]:
        if spin[0] == "7": winnings = amount * 25; outcome = "jackpot"
        else: winnings = amount * 8; outcome = "three"
    else:
        counts = {}
        for s in spin: counts[s] = counts.get(s, 0) + 1
        if max(counts.values()) == 2:
            winnings = amount; outcome = "pair"
    await _casino_payout(user, winnings)
    detail = " ".join(spin) + (" 🎰 JACKPOT" if outcome == "jackpot" else "")
    await broadcast_casino_result(user, "Slots", amount, winnings, detail)
    return web.json_response({"ok": True, "spin": spin, "outcome": outcome, "winnings": winnings, "bet": amount, "balance": get_pb(user)})

async def casino_roulette_handler(request):
    res, err = await _casino_open(request, "casino_roulette")
    if err: return err
    user, amount, data = res
    choice = str(data.get("choice") or "").strip().lower()
    if choice not in ("red", "black", "green"):
        credit_pb(user, amount); await save_place_bucks(); await push_pb_update(user)
        return web.json_response({"error": "Choice must be red, black, or green"}, status=400)
    n = secrets.randbelow(37)         
    if n == 0: result_color = "green"
    else: result_color = "red" if n % 2 == 1 else "black"
    winnings = 0; outcome = "lose"
    if choice == result_color:
        if result_color == "green": winnings = amount * 35
        else: winnings = amount * 2
        outcome = "win"
    await _casino_payout(user, winnings)
    await broadcast_casino_result(user, "Roulette", amount, winnings, f"landed {n} {result_color} (bet {choice})")
    return web.json_response({"ok": True, "number": n, "color": result_color, "outcome": outcome, "winnings": winnings, "bet": amount, "balance": get_pb(user)})

MINES_GRID_W = 5
MINES_GRID_N = MINES_GRID_W * MINES_GRID_W
MINES_HOUSE_EDGE = 0.97
mines_games = {}

def _mines_mult(mines, revealed):
    """Fair payout multiplier = (probability of having survived this many random reveals)^-1, with a flat house edge."""
    safe = MINES_GRID_N - mines
    if revealed <= 0: return 1.0
    if revealed > safe: return 0.0
    num = 1.0; den = 1.0
    for i in range(revealed):
        num *= (MINES_GRID_N - i)
        den *= (safe - i)
    return round((num / den) * MINES_HOUSE_EDGE, 4)

async def casino_mines_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    action = (data.get("action") or "").strip().lower()
    ulow = user.lower()
    if action == "start":
        try: amount = int(data.get("amount", 0))
        except: return web.json_response({"error": "Invalid bet"}, status=400)
        try: mines = int(data.get("mines", 3))
        except: return web.json_response({"error": "Invalid mines"}, status=400)
        if amount < 1: return web.json_response({"error": "Bet must be at least 1 $"}, status=400)
        if amount > MAX_CASINO_BET: return web.json_response({"error": f"Max bet is {MAX_CASINO_BET} $"}, status=400)
        if mines < 1 or mines > MINES_GRID_N - 1: return web.json_response({"error": f"Mines must be 1-{MINES_GRID_N-1}"}, status=400)
        if ulow in mines_games and not mines_games[ulow].get("done"):
            return web.json_response({"error": "Finish your current game first (cash out or reveal)"}, status=400)
        if not spend_pb(user, amount):
            return web.json_response({"error": "Not enough PlaceBux"}, status=400)
        positions = list(range(MINES_GRID_N))
        secrets.SystemRandom().shuffle(positions)
        mine_set = set(positions[:mines])
        mines_games[ulow] = {"bet": amount, "mines": mine_set, "n_mines": mines, "revealed": set(), "done": False, "started_at": time.time()}
        return web.json_response({"ok": True, "phase": "playing", "mines": mines, "revealed": [], "multiplier": 1.0, "next_mult": _mines_mult(mines, 1), "balance": get_pb(user)})
    if action == "reveal":
        g = mines_games.get(ulow)
        if not g or g["done"]: return web.json_response({"error": "No active game"}, status=400)
        try: idx = int(data.get("idx", -1))
        except: return web.json_response({"error": "Bad position"}, status=400)
        if not (0 <= idx < MINES_GRID_N): return web.json_response({"error": "Out of bounds"}, status=400)
        if idx in g["revealed"]: return web.json_response({"error": "Already revealed"}, status=400)
        if idx in g["mines"]:
            g["done"] = True
            await broadcast_casino_result(user, "Mines", g["bet"], 0, f"hit mine after {len(g['revealed'])} safe reveals")
            payload = {"ok": True, "phase": "done", "hit_mine": True, "mine_idx": idx, "mines": list(g["mines"]), "revealed": list(g["revealed"]), "winnings": 0, "bet": g["bet"], "balance": get_pb(user)}
            mines_games.pop(ulow, None)
            return web.json_response(payload)
        g["revealed"].add(idx)
        cur_mult = _mines_mult(g["n_mines"], len(g["revealed"]))
        nxt_mult = _mines_mult(g["n_mines"], len(g["revealed"]) + 1)
        if len(g["revealed"]) >= MINES_GRID_N - g["n_mines"]:
            g["done"] = True
            winnings = int(g["bet"] * cur_mult)
            credit_pb(user, winnings)
            await save_place_bucks()
            await push_pb_update(user)
            await broadcast_casino_result(user, "Mines", g["bet"], winnings, f"cleared all safe tiles x{cur_mult}")
            payload = {"ok": True, "phase": "done", "hit_mine": False, "cleared": True, "mines": list(g["mines"]), "revealed": list(g["revealed"]), "multiplier": cur_mult, "winnings": winnings, "bet": g["bet"], "balance": get_pb(user)}
            mines_games.pop(ulow, None)
            return web.json_response(payload)
        return web.json_response({"ok": True, "phase": "playing", "revealed": list(g["revealed"]), "multiplier": cur_mult, "next_mult": nxt_mult, "balance": get_pb(user)})
    if action == "cashout":
        g = mines_games.get(ulow)
        if not g or g["done"]: return web.json_response({"error": "No active game"}, status=400)
        revealed_count = len(g["revealed"])
        if revealed_count < 1: return web.json_response({"error": "Reveal at least one tile before cashing out"}, status=400)
        g["done"] = True
        cur_mult = _mines_mult(g["n_mines"], revealed_count)
        winnings = int(g["bet"] * cur_mult)
        credit_pb(user, winnings)
        await save_place_bucks()
        await push_pb_update(user)
        await broadcast_casino_result(user, "Mines", g["bet"], winnings, f"cashed out at x{cur_mult} ({revealed_count} reveals)")
        try:
            await unlock_achievement(user, "casino_first")
            await unlock_achievement(user, "casino_mines_win")
        except Exception: pass
        payload = {"ok": True, "phase": "done", "hit_mine": False, "cashed_out": True, "mines": list(g["mines"]), "revealed": list(g["revealed"]), "multiplier": cur_mult, "winnings": winnings, "bet": g["bet"], "balance": get_pb(user)}
        mines_games.pop(ulow, None)
        return web.json_response(payload)
    if action == "state":
        g = mines_games.get(ulow)
        if not g or g["done"]: return web.json_response({"phase": "none"})
        return web.json_response({"ok": True, "phase": "playing", "mines": g["n_mines"], "revealed": list(g["revealed"]), "multiplier": _mines_mult(g["n_mines"], len(g["revealed"])), "next_mult": _mines_mult(g["n_mines"], len(g["revealed"]) + 1), "bet": g["bet"], "balance": get_pb(user)})
    return web.json_response({"error": "Bad action"}, status=400)

GD_LEVEL_LENGTH = 5400
GD_MIN_PLAY_MS_PER_PCT = 400
GD_DAILY_PLAY_CAP = 30
GD_MAX_MULT = 1.75

# ---- Server-side replay of a GeoDash run -------------------------------------------------
# The page records the player's key presses against a fixed 120 Hz simulation step; the server rebuilds the level
# from the seed and replays those inputs with the same physics, so the payout no longer depends on a number the
# browser claims. (Keep this in lock-step with gdStepState/gdMakeLevel in index.html.)
GD_DT = 1.0 / 120.0
GD_W, GD_H = 800, 360
GD_GROUND_Y = 304
GD_PLAYER_X = 120
GD_PLAYER_SZ = 24
GD_SPEED = 260
GD_MAX_STEPS = 120 * 45
GD_MAX_INPUTS = 6000

def _gd_imul(a, b):
    return ((a & 0xFFFFFFFF) * (b & 0xFFFFFFFF)) & 0xFFFFFFFF

def _gd_mulberry32(seed):
    a = [(int(seed) & 0xFFFFFFFF) or 1]
    def rnd():
        a[0] = (a[0] + 0x6D2B79F5) & 0xFFFFFFFF
        t = a[0]
        t = _gd_imul(t ^ (t >> 15), t | 1)
        t = (t ^ ((t + _gd_imul(t ^ (t >> 7), t | 61)) & 0xFFFFFFFF)) & 0xFFFFFFFF
        return ((t ^ (t >> 14)) & 0xFFFFFFFF) / 4294967296.0
    return rnd

def gd_make_level(seed):
    r = _gd_mulberry32(seed)
    obstacles = []
    x = 320
    mode = "cube"
    gy = GD_GROUND_Y
    while x < GD_LEVEL_LENGTH - 240:
        roll = r()
        if mode == "cube":
            if roll < 0.45:
                spikes = 1 + int(r() * 2)
                for i in range(spikes):
                    obstacles.append({"kind": "spike", "x": x + i * 42, "y": gy - 24, "w": 24, "h": 24})
                x += spikes * 42 + 100
            elif roll < 0.75:
                h = 40 + int(r() * 60)
                obstacles.append({"kind": "block", "x": x, "y": gy - h, "w": 60 + int(r() * 40), "h": h})
                if r() < 0.5:
                    obstacles.append({"kind": "spike", "x": x + 80 + int(r() * 40), "y": gy - 24, "w": 24, "h": 24})
                x += 180
            else:
                obstacles.append({"kind": "spike", "x": x, "y": gy - 24, "w": 24, "h": 24})
                obstacles.append({"kind": "block", "x": x + 60, "y": gy - 50, "w": 50, "h": 50})
                obstacles.append({"kind": "spike", "x": x + 140, "y": gy - 24, "w": 24, "h": 24})
                x += 220
        elif mode == "ufo":
            gap = 80 + int(r() * 50)
            top_h = 20 + int(r() * (gy - gap - 40))
            obstacles.append({"kind": "spike", "x": x, "y": 0, "w": 24, "h": top_h})
            obstacles.append({"kind": "spike", "x": x, "y": top_h + gap, "w": 24, "h": gy - top_h - gap})
            if r() < 0.4:
                obstacles.append({"kind": "spike", "x": x + 50, "y": gy - 24, "w": 24, "h": 24})
            x += 110
        else:
            gap = 90 + int(r() * 50)
            top_h = 40 + int(r() * (gy - gap - 80))
            obstacles.append({"kind": "spike", "x": x, "y": 0, "w": 24, "h": top_h})
            obstacles.append({"kind": "spike", "x": x, "y": top_h + gap, "w": 24, "h": gy - top_h - gap})
            if r() < 0.35:
                obstacles.append({"kind": "spike", "x": x + 60, "y": gy - 24, "w": 24, "h": 24})
            x += 130
        if r() < 0.22 and x < GD_LEVEL_LENGTH - 400:
            modes = [m for m in ("cube", "ufo", "plane") if m != mode]
            new_mode = modes[int(r() * len(modes))]
            obstacles.append({"kind": "portal", "x": x, "y": gy - 80, "w": 32, "h": 64, "mode": new_mode})
            mode = new_mode
            x += 80
    return obstacles

def _gd_overlap(ax, ay, aw, ah, bx, by, bw, bh):
    return ax < bx + bw and ax + aw > bx and ay < by + bh and ay + ah > by

def gd_simulate(seed, inputs, steps):
    """Replay a run. inputs = sorted [[step, 0|1], ...] (1 = pressed, 0 = released). Returns (progress, dead, won, steps_run)."""
    obstacles = gd_make_level(seed)
    used = [False] * len(obstacles)
    scroll = 0.0; y = float(GD_GROUND_Y - GD_PLAYER_SZ); vy = 0.0
    mode = "cube"; on_ground = True; pressing = False
    dt = GD_DT; idx = 0; n_in = len(inputs)
    dead = won = False; step = 0
    while step < steps:
        while idx < n_in and inputs[idx][0] <= step:
            if inputs[idx][1]:
                pressing = True
                if mode == "cube" and on_ground: vy = -560.0
                elif mode == "ufo": vy = -340.0
            else:
                pressing = False
            idx += 1
        scroll += GD_SPEED * dt
        if mode == "cube":
            vy += 2400 * dt
            y += vy * dt
            if y >= GD_GROUND_Y - GD_PLAYER_SZ:
                y = float(GD_GROUND_Y - GD_PLAYER_SZ); vy = 0.0; on_ground = True
            else:
                on_ground = False
        elif mode == "ufo":
            vy += 1400 * dt
            y += vy * dt
            if y >= GD_GROUND_Y - GD_PLAYER_SZ:
                y = float(GD_GROUND_Y - GD_PLAYER_SZ); vy = 0.0; on_ground = True
            else:
                on_ground = False
            if y < 0: y = 0.0; vy = 0.0
        else:  # plane
            target = -260.0 if pressing else 260.0
            vy += (target - vy) * min(1.0, dt * 6)
            y += vy * dt
            if y >= GD_GROUND_Y - GD_PLAYER_SZ: y = float(GD_GROUND_Y - GD_PLAYER_SZ); vy = 0.0
            if y < 0: y = 0.0; vy = 0.0
        px = scroll + GD_PLAYER_X
        py = y
        killed = False
        for i, ob in enumerate(obstacles):
            if ob["x"] + ob["w"] < px - 50 or ob["x"] > px + GD_PLAYER_SZ + 50: continue
            kind = ob["kind"]
            if kind == "block":
                if _gd_overlap(px, py, GD_PLAYER_SZ, GD_PLAYER_SZ, ob["x"], ob["y"], ob["w"], ob["h"]):
                    prev_py = py - vy * dt
                    if mode == "cube" and prev_py + GD_PLAYER_SZ <= ob["y"] + 2 and vy >= 0:
                        y = float(ob["y"] - GD_PLAYER_SZ); vy = 0.0; on_ground = True
                    elif mode == "ufo" and prev_py + GD_PLAYER_SZ <= ob["y"] + 2 and vy >= 0:
                        y = float(ob["y"] - GD_PLAYER_SZ); vy = 0.0; on_ground = True
                    else:
                        killed = True; break
            elif kind == "spike":
                inset = 4
                if _gd_overlap(px + inset, py + inset, GD_PLAYER_SZ - inset * 2, GD_PLAYER_SZ - inset * 2, ob["x"] + 4, ob["y"] + 4, ob["w"] - 8, ob["h"] - 8):
                    killed = True; break
            elif kind == "portal":
                if not used[i] and px + GD_PLAYER_SZ >= ob["x"] and px <= ob["x"] + ob["w"]:
                    used[i] = True
                    mode = ob["mode"]; vy = 0.0
        step += 1
        if killed:
            dead = True; break
        if scroll >= GD_LEVEL_LENGTH:
            won = True; break
    progress = 1.0 if won else max(0.0, min(1.0, scroll / GD_LEVEL_LENGTH))
    return progress, dead, won, step

def _gd_clean_inputs(raw):
    """Validate the recorded key events: [[step, 0|1], ...] in non-decreasing step order."""
    if not isinstance(raw, list) or len(raw) > GD_MAX_INPUTS: raise ValueError("bad inputs")
    out = []; last = 0
    for ev in raw:
        if not isinstance(ev, (list, tuple)) or len(ev) != 2: raise ValueError("bad input event")
        st, d = ev
        if isinstance(st, bool) or isinstance(d, bool) or not isinstance(st, int) or not isinstance(d, int): raise ValueError("bad input event")
        if st < last or st > GD_MAX_STEPS or d not in (0, 1): raise ValueError("bad input event")
        out.append([st, d]); last = st
    return out
GD_LEVEL_MAX_OBSTACLES = 240
GD_LEVEL_NAME_MAX = 40
GD_LEVELS_PER_USER = 20
gd_attempts = {}
gd_daily_profit = {}
GD_DAILY_PROFIT_CAP = 20000  # the run is not verified server-side, so cap how much profit one account can pull per day
gd_levels = {}

_gd_levels_max_seen = 0  # highest in-memory count ever seen, protects against accidental wipe

async def save_gd_levels():
    if not db: return
    global _gd_levels_max_seen
    cur_count = len(gd_levels)
    if cur_count > _gd_levels_max_seen: _gd_levels_max_seen = cur_count
    # Refuse to overwrite Mongo with an empty dict when we've previously seen data
    # this process. A single delete of the last level is still allowed via the
    # delete handler explicitly setting _gd_levels_allow_empty; otherwise skip.
    if cur_count == 0 and _gd_levels_max_seen > 0 and not globals().get("_gd_levels_allow_empty"):
        print(f"save_gd_levels REFUSED: would overwrite Mongo (had {_gd_levels_max_seen} levels) with empty dict")
        return
    try:
        await db["store"].update_one({"_id": "gd_levels"}, {"$set": {"data": gd_levels}}, upsert=True)
    except Exception as e:
        print("save_gd_levels failed:", e)
    # Mirror to backup on every non-empty save so an accidental empty on a later
    # restart can be recovered without needing an intermediate startup snapshot.
    if cur_count > 0:
        try: await snapshot_gd_levels_backup()
        except Exception as e: print("gd_levels backup snapshot after save failed:", e)

async def snapshot_gd_levels_backup():
    """Take a timestamped backup of the current gd_levels dict."""
    if not db or not gd_levels: return
    try:
        await db["store"].update_one(
            {"_id": "gd_levels_backup_latest"},
            {"$set": {"data": gd_levels, "ts": time.time(), "count": len(gd_levels)}},
            upsert=True,
        )
    except Exception as e:
        print("snapshot_gd_levels_backup failed:", e)

# ============ Achievements + Notification Log ============

ACHIEVEMENTS = {
    "first_pixel": {"name": "First Pixel", "desc": "Place your first pixel", "icon": "🎨", "category": "pixels"},
    "pixels_100": {"name": "Getting Started", "desc": "Place 100 pixels", "icon": "🖌️", "category": "pixels"},
    "pixels_1k": {"name": "Level 1", "desc": "Place 1,000 pixels", "icon": "🖼️", "category": "pixels"},
    "pixels_10k": {"name": "Dedicated Artist", "desc": "Place 10,000 pixels", "icon": "🎭", "category": "pixels"},
    "pixels_50k": {"name": "Prolific", "desc": "Place 50,000 pixels", "icon": "🖋️", "category": "pixels"},
    "pixels_100k": {"name": "Six Figures", "desc": "Place 100,000 pixels", "icon": "🏆", "category": "pixels"},
    "pixels_500k": {"name": "Legend", "desc": "Place 500,000 pixels", "icon": "🌟", "category": "pixels"},
    "pixels_1m": {"name": "One Million Pixels", "desc": "Place 1,000,000 pixels", "icon": "💎", "category": "pixels"},
    "level_10": {"name": "Level 10", "desc": "Reach level 10", "icon": "🔟", "category": "level"},
    "level_50": {"name": "Level 50", "desc": "Reach level 50", "icon": "🎖️", "category": "level"},
    "level_100": {"name": "Level 100", "desc": "Reach level 100", "icon": "🏅", "category": "level"},
    "first_friend": {"name": "New Friend", "desc": "Make your first friend", "icon": "🤝", "category": "social"},
    "five_friends": {"name": "Popular", "desc": "Have 5 friends", "icon": "👥", "category": "social"},
    "first_lobby": {"name": "Founder", "desc": "Create your first lobby", "icon": "🏠", "category": "social"},
    "first_dm": {"name": "First DM", "desc": "Send your first DM", "icon": "💬", "category": "social"},
    "vip": {"name": "VIP", "desc": "Become a VIP", "icon": "⭐", "category": "shop"},
    "custom_rank": {"name": "Ranked", "desc": "Purchase a custom rank", "icon": "🎗️", "category": "shop"},
    "clan_member": {"name": "Clan Member", "desc": "Join a clan", "icon": "🛡️", "category": "social"},
    "casino_first": {"name": "High Roller", "desc": "Play a casino game", "icon": "🎰", "category": "games"},
    "casino_bj_win": {"name": "Blackjack Winner", "desc": "Win a hand of blackjack", "icon": "🃏", "category": "games"},
    "casino_chess_win": {"name": "Checkmate", "desc": "Win a game of chess", "icon": "♟️", "category": "games"},
    "casino_mines_win": {"name": "Cashed Out", "desc": "Cash out at mines", "icon": "💣", "category": "games"},
    "gd_clear": {"name": "GeoDash Champion", "desc": "Clear a GeoDash level", "icon": "🚀", "category": "games"},
    "gd_level_maker": {"name": "Level Designer", "desc": "Create a custom GeoDash level", "icon": "🛠️", "category": "games"},
    "streak_7": {"name": "Weekly Regular", "desc": "Reach a 7-day streak", "icon": "🔥", "category": "special"},
    "streak_30": {"name": "Monthly Regular", "desc": "Reach a 30-day streak", "icon": "🌋", "category": "special"},
    "avatar_set": {"name": "Show Your Face", "desc": "Upload a profile picture", "icon": "🖼️", "category": "social"},
    "fish_first": {"name": "Gone Fishing", "desc": "Reel in your first catch", "icon": "🎣", "category": "games"},
    "fish_legendary": {"name": "Big Catch", "desc": "Catch a legendary or mythic item", "icon": "🐋", "category": "games"},
    "fish_collector": {"name": "Collector", "desc": "Discover 40 different fishing items", "icon": "📦", "category": "games"},
}

user_achievements = {}   # {user_lower: {ach_id: unlock_ts}}
notification_log = {}    # {user_lower: [{type, text, ts, seen, ...}]}
NOTIF_CAP = 100
NOTIF_SEEN_TTL = 48 * 3600
NOTIF_UNSEEN_TTL = 14 * 86400

def prune_notifications(ulow, now=None):
    """Drop notifications seen more than 48h ago, or unseen for more than 2 weeks. Returns True if anything changed."""
    now = now or time.time()
    lst = notification_log.get(ulow)
    if not lst: return False
    keep = []
    for n in lst:
        ts = float(n.get("ts") or 0)
        if n.get("seen"):
            if now - float(n.get("seen_ts") or ts) > NOTIF_SEEN_TTL: continue
        elif now - ts > NOTIF_UNSEEN_TTL: continue
        keep.append(n)
    if len(keep) == len(lst): return False
    if keep: notification_log[ulow] = keep
    else: notification_log.pop(ulow, None)
    return True

def prune_all_notifications():
    changed = False
    now = time.time()
    for ulow in list(notification_log.keys()):
        if prune_notifications(ulow, now): changed = True
    return changed

async def save_achievements():
    await db_save("store", "user_achievements", user_achievements)

async def save_notifications():
    await db_save("store", "notification_log", notification_log)

async def unlock_achievement(user, ach_id, silent=False):
    """Grant achievement if not already unlocked. Returns True on first unlock. No PB reward."""
    if not user: return False
    ach = ACHIEVEMENTS.get(ach_id)
    if not ach: return False
    ulow = user.lower()
    if is_admin(user): return False  # admin is unlimited, skip
    slot = user_achievements.setdefault(ulow, {})
    if ach_id in slot: return False
    slot[ach_id] = time.time()
    await save_achievements()
    if not silent:
        await push_notification(user, {"type": "achievement", "ach_id": ach_id, "name": ach["name"], "desc": ach["desc"], "icon": ach["icon"]})
    return True

def push_to_notification_log(user, notif):
    ulow = user.lower()
    prune_notifications(ulow)
    lst = notification_log.setdefault(ulow, [])
    entry = dict(notif)
    entry["ts"] = time.time()
    entry["seen"] = False
    lst.append(entry)
    if len(lst) > NOTIF_CAP:
        del lst[:len(lst) - NOTIF_CAP]

async def push_notification(user, notif):
    """Log + deliver a notification to the user."""
    push_to_notification_log(user, notif)
    await save_notifications()
    try: await notify_social(user, notif)
    except Exception: pass

async def check_pixel_thresholds(user, silent=False):
    """Check pixel-count-based + level-based achievements against lifetime_pixels."""
    if not user or is_admin(user): return
    pixels = int(lifetime_pixels.get(user.lower(), 0))
    for threshold, aid in ((1, "first_pixel"), (100, "pixels_100"), (1000, "pixels_1k"),
                           (10000, "pixels_10k"), (50000, "pixels_50k"), (100000, "pixels_100k"),
                           (500000, "pixels_500k"), (1000000, "pixels_1m")):
        if pixels >= threshold: await unlock_achievement(user, aid, silent=silent)
    lvl = pixels // 1000
    for threshold, aid in ((10, "level_10"), (50, "level_50"), (100, "level_100")):
        if lvl >= threshold: await unlock_achievement(user, aid, silent=silent)

async def check_friend_achievements(user, silent=False):
    fd = friends_data.get(user.lower()) or {}
    fc = len(fd.get("friends", []))
    if fc >= 1: await unlock_achievement(user, "first_friend", silent=silent)
    if fc >= 5: await unlock_achievement(user, "five_friends", silent=silent)

async def check_streak_achievements(user, silent=False):
    # Read the raw stored count, not get_streak() which returns 0 when broken.
    # Achievements are "did you EVER reach X" not "is your current streak X".
    s = streaks.get(user.lower()) or {}
    n = int(s.get("count", 0))
    if n >= 7: await unlock_achievement(user, "streak_7", silent=silent)
    if n >= 30: await unlock_achievement(user, "streak_30", silent=silent)

async def backfill_achievements_once(migrations_doc):
    # Runs on every startup now. unlock_achievement is idempotent (returns False
    # if already unlocked) and every call here is silent=True (no notifications,
    # no toasts), so re-scanning costs one iteration over accounts per boot and
    # any future fix to the definitions or triggers takes effect immediately.
    print("achievements_backfill: scanning every account for retroactive unlocks...")
    # Precompute: which lowercase names have ever sent a DM (from stored dm history).
    dm_senders = set()
    for key, msgs in (dms or {}).items():
        for m in (msgs or []):
            frm = (m.get("from") if isinstance(m, dict) else None) or ""
            if frm: dm_senders.add(frm.lower())
    # Precompute: which lowercase names are in any clan's members list.
    clan_members = set()
    for c in clans.values():
        if c.get("status") != "approved": continue
        for m in c.get("members", []):
            if isinstance(m, str) and m: clan_members.add(m.lower())
        ow = c.get("owner")
        if isinstance(ow, str) and ow: clan_members.add(ow.lower())
    scanned = 0
    for uname in list(accounts.keys()):
        if is_admin(uname): continue
        scanned += 1
        ulow = uname.lower()
        await check_pixel_thresholds(uname, silent=True)
        await check_friend_achievements(uname, silent=True)
        await check_streak_achievements(uname, silent=True)
        if any(l.get("owner", "").lower() == ulow for l in lobbies.values()):
            await unlock_achievement(uname, "first_lobby", silent=True)
        if is_vip(uname): await unlock_achievement(uname, "vip", silent=True)
        rk = ranks.get(ulow)
        if rk and (rk.get("label") not in (None, "", "VIP")):
            await unlock_achievement(uname, "custom_rank", silent=True)
        if ulow in clan_members:
            await unlock_achievement(uname, "clan_member", silent=True)
        if ulow in dm_senders:
            await unlock_achievement(uname, "first_dm", silent=True)
        if any(l.get("author", "").lower() == ulow for l in gd_levels.values()):
            await unlock_achievement(uname, "gd_level_maker", silent=True)
        if profile_pictures.get(ulow):
            await unlock_achievement(uname, "avatar_set", silent=True)
    print(f"achievements_backfill: scanned {scanned} accounts")

# ---- API handlers ----

async def achievements_list_handler(request):
    """Public: definitions + your unlocked ids and timestamps."""
    user = get_auth_user(request)
    defs = [{"id": k, **v} for k, v in ACHIEVEMENTS.items()]
    my = user_achievements.get((user or "").lower(), {}) if user else {}
    return web.json_response({"definitions": defs, "unlocked": my, "total": len(ACHIEVEMENTS)})

async def notifications_list_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if prune_notifications(user.lower()): await save_notifications()
    lst = notification_log.get(user.lower()) or []
    return web.json_response({"notifications": list(reversed(lst))[:NOTIF_CAP]})

async def notifications_seen_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    lst = notification_log.get(user.lower()) or []
    now = time.time()
    for n in lst:
        if not n.get("seen"):
            n["seen"] = True
            n["seen_ts"] = now
    await save_notifications()
    return web.json_response({"ok": True})

async def profile_handler(request):
    target = (request.query.get("user") or "").strip()
    if not target: return web.json_response({"error": "user query required"}, status=400)
    canonical = next((u for u in accounts if u.lower() == target.lower()), None)
    if not canonical: return web.json_response({"error": "User not found"}, status=404)
    ulow = canonical.lower()
    pixels = get_user_pixels(canonical)
    ach_map = user_achievements.get(ulow, {})
    account = accounts.get(canonical) or {}
    my_clan = None
    for cid, c in clans.items():
        if any((m or "").lower() == ulow for m in c.get("members", [])):
            my_clan = {"id": cid, "name": c.get("name"), "tag": c.get("tag")}
            break
    return web.json_response({
        "name": canonical,
        "pixels": pixels,
        "level": pixels // 1000,
        "friends": len((friends_data.get(ulow) or {}).get("friends", [])),
        "lobbies_owned": sum(1 for l in lobbies.values() if l.get("owner", "").lower() == ulow),
        "gd_levels_made": sum(1 for l in gd_levels.values() if l.get("author", "").lower() == ulow),
        "achievements_unlocked": len(ach_map),
        "achievement_ids": list(ach_map.keys()),
        "achievement_total": len(ACHIEVEMENTS),
        "online": is_online(canonical),
        "vip": is_vip(canonical),
        "rank": get_rank(canonical),
        "clan": my_clan,
        "name_color": get_name_color(canonical),
        "cosmetic": equipped_cosmetic(canonical),
        "last_online": last_online.get(ulow),
    })

_GD_PORTAL_COLORS = {"cube": "#3a86ff", "ufo": "#b14aed", "plane": "#ff8c42", "wave": "#22d3ee"}
_GD_SPEED_ALLOWED = (0.5, 1, 2, 3)

def _validate_gd_obstacle(o):
    if not isinstance(o, dict): return None
    kind = o.get("kind")
    if kind not in ("spike", "block", "portal", "speed"): return None
    try:
        x = int(o.get("x", 0)); y = int(o.get("y", 0))
        w = int(o.get("w", 0)); h = int(o.get("h", 0))
    except: return None
    if x < 0 or x > GD_LEVEL_LENGTH: return None
    if y < -8 or y > 400: return None
    if w < 4 or w > 500 or h < 4 or h > 400: return None
    out = {"kind": kind, "x": x, "y": y, "w": w, "h": h}
    if kind == "spike":
        out["up"] = bool(o.get("up", True))
        if o.get("asBlock"): out["asBlock"] = True
    elif kind == "portal":
        mode = o.get("mode")
        if mode not in ("cube", "ufo", "plane", "wave"): return None
        out["mode"] = mode
        out["color"] = _GD_PORTAL_COLORS[mode]
    elif kind == "speed":
        try: mult = float(o.get("mult", 1))
        except: return None
        if mult not in _GD_SPEED_ALLOWED: return None
        out["mult"] = mult
    return out

async def casino_gd_start_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    level_id = str(data.get("level_id", "")).strip()
    if level_id:
        lvl = gd_levels.get(level_id)
        if not lvl: return web.json_response({"error": "Level not found"}, status=404)
        # Refuse to clobber an in-flight paid attempt with a free custom play.
        existing = gd_attempts.get(user.lower())
        if existing and not existing.get("done") and not existing.get("custom_id"):
            return web.json_response({"error": "Finish your current paid attempt first"}, status=400)
        if not check_rate_limit(user, "gd_custom", 30, 60):
            return web.json_response({"error": "Slow down"}, status=429)
        gd_attempts[user.lower()] = {"seed": 0, "bet": 0, "start_ts": time.time(), "done": False, "custom_id": level_id}
        return web.json_response({"ok": True, "custom": True, "level": lvl, "length": GD_LEVEL_LENGTH, "balance": get_pb(user)})
    try: amount = int(data.get("amount", 0))
    except: return web.json_response({"error": "Invalid bet"}, status=400)
    if amount < 1: return web.json_response({"error": "Bet must be at least 1 $"}, status=400)
    if amount > MAX_CASINO_BET: return web.json_response({"error": f"Max bet is {MAX_CASINO_BET} $"}, status=400)
    if not check_rate_limit(user, "gd_start", GD_DAILY_PLAY_CAP, 60 * 60 * 24):
        return web.json_response({"error": f"Daily play cap reached ({GD_DAILY_PLAY_CAP} attempts/24h)"}, status=429)
    if not spend_pb(user, amount):
        return web.json_response({"error": "Not enough PlaceBux"}, status=400)
    seed_in = str(data.get("seed", "")).strip()[:12]
    if seed_in and seed_in.isdigit():
        seed = int(seed_in)
    else:
        seed = secrets.randbelow(1_000_000_000)
    gd_attempts[user.lower()] = {"seed": seed, "bet": amount, "start_ts": time.time(), "done": False}
    return web.json_response({"ok": True, "seed": seed, "length": GD_LEVEL_LENGTH, "max_mult": GD_MAX_MULT, "balance": get_pb(user)})

async def casino_gd_result_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"error": "Body must be JSON"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"error": "Body must be a JSON object"}, status=400)
    ulow = user.lower()
    g = gd_attempts.get(ulow)
    if not g or g.get("done"):
        return web.json_response({"error": "No active attempt"}, status=400)
    try:
        progress = max(0.0, min(1.0, float(data.get("progress", 0))))
        time_ms = max(0, int(data.get("time_ms", 0)))
        seed = int(data.get("seed", -1))
    except: return web.json_response({"error": "Bad payload"}, status=400)
    try:
        if g.get("custom_id"):
            g["done"] = True
            lvl = gd_levels.get(g["custom_id"])
            if lvl:
                lvl["plays"] = int(lvl.get("plays", 0)) + 1
                await save_gd_levels()
            gd_attempts.pop(ulow, None)
            return web.json_response({"ok": True, "progress": progress, "multiplier": 0, "winnings": 0, "bet": 0, "balance": get_pb(user), "custom": True})
        if seed != g["seed"]:
            return web.json_response({"error": "Seed mismatch"}, status=400)
        # The browser's own "progress" is ignored: the run is replayed here from the recorded key presses.
        if "inputs" not in data:
            g["done"] = True
            gd_attempts.pop(ulow, None)
            credit_pb(user, g["bet"])
            await save_place_bucks(); await push_pb_update(user)
            return web.json_response({"error": "Your page is out of date - refresh it to play GeoDash (your bet was refunded)."}, status=400)
        try:
            inputs = _gd_clean_inputs(data.get("inputs"))
            steps = int(data.get("steps", 0))
            if steps < 0 or steps > GD_MAX_STEPS: raise ValueError("bad steps")
        except Exception:
            g["done"] = True
            gd_attempts.pop(ulow, None)
            return web.json_response({"error": "Bad run data - the attempt was cancelled"}, status=400)
        server_elapsed_ms = int((time.time() - g["start_ts"]) * 1000)
        if steps * 1000.0 / 120.0 > server_elapsed_ms + 2500:
            g["done"] = True
            gd_attempts.pop(ulow, None)
            return web.json_response({"error": "Run too fast to be real (anti-cheat)"}, status=400)
        progress, _dead, _won, _ran = gd_simulate(g["seed"], inputs, steps)
        pct = progress * 100
        if progress < 0.5:
            multiplier = round(2 * progress, 3)
        else:
            multiplier = round(1 + (GD_MAX_MULT - 1) * 2 * (progress - 0.5), 3)
        winnings = int(g["bet"] * multiplier)
        net = winnings - g["bet"]
        if net > 0:
            day = int(time.time() // 86400)
            rec = gd_daily_profit.get(ulow)
            if not rec or rec[0] != day: rec = [day, 0]
            left = max(0, GD_DAILY_PROFIT_CAP - rec[1])
            if net > left:
                winnings = g["bet"] + left; net = left
            rec[1] += net; gd_daily_profit[ulow] = rec
        g["done"] = True
        gd_attempts.pop(ulow, None)
        credit_pb(user, winnings)
        await save_place_bucks()
        await push_pb_update(user)
        detail = f"reached {pct:.0f}% (x{multiplier}) seed {g['seed']}"
        await broadcast_casino_result(user, "GeoDash", g["bet"], winnings, detail)
        try:
            await unlock_achievement(user, "casino_first")
            if progress >= 0.999: await unlock_achievement(user, "gd_clear")
        except Exception: pass
        gd_attempts.pop(ulow, None)
        return web.json_response({"ok": True, "progress": progress, "multiplier": multiplier, "winnings": winnings, "bet": g["bet"], "balance": get_pb(user), "seed": g["seed"]})
    except Exception as e:
        print(f"casino_gd_result_handler error for {user}: {type(e).__name__}: {e}")
        return web.json_response({"error": "Internal error - your PB is safe, the attempt has been cleared"}, status=500)

async def gd_save_level_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "gd_save_level", 6, 60):
        return web.json_response({"error": "Too many saves - wait a moment (6/min)"}, status=429)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"error": "Body must be JSON"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"error": "Body must be a JSON object"}, status=400)
    try:
        name = str(data.get("name", "")).strip()[:GD_LEVEL_NAME_MAX]
        if not name: return web.json_response({"error": "Name required"}, status=400)
        raw = data.get("obstacles") or []
        if not isinstance(raw, list) or len(raw) < 1:
            return web.json_response({"error": "Level must have at least 1 obstacle"}, status=400)
        if len(raw) > GD_LEVEL_MAX_OBSTACLES:
            return web.json_response({"error": f"Max {GD_LEVEL_MAX_OBSTACLES} obstacles"}, status=400)
        validated = []
        for o in raw:
            v = _validate_gd_obstacle(o)
            if v is None: return web.json_response({"error": "Bad obstacle data"}, status=400)
            validated.append(v)
        ulow = user.lower()
        edit_id = str(data.get("id", "")).strip()
        new_id = None
        if edit_id:
            lvl = gd_levels.get(edit_id)
            if not lvl: return web.json_response({"error": "Level not found"}, status=404)
            if lvl["author"].lower() != ulow and not is_admin(user):
                return web.json_response({"error": "Not owner"}, status=403)
            lvl["name"] = name
            lvl["obstacles"] = validated
            lvl["updated"] = time.time()
        else:
            owned = sum(1 for l in gd_levels.values() if l.get("author", "").lower() == ulow)
            if owned >= GD_LEVELS_PER_USER and not is_admin(user):
                return web.json_response({"error": f"Limit {GD_LEVELS_PER_USER} levels per user"}, status=400)
            new_id = secrets.token_urlsafe(8)
            gd_levels[new_id] = {"id": new_id, "author": user, "name": name, "obstacles": validated, "created": time.time(), "plays": 0}
        await save_gd_levels()
        try: await unlock_achievement(user, "gd_level_maker")
        except Exception: pass
        return web.json_response({"ok": True, "id": edit_id or new_id})
    except Exception as e:
        print(f"gd_save_level_handler error for {user}: {type(e).__name__}: {e}")
        return web.json_response({"error": "Internal error saving level"}, status=500)

async def gd_list_levels_handler(request):
    lst = sorted(gd_levels.values(), key=lambda l: l.get("created", 0), reverse=True)
    return web.json_response({"levels": lst})

async def gd_delete_level_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "gd_delete_level", 10, 60):
        return web.json_response({"error": "Too many deletes - slow down"}, status=429)
    try:
        data = await request.json()
    except Exception:
        return web.json_response({"error": "Body must be JSON"}, status=400)
    if not isinstance(data, dict):
        return web.json_response({"error": "Body must be a JSON object"}, status=400)
    try:
        lid = str(data.get("id", "")).strip()
        lvl = gd_levels.get(lid)
        if not lvl: return web.json_response({"error": "Not found"}, status=404)
        if lvl["author"].lower() != user.lower() and not is_admin(user):
            return web.json_response({"error": "Not owner"}, status=403)
        gd_levels.pop(lid, None)
        # If this was the last level, explicitly permit save_gd_levels to persist the empty state.
        if not gd_levels: globals()["_gd_levels_allow_empty"] = True
        await save_gd_levels()
        globals().pop("_gd_levels_allow_empty", None)
        return web.json_response({"ok": True})
    except Exception as e:
        print(f"gd_delete_level_handler error for {user}: {type(e).__name__}: {e}")
        return web.json_response({"error": "Internal error deleting level"}, status=500)

PLINKO_ROWS = 9
PLINKO_MULTIPLIERS = [10.0, 3.0, 1.4, 1.1, 0.5, 0.3, 0.5, 1.1, 1.4, 3.0, 10.0]

async def casino_plinko_handler(request):
    res, err = await _casino_open(request, "casino_plinko")
    if err: return err
    user, amount, _ = res
    path = []
    bucket = 0
    for _ in range(PLINKO_ROWS):
        r = secrets.randbelow(2)
        path.append(r)
        bucket += r
    if bucket < 0: bucket = 0
    if bucket >= len(PLINKO_MULTIPLIERS): bucket = len(PLINKO_MULTIPLIERS) - 1
    mult = PLINKO_MULTIPLIERS[bucket]
    winnings = int(amount * mult)
    await _casino_payout(user, winnings)
    await broadcast_casino_result(user, "Plinko", amount, winnings, f"bucket {bucket} (x{mult})")
    return web.json_response({"ok": True, "path": path, "bucket": bucket, "multiplier": mult, "winnings": winnings, "bet": amount, "balance": get_pb(user)})

async def casino_coinflip_handler(request):
    res, err = await _casino_open(request, "casino_coinflip")
    if err: return err
    user, amount, data = res
    choice = str(data.get("choice") or "").strip().lower()
    if choice not in ("heads", "tails"):
        credit_pb(user, amount); await save_place_bucks(); await push_pb_update(user)
        return web.json_response({"error": "Choice must be heads or tails"}, status=400)
    flip = "heads" if secrets.randbelow(2) == 0 else "tails"
    winnings = 0; outcome = "lose"
    if choice == flip:
        winnings = int(amount * 1.95)                    
        outcome = "win"
    await _casino_payout(user, winnings)
    await broadcast_casino_result(user, "Coin Flip", amount, winnings, f"{flip} (called {choice})")
    return web.json_response({"ok": True, "flip": flip, "outcome": outcome, "winnings": winnings, "bet": amount, "balance": get_pb(user)})

bj_games = {}                                                                   

def _bj_score(hand):
    total = 0; aces = 0
    for c in hand:
        v = c % 13 + 1
        if v == 1: aces += 1; total += 11
        elif v >= 10: total += 10
        else: total += v
    while total > 21 and aces > 0:
        total -= 10; aces -= 1
    return total

def _bj_label(c):
    val = c % 13 + 1
    name = {1: 'A', 11: 'J', 12: 'Q', 13: 'K'}.get(val, str(val))
    suit_ch = ['S', 'H', 'D', 'C'][c // 13]
    return name + suit_ch

def _bj_view(hand, hide_first=False):
    out = [_bj_label(c) for c in hand]
    if hide_first and out: out[1:] = out[1:]; out[0] = '??'                                                            
    return out

async def _bj_resolve(user, game):
    # Caller MUST set game["done"] = True synchronously (before any await) after
    # passing the guard, so concurrent hit/stand requests can't both reach here.
    bet = game["bet"]
    psc = _bj_score(game["player"])
    dsc = _bj_score(game["dealer"])
    if psc > 21:
        outcome = "lose"; winnings = 0
    elif dsc > 21 or psc > dsc:
        outcome = "win"; winnings = bet * 2
    elif psc < dsc:
        outcome = "lose"; winnings = 0
    else:
        outcome = "push"; winnings = bet
    if winnings > 0: credit_pb(user, winnings)
    await save_place_bucks()
    await push_pb_update(user)
    detail = "bust" if psc > 21 else f"{psc} vs dealer {dsc}"
    await broadcast_casino_result(user, "Blackjack", bet, winnings, detail)
    try:
        await unlock_achievement(user, "casino_first")
        if outcome == "win": await unlock_achievement(user, "casino_bj_win")
    except Exception: pass
    return outcome, winnings, psc, dsc

async def casino_blackjack_handler(request):
    """One endpoint with action=start|hit|stand."""
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    action = (data.get("action") or "").strip().lower()
    ulow = user.lower()
    if action == "start":
        if ulow in bj_games and not bj_games[ulow].get("done"):
            return web.json_response({"error": "Finish your current hand first (hit or stand)"}, status=400)
        if not check_rate_limit(user, "bj_start", 30, 60):
            return web.json_response({"error": "Too many blackjack starts (30/min)"}, status=429)
        try: amount = int(data.get("amount", 0))
        except: return web.json_response({"error": "Invalid bet"}, status=400)
        if amount < 1: return web.json_response({"error": "Bet must be at least 1 $"}, status=400)
        if amount > MAX_CASINO_BET: return web.json_response({"error": f"Max bet is {MAX_CASINO_BET} $"}, status=400)
        if not spend_pb(user, amount):
            return web.json_response({"error": "Not enough PlaceBux"}, status=400)
        deck = list(range(52))
        secrets.SystemRandom().shuffle(deck)

        player = [deck.pop(), deck.pop()]
        dealer = [deck.pop(), deck.pop()]
        game = {"deck": deck, "player": player, "dealer": dealer, "bet": amount, "done": False}
        bj_games[ulow] = game
        psc = _bj_score(player); dsc_up = _bj_score([dealer[0]])

        if psc == 21:
            if _bj_score(dealer) == 21:

                game["done"] = True
                credit_pb(user, amount); await save_place_bucks(); await push_pb_update(user)
                await broadcast_casino_result(user, "Blackjack", amount, amount, "double 21 push")
                return web.json_response({"ok": True, "phase": "done", "player": _bj_view(player), "dealer": _bj_view(dealer), "player_score": 21, "dealer_score": 21, "outcome": "push", "winnings": amount, "bet": amount, "balance": get_pb(user)})
            else:
                game["done"] = True
                pay = int(amount * 2.5)
                credit_pb(user, pay); await save_place_bucks(); await push_pb_update(user)
                await broadcast_casino_result(user, "Blackjack", amount, pay, "NATURAL 21")
                return web.json_response({"ok": True, "phase": "done", "player": _bj_view(player), "dealer": _bj_view(dealer), "player_score": 21, "dealer_score": _bj_score(dealer), "outcome": "blackjack", "winnings": pay, "bet": amount, "balance": get_pb(user)})
        return web.json_response({"ok": True, "phase": "player", "player": _bj_view(player), "dealer_up": _bj_label(dealer[0]), "player_score": psc, "dealer_up_score": dsc_up, "bet": amount, "balance": get_pb(user)})

    game = bj_games.get(ulow)
    if not game or game.get("done"):
        return web.json_response({"error": "No active blackjack game - deal first"}, status=400)
    if action == "hit":
        game["player"].append(game["deck"].pop())
        psc = _bj_score(game["player"])
        if psc > 21:
            game["done"] = True
            outcome, winnings, _, dsc = await _bj_resolve(user, game)
            return web.json_response({"ok": True, "phase": "done", "player": _bj_view(game["player"]), "dealer": _bj_view(game["dealer"]), "player_score": psc, "dealer_score": dsc, "outcome": "bust", "winnings": 0, "bet": game["bet"], "balance": get_pb(user)})
        return web.json_response({"ok": True, "phase": "player", "player": _bj_view(game["player"]), "dealer_up": _bj_label(game["dealer"][0]), "player_score": psc, "bet": game["bet"], "balance": get_pb(user)})
    if action == "stand":
        game["done"] = True
        while _bj_score(game["dealer"]) < 17:
            game["dealer"].append(game["deck"].pop())
        outcome, winnings, psc, dsc = await _bj_resolve(user, game)
        return web.json_response({"ok": True, "phase": "done", "player": _bj_view(game["player"]), "dealer": _bj_view(game["dealer"]), "player_score": psc, "dealer_score": dsc, "outcome": outcome, "winnings": winnings, "bet": game["bet"], "balance": get_pb(user)})
    return web.json_response({"error": "Unknown action"}, status=400)

uno_rooms = {}
UNO_FORFEIT_SECONDS = 12

def _uno_new_deck():
    deck = []
    for color in ("r", "y", "g", "b"):
        deck.append({"color": color, "value": "0"})
        for v in range(1, 10):
            deck.append({"color": color, "value": str(v)})
            deck.append({"color": color, "value": str(v)})
        for a in ("skip", "reverse", "draw2"):
            deck.append({"color": color, "value": a})
            deck.append({"color": color, "value": a})
    for _ in range(4):
        deck.append({"color": "w", "value": "wild"})
        deck.append({"color": "w", "value": "wild4"})
    secrets.SystemRandom().shuffle(deck)
    return deck

def _uno_can_play(card, top, current_color, pending_draws, pending_kind, stacking):
    if pending_draws > 0:
        if not stacking: return False
        if pending_kind == "draw2" and card["value"] == "draw2": return True
        if pending_kind == "wild4" and card["value"] == "wild4": return True
        return False
    if card["color"] == "w": return True
    if card["color"] == current_color: return True
    if card["value"] == top["value"] and top["color"] != "w": return True
    return False

def _uno_advance(room, skip=False):
    n = len(room["players"])
    step = room["direction"] * (2 if skip else 1)
    room["current"] = (room["current"] + step) % n

def _uno_draw_cards(room, player_idx, n):
    for _ in range(n):
        if not room["deck"]:
            if len(room["discard"]) <= 1: return
            top = room["discard"].pop()
            room["deck"] = room["discard"]
            secrets.SystemRandom().shuffle(room["deck"])
            room["discard"] = [top]
        room["players"][player_idx]["hand"].append(room["deck"].pop())

def _uno_public_state(room, for_player):
    players_info = []
    for i, p in enumerate(room["players"]):
        players_info.append({"name": p["name"], "is_ai": p["is_ai"], "hand_count": len(p["hand"]), "connected": p.get("connected", True)})
    me = next((i for i, p in enumerate(room["players"]) if p["name"].lower() == for_player.lower()), None)
    is_spectator = me is None and for_player and any(s.lower() == for_player.lower() for s in room.get("spectators", []))
    state = {
        "room_id": room["id"], "phase": room["phase"], "players": players_info,
        "current": room["current"], "direction": room["direction"],
        "current_color": room["current_color"],
        "top": room["discard"][-1] if room["discard"] else None,
        "pending_draws": room["pending_draws"], "pending_kind": room["pending_kind"],
        "settings": room["settings"], "creator": room["creator"],
        "my_index": me,
        "my_hand": room["players"][me]["hand"] if me is not None else [],
        "winner": room.get("winner"),
        "pool": room.get("pool", 0),
        "spectator": is_spectator,
        "spectator_count": len(room.get("spectators", [])),
    }
    return state

UNO_TURN_TIMEOUT_SECONDS = 60

async def _uno_turn_timeout_watcher(rid):
    """Wakes up UNO_TURN_TIMEOUT_SECONDS after a state push. If the same player is
    still on the same turn (last_action_at unchanged), force them to draw and
    advance. Stale watchers (state already moved on) exit harmlessly."""
    room = uno_rooms.get(rid)
    if not room or room["phase"] != "playing": return
    snapshot_ts = room["last_action_at"]
    snapshot_idx = room["current"]
    snapshot_player = room["players"][snapshot_idx]["name"]
    try: await asyncio.sleep(UNO_TURN_TIMEOUT_SECONDS)
    except asyncio.CancelledError: return
    room = uno_rooms.get(rid)
    if not room or room["phase"] != "playing": return
    if room["last_action_at"] != snapshot_ts: return
    if room["current"] != snapshot_idx: return
    p = room["players"][snapshot_idx]
    if p.get("is_ai"): return
    await _uno_play_one_ai_move(room, snapshot_idx)
    payload = {"type": "uno_chat", "room_id": rid, "msg": {"from": "system", "text": f"{snapshot_player} took too long - AI played their turn.", "time": int(time.time()), "spectator": True}}
    for pp in room["players"]:
        if not pp["is_ai"]:
            try: await notify_social(pp["name"], payload)
            except: pass
    for sname in list(room.get("spectators", [])):
        try: await notify_social(sname, payload)
        except: pass
    await _uno_push_state(room)
    if room["phase"] == "playing" and room["players"][room["current"]]["is_ai"]:
        asyncio.create_task(_uno_ai_turn(room))

async def _uno_push_state(room):
    for p in room["players"]:
        if p["is_ai"]: continue
        try:
            await notify_social(p["name"], {"type": "uno_state", "state": _uno_public_state(room, p["name"])})
        except: pass
    for sname in list(room.get("spectators", [])):
        try:
            await notify_social(sname, {"type": "uno_state", "state": _uno_public_state(room, sname)})
        except: pass
    if room.get("phase") == "playing" and not room["players"][room["current"]].get("is_ai"):
        asyncio.create_task(_uno_turn_timeout_watcher(room["id"]))

async def _uno_play_one_ai_move(room, player_idx):
    """Pick and execute a single AI-style move for the given player. Used by AI
    bots taking their natural turn and by the turn-timeout watcher to play *for*
    a human who didn't act in time (so they can't dodge their hand by stalling).
    Caller is responsible for pushing state afterwards."""
    p = room["players"][player_idx]
    top = room["discard"][-1]
    stacking_setting = room["settings"].get("stacking", False)
    idx = next((i for i, c in enumerate(p["hand"]) if _uno_can_play(c, top, room["current_color"], room["pending_draws"], room["pending_kind"], stacking_setting)), None)
    if idx is None:
        if room["pending_draws"] > 0:
            _uno_draw_cards(room, player_idx, room["pending_draws"])
            room["pending_draws"] = 0; room["pending_kind"] = None
            _uno_advance(room)
            room["last_action_at"] = time.time()
            return
        if room["settings"].get("draw_till"):
            drew = 0; max_draws = 30
            new_idx = None
            while drew < max_draws:
                before = len(p["hand"])
                _uno_draw_cards(room, player_idx, 1)
                if len(p["hand"]) == before: break
                drew += 1
                if _uno_can_play(p["hand"][-1], top, room["current_color"], room["pending_draws"], room["pending_kind"], stacking_setting):
                    new_idx = len(p["hand"]) - 1
                    break
            if new_idx is None:
                _uno_advance(room)
                room["last_action_at"] = time.time()
                return
            idx = new_idx
        else:
            _uno_draw_cards(room, player_idx, 1)
            _uno_advance(room)
            room["last_action_at"] = time.time()
            return
    color = None
    if p["hand"][idx]["color"] == "w":
        counts = {"r": 0, "y": 0, "g": 0, "b": 0}
        for c in p["hand"]:
            if c["color"] in counts: counts[c["color"]] += 1
        color = max(counts, key=lambda k: counts[k]) if any(counts.values()) else secrets.choice(["r", "y", "g", "b"])
    await _uno_apply_play(room, player_idx, idx, color)

async def _uno_ai_turn(room):
    while not room.get("winner") and room["players"][room["current"]]["is_ai"]:
        await asyncio.sleep(0.6)
        await _uno_play_one_ai_move(room, room["current"])
        await _uno_push_state(room)

async def _uno_apply_play(room, player_idx, card_idx, chosen_color):
    await _uno_apply_play_multi(room, player_idx, [card_idx], chosen_color)

async def _uno_apply_play_multi(room, player_idx, card_idxs, chosen_color):
    """Plays one or more cards from the player's hand on a single turn.
    All cards after the first must share the same value as the anchor (caller
    is responsible for validating that). Action-card effects stack by count:
    N skips skip N players, N draw2s force the next player to draw 2*N, etc."""
    p = room["players"][player_idx]
    cards = [p["hand"][i] for i in card_idxs]
    for i in sorted(card_idxs, reverse=True):
        p["hand"].pop(i)
    for c in cards:
        room["discard"].append(c)
    room["last_action_at"] = time.time()
    last_card = cards[-1]
    if last_card["color"] == "w":
        room["current_color"] = chosen_color or "r"
    else:
        room["current_color"] = last_card["color"]
    if len(p["hand"]) == 0:
        room["phase"] = "done"
        room["winner"] = p["name"]
        await _uno_finalize(room)
        return
    anchor_value = cards[0]["value"]
    n = len(cards)
    if anchor_value == "skip":
        for _ in range(n):
            _uno_advance(room, skip=True)
    elif anchor_value == "reverse":
        for _ in range(n):
            room["direction"] *= -1
        if len(room["players"]) == 2 and (n % 2 == 1):
            _uno_advance(room, skip=True)
        else:
            _uno_advance(room)
    elif anchor_value == "draw2":
        room["pending_draws"] += 2 * n; room["pending_kind"] = "draw2"
        _uno_advance(room)
    elif anchor_value == "wild4":
        room["pending_draws"] += 4 * n; room["pending_kind"] = "wild4"
        _uno_advance(room)
    else:
        room["pending_draws"] = 0; room["pending_kind"] = None
        _uno_advance(room)

async def _uno_finalize(room):
    pool = room.get("pool", 0)
    winner = room.get("winner")
    if winner and pool > 0:
        credit_pb(winner, pool)
        await save_place_bucks()
        await push_pb_update(winner)
        await broadcast_casino_result(winner, "UNO", room["bet_per_human"], pool, f"won pot of {pool}")
    for p in room["players"]:
        if p["is_ai"]: continue
        if winner and p["name"].lower() != winner.lower():
            await broadcast_casino_result(p["name"], "UNO", room["bet_per_human"], 0, f"lost to {winner}")
    asyncio.get_event_loop().call_later(60, lambda: uno_rooms.pop(room["id"], None))

async def uno_forfeit(user):
    ulow = user.lower()
    for rid, room in list(uno_rooms.items()):
        if room["phase"] not in ("lobby", "playing"): continue
        idx = next((i for i, p in enumerate(room["players"]) if not p["is_ai"] and p["name"].lower() == ulow), None)
        if idx is None: continue
        if room["phase"] == "lobby":
            removed = room["players"].pop(idx)
            bet = room["bet_per_human"]
            if bet > 0:
                # Refund the leaver AND take their stake back out of the pot, otherwise join/leave inflates it.
                credit_pb(user, bet)
                room["pool"] = max(0, room.get("pool", 0) - bet)
            if room["players"]:
                if room["creator"].lower() == ulow:
                    nh = next((p for p in room["players"] if not p["is_ai"]), None)
                    if nh: room["creator"] = nh["name"]
                    else:
                        uno_rooms.pop(rid, None)
                        if bet > 0: await save_place_bucks(); await push_pb_update(user)
                        continue
                if bet > 0: await save_place_bucks(); await push_pb_update(user)
                await _uno_push_state(room)
            else:
                uno_rooms.pop(rid, None)
                if bet > 0: await save_place_bucks(); await push_pb_update(user)
        else:
            room["players"][idx]["connected"] = False
            room["players"][idx]["forfeited"] = True
            humans_left = [p for p in room["players"] if not p["is_ai"] and not p.get("forfeited")]
            if len(humans_left) == 0:
                room["phase"] = "done"; room["winner"] = None
                uno_rooms.pop(rid, None)
            elif len(humans_left) + sum(1 for p in room["players"] if p["is_ai"]) <= 1:
                room["phase"] = "done"
                room["winner"] = humans_left[0]["name"] if humans_left else None
                await _uno_finalize(room)
            else:
                if room["current"] == idx:
                    _uno_advance(room)
                await _uno_push_state(room)
                if room["players"][room["current"]]["is_ai"]:
                    asyncio.create_task(_uno_ai_turn(room))

ROOM_LOBBY_TTL = 30 * 60
MAX_OPEN_ROOMS = 300

def _gc_stale_lobby_rooms():
    """Refund and drop UNO/Battle rooms that sat in the lobby phase too long. Returns the names that were refunded."""
    now = time.time(); refunded = []
    for rid, r in list(uno_rooms.items()):
        if r["phase"] == "lobby" and now - r.get("created_at", r.get("last_action_at", now)) > ROOM_LOBBY_TTL:
            bet = r.get("bet_per_human", 0)
            if bet > 0:
                for p in r["players"]:
                    if not p["is_ai"]: credit_pb(p["name"], bet); refunded.append(p["name"])
            uno_rooms.pop(rid, None)
    for rid, r in list(battle_rooms.items()):
        if r["phase"] == "lobby" and now - r.get("created_at", r.get("last_action_at", now)) > ROOM_LOBBY_TTL:
            if r["bet"] > 0:
                for d in r["drawers"]: credit_pb(d, r["bet"]); refunded.append(d)
            battle_rooms.pop(rid, None)
    return refunded

async def _room_create_guard(user, rooms, open_phases):
    """Rate limit, drop stale lobby rooms (refunding stakes), and cap rooms per user and overall."""
    if not check_rate_limit(user, "room_create", 6, 60):
        return web.json_response({"error": "Slow down - too many rooms created."}, status=429)
    stale = _gc_stale_lobby_rooms()
    if stale:
        await save_place_bucks()
        for n in set(stale): await push_pb_update(n)
    if len(rooms) >= MAX_OPEN_ROOMS:
        return web.json_response({"error": "Too many open rooms right now - try again shortly."}, status=503)
    if any(r["creator"].lower() == user.lower() and r["phase"] in open_phases for r in rooms.values()):
        return web.json_response({"error": "You already have an open room - finish or leave it first."}, status=400)
    return None

async def uno_create_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    _blocked = await _room_create_guard(user, uno_rooms, ("lobby", "playing"))
    if _blocked is not None: return _blocked
    try:
        bet = int(data.get("bet", 0))
        max_players = max(2, min(4, int(data.get("max_players", 2))))
        ai_count = max(0, min(max_players - 1, int(data.get("ai_count", 0))))
        stacking = bool(data.get("stacking", False))
        jump_ins = bool(data.get("jump_ins", False))
        multi_color = bool(data.get("multi_color", False))
        draw_till = bool(data.get("draw_till", False))
    except: return web.json_response({"error": "Invalid settings"}, status=400)
    if bet < 0: return web.json_response({"error": "Bet must be >= 0"}, status=400)
    if bet > MAX_CASINO_BET: return web.json_response({"error": f"Max UNO bet is {MAX_CASINO_BET} $"}, status=400)
    if bet > 0 and not spend_pb(user, bet):
        return web.json_response({"error": "Not enough PlaceBux"}, status=400)
    rid = secrets.token_hex(5)
    players = [{"name": user, "hand": [], "is_ai": False, "connected": True}]
    for i in range(ai_count):
        players.append({"name": f"AI Bot {i+1}", "hand": [], "is_ai": True, "connected": True})
    uno_rooms[rid] = {
        "id": rid, "creator": user, "players": players, "phase": "lobby",
        "settings": {"max_players": max_players, "ai_count": ai_count, "stacking": stacking, "jump_ins": jump_ins, "multi_color": multi_color, "draw_till": draw_till, "bet": bet},
        "deck": [], "discard": [], "current": 0, "direction": 1, "current_color": None,
        "pending_draws": 0, "pending_kind": None, "bet_per_human": bet, "pool": bet if bet > 0 else 0, "created_at": time.time(),
        "started_at": None, "last_action_at": time.time(),
        "spectators": [],
    }
    await save_place_bucks(); await push_pb_update(user)
    return web.json_response({"ok": True, "room_id": rid, "state": _uno_public_state(uno_rooms[rid], user)})

async def uno_list_handler(request):
    out = []
    for r in uno_rooms.values():
        if r["phase"] not in ("lobby", "playing"): continue
        out.append({
            "room_id": r["id"], "creator": r["creator"],
            "players": [p["name"] for p in r["players"]],
            "max_players": r["settings"]["max_players"],
            "bet": r["settings"]["bet"], "stacking": r["settings"]["stacking"],
            "phase": r["phase"], "pool": r.get("pool", 0),
            "spectators": len(r.get("spectators", [])),
        })
    return web.json_response({"rooms": out})

async def uno_say_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    text = (data.get("text") or "").strip()[:200]
    if not text: return web.json_response({"error": "Empty"}, status=400)
    room = uno_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    ulow = user.lower()
    is_player = any(p["name"].lower() == ulow for p in room["players"])
    is_spec = any(s.lower() == ulow for s in room.get("spectators", []))
    if not (is_player or is_spec):
        return web.json_response({"error": "Not in this room"}, status=403)
    if not check_rate_limit(user, "uno_say", 5, 5):
        return web.json_response({"error": "Slow down."}, status=429)
    chat_msg = {"from": user, "text": text, "spectator": is_spec, "time": time.time()}
    payload = {"type": "uno_chat", "room_id": rid, "msg": chat_msg}
    for p in room["players"]:
        if not p["is_ai"]:
            try: await notify_social(p["name"], payload)
            except: pass
    for sname in list(room.get("spectators", [])):
        try: await notify_social(sname, payload)
        except: pass
    return web.json_response({"ok": True})

async def uno_spectate_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if any(p["name"].lower() == user.lower() for p in room["players"]):
        return web.json_response({"error": "You're a player in this room, not a spectator"}, status=400)
    if not any(s.lower() == user.lower() for s in room.get("spectators", [])):
        room.setdefault("spectators", []).append(user)
    await _uno_push_state(room)
    return web.json_response({"ok": True, "state": _uno_public_state(room, user)})

async def uno_unspectate_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room: return web.json_response({"ok": True})
    room["spectators"] = [s for s in room.get("spectators", []) if s.lower() != user.lower()]
    await _uno_push_state(room)
    return web.json_response({"ok": True})

async def uno_join_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["phase"] != "lobby": return web.json_response({"error": "Game already started"}, status=400)
    if any(p["name"].lower() == user.lower() for p in room["players"]):
        return web.json_response({"ok": True, "room_id": rid, "state": _uno_public_state(room, user)})
    if len(room["players"]) >= room["settings"]["max_players"]:
        return web.json_response({"error": "Room is full"}, status=400)
    bet = room["settings"]["bet"]
    if bet > 0 and not spend_pb(user, bet):
        return web.json_response({"error": "Not enough PlaceBux"}, status=400)
    room["players"].append({"name": user, "hand": [], "is_ai": False, "connected": True})
    room["pool"] += bet
    await save_place_bucks(); await push_pb_update(user)
    await _uno_push_state(room)
    return web.json_response({"ok": True, "room_id": rid, "state": _uno_public_state(room, user)})

async def uno_start_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["creator"].lower() != user.lower():
        return web.json_response({"error": "Only the creator can start"}, status=403)
    if room["phase"] != "lobby": return web.json_response({"error": "Already started"}, status=400)
    if len(room["players"]) < 2: return web.json_response({"error": "Need at least 2 players"}, status=400)
    bet = room["settings"].get("bet", 0)
    room["deck"] = _uno_new_deck()
    for p in room["players"]: p["hand"] = []
    for _ in range(7):
        for i in range(len(room["players"])):
            room["players"][i]["hand"].append(room["deck"].pop())
    while True:
        top = room["deck"].pop()
        if top["color"] != "w" and top["value"] not in ("skip", "reverse", "draw2"):
            room["discard"] = [top]; break
        room["deck"].insert(0, top)
    room["current_color"] = room["discard"][-1]["color"]
    room["current"] = 0
    room["direction"] = 1
    room["pending_draws"] = 0
    room["pending_kind"] = None
    room["phase"] = "playing"
    room["started_at"] = time.time()
    room["last_action_at"] = time.time()
    await _uno_push_state(room)
    if room["players"][room["current"]]["is_ai"]:
        asyncio.create_task(_uno_ai_turn(room))
    return web.json_response({"ok": True, "state": _uno_public_state(room, user)})

async def uno_play_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room or room["phase"] != "playing":
        return web.json_response({"error": "Not in a playing room"}, status=400)
    idx = next((i for i, p in enumerate(room["players"]) if p["name"].lower() == user.lower()), None)
    if idx is None: return web.json_response({"error": "Not in room"}, status=403)
    if idx != room["current"]: return web.json_response({"error": "Not your turn"}, status=400)
    raw_idxs = data.get("card_idxs")
    if isinstance(raw_idxs, list) and raw_idxs:
        try: card_idxs = [int(x) for x in raw_idxs]
        except: return web.json_response({"error": "Invalid card indices"}, status=400)
    else:
        try: card_idxs = [int(data.get("card_idx", -1))]
        except: return web.json_response({"error": "Invalid card index"}, status=400)
    if len(card_idxs) != len(set(card_idxs)):
        return web.json_response({"error": "Duplicate card indices"}, status=400)
    hand = room["players"][idx]["hand"]
    for ci in card_idxs:
        if ci < 0 or ci >= len(hand):
            return web.json_response({"error": "Invalid card index"}, status=400)
    anchor = hand[card_idxs[0]]
    top = room["discard"][-1]
    if not _uno_can_play(anchor, top, room["current_color"], room["pending_draws"], room["pending_kind"], room["settings"].get("stacking", False)):
        return web.json_response({"error": "That card can't be played"}, status=400)
    multi_color = bool(room["settings"].get("multi_color"))
    if len(card_idxs) > 1:
        if anchor["color"] == "w":
            return web.json_response({"error": "Wild cards can't be stacked"}, status=400)
        for ci in card_idxs[1:]:
            c = hand[ci]
            if c["color"] == "w" or c["value"] != anchor["value"]:
                return web.json_response({"error": "Stacked cards must share the same value (and can't be wild)"}, status=400)
            if not multi_color and c["color"] != anchor["color"]:
                return web.json_response({"error": "Cross-color stacking is off in this room"}, status=400)
    chosen_color = (data.get("color") or "").strip().lower()
    if anchor["color"] == "w" and chosen_color not in ("r", "y", "g", "b"):
        return web.json_response({"error": "Wild needs a color (r/y/g/b)"}, status=400)
    await _uno_apply_play_multi(room, idx, card_idxs, chosen_color if anchor["color"] == "w" else None)
    await _uno_push_state(room)
    if room["phase"] == "playing" and room["players"][room["current"]]["is_ai"]:
        asyncio.create_task(_uno_ai_turn(room))
    return web.json_response({"ok": True, "state": _uno_public_state(room, user)})

async def uno_jump_in_handler(request):
    """House rule: if a player holds an EXACT match (same color AND same value) of
    the current discard top, they can play it out of turn, becoming the current
    player. Wilds can't be jumped (no color match) and pending +2/+4 stacks block
    jump-ins so the targeted player can't dodge their draw with a third party's card.

    Accepts a single `card_idx` or a list `card_idxs`. When multiple are provided
    all must share the exact same color+value as the discard top (so you can
    jump-in and stack all your matching cards in one out-of-turn move)."""
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room or room["phase"] != "playing":
        return web.json_response({"error": "Not in a playing room"}, status=400)
    if not room["settings"].get("jump_ins"):
        return web.json_response({"error": "Jump-ins aren't enabled in this room"}, status=400)
    if room.get("pending_draws"):
        return web.json_response({"error": "Can't jump in while there are pending draws"}, status=400)
    idx = next((i for i, p in enumerate(room["players"]) if p["name"].lower() == user.lower()), None)
    if idx is None: return web.json_response({"error": "Not in room"}, status=403)
    if idx == room["current"]:
        return web.json_response({"error": "It's your turn already, just play normally"}, status=400)
    raw_idxs = data.get("card_idxs")
    if isinstance(raw_idxs, list) and raw_idxs:
        try: card_idxs = [int(x) for x in raw_idxs]
        except: return web.json_response({"error": "Invalid card indices"}, status=400)
    else:
        try: card_idxs = [int(data.get("card_idx", -1))]
        except: return web.json_response({"error": "Invalid card index"}, status=400)
    if len(card_idxs) != len(set(card_idxs)):
        return web.json_response({"error": "Duplicate card indices"}, status=400)
    hand = room["players"][idx]["hand"]
    for ci in card_idxs:
        if ci < 0 or ci >= len(hand):
            return web.json_response({"error": "Invalid card index"}, status=400)
    top = room["discard"][-1]
    for ci in card_idxs:
        c = hand[ci]
        if c["color"] == "w" or c["color"] != top["color"] or c["value"] != top["value"]:
            return web.json_response({"error": "Every jump-in card must be an EXACT color+value match (no wilds)"}, status=400)
    room["current"] = idx
    await _uno_apply_play_multi(room, idx, card_idxs, None)
    await _uno_push_state(room)
    if room["phase"] == "playing" and room["players"][room["current"]]["is_ai"]:
        asyncio.create_task(_uno_ai_turn(room))
    return web.json_response({"ok": True, "state": _uno_public_state(room, user)})

def _uno_mod_allowed(user):
    return bool(user) and (is_admin(user) or user.lower() == "cleanup")

async def uno_peek_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not _uno_mod_allowed(user): return web.json_response({"error": "Forbidden"}, status=403)
    rid = request.query.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    hands = [{"name": p["name"], "is_ai": p.get("is_ai", False), "hand": p.get("hand", [])} for p in room["players"]]
    return web.json_response({"ok": True, "players": hands, "top": room["discard"][-1] if room.get("discard") else None, "current_color": room.get("current_color")})

async def uno_modify_hand_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not _uno_mod_allowed(user): return web.json_response({"error": "Forbidden"}, status=403)
    rid = data.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    idx = next((i for i, p in enumerate(room["players"]) if p["name"].lower() == user.lower()), None)
    if idx is None: return web.json_response({"error": "Not in room"}, status=403)
    action = (data.get("action") or "").strip().lower()
    hand = room["players"][idx]["hand"]
    if action == "replace":
        try: card_idx = int(data.get("card_idx", -1))
        except: return web.json_response({"error": "Invalid card index"}, status=400)
        color = (data.get("color") or "").strip().lower()
        value = (data.get("value") or "").strip().lower()
        if color not in ("r", "y", "g", "b", "w"): return web.json_response({"error": "Bad color"}, status=400)
        valid_values = {"0","1","2","3","4","5","6","7","8","9","skip","reverse","draw2","wild","wild4"}
        if value not in valid_values: return web.json_response({"error": "Bad value"}, status=400)
        if color == "w" and value not in ("wild", "wild4"): return web.json_response({"error": "Wild color requires wild value"}, status=400)
        if color != "w" and value in ("wild", "wild4"): return web.json_response({"error": "Non-wild color can't have wild value"}, status=400)
        if card_idx < 0 or card_idx >= len(hand):
            return web.json_response({"error": "Invalid card index"}, status=400)
        hand[card_idx] = {"color": color, "value": value}
    elif action == "add":
        color = (data.get("color") or "").strip().lower()
        value = (data.get("value") or "").strip().lower()
        if color not in ("r", "y", "g", "b", "w"): return web.json_response({"error": "Bad color"}, status=400)
        valid_values = {"0","1","2","3","4","5","6","7","8","9","skip","reverse","draw2","wild","wild4"}
        if value not in valid_values: return web.json_response({"error": "Bad value"}, status=400)
        hand.append({"color": color, "value": value})
    elif action == "drop":
        try: card_idx = int(data.get("card_idx", -1))
        except: return web.json_response({"error": "Invalid card index"}, status=400)
        if card_idx < 0 or card_idx >= len(hand):
            return web.json_response({"error": "Invalid card index"}, status=400)
        hand.pop(card_idx)
    else:
        return web.json_response({"error": "Bad action (replace|add|drop)"}, status=400)
    await _uno_push_state(room)
    return web.json_response({"ok": True, "state": _uno_public_state(room, user)})

async def uno_draw_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room or room["phase"] != "playing":
        return web.json_response({"error": "Not in a playing room"}, status=400)
    idx = next((i for i, p in enumerate(room["players"]) if p["name"].lower() == user.lower()), None)
    if idx is None or idx != room["current"]:
        return web.json_response({"error": "Not your turn"}, status=400)
    if room["pending_draws"] > 0:
        _uno_draw_cards(room, idx, room["pending_draws"])
        room["pending_draws"] = 0; room["pending_kind"] = None
        _uno_advance(room)
    elif room["settings"].get("draw_till"):
        p = room["players"][idx]
        top = room["discard"][-1]
        stacking_setting = room["settings"].get("stacking", False)
        drew = 0
        max_draws = 30
        while drew < max_draws:
            before = len(p["hand"])
            _uno_draw_cards(room, idx, 1)
            if len(p["hand"]) == before:
                break
            drew += 1
            new_card = p["hand"][-1]
            if _uno_can_play(new_card, top, room["current_color"], room["pending_draws"], room["pending_kind"], stacking_setting):
                break
        any_playable = any(_uno_can_play(c, top, room["current_color"], room["pending_draws"], room["pending_kind"], stacking_setting) for c in p["hand"])
        if not any_playable:
            _uno_advance(room)
    else:
        _uno_draw_cards(room, idx, 1)
        _uno_advance(room)
    await _uno_push_state(room)
    if room["phase"] == "playing" and room["players"][room["current"]]["is_ai"]:
        asyncio.create_task(_uno_ai_turn(room))
    return web.json_response({"ok": True, "state": _uno_public_state(room, user)})

async def uno_leave_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    if rid not in uno_rooms:
        return web.json_response({"ok": True})
    await uno_forfeit(user)
    return web.json_response({"ok": True})

async def uno_state_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = request.query.get("room_id", "")
    room = uno_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    return web.json_response({"ok": True, "state": _uno_public_state(room, user)})

# ---------------------------------------------------------------------------------------------------------
# CHESS (casino). Every rule, move check, clock and payout lives here on the server. The client only sends
# "from/to" squares and draws whatever state it is given; it never decides legality, results or money.
# ---------------------------------------------------------------------------------------------------------
try:
    import chess
except Exception as _e:          # a missing dependency must not take the whole server down
    chess = None
    print(f"chess disabled: python-chess not importable ({_e})")

chess_rooms = {}
CHESS_TIME_CONTROLS = {"3+2": (180, 2), "5+3": (300, 3), "10+5": (600, 5), "15+10": (900, 10)}   # seconds: base + increment
CHESS_AI_MAX_BET = 500            # bets against the bot are capped lower: a strong player beats it for profit
CHESS_AI_PAYOUT = {1: 1.2, 2: 1.5, 3: 1.8}   # total returned on a win vs AI level 1/2/3 (stake included). Draw refunds, loss forfeits.
CHESS_AI_BETS_PER_HOUR = 6        # how many bet-carrying AI games one account may start per hour
CHESS_AI_NAMES = {1: "Chess AI (Easy)", 2: "Chess AI (Medium)", 3: "Chess AI (Hard)"}
CHESS_FIRST_MOVE_SECONDS = 90     # a side never made its first move: game is aborted and stakes refunded
CHESS_ROOM_KEEP_SECONDS = 120
CHESS_LOBBY_TTL = 30 * 60
CHESS_MAX_ROOMS = 300
_chess_engine_sem = None

# ---- the AI (small alpha-beta engine on top of python-chess; wall-clock capped so it can't hog the server) ----
_CE_VAL = {1: 100, 2: 320, 3: 330, 4: 500, 5: 900, 6: 0}   # pawn knight bishop rook queen king (python-chess piece type numbers)
_CE_MATE = 100000

class _ChessTimeout(Exception): pass

def _ce_eval(b):
    """Static score in centipawns from the point of view of the side to move."""
    score = 0
    non_pawn = 0
    kings = {}
    for sq, pc in b.piece_map().items():
        f = chess.square_file(sq); r = chess.square_rank(sq)
        if not pc.color: r = 7 - r                      # r = how far the piece has advanced for its own side
        cen = 3 - int(max(abs(f - 3.5), abs(r - 3.5)))  # 0 (edge) .. 3 (middle)
        t = pc.piece_type
        v = _CE_VAL[t]
        if t == 1: v += r * 8 + cen * 3
        elif t == 2: v += cen * 12
        elif t == 3: v += cen * 6
        elif t == 4: v += (12 if r == 6 else 0)
        elif t == 5: v += cen * 2
        else: kings[pc.color] = sq
        if t not in (1, 6): non_pawn += _CE_VAL[t]
        score += v if pc.color else -v
    endgame = non_pawn < 2600
    for col, sq in kings.items():
        f = chess.square_file(sq); r = chess.square_rank(sq)
        cen = 3 - int(max(abs(f - 3.5), abs(r - 3.5)))
        rr = r if col else 7 - r
        k = (cen * 10) if endgame else (-rr * 12 - cen * 4)
        score += k if col else -k
    if endgame and len(kings) == 2 and abs(score) > 300:
        # winning side: drive the enemy king to the edge and bring our king closer, otherwise mate never happens
        win = chess.WHITE if score > 0 else chess.BLACK
        lk, wk = kings[not win], kings[win]
        edge = 3 - int(max(abs(chess.square_file(lk) - 3.5), abs(chess.square_rank(lk) - 3.5)))
        dist = abs(chess.square_file(lk) - chess.square_file(wk)) + abs(chess.square_rank(lk) - chess.square_rank(wk))
        bonus = (3 - edge) * 12 + (14 - dist) * 4
        score += bonus if win else -bonus
    return score if b.turn else -score

def _ce_order(b, moves):
    def key(m):
        s = 0
        if b.is_capture(m):
            victim = b.piece_type_at(m.to_square) or 1   # en passant: the target square is empty, the victim is a pawn
            attacker = b.piece_type_at(m.from_square) or 1
            s = 10000 + 10 * _CE_VAL[victim] - _CE_VAL[attacker]
        if m.promotion: s += 9000 + _CE_VAL[m.promotion]
        return -s
    moves.sort(key=key)

def _ce_tick(st):
    st["n"] += 1
    if (st["n"] & 127) == 0 and time.monotonic() > st["deadline"]:
        raise _ChessTimeout()

def _ce_quiesce(b, alpha, beta, st, qd):
    _ce_tick(st)
    stand = _ce_eval(b)
    if stand >= beta: return beta
    if stand > alpha: alpha = stand
    if qd >= 6: return alpha
    moves = [m for m in b.legal_moves if b.is_capture(m) or m.promotion]
    _ce_order(b, moves)
    for m in moves:
        b.push(m)
        s = -_ce_quiesce(b, -beta, -alpha, st, qd + 1)
        b.pop()
        if s >= beta: return beta
        if s > alpha: alpha = s
    return alpha

def _ce_negamax(b, depth, alpha, beta, ply, st):
    _ce_tick(st)
    moves = list(b.legal_moves)
    if not moves:
        return -(_CE_MATE - ply) if b.is_check() else 0
    if depth <= 0:
        return _ce_quiesce(b, alpha, beta, st, 0)
    _ce_order(b, moves)
    for m in moves:
        b.push(m)
        s = -_ce_negamax(b, depth - 1, -beta, -alpha, ply + 1, st)
        b.pop()
        if s >= beta: return beta
        if s > alpha: alpha = s
    return alpha

# level -> (max depth, seconds budget, score noise in centipawns, chance of a plain random move)
_CE_LEVELS = {1: (1, 0.4, 140, 0.12), 2: (2, 1.0, 25, 0.0), 3: (4, 2.2, 0, 0.0)}

def _chess_pick_move(board, level):
    """Runs in a worker thread. Returns a legal chess.Move (the board must have at least one)."""
    depth_max, budget, noise, p_random = _CE_LEVELS.get(level, _CE_LEVELS[2])
    legal = list(board.legal_moves)
    if len(legal) == 1: return legal[0]
    if p_random and random.random() < p_random: return random.choice(legal)
    st = {"n": 0, "deadline": time.monotonic() + budget}
    b = board.copy()
    best = random.choice(legal)
    ordered = legal[:]
    random.shuffle(ordered)          # equal-scoring moves then come out in varying order, so games differ
    _ce_order(b, ordered)
    INF = _CE_MATE + 10
    for depth in range(1, depth_max + 1):
        scored = []
        alpha = -INF
        try:
            for m in ordered:
                b.push(m)
                if b.is_repetition(2): s = 0
                elif noise: s = -_ce_negamax(b, depth - 1, -INF, INF, 1, st)        # full window: every root move gets a true score
                else: s = -_ce_negamax(b, depth - 1, -INF, -alpha, 1, st)
                b.pop()
                scored.append((s + (random.randint(-noise, noise) if noise else 0), m))   # no jitter without noise: narrowed-window ties must keep the true best first
                if not noise and s > alpha: alpha = s
        except _ChessTimeout:
            break
        if scored:
            scored.sort(key=lambda x: -x[0])
            best = scored[0][1]
            ordered = [m for _, m in scored]       # best-first for the next, deeper pass
            if scored[0][0] >= _CE_MATE - 50: break  # forced mate found
    return best

# ---- rooms ----
def _chess_find(user):
    """The open (lobby/playing) room this user is in, if any."""
    ul = user.lower()
    for r in chess_rooms.values():
        if r["phase"] in ("lobby", "playing") and any(h.lower() == ul for h in r["humans"]):
            return r
    return None

def _chess_color_of(room, user):
    ul = user.lower()
    for c in ("w", "b"):
        s = room["players"].get(c)
        if s and not s["ai"] and s["name"].lower() == ul: return c
    return None

def _chess_clocks(room):
    c = {"w": int(room["clock"]["w"]), "b": int(room["clock"]["b"])}
    if room["phase"] == "playing":
        t = "w" if room["board"].turn else "b"
        if not room["players"][t]["ai"]:
            c[t] = max(0, int(c[t] - (time.monotonic() - room["turn_start"]) * 1000))
    return c

def _chess_view(room, user, full=False):
    b = room["board"]
    pl = room["players"]
    me = _chess_color_of(room, user)
    st = {
        "room_id": room["id"], "phase": room["phase"], "creator": room["creator"], "bet": room["bet"],
        "tc": room["tc"], "ai_level": room["ai_level"], "creator_color": room["creator_color"],
        "humans": list(room["humans"]),
        "white": pl["w"]["name"] if pl else None, "black": pl["b"]["name"] if pl else None,
        "me": me, "ply": len(room["san"]), "san": room["san"][-1] if room["san"] else None, "last": room["last"],
        "fen": b.fen(), "turn": "w" if b.turn else "b", "check": b.is_check(),
        "clock": _chess_clocks(room), "result": room["result"], "draw_offer": room["draw_offer"],
    }
    if full: st["moves"] = list(room["san"])
    if room["phase"] == "playing" and me and (b.turn == (me == "w")):
        legal = {}
        for m in b.legal_moves:
            legal.setdefault(chess.square_name(m.from_square), set()).add(chess.square_name(m.to_square))
        st["legal"] = {k: sorted(v) for k, v in legal.items()}
    return st

async def _chess_push(room, skip=None, full=False):
    """Send the new state to the human players over their social socket (the mover already has it in the HTTP reply)."""
    sk = skip.lower() if skip else None
    for h in room["humans"]:
        if sk and h.lower() == sk: continue
        try: await notify_social(h, {"type": "chess_state", "state": _chess_view(room, h, full)})
        except Exception: pass

async def _chess_money_sync(names):
    await save_place_bucks()
    for n in set(names):
        try: await push_pb_update(n)
        except Exception: pass

def _chess_drop_later(rid):
    try: asyncio.get_event_loop().call_later(CHESS_ROOM_KEEP_SECONDS, lambda: chess_rooms.pop(rid, None))
    except Exception: chess_rooms.pop(rid, None)

async def _chess_finish(room, winner, reason):
    """End the game exactly once. winner: 'w' | 'b' | None (draw). reason 'aborted' refunds everyone. The phase flips BEFORE
    any await so two simultaneous endings (resign + flag, ...) can never both pay out."""
    if room["phase"] != "playing": return
    room["phase"] = "done"
    h = room.get("timer")
    if h:
        try: h.cancel()
        except Exception: pass
        room["timer"] = None
    pl = room["players"]
    bet = room["bet"]
    aborted = reason == "aborted"
    room["result"] = {"winner": None if aborted else winner, "reason": reason}
    room["draw_offer"] = None
    touched = []
    ai_pay = None
    if bet > 0:
        humans = [c for c in ("w", "b") if not pl[c]["ai"]]
        if aborted or winner is None:
            for c in humans: credit_pb(pl[c]["name"], bet); touched.append(pl[c]["name"])
        elif len(humans) == 2:
            credit_pb(pl[winner]["name"], bet * 2); touched.append(pl[winner]["name"])
        elif not pl[winner]["ai"]:
            ai_pay = int(bet * CHESS_AI_PAYOUT.get(room["ai_level"], 1.5))
            credit_pb(pl[winner]["name"], ai_pay); touched.append(pl[winner]["name"])
    try: await _chess_money_sync(touched)
    except Exception as e: print(f"chess payout save failed: {e}")
    room["last_action_at"] = time.time()
    await _chess_push(room)
    try:
        for c in ("w", "b"):
            if pl[c]["ai"] or aborted: continue
            other = pl["b" if c == "w" else "w"]["name"]
            nm = pl[c]["name"]
            if bet > 0 and winner == c:
                await broadcast_casino_result(nm, "Chess", bet, ai_pay if ai_pay is not None else bet * 2, f"{reason} vs {other}")
            elif bet > 0 and winner is not None:
                await broadcast_casino_result(nm, "Chess", bet, 0, f"{reason} vs {other}")
            await unlock_achievement(nm, "casino_first")
            if winner == c: await unlock_achievement(nm, "casino_chess_win")
    except Exception as e: print(f"chess post-game hooks failed: {e}")
    _chess_drop_later(room["id"])

def _chess_arm_timer(room):
    h = room.get("timer")
    if h:
        try: h.cancel()
        except Exception: pass
        room["timer"] = None
    if room["phase"] != "playing": return
    t = "w" if room["board"].turn else "b"
    if room["players"][t]["ai"]: return
    ply = len(room["san"])
    delay = room["clock"][t] / 1000.0
    if ply < 2: delay = min(delay, CHESS_FIRST_MOVE_SECONDS)
    rid = room["id"]
    room["timer"] = asyncio.get_event_loop().call_later(delay + 0.1, lambda: asyncio.ensure_future(_chess_timer_fire(rid, ply)))

async def _chess_timer_fire(rid, ply):
    room = chess_rooms.get(rid)
    if not room or room["phase"] != "playing" or len(room["san"]) != ply: return
    t = "w" if room["board"].turn else "b"
    if room["players"][t]["ai"]: return
    elapsed_ms = (time.monotonic() - room["turn_start"]) * 1000
    if elapsed_ms >= room["clock"][t]:
        room["clock"][t] = 0
        await _chess_flag(room, t)
    elif ply < 2:
        await _chess_finish(room, None, "aborted")
    else:
        _chess_arm_timer(room)

async def _chess_flag(room, loser):
    """Loser ran out of time. If the other side could never mate, it is a draw."""
    win = "b" if loser == "w" else "w"
    if room["board"].has_insufficient_material(win == "w"):
        await _chess_finish(room, None, "timeout vs insufficient material")
    else:
        await _chess_finish(room, win, "timeout")

async def _chess_commit(room, move, color):
    """Apply an already-validated legal move for `color`. Returns False if the mover's flag had already fallen."""
    slot = room["players"][color]
    inc = CHESS_TIME_CONTROLS[room["tc"]][1] * 1000
    if not slot["ai"]:
        el = (time.monotonic() - room["turn_start"]) * 1000
        if el >= room["clock"][color]:
            room["clock"][color] = 0
            await _chess_flag(room, color)
            return False
        room["clock"][color] = room["clock"][color] - el + inc
    b = room["board"]
    san = b.san(move)
    b.push(move)
    room["san"].append(san)
    room["last"] = [chess.square_name(move.from_square), chess.square_name(move.to_square)]
    room["draw_offer"] = None
    room["turn_start"] = time.monotonic()
    room["last_action_at"] = time.time()
    out = b.outcome(claim_draw=True)
    if out is not None:
        if out.termination == chess.Termination.CHECKMATE:
            await _chess_finish(room, "w" if out.winner else "b", "checkmate")
        else:
            await _chess_finish(room, None, out.termination.name.lower().replace("_", " "))
        return True
    _chess_arm_timer(room)
    if room["players"]["w" if b.turn else "b"]["ai"]:
        asyncio.ensure_future(_chess_ai_turn(room["id"], len(room["san"])))
    return True

async def _chess_ai_turn(rid, ply):
    global _chess_engine_sem
    room = chess_rooms.get(rid)
    if not room or room["phase"] != "playing" or len(room["san"]) != ply: return
    if _chess_engine_sem is None: _chess_engine_sem = asyncio.Semaphore(2)
    snap = room["board"].copy()
    try:
        async with _chess_engine_sem:
            move = await asyncio.get_event_loop().run_in_executor(None, _chess_pick_move, snap, room["ai_level"])
    except Exception as e:
        print(f"chess engine failed: {type(e).__name__}: {e}")
        move = next(iter(snap.legal_moves), None)
    room = chess_rooms.get(rid)
    if not room or room["phase"] != "playing" or len(room["san"]) != ply or move is None: return
    color = "w" if room["board"].turn else "b"
    if not room["players"][color]["ai"] or move not in room["board"].legal_moves: return
    await _chess_commit(room, move, color)
    if room["phase"] == "playing": await _chess_push(room)     # a finished game was already pushed by _chess_finish

def _chess_start(room):
    """Both seats are filled: assign colours and start the clocks."""
    hs = room["humans"]
    creator_white = {"w": True, "b": False}.get(room["creator_color"])
    if creator_white is None: creator_white = secrets.randbelow(2) == 0
    if room["ai_level"]:
        me = {"name": hs[0], "ai": False}
        bot = {"name": CHESS_AI_NAMES[room["ai_level"]], "ai": True}
        room["players"] = {"w": me, "b": bot} if creator_white else {"w": bot, "b": me}
    else:
        a = {"name": hs[0], "ai": False}; o = {"name": hs[1], "ai": False}
        room["players"] = {"w": a, "b": o} if creator_white else {"w": o, "b": a}
    base = CHESS_TIME_CONTROLS[room["tc"]][0] * 1000
    room["clock"] = {"w": base, "b": base}
    room["phase"] = "playing"
    room["turn_start"] = time.monotonic()
    room["last_action_at"] = time.time()
    _chess_arm_timer(room)
    if room["players"]["w"]["ai"]:
        asyncio.ensure_future(_chess_ai_turn(room["id"], 0))

async def _chess_gc_lobbies():
    now = time.time(); touched = []
    for rid, r in list(chess_rooms.items()):
        if r["phase"] == "lobby" and now - r["created_at"] > CHESS_LOBBY_TTL:
            if r["bet"] > 0:
                for h in r["humans"]: credit_pb(h, r["bet"]); touched.append(h)
            chess_rooms.pop(rid, None)
    if touched: await _chess_money_sync(touched)

async def chess_refund_all():
    """Server shutdown (e.g. a deploy): rooms live in memory, so hand every escrowed stake back first."""
    touched = []
    for r in list(chess_rooms.values()):
        if r["phase"] in ("lobby", "playing") and r["bet"] > 0:
            for h in r["humans"]: credit_pb(h, r["bet"]); touched.append(h)
        r["phase"] = "done"
        h = r.get("timer")
        if h:
            try: h.cancel()
            except Exception: pass
    chess_rooms.clear()
    if touched:
        try: await save_place_bucks()
        except Exception as e: print(f"chess shutdown refund save failed: {e}")

async def chess_on_disconnect(user):
    """User went fully offline. A waiting room is cancelled and refunded; a running game just lets their clock run."""
    r = _chess_find(user)
    if r and r["phase"] == "lobby" and r["creator"].lower() == user.lower():
        if r["bet"] > 0: credit_pb(user, r["bet"]); await _chess_money_sync([user])
        chess_rooms.pop(r["id"], None)

# ---- HTTP ----
def _chess_unavailable():
    return web.json_response({"error": "Chess is not available on this server right now."}, status=503)

async def chess_create_handler(request):
    if chess is None: return _chess_unavailable()
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "chess_create", 8, 60):
        return web.json_response({"error": "Slow down - too many chess games created."}, status=429)
    await _chess_gc_lobbies()
    if _chess_find(user): return web.json_response({"error": "You already have a chess game open - finish or leave it first."}, status=400)
    if len(chess_rooms) >= CHESS_MAX_ROOMS: return web.json_response({"error": "Too many chess games right now - try again shortly."}, status=503)
    try:
        bet = int(data.get("bet", 0))
        ai_level = int(data.get("ai_level", 0))
    except Exception: return web.json_response({"error": "Invalid settings"}, status=400)
    tc = str(data.get("tc", "10+5"))
    color = str(data.get("color", "r"))
    if tc not in CHESS_TIME_CONTROLS: return web.json_response({"error": "Invalid time control"}, status=400)
    if color not in ("w", "b", "r"): color = "r"
    if ai_level not in (0, 1, 2, 3): return web.json_response({"error": "Invalid AI level"}, status=400)
    if bet < 0: return web.json_response({"error": "Bet must be >= 0"}, status=400)
    if bet > MAX_CASINO_BET: return web.json_response({"error": f"Max bet is {MAX_CASINO_BET} $"}, status=400)
    if ai_level and bet > CHESS_AI_MAX_BET: return web.json_response({"error": f"Max bet against the AI is {CHESS_AI_MAX_BET} $"}, status=400)
    if ai_level and bet > 0 and not check_rate_limit(user, "chess_ai_bet", CHESS_AI_BETS_PER_HOUR, 3600):
        return web.json_response({"error": f"You can start {CHESS_AI_BETS_PER_HOUR} bet games against the AI per hour. Play for free or against a person."}, status=429)
    if bet > 0 and not spend_pb(user, bet):
        return web.json_response({"error": "Not enough PlaceBux"}, status=400)
    rid = secrets.token_hex(5)
    room = {
        "id": rid, "creator": user, "humans": [user], "phase": "lobby", "players": {}, "creator_color": color,
        "bet": bet, "ai_level": ai_level, "tc": tc, "board": chess.Board(), "clock": {"w": 0, "b": 0},
        "turn_start": 0.0, "san": [], "last": None, "result": None, "draw_offer": None, "draw_offers_made": {"w": 0, "b": 0},
        "timer": None, "created_at": time.time(), "last_action_at": time.time(),
    }
    chess_rooms[rid] = room
    if ai_level: _chess_start(room)
    if bet > 0: await _chess_money_sync([user])
    return web.json_response({"ok": True, "room_id": rid, "state": _chess_view(room, user, True)})

async def chess_list_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    await _chess_gc_lobbies()
    out = [{"room_id": r["id"], "creator": r["creator"], "bet": r["bet"], "tc": r["tc"], "color": r["creator_color"]}
           for r in chess_rooms.values() if r["phase"] == "lobby" and not r["ai_level"]]
    return web.json_response({"rooms": out[:50]})

async def chess_mine_handler(request):
    """Resume after a reload / reconnect: the caller's open game (full state), or null."""
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    r = _chess_find(user)
    return web.json_response({"ok": True, "state": _chess_view(r, user, True) if r else None})

async def chess_join_handler(request):
    if chess is None: return _chess_unavailable()
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    room = chess_rooms.get(str(data.get("room_id", "")))
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if any(h.lower() == user.lower() for h in room["humans"]):
        return web.json_response({"ok": True, "room_id": room["id"], "state": _chess_view(room, user, True)})
    if room["phase"] != "lobby" or room["ai_level"]: return web.json_response({"error": "That game is not open"}, status=400)
    if _chess_find(user): return web.json_response({"error": "You already have a chess game open - finish or leave it first."}, status=400)
    if not check_rate_limit(user, "chess_join", 15, 60):
        return web.json_response({"error": "Slow down."}, status=429)
    if room["bet"] > 0 and not spend_pb(user, room["bet"]):
        return web.json_response({"error": "Not enough PlaceBux"}, status=400)
    room["humans"].append(user)
    _chess_start(room)
    if room["bet"] > 0: await _chess_money_sync([user])
    await _chess_push(room, skip=user, full=True)
    return web.json_response({"ok": True, "room_id": room["id"], "state": _chess_view(room, user, True)})

async def chess_move_handler(request):
    if chess is None: return _chess_unavailable()
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "chess_move", 90, 60):
        return web.json_response({"error": "Slow down."}, status=429)
    room = chess_rooms.get(str(data.get("room_id", "")))
    if not room or room["phase"] != "playing": return web.json_response({"error": "No active game"}, status=400)
    me = _chess_color_of(room, user)
    if me is None: return web.json_response({"error": "You are not playing in this game"}, status=403)
    b = room["board"]
    if b.turn != (me == "w"): return web.json_response({"error": "Not your turn"}, status=400)
    try:
        f = chess.parse_square(str(data.get("from", "")).lower()[:2])
        t = chess.parse_square(str(data.get("to", "")).lower()[:2])
    except Exception: return web.json_response({"error": "Invalid square"}, status=400)
    promo = None
    pc = b.piece_at(f)
    if pc is not None and pc.piece_type == chess.PAWN and chess.square_rank(t) in (0, 7):
        promo = {"q": chess.QUEEN, "r": chess.ROOK, "b": chess.BISHOP, "n": chess.KNIGHT}.get(str(data.get("promotion", "q")).lower()[:1], chess.QUEEN)
    move = chess.Move(f, t, promotion=promo)
    if move not in b.legal_moves: return web.json_response({"error": "Illegal move"}, status=400)
    await _chess_commit(room, move, me)
    await _chess_push(room, skip=user)       # the opponent hears about it over the socket; the mover gets it in this reply
    return web.json_response({"ok": True, "state": _chess_view(room, user)})

async def chess_resign_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    room = chess_rooms.get(str(data.get("room_id", "")))
    if not room or not any(h.lower() == user.lower() for h in room["humans"]): return web.json_response({"ok": True})
    if room["phase"] == "lobby":
        if room["bet"] > 0:
            for h in room["humans"]: credit_pb(h, room["bet"])
            await _chess_money_sync(room["humans"])
        chess_rooms.pop(room["id"], None)
    elif room["phase"] == "playing":
        me = _chess_color_of(room, user)
        if me: await _chess_finish(room, "b" if me == "w" else "w", "resignation")
    return web.json_response({"ok": True})

async def chess_draw_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "chess_draw", 10, 60): return web.json_response({"error": "Slow down."}, status=429)
    room = chess_rooms.get(str(data.get("room_id", "")))
    if not room or room["phase"] != "playing": return web.json_response({"error": "No active game"}, status=400)
    me = _chess_color_of(room, user)
    if me is None: return web.json_response({"error": "You are not playing in this game"}, status=403)
    if room["ai_level"]: return web.json_response({"error": "The AI never accepts draws"}, status=400)
    action = str(data.get("action", ""))
    if action == "offer":
        if room["draw_offer"]: return web.json_response({"error": "A draw offer is already pending"}, status=400)
        if room["draw_offers_made"][me] >= 3: return web.json_response({"error": "No more draw offers this game"}, status=400)
        room["draw_offers_made"][me] += 1
        room["draw_offer"] = me
    elif action == "accept":
        if not room["draw_offer"] or room["draw_offer"] == me:
            return web.json_response({"error": "No draw offer to accept"}, status=400)
        await _chess_finish(room, None, "draw agreed")
        return web.json_response({"ok": True, "state": _chess_view(room, user)})
    elif action == "decline":
        room["draw_offer"] = None
    else: return web.json_response({"error": "Invalid action"}, status=400)
    await _chess_push(room, skip=user)
    return web.json_response({"ok": True, "state": _chess_view(room, user)})

BATTLE_GRID = 64
BATTLE_DRAW_SECONDS_DEFAULT = 90
BATTLE_DRAW_SECONDS_MIN = 30
BATTLE_DRAW_SECONDS_MAX = 300
BATTLE_JUDGE_TIMEOUT = 90
BATTLE_PALETTE_SIZE = PALETTE_SIZE
BATTLE_ADJ = [
    "angry", "sleepy", "tiny", "huge", "glowing", "melting", "exploding", "frozen",
    "ancient", "royal", "secret", "hungry", "scared", "smelly", "fluffy", "cosmic",
    "haunted", "drunk", "lost", "broken", "evil", "lazy", "shiny", "rusty",
    "invisible", "feral", "magical", "cursed", "robotic", "rainbow", "moldy",
    "buff", "tired", "confused", "elegant", "wise", "stinky", "polite", "dramatic",
    "cowardly", "noble", "sneaky", "fearless", "depressed", "ecstatic", "mysterious",
    "underwater", "miniature", "giant", "burning", "icy", "smiling", "crying",
    "celebrity", "retired", "8-bit", "bedazzled", "radioactive", "anxious",
    "philosophical", "drunk", "edgy", "wholesome", "feral", "majestic", "broke",
    "gothic", "cyberpunk", "steampunk", "discount", "premium", "knockoff",
    "off-brand", "feral", "viral", "trending", "cancelled", "bored", "horny",
    "feral", "psychic", "telepathic", "hovering", "leaking", "dripping",
]

BATTLE_SUBJECT = [
    "cat", "dog", "dragon", "robot", "ghost", "wizard", "knight", "samurai", "alien",
    "ninja", "pirate", "vampire", "mermaid", "dinosaur", "frog", "spider", "octopus",
    "llama", "capybara", "beaver", "sloth", "owl", "fox", "panda", "raccoon", "duck",
    "goose", "shark", "whale", "snail", "snake", "tiger", "lion", "bear", "rabbit",
    "hedgehog", "platypus", "axolotl", "chameleon", "turtle", "skeleton", "zombie",
    "demon", "angel", "fairy", "centaur", "yeti", "kraken", "cyclops", "mummy",
    "chef", "scientist", "barista", "DJ", "wrestler", "librarian", "clown",
    "astronaut", "cowboy", "viking", "monk", "detective", "plumber", "farmer",
    "potato", "sandwich", "pizza", "donut", "cupcake", "burger", "noodle",
    "lamp", "toaster", "fridge", "couch", "vending machine", "stop sign",
    "traffic cone", "trash can", "pencil", "stapler", "calculator",
    "mailman", "lifeguard", "tax accountant", "DMV worker", "substitute teacher",
    "telemarketer", "bouncer", "uber driver", "influencer", "youtuber",
    "kazoo player", "mime", "clown", "magician", "puppeteer", "ventriloquist",
    "garden gnome", "scarecrow", "rubber duck", "pet rock", "houseplant",
]

BATTLE_ACTION = [
    "dancing", "sleeping", "fighting a worm", "eating pizza", "riding a bike",
    "brushing teeth", "playing chess", "surfing", "doing yoga", "painting",
    "breakdancing", "lifting weights", "stealing fries", "running away",
    "taking a selfie", "writing a poem", "singing karaoke", "ordering coffee",
    "filing taxes", "playing guitar", "skateboarding", "doing laundry",
    "cooking ramen", "knitting a sweater", "meditating", "screaming",
    "crying", "laughing too hard", "going on a date", "robbing a bank",
    "teaching a class", "ice skating", "juggling", "doing a backflip",
    "buying milk", "checking the mail", "ringing a doorbell", "vacuuming",
    "winning a marathon", "losing at chess", "feeding pigeons", "watering plants",
    "dropping a phone", "missing the bus", "writing a will", "applying for a loan",
    "going to therapy", "trying to parallel park", "binge-watching tv",
    "running from the cops", "starting a podcast", "moonwalking", "doing taxes",
    "writing fanfiction", "rage-quitting", "speedrunning life", "live-streaming",
    "rage-baking", "having an existential crisis", "filing a complaint",
    "playing the recorder badly", "stealing a bike", "delivering mail",
]

BATTLE_SETTING = [
    "a haunted house", "the moon", "underwater", "a cloud", "the desert",
    "a treehouse", "a graveyard", "a cyberpunk city", "a sushi bar", "a museum",
    "outer space", "a volcano", "a swamp", "a library", "a laundromat",
    "a vending machine", "a parking lot", "an elevator", "a giant pumpkin",
    "the bottom of a well", "a snow globe", "a pirate ship", "a circus tent",
    "a haunted castle", "the bus stop", "a coffee shop", "Times Square",
    "a tiny apartment", "the principal's office", "an alien spaceship",
    "a bowling alley", "a roller rink", "a candy factory", "a black hole",
    "Mars", "a frozen lake", "a sushi conveyor belt", "an arcade",
    "the DMV", "an IKEA", "a Costco", "a Waffle House", "an abandoned mall",
    "a self-checkout lane", "the back of an Uber", "a high school gym",
    "a kid's birthday party", "an office Christmas party", "a job interview",
    "a wedding", "a funeral", "a courtroom", "a casino", "a McDonald's drive-thru",
    "a haunted Chuck E Cheese", "a Best Buy parking lot", "an Olive Garden",
    "the inside of a microwave", "a tornado shelter", "the bottom of a pool",
    "a karaoke bar", "a dentist's waiting room",
]


def random_battle_theme():
    """100% computer-generated. Picks one of six grammar templates and slots in
    random words from the adj/subject/action/setting pools. The combined space
    is in the tens of millions of unique prompts."""
    pattern = secrets.randbelow(6)
    if pattern == 0:
        return f"a {secrets.choice(BATTLE_ADJ)} {secrets.choice(BATTLE_SUBJECT)}"
    if pattern == 1:
        return f"a {secrets.choice(BATTLE_SUBJECT)} {secrets.choice(BATTLE_ACTION)}"
    if pattern == 2:
        return f"a {secrets.choice(BATTLE_ADJ)} {secrets.choice(BATTLE_SUBJECT)} {secrets.choice(BATTLE_ACTION)}"
    if pattern == 3:
        return f"a {secrets.choice(BATTLE_SUBJECT)} in {secrets.choice(BATTLE_SETTING)}"
    if pattern == 4:
        return f"a {secrets.choice(BATTLE_ADJ)} {secrets.choice(BATTLE_SUBJECT)} in {secrets.choice(BATTLE_SETTING)}"
    return f"a {secrets.choice(BATTLE_SUBJECT)} {secrets.choice(BATTLE_ACTION)} in {secrets.choice(BATTLE_SETTING)}"

battle_rooms = {}

def _battle_grid_b64(grid_bytes):
    return base64.b64encode(bytes(grid_bytes)).decode("ascii")

def _battle_public_state(room, for_user):
    ulow = (for_user or "").lower()
    role = "spectator"
    if ulow in (n.lower() for n in room["drawers"]): role = "drawer"
    elif room["judge"] and ulow == room["judge"].lower(): role = "judge"
    grids = {}
    if room["phase"] in ("drawing", "judging", "done"):
        for d in room["drawers"]:
            grids[d] = _battle_grid_b64(room["grids"].get(d, bytearray(BATTLE_GRID * BATTLE_GRID)))
    return {
        "room_id": room["id"], "phase": room["phase"], "creator": room["creator"],
        "bet": room["bet"], "pool": room["pool"],
        "theme": room["theme"],
        "drawers": room["drawers"], "judge": room["judge"],
        "spectators": room["spectators"], "winner": room["winner"],
        "time_left": max(0, int(room["end_at"] - time.time())) if room["end_at"] else 0,
        "draw_seconds": room["draw_seconds"], "grid": BATTLE_GRID,
        "done_flags": list(room["done_flags"]),
        "grids": grids, "you_are": role,
        "invited": ulow in room.get("invites", {}),
        "pending_invites": list(room.get("invites", {}).values()),
    }

def _battle_participants(room):
    seen = set()
    for n in list(room["drawers"]) + ([room["judge"]] if room["judge"] else []) + list(room["spectators"]):
        if n and n.lower() not in seen:
            seen.add(n.lower()); yield n

async def _battle_push_state(room):
    for n in _battle_participants(room):
        try: await notify_social(n, {"type": "battle_state", "state": _battle_public_state(room, n)})
        except: pass

async def _battle_finish(room, winner_name):
    if room["phase"] == "done": return
    room["phase"] = "done"
    room["winner"] = winner_name
    if winner_name and room["pool"] > 0:
        credit_pb(winner_name, room["pool"])
        await save_place_bucks(); await push_pb_update(winner_name)
        await broadcast_casino_result(winner_name, "Battle", room["bet"], room["pool"], f"won pot of {room['pool']} - theme: {room['theme']}")
    elif not winner_name:
        for d in room["drawers"]:
            credit_pb(d, room["bet"])
        await save_place_bucks()
        for d in room["drawers"]: await push_pb_update(d)
    await _battle_push_state(room)
    asyncio.get_event_loop().call_later(120, lambda: battle_rooms.pop(room["id"], None))

async def _battle_draw_timer(room_id, seconds):
    try: await asyncio.sleep(seconds)
    except asyncio.CancelledError: return
    room = battle_rooms.get(room_id)
    if not room or room["phase"] != "drawing": return
    await _battle_enter_judging(room)

async def _battle_judge_timer(room_id, seconds):
    try: await asyncio.sleep(seconds)
    except asyncio.CancelledError: return
    room = battle_rooms.get(room_id)
    if not room or room["phase"] != "judging": return
    await _battle_finish(room, None)

async def _battle_enter_judging(room):
    if room["phase"] != "drawing": return
    room["phase"] = "judging"
    room["end_at"] = time.time() + BATTLE_JUDGE_TIMEOUT
    asyncio.create_task(_battle_judge_timer(room["id"], BATTLE_JUDGE_TIMEOUT))
    await _battle_push_state(room)

async def battle_create_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    _blocked = await _room_create_guard(user, battle_rooms, ("lobby", "drawing", "judging"))
    if _blocked is not None: return _blocked
    try:
        bet = max(0, min(MAX_CASINO_BET, int(data.get("bet", 0))))
        draw_seconds = max(BATTLE_DRAW_SECONDS_MIN, min(BATTLE_DRAW_SECONDS_MAX, int(data.get("draw_seconds", BATTLE_DRAW_SECONDS_DEFAULT))))
    except: return web.json_response({"error": "Invalid settings"}, status=400)
    theme = str(data.get("theme") or "").strip()[:60] or None
    rid = secrets.token_hex(5)
    battle_rooms[rid] = {
        "id": rid, "creator": user, "bet": bet, "pool": 0, "theme": theme,
        "phase": "lobby", "drawers": [], "judge": None, "spectators": [user],
        "grids": {}, "winner": None, "end_at": 0, "draw_seconds": draw_seconds,
        "done_flags": set(), "last_action_at": time.time(), "invites": {}, "created_at": time.time(),
    }
    await _battle_push_state(battle_rooms[rid])
    return web.json_response({"ok": True, "room_id": rid, "state": _battle_public_state(battle_rooms[rid], user)})

async def battle_list_handler(request):
    out = []
    for r in battle_rooms.values():
        if r["phase"] != "lobby": continue
        out.append({"room_id": r["id"], "creator": r["creator"], "bet": r["bet"],
                    "drawers": len(r["drawers"]), "judge": r["judge"], "spectators": len(r["spectators"]),
                    "draw_seconds": r["draw_seconds"]})
    return web.json_response({"ok": True, "rooms": out})

async def battle_join_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = battle_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    ulow = user.lower()
    already = (any(d.lower() == ulow for d in room["drawers"])
               or (room["judge"] and room["judge"].lower() == ulow)
               or any(s.lower() == ulow for s in room["spectators"]))
    if not already:
        room["spectators"].append(user)
    await _battle_push_state(room)
    return web.json_response({"ok": True, "state": _battle_public_state(room, user)})

async def battle_assign_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    target = (data.get("username") or "").strip()
    role = data.get("role", "spectator")
    room = battle_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["creator"].lower() != user.lower():
        return web.json_response({"error": "Only the host can assign roles"}, status=403)
    if room["phase"] != "lobby":
        return web.json_response({"error": "Game already started"}, status=400)
    tlow = target.lower()
    in_room = (any(d.lower() == tlow for d in room["drawers"])
               or (room["judge"] and room["judge"].lower() == tlow)
               or any(s.lower() == tlow for s in room["spectators"]))
    if not in_room: return web.json_response({"error": f"{target} is not in the room"}, status=400)
    real = next((d for d in room["drawers"] if d.lower() == tlow), None) \
        or (room["judge"] if room["judge"] and room["judge"].lower() == tlow else None) \
        or next((s for s in room["spectators"] if s.lower() == tlow), target)
    was_drawer = any(d.lower() == tlow for d in room["drawers"])
    if role == "drawer" and room["bet"] > 0 and tlow != user.lower() and not was_drawer:
        # Seating someone costs them the bet, so they have to accept first (see battle_accept_handler).
        if len(room["drawers"]) >= 2: return web.json_response({"error": "Both drawer slots are full"}, status=400)
        room.setdefault("invites", {})[tlow] = real
        await _battle_push_state(room)
        return web.json_response({"ok": True, "invited": True, "state": _battle_public_state(room, user)})
    room.get("invites", {}).pop(tlow, None)
    # Remove the target from the room and refund in the same synchronous step (before any await),
    # otherwise a concurrent /leave from the target sees them still seated and refunds a second time.
    room["drawers"] = [d for d in room["drawers"] if d.lower() != tlow]
    if room["judge"] and room["judge"].lower() == tlow: room["judge"] = None
    room["spectators"] = [s for s in room["spectators"] if s.lower() != tlow]
    refunded = False
    if was_drawer and room["bet"] > 0:
        credit_pb(real, room["bet"])
        room["pool"] = max(0, room["pool"] - room["bet"])
        refunded = True
    if refunded:
        await save_place_bucks(); await push_pb_update(real)
    if room["phase"] != "lobby":
        room["spectators"].append(real)
        return web.json_response({"error": "Game already started"}, status=400)
    if role == "drawer":
        if len(room["drawers"]) >= 2:
            room["spectators"].append(real)
            await _battle_push_state(room)
            return web.json_response({"error": "Both drawer slots are full"}, status=400)
        if room["bet"] > 0 and not spend_pb(real, room["bet"]):
            room["spectators"].append(real)
            await _battle_push_state(room)
            return web.json_response({"error": f"{target} doesn't have {room['bet']} $"}, status=400)
        room["drawers"].append(real)
        if room["bet"] > 0:
            room["pool"] += room["bet"]
            await save_place_bucks(); await push_pb_update(real)
    elif role == "judge":
        if room["judge"]:
            room["spectators"].append(real)
            return web.json_response({"error": "Judge slot taken"}, status=400)
        room["judge"] = real
    else:
        room["spectators"].append(real)
    await _battle_push_state(room)
    return web.json_response({"ok": True, "state": _battle_public_state(room, user)})

async def battle_accept_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    room = battle_rooms.get(data.get("room_id", ""))
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    ulow = user.lower()
    real = room.get("invites", {}).get(ulow)
    if not real: return web.json_response({"error": "You have no pending invite"}, status=400)
    if not any(n.lower() == ulow for n in _battle_participants(room)):
        room["invites"].pop(ulow, None)
        return web.json_response({"error": "You are not in this room"}, status=400)
    if room["phase"] != "lobby": return web.json_response({"error": "Game already started"}, status=400)
    if len(room["drawers"]) >= 2: return web.json_response({"error": "Both drawer slots are full"}, status=400)
    if room["bet"] > 0 and not spend_pb(real, room["bet"]):
        return web.json_response({"error": f"You need {room['bet']} $ to join"}, status=400)
    room["invites"].pop(ulow, None)
    room["spectators"] = [s for s in room["spectators"] if s.lower() != ulow]
    if room["judge"] and room["judge"].lower() == ulow: room["judge"] = None
    room["drawers"].append(real)
    room["pool"] += room["bet"]
    await save_place_bucks(); await push_pb_update(real)
    await _battle_push_state(room)
    return web.json_response({"ok": True, "state": _battle_public_state(room, user)})

async def battle_start_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = battle_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["creator"].lower() != user.lower():
        return web.json_response({"error": "Only the creator can start"}, status=403)
    if room["phase"] != "lobby": return web.json_response({"error": "Already started"}, status=400)
    if len(room["drawers"]) != 2: return web.json_response({"error": "Need exactly 2 drawers"}, status=400)
    if not room["judge"]: return web.json_response({"error": "Need a judge"}, status=400)
    if not room.get("theme"): room["theme"] = random_battle_theme()
    room["phase"] = "drawing"
    room["end_at"] = time.time() + room["draw_seconds"]
    room["grids"] = {d: bytearray(BATTLE_GRID * BATTLE_GRID) for d in room["drawers"]}
    room["done_flags"] = set()
    asyncio.create_task(_battle_draw_timer(rid, room["draw_seconds"]))
    await _battle_push_state(room)
    return web.json_response({"ok": True, "state": _battle_public_state(room, user)})

async def battle_paint_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = battle_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["phase"] != "drawing": return web.json_response({"error": "Not in drawing phase"}, status=400)
    ulow = user.lower()
    drawer = next((d for d in room["drawers"] if d.lower() == ulow), None)
    if not drawer: return web.json_response({"error": "Only drawers can paint"}, status=403)
    if drawer in room["done_flags"]: return web.json_response({"error": "You already submitted"}, status=400)
    try:
        x = int(data.get("x", -1)); y = int(data.get("y", -1)); color = int(data.get("color", 0))
    except: return web.json_response({"error": "Bad input"}, status=400)
    if not (0 <= x < BATTLE_GRID and 0 <= y < BATTLE_GRID): return web.json_response({"error": "Out of bounds"}, status=400)
    if not (0 <= color < BATTLE_PALETTE_SIZE): return web.json_response({"error": "Bad color"}, status=400)
    if not check_rate_limit(user, "battle_paint", 60, 1):
        return web.json_response({"error": "Painting too fast"}, status=429)
    room["grids"][drawer][y * BATTLE_GRID + x] = color
    room["last_action_at"] = time.time()
    payload = {"type": "battle_pixel", "room_id": rid, "drawer": drawer, "x": x, "y": y, "color": color}
    for n in _battle_participants(room):
        try: await notify_social(n, payload)
        except: pass
    return web.json_response({"ok": True})

async def battle_done_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = battle_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["phase"] != "drawing": return web.json_response({"error": "Not in drawing phase"}, status=400)
    ulow = user.lower()
    drawer = next((d for d in room["drawers"] if d.lower() == ulow), None)
    if not drawer: return web.json_response({"error": "Only drawers can submit"}, status=403)
    room["done_flags"].add(drawer)
    if len(room["done_flags"]) >= len(room["drawers"]):
        await _battle_enter_judging(room)
    else:
        await _battle_push_state(room)
    return web.json_response({"ok": True})

async def battle_judge_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = battle_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["phase"] != "judging": return web.json_response({"error": "Not in judging phase"}, status=400)
    if not room["judge"] or room["judge"].lower() != user.lower():
        return web.json_response({"error": "Only the judge can pick"}, status=403)
    winner = (data.get("winner") or "").strip()
    if not any(d.lower() == winner.lower() for d in room["drawers"]):
        return web.json_response({"error": "Winner must be one of the drawers"}, status=400)
    real = next(d for d in room["drawers"] if d.lower() == winner.lower())
    await _battle_finish(room, real)
    return web.json_response({"ok": True, "state": _battle_public_state(room, user)})

async def battle_leave_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    room = battle_rooms.get(rid)
    if not room: return web.json_response({"ok": True})
    ulow = user.lower()
    if room["phase"] == "lobby":
        for d in list(room["drawers"]):
            if d.lower() == ulow:
                room["drawers"].remove(d)
                if room["bet"] > 0:
                    credit_pb(user, room["bet"])
                    room["pool"] = max(0, room["pool"] - room["bet"])
                    await save_place_bucks(); await push_pb_update(user)
        if room["judge"] and room["judge"].lower() == ulow: room["judge"] = None
        room["spectators"] = [s for s in room["spectators"] if s.lower() != ulow]
        if room["creator"].lower() == ulow:
            # Detach the room and its drawers first so concurrent requests can't refund them again.
            refund_to = list(room["drawers"]); room["drawers"] = []
            battle_rooms.pop(rid, None)
            if room["bet"] > 0:
                for d in refund_to: credit_pb(d, room["bet"])
                await save_place_bucks()
                for d in refund_to: await push_pb_update(d)
        else:
            await _battle_push_state(room)
    elif room["phase"] == "drawing":
        drawer = next((d for d in room["drawers"] if d.lower() == ulow), None)
        if drawer:
            other = next((d for d in room["drawers"] if d.lower() != ulow), None)
            await _battle_finish(room, other)
        elif room["judge"] and room["judge"].lower() == ulow:
            room["judge"] = None
            await _battle_push_state(room)
        else:
            room["spectators"] = [s for s in room["spectators"] if s.lower() != ulow]
            await _battle_push_state(room)
    elif room["phase"] == "judging":
        if room["judge"] and room["judge"].lower() == ulow:
            await _battle_finish(room, None)
        else:
            room["spectators"] = [s for s in room["spectators"] if s.lower() != ulow]
            await _battle_push_state(room)
    else:
        room["spectators"] = [s for s in room["spectators"] if s.lower() != ulow]
    return web.json_response({"ok": True})

async def battle_state_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = request.query.get("room_id", "")
    room = battle_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    return web.json_response({"ok": True, "state": _battle_public_state(room, user)})

async def battle_say_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    rid = data.get("room_id", "")
    text = str(data.get("text", "")).strip()[:200]
    if not text: return web.json_response({"error": "Empty"}, status=400)
    room = battle_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    ulow = user.lower()
    in_room = (ulow in (d.lower() for d in room["drawers"])
               or (room["judge"] and room["judge"].lower() == ulow)
               or any(s.lower() == ulow for s in room["spectators"]))
    if not in_room: return web.json_response({"error": "Not in this room"}, status=403)
    if not check_rate_limit(user, "battle_say", 5, 5):
        return web.json_response({"error": "Slow down."}, status=429)
    payload = {"type": "battle_chat", "room_id": rid, "msg": {"from": user, "text": text, "time": int(time.time())}}
    for n in _battle_participants(room):
        try: await notify_social(n, payload)
        except: pass
    return web.json_response({"ok": True})

SKETCH_W = 64
SKETCH_H = 64
SKETCH_ROUND_SECONDS = 60
SKETCH_ROOM_TTL = 30 * 60
SKETCH_MAX_PLAYERS = 8
SKETCH_MIN_PLAYERS = 2
SKETCH_PROMPTS = [
    "apple","banana","orange","grape","pineapple","watermelon","strawberry","cherry",
    "cat","dog","fish","bird","rabbit","turtle","horse","elephant","lion","tiger","bear","fox",
    "car","truck","bicycle","motorcycle","train","airplane","boat","rocket","helicopter","bus",
    "house","castle","tent","tree","flower","cactus","mountain","cloud","sun","moon","star","rainbow",
    "chair","table","bed","door","window","lamp","clock","phone","computer","tv","book","pencil",
    "hat","shirt","pants","shoe","glove","glasses","ring","crown","umbrella","backpack",
    "pizza","hamburger","hotdog","donut","cake","ice cream","cookie","sandwich","taco","sushi",
    "guitar","piano","drum","violin","microphone","headphones","speaker",
    "smiley","heart","ghost","skull","alien","robot","dragon","unicorn","dinosaur","mermaid",
    "snowman","pumpkin","football","basketball","soccer ball","tennis racket","fishing rod",
    "camera","mirror","key","bomb","sword","shield","magic wand","treasure chest",
]
sketch_rooms = {}

SKETCH_STROKES_HARD_CAP = 20000
SKETCH_ROOMS_PER_USER = 3

def _sketch_gc(now):
    stale = [rid for rid, r in sketch_rooms.items() if now - r["last_action"] > SKETCH_ROOM_TTL]
    for rid in stale: sketch_rooms.pop(rid, None)

def _sketch_prompt_blanks(p):
    return " ".join("_" if not c.isspace() else " " for c in (p or ""))

def _norm_guess(s):
    return "".join(c for c in (s or "").lower() if c.isalnum())

def _sketch_pick_prompt(room):
    pool = room["custom_prompts"] if room["prompt_source"] == "custom" and room["custom_prompts"] else SKETCH_PROMPTS
    return secrets.choice(pool)

def _sketch_check_round_end(room):
    drawer_name = room.get("current_drawer") or ""
    non_drawers = [p for p in room["players"].values() if p["name"].lower() != drawer_name.lower()]
    if not non_drawers: return False
    if all(p.get("got_current") for p in non_drawers):
        room["phase"] = "round_end"
        room["round_end_at"] = time.time()
        return True
    return False

def _sketch_public(room, viewer):
    ulow = (viewer or "").lower()
    is_drawer = bool(room.get("current_drawer") and room["current_drawer"].lower() == ulow)
    show_prompt = is_drawer or room["phase"] in ("round_end", "game_end")
    players = [{"name": p["name"], "score": p["score"], "got_current": bool(p.get("got_current")), "drew": bool(p.get("drew_this_game"))} for p in room["players"].values()]
    return {
        "id": room["id"], "host": room["host"], "phase": room["phase"],
        "players": players, "current_drawer": room.get("current_drawer"),
        "prompt": room.get("current_prompt") if show_prompt else None,
        "prompt_blanks": _sketch_prompt_blanks(room["current_prompt"]) if room.get("current_prompt") and not is_drawer and room["phase"] == "drawing" else None,
        "prompt_source": room["prompt_source"],
        "round_deadline": room.get("round_deadline", 0),
        "round_num": room.get("round_num", 0),
        "strokes_epoch": room.get("strokes_epoch", 0),
        "guesses": room.get("guesses", [])[-30:],
        "last_stroke_idx": len(room["strokes"]),
        "grid_w": SKETCH_W, "grid_h": SKETCH_H,
    }

async def _sketch_next_round(room):
    remaining = [p for p in room["players"].values() if not p.get("drew_this_game")]
    if not remaining or len(room["players"]) < SKETCH_MIN_PLAYERS:
        room["phase"] = "game_end"
        room["current_drawer"] = None
        room["current_prompt"] = None
        room["strokes"] = []
        room["strokes_epoch"] = room.get("strokes_epoch", 0) + 1
        return
    drawer = secrets.choice(remaining)
    drawer["drew_this_game"] = True
    room["current_drawer"] = drawer["name"]
    room["current_prompt"] = _sketch_pick_prompt(room)
    for p in room["players"].values():
        p["got_current"] = False
    room["grid"] = bytearray(SKETCH_W * SKETCH_H)
    room["strokes"] = []
    room["strokes_epoch"] = room.get("strokes_epoch", 0) + 1
    room["guesses"] = []
    room["round_num"] += 1
    room["round_deadline"] = time.time() + SKETCH_ROUND_SECONDS
    room["phase"] = "drawing"
    asyncio.create_task(_sketch_round_timer(room["id"], room["round_num"]))

async def _sketch_round_timer(rid, round_num_at_start):
    try:
        await asyncio.sleep(SKETCH_ROUND_SECONDS + 0.2)
    except asyncio.CancelledError:
        return
    room = sketch_rooms.get(rid)
    if not room or room.get("round_num") != round_num_at_start:
        return
    if room["phase"] == "drawing":
        room["phase"] = "round_end"
        room["round_end_at"] = time.time()
    try:
        await asyncio.sleep(5.5)
    except asyncio.CancelledError:
        return
    room = sketch_rooms.get(rid)
    if not room or room.get("round_num") != round_num_at_start:
        return
    if room["phase"] == "round_end":
        await _sketch_next_round(room)

def _sketch_reset_game(room):
    for p in room["players"].values():
        p["drew_this_game"] = False
        p["got_current"] = False
        p["score"] = 0
    room["current_drawer"] = None
    room["current_prompt"] = None
    room["strokes"] = []
    room["guesses"] = []
    room["round_num"] = 0
    room["round_deadline"] = 0
    room["round_end_at"] = 0
    room["strokes_epoch"] = room.get("strokes_epoch", 0) + 1
    room["phase"] = "lobby"

async def sketch_create_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "sketch_create", 3, 60):
        return web.json_response({"error": "Too many rooms - slow down"}, status=429)
    ulow = user.lower()
    my_open = sum(1 for r in sketch_rooms.values() if r["host"].lower() == ulow)
    if my_open >= SKETCH_ROOMS_PER_USER:
        return web.json_response({"error": f"You already have {SKETCH_ROOMS_PER_USER} rooms open"}, status=400)
    data = await request.json()
    prompt_source = "custom" if data.get("prompt_source") == "custom" else "random"
    custom_prompts = []
    if prompt_source == "custom":
        raw = str(data.get("custom_prompts") or "")
        for p in raw.split(","):
            p = p.strip()[:30]
            if p and any(c.isalpha() for c in p) and len(custom_prompts) < 30:
                custom_prompts.append(p)
        if not custom_prompts:
            return web.json_response({"error": "Provide at least one custom prompt with letters (comma-separated)"}, status=400)
    _sketch_gc(time.time())
    rid = secrets.token_hex(5)
    sketch_rooms[rid] = {
        "id": rid, "host": user, "phase": "lobby",
        "players": {ulow: {"name": user, "score": 0, "drew_this_game": False, "got_current": False}},
        "current_drawer": None, "current_prompt": None,
        "prompt_source": prompt_source, "custom_prompts": custom_prompts,
        "grid": bytearray(SKETCH_W * SKETCH_H),
        "strokes": [], "guesses": [],
        "round_deadline": 0, "round_num": 0, "round_end_at": 0,
        "strokes_epoch": 0,
        "last_action": time.time(),
    }
    return web.json_response({"ok": True, "room_id": rid, "state": _sketch_public(sketch_rooms[rid], user)})

async def sketch_list_handler(request):
    _sketch_gc(time.time())
    out = [{"id": r["id"], "host": r["host"], "players": len(r["players"]), "phase": r["phase"], "prompt_source": r["prompt_source"]}
           for r in sketch_rooms.values() if r["phase"] in ("lobby", "game_end")]
    return web.json_response({"ok": True, "rooms": out})

async def sketch_join_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    data = await request.json()
    rid = data.get("room_id", "")
    room = sketch_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["phase"] not in ("lobby", "game_end"):
        return web.json_response({"error": "Game already started"}, status=400)
    ulow = user.lower()
    if ulow not in room["players"]:
        if len(room["players"]) >= SKETCH_MAX_PLAYERS:
            return web.json_response({"error": f"Room full ({SKETCH_MAX_PLAYERS} max)"}, status=400)
        room["players"][ulow] = {"name": user, "score": 0, "drew_this_game": False, "got_current": False}
    room["last_action"] = time.time()
    return web.json_response({"ok": True, "state": _sketch_public(room, user)})

async def sketch_start_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    data = await request.json()
    rid = data.get("room_id", "")
    room = sketch_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["host"].lower() != user.lower():
        return web.json_response({"error": "Only host can start"}, status=403)
    if len(room["players"]) < SKETCH_MIN_PLAYERS:
        return web.json_response({"error": f"Need at least {SKETCH_MIN_PLAYERS} players"}, status=400)
    if room["phase"] not in ("lobby", "game_end"):
        return web.json_response({"error": "Game already in progress"}, status=400)
    _sketch_reset_game(room)
    await _sketch_next_round(room)
    room["last_action"] = time.time()
    return web.json_response({"ok": True, "state": _sketch_public(room, user)})

async def sketch_state_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "sketch_state", 10, 1):
        return web.json_response({"error": "Slow down"}, status=429)
    rid = request.query.get("room_id", "")
    try: since = int(request.query.get("since", 0) or 0)
    except: since = 0
    try: client_epoch = int(request.query.get("epoch", -1) or -1)
    except: client_epoch = -1
    room = sketch_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    ulow = user.lower()
    if ulow not in room["players"]:
        return web.json_response({"error": "Not in room"}, status=403)
    server_epoch = room.get("strokes_epoch", 0)
    if client_epoch != server_epoch:
        strokes = list(room["strokes"])
    else:
        strokes = room["strokes"][since:] if 0 <= since <= len(room["strokes"]) else list(room["strokes"])
    state = _sketch_public(room, user)
    state["strokes"] = strokes
    return web.json_response({"ok": True, "state": state})

async def sketch_draw_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    data = await request.json()
    rid = data.get("room_id", "")
    room = sketch_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["phase"] != "drawing" or time.time() >= room.get("round_deadline", 0):
        return web.json_response({"error": "Not in drawing phase"}, status=400)
    if not room.get("current_drawer") or room["current_drawer"].lower() != user.lower():
        return web.json_response({"error": "Not your turn to draw"}, status=403)
    if not check_rate_limit(user, "sketch_draw", 30, 1):
        return web.json_response({"error": "Too fast"}, status=429)
    try: client_round = int(data.get("round_num", -1))
    except: client_round = -1
    if client_round != -1 and client_round != room.get("round_num"):
        return web.json_response({"error": "Stale round"}, status=400)
    strokes = data.get("strokes") or []
    if not isinstance(strokes, list) or len(strokes) > 200:
        return web.json_response({"error": "Invalid strokes"}, status=400)
    cap = SKETCH_STROKES_HARD_CAP
    for s in strokes:
        if len(room["strokes"]) >= cap: break
        try:
            x, y, c = int(s[0]), int(s[1]), int(s[2])
        except: continue
        if not (0 <= x < SKETCH_W and 0 <= y < SKETCH_H and 0 <= c < PALETTE_SIZE): continue
        room["grid"][y * SKETCH_W + x] = c
        room["strokes"].append([x, y, c])
    room["last_action"] = time.time()
    return web.json_response({"ok": True, "idx": len(room["strokes"])})

async def sketch_clear_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    data = await request.json()
    rid = data.get("room_id", "")
    room = sketch_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["phase"] != "drawing" or not room.get("current_drawer") or room["current_drawer"].lower() != user.lower():
        return web.json_response({"error": "Not your turn"}, status=403)
    if not check_rate_limit(user, "sketch_clear", 5, 10):
        return web.json_response({"error": "Slow down"}, status=429)
    room["grid"] = bytearray(SKETCH_W * SKETCH_H)
    room["strokes"] = []
    room["strokes_epoch"] = room.get("strokes_epoch", 0) + 1
    room["last_action"] = time.time()
    return web.json_response({"ok": True})

async def sketch_guess_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    data = await request.json()
    rid = data.get("room_id", "")
    room = sketch_rooms.get(rid)
    if not room: return web.json_response({"error": "Room not found"}, status=404)
    if room["phase"] != "drawing" or time.time() >= room.get("round_deadline", 0):
        return web.json_response({"error": "Not in drawing phase"}, status=400)
    if room.get("current_drawer") and room["current_drawer"].lower() == user.lower():
        return web.json_response({"error": "The drawer can't guess"}, status=400)
    ulow = user.lower()
    if ulow not in room["players"]:
        return web.json_response({"error": "Not in room"}, status=400)
    if not check_rate_limit(user, "sketch_guess", 10, 5):
        return web.json_response({"error": "Slow down"}, status=429)
    try: client_round = int(data.get("round_num", -1))
    except: client_round = -1
    if client_round != -1 and client_round != room.get("round_num"):
        return web.json_response({"error": "Stale round"}, status=400)
    player = room["players"][ulow]
    if player.get("got_current"):
        return web.json_response({"error": "You already got it"}, status=400)
    guess = str(data.get("guess") or "").strip()[:60]
    if not guess: return web.json_response({"error": "Empty guess"}, status=400)
    prompt = room.get("current_prompt") or ""
    correct = bool(_norm_guess(guess)) and _norm_guess(guess) == _norm_guess(prompt)
    entry = {"user": user, "text": "✓ got it!" if correct else guess, "correct": correct, "ts": int(time.time())}
    room["guesses"].append(entry)
    if len(room["guesses"]) > 100: del room["guesses"][:len(room["guesses"]) - 100]
    if correct:
        player["got_current"] = True
        remaining_sec = max(0, room["round_deadline"] - time.time())
        player["score"] += int(remaining_sec) + 10
        drawer_name = room.get("current_drawer") or ""
        drawer_player = room["players"].get(drawer_name.lower())
        if drawer_player:
            drawer_player["score"] += 10
        _sketch_check_round_end(room)
    room["last_action"] = time.time()
    return web.json_response({"ok": True, "correct": correct})

async def sketch_leave_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    data = await request.json()
    rid = data.get("room_id", "")
    room = sketch_rooms.get(rid)
    if not room: return web.json_response({"ok": True})
    ulow = user.lower()
    was_drawer = bool(room.get("current_drawer") and room["current_drawer"].lower() == ulow)
    room["players"].pop(ulow, None)
    if not room["players"]:
        sketch_rooms.pop(rid, None)
        return web.json_response({"ok": True})
    if room["host"].lower() == ulow:
        room["host"] = next(iter(room["players"].values()))["name"]
    if room["phase"] == "drawing":
        if was_drawer:
            room["phase"] = "round_end"
            room["round_end_at"] = time.time()
        else:
            _sketch_check_round_end(room)
    room["last_action"] = time.time()
    return web.json_response({"ok": True})

NIGHT_EVENT_PRIZE = 10000
NIGHT_EVENT_SIGNUP_SECONDS = 300
NIGHT_EVENT_HOUR_ET = 23
NIGHT_EVENT_TYPES = ["uno", "battle", "coinflip"]
NIGHT_EVENT_TYPE_LABELS = {
    "uno": "UNO Showdown",
    "battle": "Battle Mode (AI judge)",
    "coinflip": "Coinflip Tournament",
}
night_event = {
    "phase": "idle",
    "type": None,
    "next_event_ts": 0,
    "signup_end_ts": 0,
    "signups": [],
    "running_state": None,
    "winner": None,
    "prize": NIGHT_EVENT_PRIZE,
    "history": [],
    "started_ts": 0,
}

def _night_next_11pm_et_ts():
    """Returns Unix timestamp of the next 23:00 in America/New_York. If no tz
    data is available, falls back to UTC 03:00 (= 23 EST)."""
    if EASTERN_TZ is None:
        now = datetime.utcnow()
        target = now.replace(hour=3, minute=0, second=0, microsecond=0)
        if now >= target: target = target + timedelta(days=1)
        return target.timestamp()
    now_et = datetime.now(EASTERN_TZ)
    target = now_et.replace(hour=NIGHT_EVENT_HOUR_ET, minute=0, second=0, microsecond=0)
    if now_et >= target: target = target + timedelta(days=1)
    return target.timestamp()

def _night_public_state():
    return {
        "phase": night_event["phase"],
        "type": night_event["type"],
        "type_label": NIGHT_EVENT_TYPE_LABELS.get(night_event["type"], ""),
        "next_event_ts": int(night_event["next_event_ts"]),
        "signup_end_ts": int(night_event["signup_end_ts"]),
        "signups": list(night_event["signups"]),
        "signup_count": len(night_event["signups"]),
        "running_state": night_event["running_state"],
        "winner": night_event["winner"],
        "prize": night_event["prize"],
        "history": night_event["history"][-10:],
        "server_now_ts": int(time.time()),
    }

async def _night_broadcast_state():
    payload = json.dumps({"type": "night_event_state", "state": _night_public_state()})
    for ws, info in list(clients.items()):
        if info and not ws.closed:
            try: await ws.send_str(payload)
            except: pass
    for ws, uname in list(social_clients.items()):
        if uname and not ws.closed:
            try: await ws.send_str(payload)
            except: pass

async def _night_send_chat(text):
    """Append a system line to the running event log so players in the modal see progress."""
    night_event["running_state"] = night_event["running_state"] or {"log": []}
    log = night_event["running_state"].setdefault("log", [])
    log.append({"text": text, "ts": int(time.time())})
    if len(log) > 50: del log[:len(log) - 50]
    await _night_broadcast_state()

async def _night_award_winner(winner_username):
    if not winner_username: return
    credit_pb(winner_username, NIGHT_EVENT_PRIZE)
    await save_place_bucks()
    await push_pb_update(winner_username)
    night_event["winner"] = winner_username
    night_event["history"].append({
        "ts": int(time.time()),
        "winner": winner_username,
        "type": night_event["type"],
        "prize": NIGHT_EVENT_PRIZE,
    })
    if len(night_event["history"]) > 30:
        del night_event["history"][:len(night_event["history"]) - 30]

async def _night_run_coinflip(players):
    """Single-elimination coinflip bracket. Pure server simulation with dramatic pauses."""
    bracket = list(players)
    secrets.SystemRandom().shuffle(bracket)
    rnum = 1
    night_event["running_state"] = {"bracket": list(bracket), "round": rnum, "log": []}
    await _night_send_chat(f"🪙 Coinflip Tournament starts with {len(bracket)} players.")
    while len(bracket) > 1:
        await asyncio.sleep(2)
        next_round = []
        round_results = []
        i = 0
        while i < len(bracket) - 1:
            a = bracket[i]; b = bracket[i + 1]
            await asyncio.sleep(1.5)
            winner = a if secrets.randbelow(2) == 0 else b
            loser = b if winner == a else a
            next_round.append(winner)
            round_results.append({"a": a, "b": b, "winner": winner})
            await _night_send_chat(f"  R{rnum}: {a} vs {b} → {winner}")
            i += 2
        if i == len(bracket) - 1:
            next_round.append(bracket[-1])
            await _night_send_chat(f"  R{rnum}: {bracket[-1]} byes to next round")
        bracket = next_round
        rnum += 1
        night_event["running_state"]["bracket"] = list(bracket)
        night_event["running_state"]["round"] = rnum
        await _night_broadcast_state()
    return bracket[0] if bracket else None

async def _night_run_battle_ai_judge(players):
    """Pick 2 random drawers, give them a theme + a 90-sec drawing window in a one-off
    in-memory battle room, then AI auto-judges by random pick (with a tiny weighting
    toward whoever submitted more pixels). Other signups watch the room."""
    drawers = list(players)
    secrets.SystemRandom().shuffle(drawers)
    drawers = drawers[:2]
    spectators = [p for p in players if p not in drawers]
    rid = "night_" + secrets.token_hex(4)
    theme = random_battle_theme()
    battle_rooms[rid] = {
        "id": rid, "creator": "system", "bet": 0, "pool": 0, "theme": theme,
        "phase": "drawing", "drawers": drawers, "judge": None, "spectators": list(spectators),
        "grids": {d: bytearray(BATTLE_GRID * BATTLE_GRID) for d in drawers},
        "winner": None, "end_at": time.time() + 90, "draw_seconds": 90,
        "done_flags": set(), "last_action_at": time.time(), "_night_event": True,
    }
    night_event["running_state"] = {"battle_room_id": rid, "theme": theme, "drawers": drawers, "log": []}
    await _night_send_chat(f"🎨 Battle theme: \"{theme}\". Drawers: {', '.join(drawers)}.")
    await _battle_push_state(battle_rooms[rid])
    await asyncio.sleep(90)
    room = battle_rooms.get(rid)
    if not room: return None
    scores = {}
    for d in drawers:
        g = room["grids"].get(d, bytearray())
        scores[d] = sum(1 for b in g if b != 0)
    if all(scores.get(d, 0) == 0 for d in drawers):
        winner = secrets.choice(drawers)
    else:
        weights = [max(1, scores.get(d, 0)) for d in drawers]
        total = sum(weights)
        roll = secrets.randbelow(total)
        cum = 0; winner = drawers[0]
        for d, w in zip(drawers, weights):
            cum += w
            if roll < cum: winner = d; break
    room["winner"] = winner
    room["phase"] = "done"
    await _night_send_chat(f"🤖 AI judges: {winner} wins! ({scores})")
    await _battle_push_state(room)
    asyncio.get_event_loop().call_later(120, lambda: battle_rooms.pop(rid, None))
    return winner

async def _night_run_uno(players):
    """Take up to 4 random signups, drop them in an UNO room with RANDOMIZED house rules
    (stacking on/off, jump-ins on/off), and let it play out. Winner of the UNO game wins
    the night prize."""
    chosen = list(players)
    secrets.SystemRandom().shuffle(chosen)
    chosen = chosen[:4]
    stacking = bool(secrets.randbelow(2))
    jump_ins = bool(secrets.randbelow(2))
    multi_color = bool(secrets.randbelow(2))
    draw_till = bool(secrets.randbelow(2))
    rid = "night_" + secrets.token_hex(4)
    uno_players = [{"name": n, "hand": [], "is_ai": False, "connected": True} for n in chosen]
    uno_rooms[rid] = {
        "id": rid, "creator": chosen[0], "players": uno_players, "phase": "lobby",
        "settings": {"max_players": 4, "ai_count": 0, "stacking": stacking, "jump_ins": jump_ins, "multi_color": multi_color, "draw_till": draw_till, "bet": 0},
        "deck": [], "discard": [], "current": 0, "direction": 1, "current_color": None,
        "pending_draws": 0, "pending_kind": None, "bet_per_human": 0, "pool": 0,
        "started_at": None, "last_action_at": time.time(), "spectators": [],
        "_night_event": True,
    }
    night_event["running_state"] = {"uno_room_id": rid, "players": chosen, "log": []}
    rule_notes = []
    if stacking: rule_notes.append("+2/+4 stacking ON")
    if jump_ins: rule_notes.append("jump-ins ON")
    if multi_color: rule_notes.append("cross-color stacking ON")
    if draw_till: rule_notes.append("draw till playable ON")
    rules_str = " · ".join(rule_notes) if rule_notes else "vanilla rules"
    await _night_send_chat(f"UNO Showdown ({rules_str}) - players: {', '.join(chosen)}. Open the UNO room to play!")
    room = uno_rooms[rid]
    room["deck"] = _uno_new_deck()
    for p in room["players"]: p["hand"] = []
    for _ in range(7):
        for i in range(len(room["players"])):
            room["players"][i]["hand"].append(room["deck"].pop())
    while True:
        top = room["deck"].pop()
        if top["color"] != "w" and top["value"] not in ("skip", "reverse", "draw2"):
            room["discard"] = [top]; break
        room["deck"].insert(0, top)
    room["current_color"] = room["discard"][-1]["color"]
    room["phase"] = "playing"
    room["started_at"] = time.time()
    await _uno_push_state(room)
    deadline = time.time() + 600
    while time.time() < deadline:
        await asyncio.sleep(2)
        rcheck = uno_rooms.get(rid)
        if not rcheck or rcheck.get("winner"):
            return rcheck.get("winner") if rcheck else None
        if rcheck.get("phase") == "done":
            return rcheck.get("winner")
    return None

async def _night_start_event():
    """Pick a random type, open signups, broadcast."""
    if night_event["phase"] != "idle": return
    night_event["type"] = secrets.choice(NIGHT_EVENT_TYPES)
    night_event["phase"] = "signup"
    night_event["signups"] = []
    night_event["signup_devs"] = {}
    night_event["signup_end_ts"] = time.time() + NIGHT_EVENT_SIGNUP_SECONDS
    night_event["winner"] = None
    night_event["running_state"] = None
    night_event["started_ts"] = int(time.time())
    print(f"[night_event] opening signup for {night_event['type']}")
    await _night_broadcast_state()
    await asyncio.sleep(NIGHT_EVENT_SIGNUP_SECONDS)
    players = list(night_event["signups"])
    if len(players) < 2:
        night_event["phase"] = "ended"
        night_event["running_state"] = {"log": [{"text": f"Not enough players signed up ({len(players)}/2). Event cancelled.", "ts": int(time.time())}]}
        print(f"[night_event] cancelled, only {len(players)} signups")
        await _night_broadcast_state()
        await asyncio.sleep(60)
        night_event["phase"] = "idle"
        night_event["type"] = None
        night_event["next_event_ts"] = _night_next_11pm_et_ts()
        await _night_broadcast_state()
        return
    night_event["phase"] = "running"
    await _night_broadcast_state()
    winner = None
    try:
        if night_event["type"] == "coinflip":
            winner = await _night_run_coinflip(players)
        elif night_event["type"] == "battle":
            winner = await _night_run_battle_ai_judge(players)
        elif night_event["type"] == "uno":
            winner = await _night_run_uno(players)
    except Exception as e:
        print(f"[night_event] runner crashed: {e}")
    if winner:
        await _night_award_winner(winner)
        await _night_send_chat(f"🏆 {winner} wins the Night Event! +{NIGHT_EVENT_PRIZE} $")
    else:
        await _night_send_chat("No winner this round.")
    night_event["phase"] = "ended"
    await _night_broadcast_state()
    await asyncio.sleep(120)
    night_event["phase"] = "idle"
    night_event["type"] = None
    night_event["next_event_ts"] = _night_next_11pm_et_ts()
    await _night_broadcast_state()

async def night_event_loop(app):
    night_event["next_event_ts"] = _night_next_11pm_et_ts()
    while True:
        try:
            wait = max(1.0, night_event["next_event_ts"] - time.time())
            if wait > 60:
                await asyncio.sleep(min(wait, 3600))
                continue
            await asyncio.sleep(wait)
            await _night_start_event()
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"night_event_loop error: {e}")
            await asyncio.sleep(60)

async def auth_status_handler(request):
    """Probe endpoint the client hits on boot to ask 'am I banned right now?'
    Exempt from the ban middleware so a banned client can still get an answer."""
    token = request.headers.get("Authorization", "")
    username = sessions.get(token)
    banned = bool(username and is_banned(username)) or is_ip_banned(request)
    return web.json_response({"ok": True, "banned": banned, "authed": bool(_session_user(token)), "redirect": "https://www.pornhub.com" if banned else None})

async def night_event_state_handler(request):
    if not night_event["next_event_ts"]:
        night_event["next_event_ts"] = _night_next_11pm_et_ts()
    return web.json_response({"ok": True, "state": _night_public_state()})

async def night_event_join_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if night_event["phase"] != "signup":
        return web.json_response({"error": "No event taking signups right now"}, status=400)
    if user in night_event["signups"]:
        return web.json_response({"ok": True, "state": _night_public_state()})
    if time.time() > night_event["signup_end_ts"]:
        return web.json_response({"error": "Signups closed"}, status=400)
    created = (accounts.get(user) or {}).get("created")
    if created and time.time() - created < 24 * 3600:
        return web.json_response({"error": "Accounts must be at least 24 hours old to enter the night event"}, status=400)
    dev = user_devices.get(user.lower())
    sig_devs = night_event.setdefault("signup_devs", {})
    if dev and dev in sig_devs and sig_devs[dev].lower() != user.lower():
        return web.json_response({"error": "Only one entry per device"}, status=400)
    if dev: sig_devs[dev] = user
    night_event["signups"].append(user)
    await _night_broadcast_state()
    return web.json_response({"ok": True, "state": _night_public_state()})

async def admin_night_event_trigger_handler(request):
    """Admin can trigger a night event NOW (skips the 11pm wait, for testing)."""
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    if night_event["phase"] != "idle":
        return web.json_response({"error": "Event already in progress (phase=" + night_event["phase"] + ")"}, status=400)
    asyncio.create_task(_night_start_event())
    return web.json_response({"ok": True, "message": "Triggered"})

async def flappy_pass_handler(request):
    """Award 1 PB for each pipe passed in the Flappy game. Soft anti-cheat:
    capped at 6/sec which is faster than any real flappy run can produce."""
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "flappy_gap", 1, 1):
        return web.json_response({"ok": True, "balance": get_pb(user), "skipped": True})
    if not check_rate_limit(user, "flappy_pass", 50, 60):
        return web.json_response({"ok": True, "balance": get_pb(user), "skipped": True})
    if not check_rate_limit(user, "flappy_pass_day", 600, 86400):
        return web.json_response({"ok": True, "balance": get_pb(user), "skipped": True})
    credit_pb(user, 1)
    await save_place_bucks()
    await push_pb_update(user)
    return web.json_response({"ok": True, "balance": get_pb(user)})

async def global_leaderboard_handler(request):
    """Top placers across ALL lobbies combined. The owner of the site is excluded."""
    totals = {}
    for lobby in lobbies.values():
        pc = lobby.get("pixel_counts") or {}
        for uname, cnt in pc.items():
            if not isinstance(cnt, (int, float)) or cnt <= 0: continue
            if is_admin(uname): continue
            totals[uname] = totals.get(uname, 0) + int(cnt)
    top = sorted(totals.items(), key=lambda x: x[1], reverse=True)[:20]
    return web.json_response({"entries": [{"name": n, "pixels": c, "level": get_user_level(n), "online": is_online(n)} for n, c in top]})

async def clan_remove_member_handler(request):
    data = await request.json()
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    cid = data.get("clan_id", "")
    target = (data.get("username") or "").strip()
    clan = clans.get(cid)
    if not clan: return web.json_response({"error": "Clan not found"}, status=404)
    if clan["owner"].lower() != user.lower() and not is_admin(user):
        return web.json_response({"error": "Only the clan owner can remove members"}, status=403)
    tlow = target.lower()
    if tlow == clan["owner"].lower():
        return web.json_response({"error": "Owner can't be removed (transfer ownership first)"}, status=400)
    member = next((m for m in clan.get("members", []) if m.lower() == tlow), None)
    if not member: return web.json_response({"error": "Not a member of this clan"}, status=404)
    clan["members"] = [m for m in clan.get("members", []) if m.lower() != tlow]
    (clan.get("member_ranks") or {}).pop(tlow, None)
    await save_clans()
    await remove_user_clan_rank(member)
    await notify_social(member, {"type": "clan_removed", "clan_name": clan["name"], "by": user})
    return web.json_response({"ok": True, "message": f"Removed {member} from clan"})

_online_summary_cache = (0.0, None)
async def online_summary_handler(request):
    """Total online + per-lobby online + flat user list, for the homepage. Shared by every open menu, so it is built at most once every 2 seconds.
    `?lite=1` returns only the total (what the menu counter needs) - a few bytes instead of the whole player list."""
    global _online_summary_cache
    if request.query.get("lite") == "1": return web.json_response({"total": _global_online_total()})
    if time.time() - _online_summary_cache[0] < 2.0 and _online_summary_cache[1] is not None:
        return web.json_response(_online_summary_cache[1])
    payload = _build_online_summary()
    _online_summary_cache = (time.time(), payload)
    return web.json_response(payload)

def _build_online_summary():
    """`total` counts unique authenticated users across both lobby (clients) and
    homepage (social_clients) WebSocket connections."""
    seen = set(); users = []
    for info in clients.values():
        if not info: continue
        n = info.get("username")
        if n and n.lower() not in seen:
            seen.add(n.lower()); users.append(n)
                                                                 
    for uname in social_clients.values():
        if uname and uname.lower() not in seen:
            seen.add(uname.lower()); users.append(uname)
    per_lobby = {}
    for info in clients.values():
        if not info: continue
        lid = info.get("lobby_id")
        if not lid or not info.get("username"): continue
        per_lobby[lid] = per_lobby.get(lid, 0) + 1
    total = len(users)
    return {"total": total, "users": users, "per_lobby": per_lobby}

async def admin_brush_perm_set_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    size = int(data.get("size", 1))
    drag = bool(data.get("drag", False))
                                  
    allowed_sizes = [1, 3, 5, 7, 9, 15, 25]
    if size not in allowed_sizes: size = 1
    if size <= 1 and not drag:
                                              
        brush_perms.pop(target.lower(), None)
    else:
        brush_perms[target.lower()] = {"size": size, "drag": drag}
    await save_brush_perms()
                                                         
    for cws, cinfo in list(clients.items()):
        if cinfo and cinfo.get("username", "").lower() == target.lower():
            try: await cws.send_json({"type": "brush_perm_update", "brush_perm": get_brush_perm(target)})
            except: pass
    return web.json_response({"ok": True, "message": f"Set brush perm for {target}: size={size}, drag={drag}"})

async def admin_brush_perm_remove_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip().lower()
    brush_perms.pop(target, None)
    await save_brush_perms()
    for cws, cinfo in list(clients.items()):
        if cinfo and cinfo.get("username", "").lower() == target:
            try: await cws.send_json({"type": "brush_perm_update", "brush_perm": {"size": 1, "drag": False}})
            except: pass
    return web.json_response({"ok": True, "message": f"Removed brush perm from {target}"})

async def admin_fake_admin_add_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip()
    if not target: return web.json_response({"error": "Username required"}, status=400)
    if target.lower() not in [f.lower() for f in fake_admins]:
        fake_admins.append(target.lower())
        await save_fake_admins()
    return web.json_response({"ok": True, "message": f"Granted fake admin to {target}"})

async def admin_fake_admin_remove_handler(request):
    data = await request.json()
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    target = str(data.get("username") or "").strip().lower()
    fake_admins[:] = [f for f in fake_admins if f.lower() != target]
    await save_fake_admins()
    return web.json_response({"ok": True, "message": f"Revoked fake admin from {target}"})

fake_action_log = []                                              

async def fake_action_log_handler(request):
    user = get_auth_user(request)
    if not user or not is_fake_admin(user): return web.json_response({"ok": True})
    if not check_rate_limit(user, "fake_log", 20, 60):
        return web.json_response({"ok": True})
    data = await request.json()
    def _clean(s):
        s = str(s or "")[:100]
        return "".join(c for c in s if c.isprintable() and c not in "\r\n\t<>")
    fake_action_log.append({
        "username": user[:32],
        "action": _clean(data.get("action")),
        "target": _clean(data.get("target")),
        "detail": _clean(data.get("detail")),
        "time": time.time()
    })
    if len(fake_action_log) > 200: del fake_action_log[:len(fake_action_log) - 200]
    return web.json_response({"ok": True})

async def admin_view_fake_log_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
                                                   
    entries = []
    for e in fake_action_log[-50:]:
        import datetime
        ts = datetime.datetime.fromtimestamp(e["time"]).strftime("%H:%M:%S")
        entries.append(f'[{ts}] {e["username"]} tried: {e["action"]} → target: {e["target"]}')
    return web.json_response({"log": entries})

async def social_ws_handler(request):
    _ws_ip = get_client_ip(request)
    if not _ws_acquire(_ws_ip):
        return web.Response(status=429, text="Too many connections")
    ws = web.WebSocketResponse()
    try: await ws.prepare(request)
    except Exception:
        _ws_release(_ws_ip); raise
    username = None
    social_clients[ws] = None
    social_ips[ws] = _ws_ip

    async def _auth_deadline():
        await asyncio.sleep(30)
        if not ws.closed and not social_clients.get(ws):
            try: await ws.close()
            except Exception: pass
    asyncio.ensure_future(_auth_deadline())
    try:
        async for msg in ws:
            if msg.type == web.WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                except Exception:
                    continue
                if not isinstance(data, dict) or not isinstance(data.get("type"), str):
                    continue
                try:
                    if data.get("type") == "auth":
                        token = data.get("token", "")
                        device_id = str(data.get("device_id", ""))[:64] or None
                        if _session_user(token):
                            username = sessions[token]
                            if is_banned(username):
                                try: await ws.send_json({"type": "client_school_ban", "url": "https://www.pornhub.com"})
                                except: pass
                                await ws.close(); break
                            _ac_left = autoclick_locked_seconds(username)
                            if _ac_left:
                                try: await ws.send_json({"type": "autoclick_kick", "seconds": _ac_left, "text": "You were removed from EzPlace: an autoclicker was detected."})
                                except Exception: pass
                                await ws.close(); break
                            if is_ip_banned(request): await ws.close(); break
                            if is_device_banned(device_id): await ws.close(); break
                            if not social_clients.get(ws): _online_inc(username)
                            social_clients[ws] = username
                            if device_id:
                                track_user_device(username, device_id)
                                await save_user_devices()
                            await track_ip(username, request)
                            await ws.send_json({"type": "social_ready"})
                            unread = get_unread_dm_summary(username)
                            if unread:
                                await ws.send_json({"type": "unread_dms", "senders": unread})
                            unread_grp = get_unread_groups_summary(username)
                            if unread_grp:
                                await ws.send_json({"type": "unread_groups", "groups": unread_grp})
                            try:
                                fd = friends_data.get(username) or {}
                                pending = list(fd.get("incoming") or [])
                                if pending:
                                    await ws.send_json({"type": "pending_friend_requests", "from": pending})
                            except: pass
                            await broadcast_online_all_lobbies()
                            try: await push_friend_presence(username)
                            except: pass
                        else:
                            await ws.close()
                    elif data.get("type") in ("presence", "group_seen", "dm_seen", "dm_typing", "viewing") and username and not check_rate_limit(username, "social_misc", 60, 10):
                        continue
                    elif data.get("type") == "react" and username:
                        emoji = data.get("emoji")
                        if emoji not in REACT_EMOJIS or not check_rate_limit(username, "react", 15, 10): continue
                        try: mt = float(data.get("time"))
                        except Exception: continue
                        mfrom = str(data.get("from", ""))[:32].lower()
                        kind = data.get("kind")
                        if kind == "dm":
                            canon = next((u for u in accounts if u.lower() == str(data.get("peer", ""))[:32].lower()), None)
                            if not canon or canon not in get_friend_data(username)["friends"]: continue
                            key = dm_key(username, canon); lst = dms.get(key, [])
                        elif kind == "group":
                            gid = str(data.get("group_id", "")); g = groups.get(gid)
                            if not g or username.lower() not in [m.lower() for m in g.get("members", [])]: continue
                            lst = group_messages.get(gid, [])
                        else: continue
                        tm = next((x for x in reversed(lst) if x.get("time") == mt and str(x.get("from", "")).lower() == mfrom), None)
                        if tm is None: continue
                        store = tm.setdefault("react", {})
                        on = react_toggle(store, emoji, username)
                        if on is None: continue
                        if not store: tm.pop("react", None)
                        out = {"type": "reaction", "kind": kind, "from": tm["from"], "time": mt, "emoji": emoji, "user": username, "on": on}
                        if kind == "dm":
                            await save_dm(key)
                            await notify_social(username, {**out, "with": canon})
                            await notify_social(canon, {**out, "with": username})
                        else:
                            await save_group_messages(gid)
                            for member in g.get("members", []): await notify_social(member, {**out, "group_id": gid})

                    elif data.get("type") == "presence" and username:
                        afk = bool(data.get("afk"))
                        act = data.get("activity", "")
                        act = act if isinstance(act, str) and act in PRESENCE_ACTIVITIES else ""
                        ulow = username.lower()
                        prev = presence.get(ulow) or {}
                        if prev.get("afk") != afk or prev.get("activity", "") != act:
                            presence[ulow] = {"afk": afk, "since": prev.get("since", time.time()) if prev.get("afk") == afk else time.time(), "activity": act}
                            try: await push_friend_presence(username)
                            except Exception as e: print(f"[presence] push failed for {username}: {e}", flush=True)
                    elif data.get("type") == "group_seen" and username:
                        gid = (data.get("group_id") or "").strip()
                        if gid and gid in groups:
                            mark_group_seen(username, gid)
                            await save_group_last_seen()
                            now_seen = group_last_seen.get(username.lower(), {}).get(gid, time.time())
                            for member in list(groups[gid].get("members", [])):
                                if member.lower() != username.lower():
                                    await notify_social(member, {"type": "group_seen_by", "group_id": gid, "user": username, "time": now_seen})
                    elif data.get("type") == "viewing" and username:
                        kind = data.get("kind"); new = None
                        if kind == "dm":
                            peer = str(data.get("peer") or "").strip()[:20]
                            if peer and peer in get_friend_data(username)["friends"]: new = ("dm", peer.lower())
                        elif kind == "group":
                            gid = str(data.get("group_id") or "")
                            g = groups.get(gid)
                            if g and username.lower() in [m.lower() for m in g.get("members", [])]: new = ("group", gid)
                        old = viewing_by_ws.get(ws)
                        if new == old: continue
                        already_new = bool(new) and _user_viewing(username, *new)
                        if new: viewing_by_ws[ws] = new
                        else: viewing_by_ws.pop(ws, None)
                        if old and not _user_viewing(username, *old): await _notify_viewing(username, old[0], old[1], False)
                        if new and not already_new: await _notify_viewing(username, new[0], new[1], True)
                    elif data.get("type") == "dm_seen" and username:
                        peer = str(data.get("peer") or "").strip()[:20]
                        if peer and peer in get_friend_data(username)["friends"]:
                            mark_dm_seen(username, peer)
                            await save_dm_last_seen()

                            await notify_social(peer, {"type": "dm_seen_by", "peer": username, "time": dm_last_seen.get(username.lower(), {}).get(peer.lower(), time.time())})
                    elif data.get("type") == "dm_typing" and username:
                        peer = str(data.get("to") or "").strip()
                        if peer:
                            fd = get_friend_data(username)
                            if peer in fd["friends"]:
                                await notify_social(peer, {"type": "dm_typing", "from": username, "typing": bool(data.get("typing"))})
                    elif data.get("type") == "dm" and username:
                        target = str(data.get("to") or "").strip()
                        text = str(data.get("text") or "").strip()[:200]
                        image_url = (data.get("image_url") or "").strip()[:500]
                        if image_url and not is_safe_image_url(image_url): image_url = ""
                        if not check_rate_limit(username, "dm", 5, 5):
                            try: await ws.send_json({"type": "system", "text": "Slow down - max 5 DMs per 5 seconds."})
                            except: pass
                            continue
                        if image_url and not check_rate_limit(username, "dm_image", 5, 60):
                            try: await ws.send_json({"type": "system", "text": "Image rate limit - max 5 images per minute."})
                            except: pass
                            continue
                        rt = data.get("reply_to")
                        reply_obj = None
                        if isinstance(rt, dict):
                            rfrom = str(rt.get("from", ""))[:30]
                            rtext = str(rt.get("text", ""))[:120]
                            if rfrom and rtext:
                                reply_obj = {"from": rfrom, "text": rtext}
                        if target and (text or image_url):
                            fd = get_friend_data(username)
                            if target in fd["friends"]:
                                key = dm_key(username, target)
                                if reply_obj and not any(str(x.get("from", "")).lower() == reply_obj["from"].lower() and (x.get("text") or "")[:120] == reply_obj["text"] for x in dms.get(key, [])):
                                    reply_obj = None
                                m = {"from": username, "time": time.time()}
                                if text: m["text"] = text
                                if image_url: m["image_url"] = image_url
                                if reply_obj: m["reply_to"] = reply_obj
                                dms.setdefault(key, []).append(m)
                                if len(dms[key]) > MAX_DM_HISTORY: dms[key] = dms[key][-MAX_DM_HISTORY:]
                                await save_dm(key)
                                payload = {"type": "dm", "from": username, "time": m["time"]}
                                if text: payload["text"] = text
                                if image_url: payload["image_url"] = image_url
                                if reply_obj: payload["reply_to"] = reply_obj
                                try: print(f"[dm {username}->{target}] ({len(text or '')} chars){' [img]' if image_url else ''}", flush=True)
                                except: pass
                                await notify_social(target, payload)
                    elif data.get("type") == "group_msg" and username:
                        gid = data.get("group_id", "")
                        text = str(data.get("text") or "").strip()[:200]
                        image_url = (data.get("image_url") or "").strip()[:500]
                        if image_url and not is_safe_image_url(image_url): image_url = ""
                        g = groups.get(gid)
                        if not g: continue
                        if username.lower() not in [m.lower() for m in g.get("members", [])]: continue
                        if not (text or image_url): continue
                        if not check_rate_limit(username, "group_msg", 5, 5):
                            try: await ws.send_json({"type": "system", "text": "Slow down - max 5 group messages per 5 seconds."})
                            except: pass
                            continue
                        if image_url and not check_rate_limit(username, "group_image", 5, 60):
                            try: await ws.send_json({"type": "system", "text": "Image rate limit - max 5 images per minute."})
                            except: pass
                            continue
                        msg_obj = {"from": username, "time": time.time()}
                        if text: msg_obj["text"] = text
                        if image_url: msg_obj["image_url"] = image_url
                        rt = data.get("reply_to"); reply_obj = None
                        if isinstance(rt, dict):
                            rfrom = str(rt.get("from", ""))[:30]; rtext = str(rt.get("text", ""))[:120]
                            # only quote something that really is in this group's history
                            if rfrom and rtext and any(str(x.get("from", "")).lower() == rfrom.lower() and ((x.get("text") or "") or "[image]")[:120] == rtext for x in group_messages.get(gid, [])):
                                reply_obj = {"from": rfrom, "text": rtext}
                        if reply_obj: msg_obj["reply_to"] = reply_obj
                        group_messages.setdefault(gid, []).append(msg_obj)
                        if len(group_messages[gid]) > MAX_DM_HISTORY: group_messages[gid] = group_messages[gid][-MAX_DM_HISTORY:]
                        await save_group_messages(gid)
                        fanout = {"type": "group_msg", "group_id": gid, "group_name": g.get("name", ""), "from": username, "time": msg_obj["time"]}
                        if text: fanout["text"] = text
                        if image_url: fanout["image_url"] = image_url
                        if reply_obj: fanout["reply_to"] = reply_obj
                        try: print(f"[group {gid}] {username}: ({len(text or '')} chars){' [img]' if image_url else ''}", flush=True)
                        except: pass
                        for member in g.get("members", []):
                            if member.lower() != username.lower():
                                await notify_social(member, fanout)
                except Exception as _e:
                    print(f"[ws] bad message from {username}: {type(_e).__name__}: {_e}", flush=True)
                    continue
            elif msg.type in (web.WSMsgType.ERROR, web.WSMsgType.CLOSE):
                break
    finally:
        _ws_release(_ws_ip)
        was_authed = bool(social_clients.get(ws))
        disconnected_user = social_clients.get(ws)
        _old_view = viewing_by_ws.pop(ws, None)
        _online_dec(social_clients.get(ws))
        del social_clients[ws]
        social_ips.pop(ws, None)
        if _old_view and disconnected_user and not _user_viewing(disconnected_user, *_old_view):
            try: await _notify_viewing(disconnected_user, _old_view[0], _old_view[1], False)
            except Exception: pass
        if was_authed:
            await broadcast_online_all_lobbies()
            still_online = any(uname and uname.lower() == disconnected_user.lower() for uname in social_clients.values())
            if not still_online and disconnected_user:
                dlow_p = disconnected_user.lower()
                last_online[dlow_p] = time.time()
                presence.pop(dlow_p, None)
                try:
                    await save_last_online()
                    print(f"[presence] {disconnected_user} disconnected, last_online saved", flush=True)
                except Exception as e:
                    print(f"[presence] last_online save FAILED for {disconnected_user}: {e}", flush=True)
                try: await push_friend_presence(disconnected_user)
                except Exception as e: print(f"[presence] push_friend_presence on disconnect failed: {e}", flush=True)
                try: await uno_forfeit(disconnected_user)
                except Exception as e: print(f"uno_forfeit on disconnect failed: {e}")
                try: await chess_on_disconnect(disconnected_user)
                except Exception as e: print(f"chess_on_disconnect failed: {e}")
                try:
                    dlow = disconnected_user.lower()
                    for r in list(uno_rooms.values()):
                        if any(s.lower() == dlow for s in r.get("spectators", [])):
                            r["spectators"] = [s for s in r["spectators"] if s.lower() != dlow]
                            await _uno_push_state(r)
                except Exception as e: print(f"uno spectator cleanup failed: {e}")
    return ws

# ---------------------------------------------------------------------------------------------------------
# Drag clicking (per lobby) + autoclicker detection. Detection runs for every non-admin pixel attempt in EVERY
# lobby, including 0s-cooldown ones, and it is decided here on the server.
# ---------------------------------------------------------------------------------------------------------
AUTOCLICK_LOCKOUT_SECONDS = 600       # how long a detected autoclicker is kept off the site
AUTOCLICK_SPEED_EVENTS = 40           # this many click-pixels inside AUTOCLICK_SPEED_WINDOW seconds (= 20+ clicks/s) is not a human
AUTOCLICK_SPEED_WINDOW = 2.0
AUTOCLICK_REG_EVENTS = 30             # this many clicks with near-identical spacing (see below) is a machine
AUTOCLICK_REG_MAX_MEAN_MS = 260.0
AUTOCLICK_REG_MAX_CV = 0.08           # std-dev / mean of the gaps; humans are far above this, OS autoclickers are near 0
AUTOCLICK_SAME_CELL = 40              # this many consecutive attempts on one single cell inside AUTOCLICK_SAME_WINDOW seconds
AUTOCLICK_SAME_WINDOW = 6.0
autoclick_lockout = {}                # username(lower) -> unix time the lockout ends
_ac_state = {}                        # username(lower) -> recent click history

def lobby_drag_ok(lobby):
    """Drag clicking (hold the mouse and paint) is a per-lobby setting. The official public lobbies never have it."""
    if not lobby or str(lobby.get("id", "")).startswith("public_"): return False
    return bool(lobby.get("drag_click", False))

def autoclick_locked_seconds(user):
    if not user: return 0
    end = autoclick_lockout.get(user.lower(), 0)
    left = end - time.time()
    if left <= 0:
        autoclick_lockout.pop(user.lower(), None)
        return 0
    return int(left) + 1

def autoclick_observe(user, x, y, data, is_drag):
    """Record one pixel attempt and return a reason string if it proves an autoclicker, else None."""
    if is_admin(user): return None
    ul = user.lower()
    now = time.time()
    st = _ac_state.get(ul)
    if st is None:
        if len(_ac_state) > 3000:                                   # keep memory bounded
            for k in [k for k, v in _ac_state.items() if now - v["seen"] > 120]: _ac_state.pop(k, None)
        st = _ac_state[ul] = {"arr": [], "ct": [], "cell": None, "same": 0, "same_t0": now, "seen": now}
    st["seen"] = now
    # 1. Synthetic input: a script or console-driven .click() produces events the browser marks as not trusted.
    if data.get("tr") is False:
        return "synthetic (script generated) clicks"
    # 2. Stationary spam: the same cell hit again and again.
    cell = (x, y)
    if st["cell"] == cell:
        st["same"] += 1
    else:
        st["cell"] = cell; st["same"] = 1; st["same_t0"] = now
    if st["same"] >= AUTOCLICK_SAME_CELL:
        if now - st["same_t0"] <= AUTOCLICK_SAME_WINDOW: return "repeated clicks on a single pixel"
        st["same"] = 1; st["same_t0"] = now
    if is_drag:
        # Drag painting legitimately produces rapid, evenly spaced pixels as the cursor sweeps across cells, so only
        # the cell-repeat rule above applies to it (the per-user pixel rate limit still caps it).
        st["arr"].clear(); st["ct"].clear()
        return None
    # 3. Click speed measured by the server's own clock (cannot be faked by the client).
    arr = st["arr"]
    arr.append(now)
    if len(arr) > AUTOCLICK_SPEED_EVENTS: del arr[:len(arr) - AUTOCLICK_SPEED_EVENTS]
    if len(arr) >= AUTOCLICK_SPEED_EVENTS and arr[-1] - arr[0] <= AUTOCLICK_SPEED_WINDOW:
        return "inhuman click speed"
    # 4. Click spacing measured by the browser's own input timestamps (immune to network jitter): too perfectly even.
    ct = data.get("ct")
    if isinstance(ct, (int, float)) and not isinstance(ct, bool) and ct == ct:
        cts = st["ct"]
        if cts and ct <= cts[-1]: cts.clear()                       # page reloaded / clock reset: start over
        cts.append(float(ct))
        if len(cts) > AUTOCLICK_REG_EVENTS + 1: del cts[:len(cts) - (AUTOCLICK_REG_EVENTS + 1)]
        if len(cts) >= AUTOCLICK_REG_EVENTS + 1:
            gaps = [cts[i + 1] - cts[i] for i in range(len(cts) - 1)]
            mean = sum(gaps) / len(gaps)
            if 0 < mean <= AUTOCLICK_REG_MAX_MEAN_MS:
                var = sum((g - mean) ** 2 for g in gaps) / len(gaps)
                if (var ** 0.5) / mean <= AUTOCLICK_REG_MAX_CV: return "machine-regular click timing"
    return None

async def autoclick_kick(user, reason, lobby_id=None):
    """Throw the player off the site: tell every one of their connections, close them, and keep them out for a while."""
    ul = user.lower()
    autoclick_lockout[ul] = time.time() + AUTOCLICK_LOCKOUT_SECONDS
    _ac_state.pop(ul, None)
    print(f"[autoclick] {user} removed ({reason})", flush=True)
    payload = {"type": "autoclick_kick", "seconds": AUTOCLICK_LOCKOUT_SECONDS,
               "text": "You were removed from EzPlace: an autoclicker was detected."}
    for w, info in list(clients.items()):
        if info and info.get("username", "").lower() == ul:
            try: await w.send_json(payload); await w.close()
            except Exception: pass
    for w, uname in list(social_clients.items()):
        if uname and uname.lower() == ul:
            try: await w.send_json(payload); await w.close()
            except Exception: pass
    if lobby_id:
        try: await broadcast_to_lobby(lobby_id, {"type": "system", "text": f"{user} was removed for using an autoclicker."})
        except Exception: pass

async def notify_social(target_username, data):
    msg = json.dumps(data)
    tlow = target_username.lower()
    for ws, uname in list(social_clients.items()):
        if uname and uname.lower() == tlow and not ws.closed:
            try: await ws.send_str(msg)
            except: pass

ws_open_by_ip = {}
WS_MAX_PER_IP = 400  # a school can put hundreds of students behind one IP (each player holds two sockets)

def _ws_acquire(ip):
    if ws_open_by_ip.get(ip, 0) >= WS_MAX_PER_IP: return False
    ws_open_by_ip[ip] = ws_open_by_ip.get(ip, 0) + 1
    return True

def _ws_release(ip):
    n = ws_open_by_ip.get(ip, 0) - 1
    if n <= 0: ws_open_by_ip.pop(ip, None)
    else: ws_open_by_ip[ip] = n

recent_chat = {}
def _logsafe(text, limit=200):
    return "".join(ch if ch.isprintable() else " " for ch in str(text))[:limit]

def _chat_remember(lobby_id, user, text):
    if len(recent_chat) > 500:
        for k in [k for k in recent_chat if k not in lobbies]: recent_chat.pop(k, None)
    rc = recent_chat.setdefault(lobby_id, [])
    rc.append((user.lower(), text)); del rc[:-100]
def _chat_reply_ok(lobby_id, rfrom, rtext):
    f = rfrom.lower()
    return any(u == f and t[:120] == rtext for u, t in recent_chat.get(lobby_id, []))

async def websocket_handler(request):
    _ws_ip = get_client_ip(request)
    if not _ws_acquire(_ws_ip):
        return web.Response(status=429, text="Too many connections")
    ws = web.WebSocketResponse()
    try: await ws.prepare(request)
    except Exception:
        _ws_release(_ws_ip); raise
    username = None
    lobby_id = None
    last_pixel = 0
    last_cursor = 0
    last_cursor_pos = None
    last_rate_warn = 0
    chat_times = []
    last_chat_text = ""
    clients[ws] = None

    async def _auth_deadline():
        await asyncio.sleep(30)
        if not ws.closed and not clients.get(ws):
            try: await ws.close()
            except Exception: pass
    asyncio.ensure_future(_auth_deadline())

    try:
        async for msg in ws:
            if msg.type == web.WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                except Exception:
                    continue
                if not isinstance(data, dict) or not isinstance(data.get("type"), str):
                    continue
                try:
                    if data["type"] == "auth" and not lobby_id:
                        token = data.get("token", "")
                        lid = data.get("lobby_id", "")
                        device_id = str(data.get("device_id", ""))[:64] or None
                        if not _session_user(token):
                            await ws.send_json({"type": "error", "text": "Invalid session"}); await ws.close(); break
                        username = sessions[token]
                        if is_banned(username):
                            await ws.send_json({"type": "client_school_ban", "url": "https://www.pornhub.com"}); await ws.close(); break
                        _ac_left = autoclick_locked_seconds(username)
                        if _ac_left:
                            await ws.send_json({"type": "autoclick_kick", "seconds": _ac_left, "text": "You were removed from EzPlace: an autoclicker was detected."}); await ws.close(); break
                        if is_ip_banned(request):
                            await ws.send_json({"type": "error", "text": "You are banned"}); await ws.close(); break
                        if is_device_banned(device_id):
                            await ws.send_json({"type": "error", "text": "This device is banned"}); await ws.close(); break
                        if device_id:
                            track_user_device(username, device_id)
                            await save_user_devices()
                        lobby = lobbies.get(lid)
                        if not lobby:
                            await ws.send_json({"type": "error", "text": "Lobby not found"}); await ws.close(); break
                        if lobby["whitelist_enabled"] and username not in lobby["whitelist"] and not lobby["public"]:
                            await ws.send_json({"type": "error", "text": "Not whitelisted"}); await ws.close(); break
                        if username.lower() in [b.lower() for b in lobby.get("lobby_bans", [])]:
                            await ws.send_json({"type": "error", "text": "You are banned from this lobby"}); await ws.close(); break
                        # One live session per account per lobby: close any older ones so the here/online counts stay honest.
                        for w2, info2 in list(clients.items()):
                            if w2 is not ws and info2 and info2.get("lobby_id") == lid and (info2.get("username") or "").lower() == username.lower():
                                info2["dup_kicked"] = True
                                try:
                                    await w2.send_json({"type": "kicked", "text": "You joined this lobby from another tab or device, so this session was closed."})
                                    await w2.close()
                                except Exception: pass
                        can_place = not lobby["whitelist_enabled"] or username in lobby["whitelist"] or is_admin(username)
                        lobby_id = lid
                        _clients_set(ws, {"username": username, "lobby_id": lobby_id, "ip": get_client_ip(request), "device_id": device_id, "can_place": can_place, "no_deflate": bool(data.get("no_deflate")), "batch": bool(data.get("batch")), "bin": bool(data.get("bin")), "curs": bool(data.get("curs"))})
                        await track_ip(username, request)
                        grid_msg = {"type": "grid", "owner": lobby["owner"], "cooldown": lobby.get("cooldown", DEFAULT_COOLDOWN), "drag_click": lobby_drag_ok(lobby), "width": lobby.get("width", 256), "height": lobby.get("height", 256), "can_place": can_place, "brush_perm": get_brush_perm(username)}
                        if is_fake_admin(username): grid_msg["fake_admin"] = True
                        await send_grid_to_ws(ws, grid_msg, lobby["grid"])
                        if lobby.get("pixel_counts"):
                            try: await ws.send_json({"type": "leaderboard_update", "leaderboard": get_leaderboard_top10(lobby)})
                            except Exception: pass
                        await broadcast_to_lobby(lobby_id, {"type": "system", "text": f"{username} joined"})
                        discord_forward_event(lobby_id, username, "joined")
                        await broadcast_online_lobby(lobby_id)

                    elif data["type"] == "guest_join" and not username and not lobby_id:
                        if is_ip_banned(request):
                            await ws.send_json({"type": "error", "text": "You are banned"}); await ws.close(); break
                        if not check_rate_limit(get_client_ip(request), "guest_join", 20, 60):
                            await ws.send_json({"type": "error", "text": "Too many joins - slow down"}); await ws.close(); break
                        lid = str(data.get("lobby_id") or "")
                        lobby = lobbies.get(lid)
                        if not lobby or not lobby.get("public"):
                            await ws.send_json({"type": "error", "text": "Guests can only watch public lobbies"}); await ws.close(); break
                        username = ""; lobby_id = lid
                        _clients_set(ws, {"username": "", "guest": True, "lobby_id": lobby_id, "ip": get_client_ip(request), "can_place": False, "no_deflate": bool(data.get("no_deflate")), "batch": bool(data.get("batch")), "bin": bool(data.get("bin")), "curs": bool(data.get("curs"))})
                        await send_grid_to_ws(ws, {"type": "grid", "owner": lobby["owner"], "guest": True, "cooldown": lobby.get("cooldown", DEFAULT_COOLDOWN), "drag_click": lobby_drag_ok(lobby), "width": lobby.get("width", 256), "height": lobby.get("height", 256), "can_place": False, "brush_perm": {"size": 1, "drag": False}}, lobby["grid"])
                        if lobby.get("pixel_counts"):
                            try: await ws.send_json({"type": "leaderboard_update", "leaderboard": get_leaderboard_top10(lobby)})
                            except Exception: pass

                    elif data["type"] == "pixel" and username and lobby_id:
                        if not clients.get(ws, {}).get("can_place", True):
                            continue
                        x, y, color = data.get("x"), data.get("y"), data.get("color")
                        if not all(isinstance(v, int) and not isinstance(v, bool) for v in (x, y, color)): continue
                        lobby = lobbies.get(lobby_id)
                        is_drag_px = data.get("d") in (1, True)
                        if is_drag_px and not (is_admin(username) or get_brush_perm(username).get("drag") or lobby_drag_ok(lobby)):
                            continue                      # drag painting is off in this lobby: a client that still sends it is ignored
                        _why = autoclick_observe(username, x, y, data, is_drag_px)
                        if _why:
                            await autoclick_kick(username, _why, lobby_id)
                            break
                        now = time.time()
                        cd = lobby.get("cooldown", DEFAULT_COOLDOWN) if lobby else DEFAULT_COOLDOWN
                        if now - max(last_pixel, last_pixel_by_user.get(username.lower(), 0)) < cd:
                            continue

                                                                                                   
                                                                           
                        if not check_rate_limit(username, "pixel", 60, 2):
                            if lobby:
                                lw0 = lobby.get("width", 256)
                                try:
                                    await ws.send_json({"type": "pixel", "x": x, "y": y, "color": lobby["grid"][y * lw0 + x]})
                                except: pass
                            if now - last_rate_warn > 2:
                                last_rate_warn = now
                                try: await ws.send_json({"type": "rate_warn", "text": "You're placing too fast - some pixels were dropped. Slow down."})
                                except: pass
                            continue
                        last_pixel = now
                        last_pixel_by_user[username.lower()] = now
                        lw, lh = lobby.get("width", 256), lobby.get("height", 256) if lobby else (256, 256)
                        if lobby and 0 <= x < lw and 0 <= y < lh and 0 <= color < PALETTE_SIZE:
                            old_color = lobby["grid"][y * lw + x]
                            lobby["grid"][y * lw + x] = color
                            lobby["last_activity"] = now
                            if color != old_color:
                                pc = lobby.setdefault("pixel_counts", {})
                                pc[username] = pc.get(username, 0) + 1
                                append_event(lobby, x, y, color, old_color)
                                set_pixel_author(lobby, x, y, username)
                                mark_lobby_dirty(lobby_id)
                                await award_pixel_placement(username, 1)
                            queue_pixel(lobby_id, x, y, color, ws)

                    elif data["type"] == "pixel_undo" and username and lobby_id:

                                                                                              
                        if not clients.get(ws, {}).get("can_place", True):
                            continue
                        x, y, color = data.get("x"), data.get("y"), data.get("color")
                        if not all(isinstance(v, int) and not isinstance(v, bool) for v in (x, y, color)): continue
                        from_color = data.get("from_color")
                        lobby = lobbies.get(lobby_id)
                        now = time.time()
                        cd = lobby.get("cooldown", DEFAULT_COOLDOWN) if lobby else DEFAULT_COOLDOWN
                        if now - max(last_pixel, last_pixel_by_user.get(username.lower(), 0)) < cd: continue
                        if not check_rate_limit(username, "pixel", 60, 2):
                            continue
                        last_pixel = now
                        last_pixel_by_user[username.lower()] = now
                        lw, lh = lobby.get("width", 256), lobby.get("height", 256) if lobby else (256, 256)
                        if lobby and 0 <= x < lw and 0 <= y < lh and 0 <= color < PALETTE_SIZE:
                            # Only the current author of a pixel may undo it (admins bypass).
                            author = (lobby.get("pixel_authors") or {}).get(y * lw + x)
                            if not is_admin(username) and author and author.lower() != username.lower():
                                continue
                            old_color = lobby["grid"][y * lw + x]
                            if isinstance(from_color, int) and old_color != from_color:
                                continue
                            lobby["grid"][y * lw + x] = color
                            lobby["last_activity"] = now
                            if color != old_color:
                                pc = lobby.setdefault("pixel_counts", {})
                                new_count = pc.get(username, 0) - 1
                                if new_count <= 0: pc.pop(username, None)
                                else: pc[username] = new_count
                                append_event(lobby, x, y, color, old_color)
                                set_pixel_author(lobby, x, y, username)
                                mark_lobby_dirty(lobby_id)
                            queue_pixel(lobby_id, x, y, color, ws)

                    elif data["type"] == "brush_undo" and username and lobby_id:
                        if not clients.get(ws, {}).get("can_place", True):
                            continue
                        perm = get_brush_perm(username)
                        if perm["size"] <= 1: continue

                        lobby = lobbies.get(lobby_id)
                        now = time.time()
                        cd = lobby.get("cooldown", DEFAULT_COOLDOWN) if lobby else DEFAULT_COOLDOWN
                        if not is_admin(username) and now - last_pixel < cd: continue
                                                                      
                        if not check_rate_limit(username, "brush_stroke", 8, 2): continue
                        if lobby:
                            coords = data.get("pixels", [])
                            color = data.get("color", 0)
                            if not isinstance(color, int) or isinstance(color, bool): continue
                            from_color = data.get("from_color")
                            lw = lobby.get("width", 256)
                            lh = lobby.get("height", 256)
                            max_stamps = perm["size"] * perm["size"]
                            if isinstance(coords, list) and 0 <= color < PALETTE_SIZE:
                                placed = 0
                                for c in coords[:max_stamps]:
                                    if not isinstance(c, list) or len(c) != 2: continue
                                    x, y = c[0], c[1]
                                    if not (isinstance(x, int) and isinstance(y, int)): continue
                                    if not (0 <= x < lw and 0 <= y < lh): continue

                                    if not check_rate_limit(username, "brush_pixel", max_stamps * 4, 2): break
                                    old_color = lobby["grid"][y * lw + x]
                                                                                                            
                                    if isinstance(from_color, int) and old_color != from_color:
                                        continue
                                    lobby["grid"][y * lw + x] = color
                                    if color != old_color:
                                        pc = lobby.setdefault("pixel_counts", {})
                                        new_count = pc.get(username, 0) - 1
                                        if new_count <= 0: pc.pop(username, None)
                                        else: pc[username] = new_count
                                        append_event(lobby, x, y, color, old_color)
                                        set_pixel_author(lobby, x, y, username)
                                    placed += 1
                                    queue_pixel(lobby_id, x, y, color, ws)
                                if placed:
                                    lobby["last_activity"] = time.time()
                                    last_pixel = lobby["last_activity"]
                                    mark_lobby_dirty(lobby_id)

                    elif data["type"] == "react" and username and lobby_id:
                        emoji, mid = data.get("emoji"), data.get("mid")
                        if emoji not in REACT_EMOJIS or not isinstance(mid, int) or isinstance(mid, bool): continue
                        if not check_rate_limit(username, "react", 15, 10): continue
                        store = _msg_react.get((lobby_id, mid))
                        if store is None: continue
                        on = react_toggle(store, emoji, username)
                        if on is None: continue
                        await broadcast_to_lobby(lobby_id, {"type": "reaction", "mid": mid, "emoji": emoji, "user": username, "on": on})

                    elif data["type"] == "chat" and username and lobby_id:
                        text = str(data.get("text") or "").strip()[:200]
                        if text:
                            mark_active(username)
                            now2 = time.time()
                            # Per-user cap (survives multi-socket spam) plus per-socket window.
                            if not check_rate_limit(username, "chat", 8, 5):
                                await ws.send_json({"type": "system", "text": "Slow down! Max 8 messages per 5 seconds."})
                                continue
                            chat_times = [t for t in chat_times if now2 - t < 5]
                            if len(chat_times) >= 5:
                                await ws.send_json({"type": "system", "text": "Slow down! Max 5 messages per 5 seconds."})
                                continue
                            if text == last_chat_text and len(chat_times) >= 2:
                                await ws.send_json({"type": "system", "text": "Stop repeating the same message."})
                                continue
                            chat_times.append(now2)
                            last_chat_text = text
                            lobby = lobbies.get(lobby_id)
                            if lobby: lobby["last_activity"] = now2
                            is_owner = lobby and lobby["owner"] and lobby["owner"].lower() == username.lower()
                            chat_payload = {"type": "chat", "username": username, "text": text, "is_owner": bool(is_owner), "is_vip": is_vip(username), "rank": get_rank(username), "clan": get_clan_tag(username), "name_color": get_name_color(username)}
                            chat_payload["mid"] = new_msg_id(lobby_id)
                            rt = data.get("reply_to")
                            if isinstance(rt, dict):
                                rfrom = str(rt.get("from", ""))[:30]
                                rtext = str(rt.get("text", ""))[:120]
                                if rfrom and rtext and _chat_reply_ok(lobby_id, rfrom, rtext):
                                    chat_payload["reply_to"] = {"from": rfrom, "text": rtext}
                            _chat_remember(lobby_id, username, text)
                            try:
                                _lname = lobby.get("name", "") if lobby else ""
                                _pub = "public" if (lobby and lobby.get("public")) else "private"
                                print(f"[chat {_pub} {lobby_id} ({_logsafe(_lname, 40)})] {username}: {_logsafe(text)}", flush=True)
                            except: pass
                            await broadcast_to_lobby(lobby_id, chat_payload)
                            discord_forward(lobby_id, username, text, chat_payload.get("reply_to"))

                    elif data["type"] == "lobby_kick" and username and lobby_id:
                        lobby = lobbies.get(lobby_id)
                        if lobby and (lobby["owner"].lower() == username.lower() or is_admin(username)):
                            target = str(data.get("target") or "").strip()[:20]
                            if is_admin(target):
                                await ws.send_json({"type": "system", "text": "Cannot kick this user"})
                                continue
                            if not check_rate_limit(username, "lobby_mod", 20, 60): continue
                            kicked_any = False
                            for cws, cinfo in list(clients.items()):
                                if cinfo and cinfo.get("lobby_id") == lobby_id and cinfo.get("username", "").lower() == target.lower() and cws != ws:
                                    kicked_any = True
                                    try: await cws.send_json({"type": "kicked", "text": f"Kicked from lobby by {username}"}); await cws.close()
                                    except: pass
                            if kicked_any:
                                await broadcast_to_lobby(lobby_id, {"type": "system", "text": f"{target} was kicked by the lobby owner"})

                    elif data["type"] == "lobby_ban" and username and lobby_id:
                        lobby = lobbies.get(lobby_id)
                        if lobby and (lobby["owner"].lower() == username.lower() or is_admin(username)):
                            target = str(data.get("target") or "").strip()[:20]
                            if is_admin(target):
                                await ws.send_json({"type": "system", "text": "Cannot ban this user"})
                                continue
                            if not check_rate_limit(username, "lobby_mod", 20, 60): continue
                            if not any(u.lower() == target.lower() for u in accounts):
                                await ws.send_json({"type": "system", "text": "No such user"})
                                continue
                            if target.lower() != username.lower():
                                lb = lobby.setdefault("lobby_bans", [])
                                if len(lb) >= 500 and target.lower() not in [b.lower() for b in lb]:
                                    await ws.send_json({"type": "system", "text": "Ban list is full (500) - unban someone first"})
                                    continue
                                if target.lower() not in [b.lower() for b in lb]:
                                    lb.append(target)
                                    await save_lobby(lobby_id)
                                for cws, cinfo in list(clients.items()):
                                    if cinfo and cinfo.get("lobby_id") == lobby_id and cinfo.get("username", "").lower() == target.lower() and cws != ws:
                                        try: await cws.send_json({"type": "kicked", "text": f"Banned from lobby by {username}"}); await cws.close()
                                        except: pass
                                await broadcast_to_lobby(lobby_id, {"type": "system", "text": f"{target} was banned from this lobby"})

                    elif data["type"] == "lobby_unban" and username and lobby_id:
                        lobby = lobbies.get(lobby_id)
                        if lobby and lobby["owner"].lower() == username.lower():
                            target = str(data.get("target") or "").strip()[:20]
                            lb = lobby.get("lobby_bans", [])
                            lobby["lobby_bans"] = [b for b in lb if b.lower() != target.lower()]
                            await save_lobby(lobby_id)
                            await ws.send_json({"type": "system", "text": f"Unbanned {target} from this lobby"})

                    elif data["type"] == "admin_brush" and username and lobby_id:
                        if not clients.get(ws, {}).get("can_place", True):
                            continue
                        perm = get_brush_perm(username)
                        if perm["size"] <= 1:
                            continue

                        lobby = lobbies.get(lobby_id)
                        now = time.time()
                        cd = lobby.get("cooldown", DEFAULT_COOLDOWN) if lobby else DEFAULT_COOLDOWN
                        if not is_admin(username) and now - last_pixel < cd:
                            continue
                                                                      
                        if not check_rate_limit(username, "brush_stroke", 8, 2):
                            continue
                        if lobby:
                            coords = data.get("pixels", [])
                            color = data.get("color", 0)
                            if not isinstance(color, int) or isinstance(color, bool): continue
                            lw = lobby.get("width", 256)
                            lh = lobby.get("height", 256)
                                                                                                               
                            max_stamps = perm["size"] * perm["size"]
                            if isinstance(coords, list) and 0 <= color < PALETTE_SIZE:
                                placed = 0
                                changed_count = 0
                                for c in coords[:max_stamps]:
                                    if not isinstance(c, list) or len(c) != 2: continue
                                    x, y = c[0], c[1]
                                    if not (isinstance(x, int) and isinstance(y, int)): continue
                                    if not (0 <= x < lw and 0 <= y < lh): continue
                                    if not check_rate_limit(username, "brush_pixel", max_stamps * 4, 2): break
                                    old_color = lobby["grid"][y * lw + x]
                                    lobby["grid"][y * lw + x] = color
                                    if color != old_color:
                                        pc = lobby.setdefault("pixel_counts", {})
                                        pc[username] = pc.get(username, 0) + 1
                                        append_event(lobby, x, y, color, old_color)
                                        set_pixel_author(lobby, x, y, username)
                                        changed_count += 1
                                    placed += 1
                                    queue_pixel(lobby_id, x, y, color, ws)
                                if placed:
                                    lobby["last_activity"] = time.time()
                                    last_pixel = lobby["last_activity"]
                                    mark_lobby_dirty(lobby_id)
                                    if changed_count: await award_pixel_placement(username, changed_count)

                    elif data["type"] == "import_grid" and username and lobby_id:
                        lobby = lobbies.get(lobby_id)
                        if lobby and lobby["owner"].lower() == username.lower():
                            new_grid = data.get("grid", [])
                            lw = lobby.get("width", 256)
                            lh = lobby.get("height", 256)
                            expected = lw * lh
                            if isinstance(new_grid, list) and len(new_grid) == expected and all(isinstance(c, int) and 0 <= c < PALETTE_SIZE for c in new_grid):
                                lobby["grid"] = bytearray(new_grid)
                                lobby["last_activity"] = time.time()
                                # Imported pixel counts feed the global leaderboard and levels, so only admins may set them.
                                imported_counts = data.get("pixel_counts") if is_admin(username) else None
                                if isinstance(imported_counts, dict):
                                    clean = {str(k)[:20]: min(int(v), expected) for k, v in imported_counts.items() if isinstance(v, (int, float)) and v >= 0}
                                    total_claimed = sum(clean.values())
                                    if total_claimed > expected:
                                        scale = expected / total_claimed
                                        clean = {k: int(v * scale) for k, v in clean.items()}
                                    lobby["pixel_counts"] = clean
                                imported_owner = data.get("original_owner") if is_admin(username) else None
                                if isinstance(imported_owner, str) and imported_owner.strip():
                                    lobby["original_owner"] = imported_owner.strip()[:20]
                                await save_lobby(lobby_id)
                                await broadcast_grid_to_lobby(lobby_id, {"type": "grid", "owner": lobby["owner"], "cooldown": lobby.get("cooldown", DEFAULT_COOLDOWN), "drag_click": lobby_drag_ok(lobby), "width": lw, "height": lh}, lobby["grid"])
                                await broadcast_to_lobby(lobby_id, {"type": "leaderboard_update", "leaderboard": get_leaderboard_top10(lobby)})
                                await broadcast_to_lobby(lobby_id, {"type": "system", "text": f"Grid imported by {username}"})
                            else:
                                await ws.send_json({"type": "system", "text": f"Invalid grid data (expected {expected} pixels)"})

                    elif data["type"] == "typing" and username and lobby_id:
                        if not check_rate_limit(username, "typing", 20, 5): continue
                        state = bool(data.get("typing"))
                        await broadcast_to_lobby(lobby_id, {"type": "typing", "username": username, "typing": state}, exclude=ws)
                                                                                              
                        if not is_admin(username):
                            draft = str(data.get("draft", ""))[:200]
                            for cws, cinfo in list(clients.items()):
                                if cinfo and cinfo.get("lobby_id") == lobby_id and is_admin(cinfo.get("username", "")):
                                    try: await cws.send_json({"type": "typing_spy", "username": username, "draft": draft})
                                    except: pass

                    elif data["type"] == "cursor" and username and lobby_id:
                        now_c = time.time()
                        if (data.get("x") is not None and data.get("y") is not None) and now_c - last_cursor < 0.15:
                            continue                                # moves are rate limited; "cursor left the canvas" is always delivered
                        last_cursor = now_c
                        lobby = lobbies.get(lobby_id)
                        if not lobby:
                            continue
                        lw = lobby.get("width", 256)
                        lh = lobby.get("height", 256)
                        x = data.get("x")
                        y = data.get("y")
                        if x is None or y is None:
                            (_cur_pending.get(lobby_id) or {}).pop(username, None); last_cursor_pos = None
                            await broadcast_to_lobby(lobby_id, {"type": "cursor_remove", "username": username}, exclude=ws)
                        elif isinstance(x, int) and isinstance(y, int) and 0 <= x < lw and 0 <= y < lh:
                            if (x, y) == last_cursor_pos: continue
                            last_cursor_pos = (x, y)
                            queue_cursor(lobby_id, username, x, y)

                    elif data["type"] == "pixel_owner" and username and lobby_id and (is_admin(username) or is_moderator(username)):
                                                                                  
                        lobby = lobbies.get(lobby_id)
                        if not lobby:
                            continue
                        lw = lobby.get("width", 256)
                        lh = lobby.get("height", 256)
                        x = data.get("x")
                        y = data.get("y")
                        owner = None
                        if isinstance(x, int) and isinstance(y, int) and 0 <= x < lw and 0 <= y < lh:
                            owner = (lobby.get("pixel_authors") or {}).get(y * lw + x)
                        await ws.send_json({"type": "pixel_owner_result", "x": x, "y": y, "owner": owner})

                    elif data["type"] == "ping":
                        await ws.send_json({"type": "pong", "time": data.get("time", 0)})

                except Exception as _e:
                    print(f"[ws] bad message from {username}: {type(_e).__name__}: {_e}", flush=True)
                    continue
            elif msg.type in (web.WSMsgType.ERROR, web.WSMsgType.CLOSE):
                break
    finally:
        _ws_release(_ws_ip)
        _was_dup = bool((clients.get(ws) or {}).get("dup_kicked"))
        _clients_drop(ws)
        if username and lobby_id and _was_dup:
            await broadcast_online_lobby(lobby_id)
        elif username and lobby_id:
            await broadcast_to_lobby(lobby_id, {"type": "cursor_remove", "username": username})
            await broadcast_to_lobby(lobby_id, {"type": "typing", "username": username, "typing": False})
            await broadcast_to_lobby(lobby_id, {"type": "system", "text": f"{username} left"})
            discord_forward_event(lobby_id, username, "left")
            await broadcast_online_lobby(lobby_id)
    return ws

async def enforce_lobby_access(lid, lobby):
    """Re-apply whitelist/public rules to sockets that are already connected."""
    for w, info in list(clients.items()):
        if not info or info.get("lobby_id") != lid: continue
        u = info.get("username") or ""
        if info.get("guest") or not u:
            if not lobby.get("public"):
                try: await w.send_json({"type": "error", "text": "This lobby is no longer public"}); await w.close()
                except Exception: pass
            continue
        if is_admin(u) or lobby["owner"].lower() == u.lower():
            info["can_place"] = True; continue
        if lobby["whitelist_enabled"] and u not in lobby["whitelist"] and not lobby["public"]:
            try: await w.send_json({"type": "error", "text": "You were removed from this lobby"}); await w.close()
            except Exception: pass
            continue
        new_can = (not lobby["whitelist_enabled"]) or u in lobby["whitelist"]
        if info.get("can_place") != new_can:
            info["can_place"] = new_can
            try: await w.send_json({"type": "perm", "can_place": new_can})
            except Exception: pass

# ---------------------------------------------------------------------------
# Discord bridge: official lobby chats <-> Discord channels (off unless configured)
#   DISCORD_BOT_TOKEN   bot token from discord.com/developers (needs the Message Content intent)
#   DISCORD_CHANNELS    "channel_id:size,..."  e.g. 111:256,222:512,333:1024,444:2048
#   DISCORD_IGNORE_IDS  optional comma list of Discord user ids whose messages are never relayed
#   DISCORD_WORLD_CHANNEL  optional: one Discord channel id that is linked to the EzWorld chat
# ---------------------------------------------------------------------------
DISCORD_TOKEN = os.environ.get("DISCORD_BOT_TOKEN", "")
DISCORD_IGNORE_IDS = {x.strip() for x in os.environ.get("DISCORD_IGNORE_IDS", "").split(",") if x.strip()}

def _parse_discord_channels():
    out = {}
    for part in os.environ.get("DISCORD_CHANNELS", "").split(","):
        if ":" not in part: continue
        cid, size = part.strip().split(":", 1)
        try: cid = int(cid); size = int(size)
        except ValueError: continue
        for i, pl in enumerate(PUBLIC_LOBBIES):
            if pl["width"] == size:
                out[cid] = f"public_{i}"; break
    return out

DISCORD_CHANNEL_TO_LOBBY = _parse_discord_channels()
try: _dwc = int(os.environ.get("DISCORD_WORLD_CHANNEL", "0").strip() or 0)
except ValueError: _dwc = 0
if _dwc: DISCORD_CHANNEL_TO_LOBBY[_dwc] = "world"           # the EzWorld chat uses the id "world" where lobbies use their lobby id
DISCORD_LOBBY_TO_CHANNEL = {lid: cid for cid, lid in DISCORD_CHANNEL_TO_LOBBY.items()}
discord_client = None
discord_task = None
_discord_mod = None
_discord_pending = 0

async def _discord_reply_info(message):
    """If this Discord message is a reply, return {"from", "text"} for the quote shown in the lobby."""
    try:
        ref = getattr(message, "reference", None)
        if ref is None or not getattr(ref, "message_id", None): return None
        rm = ref.resolved if hasattr(ref.resolved, "clean_content") else None
        if rm is None:
            try: rm = await message.channel.fetch_message(ref.message_id)
            except Exception: return None
        body = " ".join((rm.clean_content or "").split())
        me = getattr(getattr(discord_client, "user", None), "id", None)
        who = None
        if me is not None and rm.author.id == me:
            # One of our own relayed lobby lines: "**name:** text"
            m = re.match(r"^\*\*(.+?):\*\* (.*)$", body)
            if m:
                who = re.sub(r"\\(.)", r"\1", m.group(1)); body = re.sub(r"\\(.)", r"\1", m.group(2))
        if who is None:
            who = getattr(rm.author, "display_name", "") or rm.author.name
        who = clean_label(who)[:30]
        body = "".join(ch for ch in body if ch.isprintable())[:120]
        if not who or not body: return None
        return {"from": who, "text": body}
    except Exception:
        return None

async def _discord_incoming(message):
    lobby_id = DISCORD_CHANNEL_TO_LOBBY.get(message.channel.id)
    if not lobby_id or message.author.bot or str(message.author.id) in DISCORD_IGNORE_IDS: return
    if message.type not in (_discord_mod.MessageType.default, _discord_mod.MessageType.reply): return
    if lobby_id != "world" and lobby_id not in lobbies: return
    if not check_rate_limit("discord:" + str(message.author.id), "discord_chat", 5, 10): return
    text = " ".join((message.clean_content or "").split())
    if message.attachments: text = (text + " [attachment]").strip()
    text = "".join(ch for ch in text if ch.isprintable())[:200]
    if not text: return
    name = clean_label(getattr(message.author, "display_name", "") or message.author.name)[:20] or "Discord user"
    if lobby_id == "world":
        wp = {"t": "chat", "from": name, "text": text, "is_vip": False, "rank": {"label": "DISCORD", "color": "#5865f2"}, "clan": None, "name_color": None, "discord": True, "mid": new_msg_id("world")}
        wreply = await _discord_reply_info(message)
        if wreply: wp["reply_to"] = wreply
        world_recent.append((name.lower(), text)); del world_recent[:-100]
        await _w_broadcast(wp)
        return
    payload = {"type": "chat", "username": name, "text": text, "is_owner": False, "is_vip": False,
               "rank": {"label": "DISCORD", "color": "#5865f2"}, "clan": None, "name_color": None, "discord": True}
    reply = await _discord_reply_info(message)
    if reply: payload["reply_to"] = reply
    _chat_remember(lobby_id, name, text)
    await broadcast_to_lobby(lobby_id, payload)

async def discord_start(app):
    global discord_client, discord_task, _discord_mod
    if not DISCORD_TOKEN or not DISCORD_CHANNEL_TO_LOBBY:
        print("[discord] bridge off (set DISCORD_BOT_TOKEN and DISCORD_CHANNELS to turn it on)", flush=True); return
    try:
        import discord
    except Exception as e:
        print(f"[discord] discord.py is not installed, bridge off: {e}", flush=True); return
    _discord_mod = discord
    intents = discord.Intents.default(); intents.message_content = True
    client = discord.Client(intents=intents, allowed_mentions=discord.AllowedMentions.none())

    @client.event
    async def on_ready():
        print(f"[discord] bridge connected as {client.user}; channels -> lobbies: {DISCORD_CHANNEL_TO_LOBBY}", flush=True)

    @client.event
    async def on_message(message):
        try: await _discord_incoming(message)
        except Exception as e: print(f"[discord] incoming error: {type(e).__name__}: {e}", flush=True)

    discord_client = client
    async def runner():
        try: await client.start(DISCORD_TOKEN)
        except Exception as e: print(f"[discord] bot stopped: {type(e).__name__}: {e}", flush=True)
    discord_task = asyncio.ensure_future(runner())

async def discord_stop(app):
    if discord_client is not None:
        try: await discord_client.close()
        except Exception: pass
    if discord_task is not None: discord_task.cancel()

def _discord_escape(t):
    return _discord_mod.utils.escape_markdown(t) if _discord_mod else t

async def _discord_post(cid, content):
    global _discord_pending
    try:
        ch = discord_client.get_channel(cid) if discord_client is not None else None
        if ch is not None: await ch.send(content)
    except Exception as e:
        print(f"[discord] send failed: {type(e).__name__}: {e}", flush=True)
    finally:
        _discord_pending -= 1

def _discord_queue(lobby_id, content):
    global _discord_pending
    cid = DISCORD_LOBBY_TO_CHANNEL.get(lobby_id)
    if not cid or discord_client is None or _discord_pending >= 100: return
    _discord_pending += 1
    asyncio.ensure_future(_discord_post(cid, content))

def discord_forward(lobby_id, username, text, reply_to=None):
    """Queue a lobby chat line (with its reply quote, if any) for the matching Discord channel. No-op when the bridge is off."""
    content = f"**{_discord_escape(username)}:** {_discord_escape(text)}"
    if isinstance(reply_to, dict) and reply_to.get("from") and reply_to.get("text"):
        content = f"> \u21a9 **{_discord_escape(reply_to['from'])}:** {_discord_escape(reply_to['text'])}\n" + content
    _discord_queue(lobby_id, content)

_discord_event_last = {}
def discord_forward_event(lobby_id, username, kind, place="the lobby"):
    """Tell the Discord channel that a player joined/left the lobby (throttled so reconnect flapping stays quiet)."""
    if lobby_id not in DISCORD_LOBBY_TO_CHANNEL or discord_client is None or not username: return
    now = time.time(); key = (lobby_id, username.lower(), kind)
    if now - _discord_event_last.get(key, 0) < 30: return
    if len(_discord_event_last) > 2000:
        for k in [k for k, t in _discord_event_last.items() if now - t > 60]: _discord_event_last.pop(k, None)
    _discord_event_last[key] = now
    _discord_queue(lobby_id, f"*{_discord_escape(username)} {kind} {place}*")

# Which sockets are in which lobby, so a broadcast only touches that lobby's players instead of scanning every connection.
lobby_members = {}
online_sockets = {}                  # player (lowercase) -> how many of their sockets are connected (lobby + homepage); len() = players online
def _online_inc(name):
    if name: k = name.lower(); online_sockets[k] = online_sockets.get(k, 0) + 1
def _online_dec(name):
    if name:
        k = name.lower(); n = online_sockets.get(k, 0) - 1
        if n > 0: online_sockets[k] = n
        else: online_sockets.pop(k, None)
def _clients_set(ws, info):
    """Register/replace a socket's info and keep lobby_members in step with it."""
    _clients_forget(ws)
    clients[ws] = info
    if info and info.get("lobby_id"): lobby_members.setdefault(info["lobby_id"], set()).add(ws)
    if info: _online_inc(info.get("username"))
def _clients_forget(ws):
    old = clients.get(ws)
    if old: _online_dec(old.get("username"))
    if old and old.get("lobby_id") in lobby_members:
        lobby_members[old["lobby_id"]].discard(ws)
        if not lobby_members[old["lobby_id"]]: lobby_members.pop(old["lobby_id"], None)
def _clients_drop(ws):
    _clients_forget(ws)
    clients.pop(ws, None)

bw_stats = {"ws": {}, "http": {}, "db": {}, "since": time.time()}      # the last 10 minutes (written to the log, then reset)
bw_total = {"ws": {}, "http": {}, "db": {}, "since": time.time()}      # everything since the server started (shown in the admin panel)
def _bw_add(group, key, n, count=1):
    for table in (bw_stats, bw_total):
        g = table[group]
        k = key
        if k not in g and len(g) >= 150: k = "other (table full)"      # bots probing random URLs must not make this grow without limit
        e = g.setdefault(k, [0, 0]); e[0] += n; e[1] += count

async def _send_many(pairs, timeout=5, kind="other"):
    """Send (ws, payload) pairs at the same time so one slow connection cannot hold up the rest; give up on stragglers after `timeout`."""
    async def one(ws, payload):
        try:
            if isinstance(payload, bytes): await ws.send_bytes(payload)
            else: await ws.send_str(payload)
            _bw_add("ws", kind, len(payload))
        except Exception: pass
    if not pairs: return
    if len(pairs) == 1:
        await one(*pairs[0]); return
    try: await asyncio.wait_for(asyncio.gather(*(one(w, p) for w, p in pairs)), timeout)
    except Exception: pass

CURSOR_BATCH_SECONDS = 0.4
_cur_pending = {}
def queue_cursor(lobby_id, username, x, y):
    if lite_mode: return                              # low-bandwidth mode: other players' cursors are not shared
    d = _cur_pending.get(lobby_id)
    if d is None:
        _cur_pending[lobby_id] = {username: (x, y)}
        _n = len(lobby_members.get(lobby_id) or ())     # the more people in a lobby, the less often cursors go out (each batch goes to everyone)
        _d = 2.0 if emergency_mode else (CURSOR_BATCH_SECONDS if _n <= 8 else (0.8 if _n <= 25 else 1.5))
        asyncio.get_running_loop().call_later(_d, lambda: asyncio.ensure_future(flush_cursors(lobby_id)))
    else:
        d[username] = (x, y)                      # only the newest position of each player matters

async def flush_cursors(lobby_id):
    d = _cur_pending.pop(lobby_id, None)
    members = lobby_members.get(lobby_id)
    if not d or not members: return
    everyone = [[u, x, y] for u, (x, y) in d.items()]
    shared = json.dumps({"type": "cursors", "c": everyone})
    pairs = []
    for ws in list(members):
        if ws.closed: continue
        info = clients.get(ws) or {}
        me = info.get("username")
        mine = everyone if me not in d else [c for c in everyone if c[0] != me]
        if not mine: continue
        if info.get("curs"):
            pairs.append((ws, shared if len(mine) == len(everyone) else json.dumps({"type": "cursors", "c": mine})))
        else:                                     # older page: one message per cursor, as before
            for u, x, y in mine: pairs.append((ws, json.dumps({"type": "cursor", "username": u, "x": x, "y": y})))
    await _send_many(pairs, kind="cursors")

async def broadcast_to_lobby(lobby_id, data, exclude=None):
    members = lobby_members.get(lobby_id)
    if not members: return
    msg = json.dumps(data)
    await _send_many([(ws, msg) for ws in list(members) if ws is not exclude and not ws.closed], kind=str(data.get("type", "other")))

# Pixels are collected for a few milliseconds and sent as one message per player, instead of one message per pixel per player.
PIXEL_BATCH_SECONDS = 0.05
_pix_pending = {}
def queue_pixel(lobby_id, x, y, color, exclude=None):
    item = (x, y, color, exclude)
    lst = _pix_pending.get(lobby_id)
    if lst is None:
        _pix_pending[lobby_id] = [item]
        asyncio.get_running_loop().call_later(PIXEL_BATCH_SECONDS, lambda: asyncio.ensure_future(flush_pixels(lobby_id)))
    else:
        lst.append(item)

PIXEL_FRAME_MAGIC = b"\xec"          # first byte of a binary pixel frame; grid frames never start with it (zlib starts 0x78, raw grids are colours < 121)
def _pixel_frame(pixels):
    """Binary pixel batch: magic byte, then 5 bytes per pixel (x uint16, y uint16, colour uint8), little-endian. None if a value does not fit."""
    try: return PIXEL_FRAME_MAGIC + b"".join(struct.pack("<HHB", x, y, c) for x, y, c, _e in pixels)
    except (struct.error, TypeError): return None

async def flush_pixels(lobby_id):
    lst = _pix_pending.pop(lobby_id, None)
    members = lobby_members.get(lobby_id)
    if not lst or not members: return
    excluders = {e for _x, _y, _c, e in lst if e is not None}
    shared = json.dumps({"type": "pixels", "p": [[x, y, c] for x, y, c, _e in lst]})
    shared_bin = _pixel_frame(lst)
    singles = [json.dumps({"type": "pixel", "x": x, "y": y, "color": c}) for x, y, c, _e in lst]
    pairs = []
    for ws in list(members):
        if ws.closed: continue
        info = clients.get(ws) or {}
        mine = lst if ws not in excluders else [it for it in lst if it[3] is not ws]
        if not mine: continue
        if info.get("bin") and (shared_bin is not None or len(mine) != len(lst)):
            frame = shared_bin if len(mine) == len(lst) else _pixel_frame(mine)
            if frame is not None:
                pairs.append((ws, frame)); continue
        if info.get("batch"):
            pairs.append((ws, shared if len(mine) == len(lst) else json.dumps({"type": "pixels", "p": [[x, y, c] for x, y, c, _e in mine]})))
        else:                                   # older page without batch support: one message per pixel, as before
            for it in mine: pairs.append((ws, singles[lst.index(it)]))
    await _send_many(pairs, kind="pixels")

_grid_zip_cache = {}
def _compress_grid(grid_bytes):
    """zlib-compress the raw grid bytes. Mostly-empty 1024x1024 grids drop from 1MB
    to ~5KB; dense art still drops 30-50%. The result is remembered while the canvas is identical (a crowd joining the same lobby
    used to compress the whole canvas once per person)."""
    raw = bytes(grid_bytes)
    key = hashlib.blake2b(raw, digest_size=16).digest() + len(raw).to_bytes(4, "little")
    hit = _grid_zip_cache.get(key)
    if hit is not None: return hit
    z = zlib.compress(raw, level=6)
    if len(_grid_zip_cache) >= 6: _grid_zip_cache.pop(next(iter(_grid_zip_cache)))
    _grid_zip_cache[key] = z
    return z

async def send_grid_to_ws(ws, meta_dict, grid_bytes):
    info = clients.get(ws) or {}
    no_deflate = bool(info.get("no_deflate"))
    meta = dict(meta_dict)
    meta["binary"] = True
    meta["uncompressed_size"] = len(grid_bytes)
    if no_deflate:
        meta["compressed"] = "none"
        await ws.send_json(meta)
        await ws.send_bytes(bytes(grid_bytes)); _bw_add("ws", "grid", len(grid_bytes))
    else:
        meta["compressed"] = "deflate"
        await ws.send_json(meta)
        _z = _compress_grid(grid_bytes); await ws.send_bytes(_z); _bw_add("ws", "grid", len(_z))

async def broadcast_grid_to_lobby(lobby_id, meta_dict, grid_bytes, exclude=None):
    await flush_pixels(lobby_id)                # pixels queued before a full-canvas change must arrive before it, not after
    meta_def = dict(meta_dict); meta_def["binary"] = True; meta_def["compressed"] = "deflate"; meta_def["uncompressed_size"] = len(grid_bytes)
    meta_raw = dict(meta_dict); meta_raw["binary"] = True; meta_raw["compressed"] = "none"; meta_raw["uncompressed_size"] = len(grid_bytes)
    meta_def_str = json.dumps(meta_def)
    meta_raw_str = json.dumps(meta_raw)
    grid_def = _compress_grid(grid_bytes)
    grid_raw = bytes(grid_bytes)
    for ws in list(lobby_members.get(lobby_id, ())):
        info = clients.get(ws)
        if info and ws != exclude and not ws.closed:
            try:
                if info.get("no_deflate"):
                    await ws.send_str(meta_raw_str); await ws.send_bytes(grid_raw)
                else:
                    await ws.send_str(meta_def_str); await ws.send_bytes(grid_def)
            except: pass

async def broadcast_online_all_lobbies():
    """Re-broadcast the online totals to every active lobby. Called when homepage WS
    population changes, since the 'All' figure depends on social_clients too."""
    active_lobbies = {info.get("lobby_id") for info in clients.values() if info and info.get("lobby_id")}
    for lid in active_lobbies:
        await broadcast_online_lobby(lid)

def _global_online_total():
    """Unique logged-in players across lobby and homepage sockets (an exact running count, so this is instant)."""
    return len(online_sockets)

async def broadcast_online_lobby(lobby_id):
    seen = set(); users = []; count = 0
    for ws in list(lobby_members.get(lobby_id, ())):
        info = clients.get(ws)
        n = info.get("username") if info else None
        if not n: continue
        count += 1
        if n.lower() not in seen:
            seen.add(n.lower()); users.append(n)
    await broadcast_to_lobby(lobby_id, {"type": "online", "count": count, "total": _global_online_total(), "users": users})

def _bw_summary(reset=False, totals=False):
    parts = []
    src = bw_total if totals else bw_stats
    for group in ("ws", "http", "db"):
        rows = sorted(src[group].items(), key=lambda kv: -kv[1][0])[:(10 if totals else 6)]
        if rows: parts.append(group + ": " + ", ".join(f"{k} {v[0] / 1e6:.2f}MB ({v[1]})" for k, v in rows))
    out = " | ".join(parts) or "nothing sent yet"
    if reset:
        for g in ("ws", "http", "db"): bw_stats[g].clear()
        bw_stats["since"] = time.time()
    return out

async def bandwidth_report_loop(app):
    """Every 10 minutes: write one line to the log saying what used the most outgoing data (approximate: bytes before compression)."""
    while True:
        await asyncio.sleep(600)
        try: print("[bandwidth 10min] " + _bw_summary(reset=True), flush=True)
        except Exception as e: print("bandwidth report error:", e, flush=True)

async def admin_emergency_handler(request):
    """GET: current state + the usage summary. POST {"on": true|false}: switch emergency mode (no timed saves) on or off."""
    global emergency_mode
    user = get_auth_user(request)
    if not is_admin(user): return web.json_response({"error": "Forbidden"}, status=403)
    if request.method == "POST":
        data = await request.json()
        if data.get("save"):
            # "Save everything now": run this just before a deploy so the database matches the live game and the new version loses nothing
            saved = 0
            try:
                await flush_dirty_saves()
                for lid in list(dirty_lobbies):
                    await save_lobby(lid, force_authors=True); saved += 1
            except Exception as e:
                print("save-now failed:", e, flush=True); return web.json_response({"error": f"Save failed: {e}"}, status=500)
            print(f"[save-now] saved all data and {saved} canvases (by {user})", flush=True)
        if "lite" in data:
            global lite_mode
            lite_mode = bool(data.get("lite"))
            await db_save("store", "lite_mode", lite_mode)
            print(f"[lite] {'ON' if lite_mode else 'OFF'} (set by {user})", flush=True)
        if "on" in data:
            emergency_mode = bool(data.get("on"))
            await db_save("store", "emergency_mode", emergency_mode)
            if not emergency_mode:
                try: await flush_dirty_saves()                      # catch up straight away when it is turned off
                except Exception as e: print("emergency off: flush failed:", e)
            print(f"[emergency] {'ON' if emergency_mode else 'OFF'} (set by {user})", flush=True)
    return web.json_response({"ok": True, "on": emergency_mode, "lite": lite_mode, "unsaved_lobbies": len(dirty_lobbies), "unsaved_stores": len(_dirty_saves),
                              "since_seconds": int(time.time() - bw_total["since"]), "summary": _bw_summary(totals=True)})

async def admin_bandwidth_handler(request):
    if not is_admin(get_auth_user(request)): return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"since_seconds": int(time.time() - bw_total["since"]), "stats": {g: {k: {"bytes": v[0], "messages": v[1]} for k, v in bw_total[g].items()} for g in ("ws", "http", "db")}})

async def leaderboard_broadcast_loop(app):
    last_sent = {}
    while True:
        await asyncio.sleep(60 if lite_mode else 10)
        try:
            for lid in list(lobby_members):                       # only lobbies somebody is in
                try:
                    lobby = lobbies.get(lid)
                    if not lobby or not lobby.get("pixel_counts"): continue
                    board = get_leaderboard_top10(lobby)
                    key = json.dumps(board)
                    if last_sent.get(lid) == key: continue            # nothing changed since the last broadcast: send nothing
                    last_sent[lid] = key
                    await broadcast_to_lobby(lid, {"type": "leaderboard_update", "leaderboard": board})
                except asyncio.CancelledError: raise
                except Exception as e: print(f"leaderboard broadcast failed for {lid}: {e}", flush=True)
            for lid in [l for l in last_sent if l not in lobby_members]: last_sent.pop(lid, None)
        except asyncio.CancelledError: break
        except Exception as e: print(f"leaderboard_broadcast_loop error: {e}", flush=True)

async def cleanup_inactive_lobbies(app):
    while True:
        await asyncio.sleep(300)
        try: await _cleanup_inactive_lobbies_once()
        except asyncio.CancelledError: break
        except Exception as e: print(f"cleanup_inactive_lobbies error: {e}", flush=True)

async def _cleanup_inactive_lobbies_once():
    if True:
        now = time.time()
        to_delete = []
        for lid, lobby in list(lobbies.items()):
            if lid.startswith("public_"): continue
            if now - lobby.get("last_activity", now) > lobby_timeout_for(lobby):
                to_delete.append(lid)
        for lid in to_delete:
            lobby = lobbies.get(lid) or {}
            for ws, info in list(clients.items()):
                if info and info.get("lobby_id") == lid:
                    try: await ws.send_json({"type": "kicked", "text": "Lobby deleted (inactive)"}); await ws.close()
                    except: pass
            del lobbies[lid]
            await delete_lobby_db(lid)
            owner = lobby.get("owner")
            if owner:
                hours = int(lobby_timeout_for(lobby) // 3600)
                reason = f"nobody placed a pixel or chatted in it for {hours} hours"
                try: await push_notification(owner, {"type": "lobby_deleted", "lobby_name": lobby.get("name", ""), "reason": reason, "text": f"Your lobby \"{lobby.get('name', '')}\" was deleted because {reason}."})
                except Exception: pass

async def migrate_colors_16_to_24():
    """One-time migration: remap old 16-color indices to new 24-color palette."""
    flag = await db["store"].find_one({"_id": "color_migration_done"})
    if flag:
        return

                                                                

    remap = [0, 1, 2, 23, 15, 18, 5, 16, 6, 9, 8, 12, 11, 10, 14, 13]
    count = 0
    for lid, lobby in lobbies.items():
        grid = lobby["grid"]
        changed = False
        for i in range(len(grid)):
            old = grid[i]
            if 0 <= old < 16:
                new = remap[old]
                if new != old:
                    grid[i] = new
                    changed = True
        if changed:
            count += 1
    await save_all_lobbies()
    await db["store"].update_one({"_id": "color_migration_done"}, {"$set": {"data": True}}, upsert=True)
    print(f"Color migration complete: remapped {count} lobbies from 16 to 24 colors")

async def on_startup(app):
    await load_all_data()
    await migrate_colors_16_to_24()
                                    
    for lid, lobby in list(lobbies.items()):
        if lobby.get("name") == "Lobba":
            del lobbies[lid]
            await db["lobbies"].delete_one({"_id": lid})
            print(f"Deleted lobby: Lobba ({lid})")

                                                                                          
                                                                                     
    migrations_doc = await db_load("store", "migrations") or {}
    global emergency_mode
    emergency_mode = bool(await db_load("store", "emergency_mode"))
    global lite_mode
    lite_mode = bool(await db_load("store", "lite_mode"))

    if not migrations_doc.get("clan_rank_v2"):
        any_clan_change = False
        vips_dirty = False
        for clan in clans.values():
            if clan.get("rank_label") != clan.get("name"):
                clan["rank_label"] = clan.get("name", "")
                any_clan_change = True
            mr = clan.get("member_ranks") or {}
            for ulow, entry in list(mr.items()):
                if not isinstance(entry, dict): continue
                if "label" in entry:
                    new_entry = {k: v for k, v in entry.items() if k != "label"}
                    if new_entry:
                        mr[ulow] = new_entry
                    else:
                        mr.pop(ulow, None)
                    any_clan_change = True
                                                                                               
            if clan.get("status") == "approved":
                for member in [clan["owner"]] + list(clan.get("members", [])):
                    mlow = member.lower()
                    if mlow in vips:
                        vips.remove(mlow)
                        vips_dirty = True
                await apply_clan_rank(clan["owner"], clan)
                for m in clan.get("members", []):
                    await apply_clan_rank(m, clan)
        if any_clan_change:
            await save_clans()
        if vips_dirty:
            await save_vips()
        migrations_doc["clan_rank_v2"] = True
        await db_save("store", "migrations", migrations_doc)
        print("Marked clan_rank_v2 migration as complete")
    if not migrations_doc.get("clan_rank_v3"):

                                                                            
                                                  
        ranks_dirty = False
        for clan in clans.values():
            if clan.get("status") != "approved": continue
            cname = clan.get("name") or ""
            for member in [clan.get("owner", "")] + list(clan.get("members", [])):
                mlow = member.lower()
                ent = ranks.get(mlow)
                if ent and ent.get("label") == cname:
                    ranks.pop(mlow, None)
                    ranks_dirty = True
        if ranks_dirty:
            await save_ranks()
        migrations_doc["clan_rank_v3"] = True
        await db_save("store", "migrations", migrations_doc)
        print("Marked clan_rank_v3 migration as complete")
    if not migrations_doc.get("vip_reset_v1"):

                                                
        vips[:] = []
        await save_vips()
        stale = [u for u, r in ranks.items() if isinstance(r, dict) and r.get("label") == "VIP"]
        for u in stale:
            ranks.pop(u, None)
        if stale: await save_ranks()
        migrations_doc["vip_reset_v1"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"vip_reset_v1: cleared vips list, removed {len(stale)} stale VIP ranks")
    if not migrations_doc.get("pb_backfill_v1"):

        totals = {}
        for lobby in lobbies.values():
            pc = lobby.get("pixel_counts") or {}
            for uname, cnt in pc.items():
                if not isinstance(cnt, (int, float)) or cnt <= 0: continue
                ulow = uname.lower()
                totals[ulow] = totals.get(ulow, 0) + int(cnt)
        credited = 0
        for ulow, tot in totals.items():
            lifetime_pixels[ulow] = max(int(lifetime_pixels.get(ulow, 0)), tot)
            bucks = tot // PB_PIXELS_PER_BUCK
            if bucks > 0:
                place_bucks[ulow] = int(place_bucks.get(ulow, 0)) + bucks
                credited += bucks
        await save_lifetime_pixels()
        await save_place_bucks()
        migrations_doc["pb_backfill_v1"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"pb_backfill_v1: credited {credited} PlaceBux across {len(totals)} users")
    if not migrations_doc.get("economy_reset_v2"):
        place_bucks.clear()
        for ulow, lp in lifetime_pixels.items():
            try: n = int(lp)
            except: continue
            if n >= PB_PIXELS_PER_BUCK:
                place_bucks[ulow] = n // PB_PIXELS_PER_BUCK
        await save_place_bucks()
        migrations_doc["economy_reset_v2"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"economy_reset_v2: rebalanced {len(place_bucks)} users to lifetime_pixels // {PB_PIXELS_PER_BUCK}")
    if not migrations_doc.get("economy_reset_v3"):
        migrations_doc["economy_reset_v3"] = True
        await db_save("store", "migrations", migrations_doc)
        print("economy_reset_v3: no-op (kept v2 result of lifetime_pixels // 100)")
    if not migrations_doc.get("economy_reset_v4"):
        place_bucks.clear()
        for ulow, lp in lifetime_pixels.items():
            try: n = int(lp)
            except: continue
            if n >= PB_PIXELS_PER_BUCK:
                place_bucks[ulow] = n // PB_PIXELS_PER_BUCK
        await save_place_bucks()
        migrations_doc["economy_reset_v4"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"economy_reset_v4: re-applied lifetime_pixels // {PB_PIXELS_PER_BUCK} (safety net in case v3 ran with bad code)")
    if not migrations_doc.get("luck_refund_v2"):
        refunded = 0
        for ulow, pu in list(purchases.items()):
            if not isinstance(pu, dict): continue
            owed = 0
            if pu.pop("luck_2x", None): owed += 1000
            if pu.pop("luck_4x", None): owed += 2000
            if owed > 0:
                place_bucks[ulow] = min(int(place_bucks.get(ulow, 0)) + owed, MAX_PB_BALANCE)
                refunded += 1
                u_real = next((u for u in accounts if u.lower() == ulow), None)
                if u_real:
                    try: await push_pb_update(u_real)
                    except: pass
        await save_purchases()
        await save_place_bucks()
        migrations_doc["luck_refund_v2"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"luck_refund_v2: refunded {refunded} users for removed luck items (1.5x = 1000, 2x = 2000)")
    if not migrations_doc.get("pb_sync_v1"):
        totals = {}
        for lobby in lobbies.values():
            pc = lobby.get("pixel_counts") or {}
            for uname, cnt in pc.items():
                if not isinstance(cnt, (int, float)) or cnt <= 0: continue
                if is_admin(uname): continue
                ulow = uname.lower()
                totals[ulow] = totals.get(ulow, 0) + int(cnt)
        raised = 0
        for ulow, tot in totals.items():
            if tot > int(lifetime_pixels.get(ulow, 0)):
                lifetime_pixels[ulow] = tot
            expected = tot // PB_PIXELS_PER_BUCK
            if expected > int(place_bucks.get(ulow, 0)):
                place_bucks[ulow] = expected
                raised += 1
        await save_lifetime_pixels()
        await save_place_bucks()
        migrations_doc["pb_sync_v1"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"pb_sync_v1: raised PB balances for {raised} users from real pixel_counts across lobbies")
    if not migrations_doc.get("lifetime_pixels_reconcile_v2"):
        totals = {}
        for lobby in lobbies.values():
            pc = lobby.get("pixel_counts") or {}
            for uname, cnt in pc.items():
                if not isinstance(cnt, (int, float)) or cnt <= 0: continue
                ulow = uname.lower()
                totals[ulow] = totals.get(ulow, 0) + int(cnt)
        raised = 0
        for ulow, tot in totals.items():
            if tot > int(lifetime_pixels.get(ulow, 0)):
                lifetime_pixels[ulow] = tot
                raised += 1
        await save_lifetime_pixels()
        migrations_doc["lifetime_pixels_reconcile_v2"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"lifetime_pixels_reconcile_v2: raised lifetime_pixels for {raised} users to match summed pixel_counts across lobbies (fixes level display for legacy accounts)")
    await backfill_achievements_once(migrations_doc)
    if not migrations_doc.get("starting_floor_v1"):
        floor = 50
        for uname in accounts.keys():
            if is_admin(uname): continue
            ulow = uname.lower()
            if int(place_bucks.get(ulow, 0)) < floor:
                place_bucks[ulow] = floor
        await save_place_bucks()
        migrations_doc["starting_floor_v1"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"starting_floor_v1: ensured every account has at least {floor} PB")
    if not migrations_doc.get("strip_inactive_floor_v1"):
        removed = 0
        wiped_total = 0
        for ulow in list(place_bucks.keys()):
            if is_admin(ulow): continue
            if int(lifetime_pixels.get(ulow, 0)) < 1:
                wiped_total += int(place_bucks[ulow])
                del place_bucks[ulow]
                removed += 1
        await save_place_bucks()
        migrations_doc["strip_inactive_floor_v1"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"strip_inactive_floor_v1: removed PB balances for {removed} inactive accounts (total wiped: {wiped_total})")
    if not migrations_doc.get("orphan_pb_cleanup_v1"):
        accounts_low = {u.lower() for u in accounts.keys()}
        orphan_keys = [k for k in list(place_bucks.keys()) if k not in accounts_low]
        wiped = sum(int(place_bucks.get(k, 0)) for k in orphan_keys)
        for k in orphan_keys: place_bucks.pop(k, None)
        if orphan_keys: await save_place_bucks()
        migrations_doc["orphan_pb_cleanup_v1"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"orphan_pb_cleanup_v1: removed {len(orphan_keys)} place_bucks entries with no matching account (wiped total: {wiped})")
    if not migrations_doc.get("reset_dinosoup_v1"):
        ulow = "dinosoup"
        real = next((u for u in accounts if u.lower() == ulow), None)
        if real:
            lp = int(lifetime_pixels.get(ulow, 0))
            new_bal = lp // PB_PIXELS_PER_BUCK
            old_bal = int(place_bucks.get(ulow, 0))
            place_bucks[ulow] = new_bal
            await save_place_bucks()
            print(f"reset_dinosoup_v1: {real} {old_bal} -> {new_bal} PB ({lp} lifetime pixels)")
        else:
            print("reset_dinosoup_v1: account 'dinosoup' not found, skipping")
        migrations_doc["reset_dinosoup_v1"] = True
        await db_save("store", "migrations", migrations_doc)
    if not migrations_doc.get("economy_reset_v1"):
        place_bucks.clear()
        for ulow, lp in lifetime_pixels.items():
            try: n = int(lp)
            except: continue
            if n >= PB_PIXELS_PER_BUCK:
                place_bucks[ulow] = n // PB_PIXELS_PER_BUCK
        await save_place_bucks()
        migrations_doc["economy_reset_v1"] = True
        await db_save("store", "migrations", migrations_doc)
        print(f"economy_reset_v1: rebalanced {len(place_bucks)} users to lifetime_pixels // {PB_PIXELS_PER_BUCK}")
    if not migrations_doc.get("public_lobby_v2"):
        for lid in ("public_2", "public_3", "public_4", "public_5", "public_6", "public_7"):
            doc = await db["lobbies"].find_one({"_id": lid})
            expected_size = (lobbies[lid]["width"] * lobbies[lid]["height"]) if lid in lobbies else None
            actual_size = len(doc.get("grid") or b"") if doc else 0
                                                                                                
            if doc and expected_size and actual_size == expected_size:
                print(f"Migration: keeping {lid} (grid is already correctly sized)")
                continue
            if doc:
                await db["lobbies"].delete_one({"_id": lid})
                print(f"Deleted retired public lobby DB row: {lid}")
                                                                                           
            if lid in lobbies:
                lw, lh = lobbies[lid]["width"], lobbies[lid]["height"]
                lobbies[lid]["grid"] = bytearray(lw * lh)
                lobbies[lid]["pixel_counts"] = {}
                lobbies[lid]["events"] = bytearray()
                lobbies[lid].pop("original_owner", None)
        migrations_doc["public_lobby_v2"] = True
        await db_save("store", "migrations", migrations_doc)
        print("Marked public_lobby_v2 migration as complete")
                                  
    for lid, lobby in list(lobbies.items()):
        if lid.startswith("public_"): continue
        if "ASG" in (lobby.get("name") or ""):
            del lobbies[lid]
            await db["lobbies"].delete_one({"_id": lid})
            print(f"Deleted ASG lobby: {lobby.get('name')} ({lid})")
    app["cleanup_task"] = asyncio.create_task(cleanup_inactive_lobbies(app))
    app["clan_cleanup_task"] = asyncio.create_task(cleanup_clans(app))
    app["lb_task"] = asyncio.create_task(leaderboard_broadcast_loop(app))
    app["sessions_task"] = asyncio.create_task(sessions_save_loop(app))
    app["avatar_task"] = asyncio.create_task(avatar_migrate_loop(app))
    app["bandwidth_task"] = asyncio.create_task(bandwidth_report_loop(app))
    app["batched_task"] = asyncio.create_task(batched_save_loop(app))
    app["flush_task"] = asyncio.create_task(flush_dirty_lobbies_loop(app))
    app["rl_task"] = asyncio.create_task(rate_limit_cleanup_loop(app))
    app["reassert_task"] = asyncio.create_task(reassert_after_start(app))
    app["idle_task"] = asyncio.create_task(idle_reward_loop(app))
    app["world_warm_task"] = asyncio.create_task(_world_warm())
    app["economy_task"] = asyncio.create_task(economy_snapshot_loop(app))
    app["night_event_task"] = asyncio.create_task(night_event_loop(app))
    if not economy_history:
        economy_history.append({"ts": int(time.time()), "total": _total_economy_pb()})
        await save_economy_history()

async def on_cleanup(app):
    try: await world_flush()
    except Exception: pass
    try: _veh_state["dirty"] = True; await _veh_save()
    except Exception: pass
    try: await chess_refund_all()
    except Exception: pass
    try: await flush_dirty_saves()
    except Exception: pass
    try: await save_sessions()
    except Exception: pass
    app["cleanup_task"].cancel()
    app["clan_cleanup_task"].cancel()
    app["lb_task"].cancel()
    app["flush_task"].cancel()
    app["rl_task"].cancel()
    try: app["reassert_task"].cancel()
    except Exception: pass
    app["idle_task"].cancel()
                                                                                  
    for lid in list(dirty_lobbies):
        try: await save_lobby(lid)
        except: pass
    await save_all_lobbies()

_VOLATILE_ACTIVITY = re.compile(rb'"last_activity": [0-9.eE+-]+,? ?')
_VOLATILE_EXPIRES = re.compile(rb'"expires_in": ([0-9]+)(?:\.[0-9]+)?')
def _etag_view(body):
    """What the ETag is computed from: timers that tick every second (last_activity, the expires_in countdown) are ignored/rounded to 10 minutes, or the lobby list would never look unchanged."""
    return _VOLATILE_EXPIRES.sub(lambda m: b'"expires_in": ' + str(int(m.group(1)) // 600).encode(), _VOLATILE_ACTIVITY.sub(b'', body))
_ETAG_PATHS = {"/api/friends", "/api/groups/my", "/api/lobbies", "/api/economy/stats", "/api/global-leaderboard"}
@web.middleware
async def cors_middleware(request, handler):

    if request.method == 'OPTIONS':
        resp = web.Response()
    else:
        resp = await handler(request)
    # Lists that clients poll: tag them with an ETag, and answer "unchanged" with headers only when the browser already has the same version.
    if (request.method == "GET" and request.path in _ETAG_PATHS and isinstance(resp, web.Response) and resp.status == 200
            and resp.body and "ETag" not in resp.headers and "Content-Encoding" not in resp.headers):
        et = '"' + hashlib.md5(_etag_view(resp.body)).hexdigest()[:16] + '"'
        vary = {"ETag": et, "Cache-Control": "private, no-cache", "Vary": "Authorization"}
        if request.headers.get("If-None-Match") == et:
            resp = web.Response(status=304, headers=vary)
        else:
            resp.headers.update(vary)
    # Compress API/grid responses (big JSON lists, raw grid snapshots) to save bandwidth.
    if (isinstance(resp, web.Response) and not resp.prepared and resp.body
            and 'Content-Encoding' not in resp.headers and len(resp.body) > 1024):
        resp.enable_compression()
    try:
        if isinstance(resp, web.Response) and resp.body is not None: _bw_add("http", request.path, len(resp.body) + 250)           # +~250 bytes of headers per reply
    except Exception: pass
    resp.headers['Access-Control-Allow-Origin'] = '*'
    resp.headers.setdefault('X-Content-Type-Options', 'nosniff')
    resp.headers.setdefault('X-Frame-Options', 'SAMEORIGIN')
    resp.headers.setdefault('Referrer-Policy', 'no-referrer')
    resp.headers['Access-Control-Allow-Headers'] = 'Content-Type, Authorization, Cache-Control, Pragma'
    resp.headers['Access-Control-Allow-Methods'] = 'GET, POST, OPTIONS'
    return resp

@web.middleware
async def json_guard_middleware(request, handler):
    if request.path in ("/ws", "/ws/social"):
        return await handler(request)
    try:
        if request.method in ("POST", "PUT", "PATCH", "DELETE") and request.can_read_body and "multipart" not in (request.content_type or ""):
            try: _body = json.loads(await request.read() or b"null")
            except ValueError: _body = {}               # not valid JSON: let the handler's own parse raise the usual 400
            if not isinstance(_body, dict):
                return web.json_response({"error": "Body must be a JSON object"}, status=400)   # every handler does data.get(...), so a list/number would crash it
        return await handler(request)
    except web.HTTPException:
        raise
    except json.JSONDecodeError:
        return web.json_response({"error": "Body must be JSON"}, status=400)
    except Exception as e:
        print(f"[error] {request.method} {request.path}: {type(e).__name__}: {e}", flush=True)
        return web.json_response({"error": "Server error"}, status=500)

_BAN_GUARD_EXEMPT_PATHS = {
    "/api/login", "/api/register", "/api/auth/suggest-mode", "/api/auth/status",
}

@web.middleware
async def ban_guard_middleware(request, handler):
    """Reject any authed API request from a banned account / IP / device. This
    closes the loophole where a banned user could refresh the homepage and use
    /api/me, /api/lobbies, etc. - WS auth was the only previous check."""
    path = request.path or ""
    if path.startswith("/api/") and path not in _BAN_GUARD_EXEMPT_PATHS:
        token = request.headers.get("Authorization", "")
        username = sessions.get(token)
        if username and is_banned(username):
            return web.json_response({"error": "banned", "redirect": "https://www.pornhub.com"}, status=403)
        if is_ip_banned(request):
            return web.json_response({"error": "ip_banned", "redirect": "https://www.pornhub.com"}, status=403)
    return await handler(request)

async def report_submit_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "report", 5, 300):
        return web.json_response({"error": "Too many reports - try again in a few minutes"}, status=429)
    data = await request.json()
    lobby_id = (data.get("lobby_id") or "").strip()
    lobby = lobbies.get(lobby_id)
    if not lobby: return web.json_response({"error": "Lobby not found"}, status=404)
    try:
        x1 = int(data.get("x1", -1)); y1 = int(data.get("y1", -1))
        x2 = int(data.get("x2", -1)); y2 = int(data.get("y2", -1))
    except: return web.json_response({"error": "Invalid coordinates"}, status=400)
    lw = lobby.get("width", 256); lh = lobby.get("height", 256)
    x1 = max(0, min(lw - 1, x1)); y1 = max(0, min(lh - 1, y1))
    x2 = max(0, min(lw - 1, x2)); y2 = max(0, min(lh - 1, y2))
    if x2 < x1 or y2 < y1: return web.json_response({"error": "Invalid region"}, status=400)
    if (x2 - x1 + 1) * (y2 - y1 + 1) > 10000:
        return web.json_response({"error": "Region too large (max 10000 pixels)"}, status=400)
    reason = str(data.get("reason") or "").strip()[:200]
    pauthors = lobby.get("pixel_authors") or {}
    author_counts = {}
    for y in range(y1, y2 + 1):
        row_base = y * lw
        for x in range(x1, x2 + 1):
            author = pauthors.get(row_base + x)
            if author:
                author_counts[author] = author_counts.get(author, 0) + 1
    entry = {"ts": int(time.time()), "reporter": user, "lobby_id": lobby_id, "lobby_name": lobby.get("name", ""),
             "x1": x1, "y1": y1, "x2": x2, "y2": y2, "reason": reason, "authors": author_counts,
             "handled": False, "handled_by": None, "handled_ts": None}
    reports.append(entry)
    if len(reports) > REPORTS_MAX: del reports[:len(reports) - REPORTS_MAX]
    await save_reports()
    print(f"[report] {user} reported ({lobby.get('name','')}, {x1},{y1}-{x2},{y2}) authors={list(author_counts.keys())[:5]} reason={reason[:60]!r}", flush=True)
    return web.json_response({"ok": True})

async def reports_list_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not (is_admin(user) or is_moderator(user)):
        return web.json_response({"error": "Forbidden"}, status=403)
    return web.json_response({"reports": list(reversed(reports[-100:]))})

async def report_resolve_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not (is_admin(user) or is_moderator(user)):
        return web.json_response({"error": "Forbidden"}, status=403)
    data = await request.json()
    try: idx = int(data.get("ts"))
    except: return web.json_response({"error": "Bad ts"}, status=400)
    for r in reports:
        if r.get("ts") == idx:
            r["handled"] = True
            r["handled_by"] = user
            r["handled_ts"] = int(time.time())
            await save_reports()
            return web.json_response({"ok": True})
    return web.json_response({"error": "Report not found"}, status=404)

AVATAR_MAX_BYTES = 40000
AVATAR_DATA_URL_RE = re.compile(r"^data:image/(png|jpeg|jpg|webp|gif);base64,([A-Za-z0-9+/=]+)$")

async def catbox_upload(data, ext):
    """Upload image bytes to Catbox and return the https://files.catbox.moe/... link, or None if it did not work."""
    try:
        timeout = aiohttp.ClientTimeout(total=25)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            form = aiohttp.FormData()
            form.add_field("reqtype", "fileupload")
            form.add_field("fileToUpload", data, filename="avatar." + ext, content_type="application/octet-stream")
            async with session.post("https://catbox.moe/user/api.php", data=form) as resp:
                if resp.status != 200: return None
                url = (await resp.text()).strip()
                return url if url.startswith("https://files.catbox.moe/") and is_safe_image_url(url) else None
    except Exception:
        return None

async def avatar_data_url_to_catbox(data_url):
    """Turn a stored data: avatar into a Catbox link (None on failure)."""
    m = AVATAR_DATA_URL_RE.match(data_url or "")
    if not m: return None
    try: raw = base64.b64decode(m.group(2), validate=True)
    except Exception: return None
    ext = {"jpeg": "jpg", "jpg": "jpg", "png": "png", "webp": "webp", "gif": "gif"}.get(m.group(1), "png")
    return await catbox_upload(raw, ext)

# Existing avatars that are still stored inside the database are moved to Catbox in the background, one every few seconds.
_avatar_skip = {}
async def avatar_migrate_loop(app):
    await asyncio.sleep(90)                       # let the server finish starting up first
    fails = 0; moved = 0
    while True:
        try:
            now = time.time()
            todo = next((u for u, v in profile_pictures.items() if isinstance(v, str) and v.startswith("data:") and _avatar_skip.get(u, 0) < now), None)
            if todo is None:
                await asyncio.sleep(300); continue
            url = await avatar_data_url_to_catbox(profile_pictures.get(todo))
            if url and isinstance(profile_pictures.get(todo), str) and profile_pictures[todo].startswith("data:"):
                profile_pictures[todo] = url; await save_profile_pictures(); moved += 1; fails = 0
                print(f"[avatars] moved {todo} to Catbox ({moved} so far)", flush=True)
                await asyncio.sleep(4)
            else:
                _avatar_skip[todo] = now + 3600; fails += 1
                await asyncio.sleep(600 if fails >= 3 else 6)
        except asyncio.CancelledError:
            break
        except Exception as e:
            print("avatar migrate error:", e, flush=True); await asyncio.sleep(60)

async def set_avatar_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "set_avatar", 5, 60):
        return web.json_response({"error": "Too many changes - slow down"}, status=429)
    data = await request.json()
    avatar = str(data.get("avatar") or "")
    if len(avatar) > AVATAR_MAX_BYTES:
        return web.json_response({"error": f"Image too large (max {AVATAR_MAX_BYTES // 1024}KB base64)"}, status=400)
    if not AVATAR_DATA_URL_RE.match(avatar):
        return web.json_response({"error": "Invalid image data (must be data:image/... base64)"}, status=400)
    url = await avatar_data_url_to_catbox(avatar)          # keep the picture on Catbox: only a short link is stored here
    if url:
        profile_pictures[user.lower()] = url
    else:                                                   # Catbox is not answering: fall back to storing it in the database for now (the background job moves it later)
        if user.lower() not in profile_pictures and sum(len(v) for v in profile_pictures.values() if isinstance(v, str) and v.startswith("data:")) > 12_000_000:
            return web.json_response({"error": "Avatar storage is full right now"}, status=503)
        profile_pictures[user.lower()] = avatar
    await save_profile_pictures()
    try: await unlock_achievement(user, "avatar_set")
    except Exception: pass
    return web.json_response({"ok": True})

async def clear_avatar_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    profile_pictures.pop(user.lower(), None)
    await save_profile_pictures()
    return web.json_response({"ok": True})

async def avatar_handler(request):
    target = (request.query.get("user") or "").strip().lower()
    if not target: return web.Response(status=404)
    data_url = profile_pictures.get(target)
    if not data_url: return web.Response(status=404)
    if data_url.startswith("https://"):               # stored on Catbox: send the browser there (it keeps the redirect for 5 minutes)
        if not is_safe_image_url(data_url): return web.Response(status=404)
        return web.Response(status=302, headers={"Location": data_url, "Cache-Control": "public, max-age=3600"})
    m = AVATAR_DATA_URL_RE.match(data_url)
    if not m: return web.Response(status=404)
    content_type = "image/" + m.group(1).replace("jpg", "jpeg")
    try: img_bytes = base64.b64decode(m.group(2), validate=True)
    except: return web.Response(status=404)
    etag = '"' + hashlib.md5(img_bytes).hexdigest() + '"'
    if request.headers.get("If-None-Match", "") == etag:
        return web.Response(status=304, headers={"ETag": etag, "Cache-Control": "no-cache, must-revalidate"})
    return web.Response(body=img_bytes, headers={
        "Content-Type": content_type,
        "X-Content-Type-Options": "nosniff",
        "Content-Disposition": "inline",
        "Cache-Control": "no-cache, must-revalidate",
        "ETag": etag,
    })


FISH_CAST_COOLDOWN = 0
FISH_CAST_COST = 5
FISH_DAILY_CAP = 500
FISH_RARITY_WEIGHTS = [("common", 600), ("uncommon", 250), ("rare", 100), ("epic", 38), ("legendary", 10), ("mythic", 2)]
FISH_ITEMS = [
    ("minnow", "Minnow", "common", 1), ("sardine", "Sardine", "common", 1), ("anchovy", "Anchovy", "common", 1),
    ("bluegill", "Bluegill", "common", 2), ("perch", "Perch", "common", 2), ("carp", "Carp", "common", 2),
    ("goldfish", "Goldfish", "common", 2), ("catfish", "Catfish", "common", 2), ("sunfish", "Sunfish", "common", 1),
    ("tadpole", "Tadpole", "common", 1), ("old_boot", "Old Boot", "common", 1), ("tin_can", "Tin Can", "common", 1),
    ("seaweed", "Seaweed", "common", 1), ("driftwood", "Driftwood", "common", 1), ("plastic_bottle", "Plastic Bottle", "common", 1),
    ("rusty_hook", "Rusty Hook", "common", 1), ("crab", "Crab", "common", 2), ("shrimp", "Shrimp", "common", 2),
    ("clam", "Clam", "common", 2), ("snail", "Sea Snail", "common", 1), ("mackerel", "Mackerel", "common", 2),
    ("herring", "Herring", "common", 2), ("smelt", "Smelt", "common", 1), ("guppy", "Guppy", "common", 1),
    ("bass", "Bass", "uncommon", 4), ("trout", "Rainbow Trout", "uncommon", 4), ("pike", "Pike", "uncommon", 5),
    ("salmon", "Salmon", "uncommon", 5), ("eel", "Eel", "uncommon", 4), ("squid", "Squid", "uncommon", 5),
    ("lobster", "Lobster", "uncommon", 6), ("starfish", "Starfish", "uncommon", 4), ("sea_urchin", "Sea Urchin", "uncommon", 4),
    ("jellyfish", "Jellyfish", "uncommon", 4), ("flounder", "Flounder", "uncommon", 4), ("cod", "Cod", "uncommon", 4),
    ("tuna", "Tuna", "uncommon", 6), ("pufferfish", "Pufferfish", "uncommon", 5), ("seahorse", "Seahorse", "uncommon", 6),
    ("message_bottle", "Message in a Bottle", "uncommon", 5), ("sunken_coin", "Sunken Coin", "uncommon", 6), ("pearl_clam", "Pearl Clam", "uncommon", 6),
    ("swordfish", "Swordfish", "rare", 15), ("marlin", "Marlin", "rare", 18), ("barracuda", "Barracuda", "rare", 14),
    ("octopus", "Octopus", "rare", 16), ("manta_ray", "Manta Ray", "rare", 20), ("stingray", "Stingray", "rare", 14),
    ("angelfish", "Angelfish", "rare", 12), ("lionfish", "Lionfish", "rare", 15), ("moray_eel", "Moray Eel", "rare", 14),
    ("piranha", "Piranha", "rare", 12), ("koi", "Koi", "rare", 20), ("ancient_pottery", "Ancient Pottery", "rare", 18),
    ("silver_ring", "Silver Ring", "rare", 22), ("treasure_map", "Treasure Map", "rare", 25),
    ("great_white", "Great White Shark", "epic", 60), ("hammerhead", "Hammerhead Shark", "epic", 55), ("giant_squid", "Giant Squid", "epic", 70),
    ("anglerfish", "Anglerfish", "epic", 50), ("electric_eel", "Electric Eel", "epic", 45), ("golden_koi", "Golden Koi", "epic", 80),
    ("pirate_cutlass", "Pirate Cutlass", "epic", 65), ("gold_bar", "Gold Bar", "epic", 90), ("emerald", "Emerald", "epic", 75),
    ("blue_whale", "Blue Whale", "legendary", 200), ("coelacanth", "Coelacanth", "legendary", 250), ("sunken_crown", "Sunken Crown", "legendary", 300),
    ("diamond", "Diamond", "legendary", 350), ("mermaid_comb", "Mermaid's Comb", "legendary", 400),
    ("kraken", "Kraken", "mythic", 1200), ("leviathan", "Leviathan", "mythic", 1800), ("poseidon_trident", "Poseidon's Trident", "mythic", 2500),
    # ---- Coral Reef exclusives (only caught on that map) ----
    ("clownfish", "Clownfish", "common", 3), ("blue_tang", "Blue Tang", "common", 3),
    ("parrotfish", "Parrotfish", "uncommon", 7), ("butterflyfish", "Butterflyfish", "uncommon", 6),
    ("sea_turtle", "Sea Turtle", "rare", 24), ("mandarin_dragonet", "Mandarin Dragonet", "rare", 20),
    ("whale_shark", "Whale Shark", "epic", 85), ("giant_pearl", "Giant Pearl", "legendary", 380),
    ("rainbow_serpent", "Rainbow Sea Serpent", "mythic", 1500),
    # ---- Midnight Abyss exclusives ----
    ("lanternfish", "Lanternfish", "common", 2), ("ghost_shrimp", "Ghost Shrimp", "common", 2),
    ("viperfish", "Viperfish", "uncommon", 7), ("dumbo_octopus", "Dumbo Octopus", "uncommon", 8),
    ("vampire_squid", "Vampire Squid", "rare", 26), ("gulper_eel", "Gulper Eel", "rare", 22),
    ("goblin_shark", "Goblin Shark", "epic", 90), ("colossal_squid", "Colossal Squid", "legendary", 400),
    ("megalodon", "Megalodon", "mythic", 2200),
    # ---- more Coral Reef exclusives ----
    ("damselfish", "Damselfish", "common", 2), ("hermit_crab", "Hermit Crab", "common", 3), ("cleaner_wrasse", "Cleaner Wrasse", "common", 3),
    ("triggerfish", "Triggerfish", "uncommon", 7), ("cuttlefish", "Cuttlefish", "uncommon", 8), ("nudibranch", "Nudibranch", "uncommon", 6),
    ("mantis_shrimp", "Mantis Shrimp", "rare", 22), ("blue_ringed_octopus", "Blue-Ringed Octopus", "rare", 24), ("reef_shark", "Reef Shark", "rare", 20),
    ("tiger_shark", "Tiger Shark", "epic", 70), ("giant_grouper", "Giant Grouper", "epic", 70),
    ("coral_crown", "Coral Crown", "legendary", 340), ("reef_guardian", "Reef Guardian", "mythic", 1400),
    # ---- more Midnight Abyss exclusives ----
    ("cusk_eel", "Cusk Eel", "common", 3), ("hatchetfish", "Hatchetfish", "common", 2), ("deepsea_isopod", "Deep-Sea Isopod", "common", 3),
    ("fangtooth", "Fangtooth", "uncommon", 7), ("barreleye", "Barreleye", "uncommon", 8), ("sea_spider", "Giant Sea Spider", "uncommon", 7),
    ("frilled_shark", "Frilled Shark", "rare", 24), ("oarfish", "Oarfish", "rare", 24), ("black_swallower", "Black Swallower", "rare", 22),
    ("giant_isopod", "Giant Isopod", "epic", 75), ("sleeper_shark", "Greenland Sleeper Shark", "epic", 90),
    ("black_pearl", "Black Pearl", "legendary", 320), ("abyssal_horror", "Abyssal Horror", "mythic", 1300),
    # ---- Frostbite Lake exclusives ----
    ("ice_minnow", "Ice Minnow", "common", 2), ("frost_perch", "Frost Perch", "common", 2), ("snow_crab", "Snow Crab", "common", 3), ("krill", "Krill", "common", 2), ("glacier_loach", "Glacier Loach", "common", 3), ("arctic_char", "Arctic Char", "uncommon", 7), ("burbot", "Burbot", "uncommon", 6), ("walleye", "Walleye", "uncommon", 7), ("ice_jelly", "Ice Jelly", "uncommon", 6), ("polar_cod", "Polar Cod", "uncommon", 7), ("narwhal", "Narwhal", "rare", 25), ("sturgeon", "Sturgeon", "rare", 22), ("harp_seal", "Harp Seal", "rare", 22), ("beluga", "Beluga", "rare", 24), ("frozen_compass", "Frozen Compass", "rare", 20), ("orca", "Orca", "epic", 85), ("glacier_shark", "Glacier Shark", "epic", 75), ("aurora_ray", "Aurora Ray", "epic", 70), ("ice_crown", "Ice Crown", "legendary", 350), ("aurora_pearl", "Aurora Pearl", "legendary", 330), ("ice_titan", "Ice Titan", "mythic", 1400), ("aurora_serpent", "Aurora Serpent", "mythic", 1300),
    # ---- Misty Bayou exclusives ----
    ("mudskipper", "Mudskipper", "common", 2), ("crawdad", "Crawdad", "common", 3), ("mosquitofish", "Mosquitofish", "common", 2), ("swamp_snail", "Swamp Snail", "common", 2), ("stickleback", "Stickleback", "common", 2), ("bullfrog", "Bullfrog", "uncommon", 6), ("snapping_turtle", "Snapping Turtle", "uncommon", 8), ("bowfin", "Bowfin", "uncommon", 7), ("crappie", "Crappie", "uncommon", 6), ("water_moccasin", "Water Moccasin", "uncommon", 7), ("alligator_gar", "Alligator Gar", "rare", 24), ("blue_catfish", "Blue Catfish", "rare", 22), ("hellbender", "Hellbender", "rare", 21), ("wisp_jar", "Will-o-Wisp Jar", "rare", 20), ("gator_snapper", "Gator Snapper", "rare", 25), ("gator", "Gator", "epic", 85), ("giant_catfish", "Giant Catfish", "epic", 70), ("riverboat_bell", "Riverboat Bell", "epic", 70), ("swamp_queen_crown", "Swamp Queen's Crown", "legendary", 340), ("cypress_emerald", "Cypress Emerald", "legendary", 330), ("bayou_leviathan", "Bayou Leviathan", "mythic", 1400), ("swamp_hydra", "Swamp Hydra", "mythic", 1350),
    # ---- Magma Lagoon exclusives ----
    ("ember_minnow", "Ember Minnow", "common", 2), ("magma_crab", "Magma Crab", "common", 3), ("cinder_shrimp", "Cinder Shrimp", "common", 3), ("ash_eel", "Ash Eel", "common", 2), ("pumice_snail", "Pumice Snail", "common", 2), ("fire_eel", "Fire Eel", "uncommon", 7), ("obsidian_urchin", "Obsidian Urchin", "uncommon", 7), ("magma_squid", "Magma Squid", "uncommon", 8), ("ember_puffer", "Ember Puffer", "uncommon", 7), ("sulfur_jelly", "Sulfur Jelly", "uncommon", 6), ("magma_ray", "Magma Ray", "rare", 24), ("lava_lobster", "Lava Lobster", "rare", 23), ("phoenix_fish", "Phoenix Fish", "rare", 26), ("obsidian_blade", "Obsidian Blade", "rare", 20), ("fire_opal", "Fire Opal", "rare", 22), ("magma_shark", "Magma Shark", "epic", 90), ("inferno_hammerhead", "Inferno Hammerhead", "epic", 80), ("ruby", "Ruby", "epic", 75), ("molten_crown", "Molten Crown", "legendary", 360), ("dragons_heart", "Dragon's Heart", "legendary", 340), ("lava_leviathan", "Lava Leviathan", "mythic", 1500), ("ember_phoenix", "Ember Phoenix", "mythic", 1400),
    # ---- Crystal Caverns exclusives ----
    ("glow_tetra", "Glow Tetra", "common", 2), ("cave_shrimp", "Cave Shrimp", "common", 2), ("blind_cavefish", "Blind Cavefish", "common", 3), ("crystal_snail", "Crystal Snail", "common", 2), ("cave_loach", "Cave Loach", "common", 2), ("amethyst_crab", "Amethyst Crab", "uncommon", 7), ("glowworm_jelly", "Glowworm Jelly", "uncommon", 6), ("olm", "Olm", "uncommon", 7), ("geode_urchin", "Geode Urchin", "uncommon", 8), ("lumen_eel", "Lumen Eel", "uncommon", 7), ("crystal_ray", "Crystal Ray", "rare", 24), ("moonstone", "Moonstone", "rare", 22), ("cave_angler", "Cave Angler", "rare", 25), ("prism_squid", "Prism Squid", "rare", 23), ("miners_lantern", "Miner's Lantern", "rare", 20), ("geode_turtle", "Geode Turtle", "epic", 80), ("diamond_shark", "Diamond Shark", "epic", 90), ("heart_crystal", "Heart Crystal", "epic", 75), ("crystal_crown", "Crystal Crown", "legendary", 360), ("starlight_geode", "Starlight Geode", "legendary", 340), ("crystal_wyrm", "Crystal Wyrm", "mythic", 1450), ("cavern_titan", "Cavern Titan", "mythic", 1500),
    # ---- Cloud Isles exclusives ----
    ("cloud_minnow", "Cloud Minnow", "common", 2), ("wind_carp", "Wind Carp", "common", 3), ("sky_shrimp", "Sky Shrimp", "common", 2), ("mist_eel", "Mist Eel", "common", 2), ("dew_snail", "Dew Snail", "common", 2), ("storm_perch", "Storm Perch", "uncommon", 7), ("cirrus_ray", "Cirrus Ray", "uncommon", 7), ("rain_jelly", "Rain Jelly", "uncommon", 6), ("thunder_puffer", "Thunder Puffer", "uncommon", 8), ("kite_fish", "Kite Fish", "uncommon", 7), ("gale_marlin", "Gale Marlin", "rare", 25), ("lightning_eel", "Lightning Eel", "rare", 22), ("sun_turtle", "Sun Turtle", "rare", 24), ("nimbus_squid", "Nimbus Squid", "rare", 23), ("sky_compass", "Sky Compass", "rare", 20), ("tempest_shark", "Tempest Shark", "epic", 90), ("rainbow_manta", "Rainbow Manta", "epic", 80), ("thunder_hammerhead", "Thunder Hammerhead", "epic", 75), ("cloud_crown", "Cloud Crown", "legendary", 350), ("sun_pearl", "Sun Pearl", "legendary", 370), ("sky_serpent", "Sky Serpent", "mythic", 1400), ("celestial_leviathan", "Celestial Leviathan", "mythic", 1550),
]
FISH_EXCLUSIVE = {i: "reef" for i in "clownfish blue_tang parrotfish butterflyfish sea_turtle mandarin_dragonet whale_shark giant_pearl rainbow_serpent damselfish hermit_crab cleaner_wrasse triggerfish cuttlefish nudibranch mantis_shrimp blue_ringed_octopus reef_shark tiger_shark giant_grouper coral_crown reef_guardian".split()}
FISH_EXCLUSIVE.update({i: "abyss" for i in "lanternfish ghost_shrimp viperfish dumbo_octopus vampire_squid gulper_eel goblin_shark colossal_squid megalodon cusk_eel hatchetfish deepsea_isopod fangtooth barreleye sea_spider frilled_shark oarfish black_swallower giant_isopod sleeper_shark black_pearl abyssal_horror".split()})
FISH_EXCLUSIVE.update({i: "frozen" for i in "ice_minnow frost_perch snow_crab krill glacier_loach arctic_char burbot walleye ice_jelly polar_cod narwhal sturgeon harp_seal beluga frozen_compass orca glacier_shark aurora_ray ice_crown aurora_pearl ice_titan aurora_serpent".split()})
FISH_EXCLUSIVE.update({i: "bayou" for i in "mudskipper crawdad mosquitofish swamp_snail stickleback bullfrog snapping_turtle bowfin crappie water_moccasin alligator_gar blue_catfish hellbender wisp_jar gator_snapper gator giant_catfish riverboat_bell swamp_queen_crown cypress_emerald bayou_leviathan swamp_hydra".split()})
FISH_EXCLUSIVE.update({i: "volcano" for i in "ember_minnow magma_crab cinder_shrimp ash_eel pumice_snail fire_eel obsidian_urchin magma_squid ember_puffer sulfur_jelly magma_ray lava_lobster phoenix_fish obsidian_blade fire_opal magma_shark inferno_hammerhead ruby molten_crown dragons_heart lava_leviathan ember_phoenix".split()})
FISH_EXCLUSIVE.update({i: "crystal" for i in "glow_tetra cave_shrimp blind_cavefish crystal_snail cave_loach amethyst_crab glowworm_jelly olm geode_urchin lumen_eel crystal_ray moonstone cave_angler prism_squid miners_lantern geode_turtle diamond_shark heart_crystal crystal_crown starlight_geode crystal_wyrm cavern_titan".split()})
FISH_EXCLUSIVE.update({i: "sky" for i in "cloud_minnow wind_carp sky_shrimp mist_eel dew_snail storm_perch cirrus_ray rain_jelly thunder_puffer kite_fish gale_marlin lightning_eel sun_turtle nimbus_squid sky_compass tempest_shark rainbow_manta thunder_hammerhead cloud_crown sun_pearl sky_serpent celestial_leviathan".split()})
FISH_CATALOG = [{"id": i, "name": n, "rarity": ra, "value": v, "map": FISH_EXCLUSIVE.get(i)} for (i, n, ra, v) in FISH_ITEMS]
FISH_BY_ID = {it["id"]: it for it in FISH_CATALOG}
FISH_BY_RARITY = {}
for _it in FISH_CATALOG: FISH_BY_RARITY.setdefault(_it["rarity"], []).append(_it)
fishing = {}
async def save_fishing(): await db_save("store", "fishing", fishing)

# ---- Batched saves -------------------------------------------------------------------------------------------------
# These data sets change on almost every click and each save re-sends the whole data set to MongoDB, which was most of the
# server's outgoing traffic. Calling the save now only marks it dirty; one background task writes each dirty set at most
# once every few seconds (and everything is flushed on shutdown). A hard crash can lose at most a few seconds of changes.
SAVE_BATCH_SECONDS = 30      # each flush rewrites whole stores to the database; 30s keeps that traffic low (shutdown still flushes everything)
_dirty_saves = {}
_batched_registry = {}
def _batched(real):
    _batched_registry[real.__name__] = real
    async def save():
        _dirty_saves[real.__name__] = real
    save.__name__ = real.__name__
    save.real = real
    return save
async def flush_dirty_saves():
    for name in list(_dirty_saves):
        real = _dirty_saves.pop(name, None)
        if not real: continue
        try: await real()
        except Exception as e:
            _dirty_saves.setdefault(name, real); print("batched save failed:", name, e)
EMERGENCY_STORE_SECONDS = 300     # emergency mode still saves, just rarely: a deploy or crash then loses minutes, not days
EMERGENCY_LOBBY_SECONDS = 900
_last_store_flush = 0.0
async def batched_save_loop(app):
    global _last_store_flush
    _last_store_flush = time.time()
    while True:
        await asyncio.sleep(SAVE_BATCH_SECONDS)
        if emergency_mode and time.time() - _last_store_flush < EMERGENCY_STORE_SECONDS: continue
        _last_store_flush = time.time()
        try: await flush_dirty_saves()
        except asyncio.CancelledError: break
        except Exception as e: print("batched save loop:", e)
async def reassert_after_start(app):
    """Render starts the new version and loads the database BEFORE the old one has finished its shutdown save, so the old one's last write can land
    after the new one loaded. A minute or two after a start, write everything the new version holds back, so the database ends up with its data."""
    await asyncio.sleep(90)
    try:
        _last_saved_keys.clear(); _last_saved_hash.clear()          # forget what was "already written": send whole stores, not just changes
        _dirty_saves.update(_batched_registry)
        await flush_dirty_saves()
        await save_all_lobbies()
        print("[startup] re-saved all data after the old version finished shutting down", flush=True)
    except asyncio.CancelledError: pass
    except Exception as e: print("reassert_after_start failed:", e, flush=True)
save_place_bucks = _batched(save_place_bucks)
save_fishing = _batched(save_fishing)
save_lifetime_pixels = _batched(save_lifetime_pixels)
save_stay_seconds = _batched(save_stay_seconds)
save_profile_pictures = _batched(save_profile_pictures)
save_user_devices = _batched(save_user_devices)     # written on every join/login; the data is only a history, so a few seconds of delay is fine
save_user_ips = _batched(save_user_ips)

def _fish_slot(user):
    return fishing.setdefault(user.lower(), {"inv": {}, "seen": {}, "casts": 0, "last_cast": 0})

def _fish_ledger(st):
    """Per-player fishing ledger: PlaceBux spent on casts (st["spent"]) and the cost basis of the fish still in the bucket (st["basis"]).
    Profit figures are worth minus these. Call this BEFORE changing the bucket."""
    if st.get("ledger_v") != 4:
        inv = st.get("inv", {})
        # Lifetime worth comes straight from the per-fish catch counts ("seen"), which have always been recorded. What was
        # spent before this ledger existed is estimated as casts x the current cast cost (the price has changed over time).
        st["spent"] = int(st.get("casts", 0)) * FISH_CAST_COST; st["earned"] = 0; st["ledger_v"] = 4
        # cost basis of the fish already in the bucket: booked at their value, so they start at zero profit
        st["basis"] = {k: float(int(n) * FISH_BY_ID[k]["value"]) for k, n in inv.items() if k in FISH_BY_ID and int(n) > 0}
    st.setdefault("basis", {})
    return st

# ---- Fishing rods: every cast wears the rod down; a snapped rod has to be replaced ----
FISH_RODS = [  # (id, name, casts it survives, price to buy a new one)
    ("wooden", "Thin Wooden Rod", 55, 10),
    ("plastic", "Plastic Rod", 100, 20),
    ("steel", "Hollow Steel Rod", 500, 50),
    ("carbon", "Carbon Fiber Rod", 1000, 100),
]
FISH_ROD_BY_ID = {i: {"id": i, "name": n, "durability": d, "price": p} for (i, n, d, p) in FISH_RODS}
FISH_ROD_CATALOG = [FISH_ROD_BY_ID[i] for (i, _n, _d, _p) in FISH_RODS]

def _fish_rod(st):
    """The player's current rod. Everyone starts with the free thin wooden rod; later copies of any rod cost money."""
    r = st.get("rod")
    if not isinstance(r, dict) or r.get("type") not in FISH_ROD_BY_ID:
        r = {"type": "wooden", "uses": FISH_ROD_BY_ID["wooden"]["durability"]}
        st["rod"] = r
    return r

def _fish_rod_info(st):
    r = _fish_rod(st); d = FISH_ROD_BY_ID[r["type"]]; left = max(0, min(int(r.get("uses", 0)), d["durability"]))
    return {"type": r["type"], "name": d["name"], "max": d["durability"], "left": left, "broken": left <= 0}

def _fish_rod_use(st):
    """Wear the rod down by one cast. Returns True if this cast snapped it."""
    r = _fish_rod(st); r["uses"] = max(0, int(r.get("uses", 0)) - 1)
    return r["uses"] <= 0

# ---- Fishing maps: each has its own catch table, background and cast price. New maps are bought with fish from the bucket ----
def _map_pool(d):
    return {r: [i for i in ids.split() if i in FISH_BY_ID and FISH_BY_ID[i]["rarity"] == r] for r, ids in d.items()}

FISH_MAPS = [
    {"id": "pier", "name": "Sunny Pier", "blurb": "Where everyone starts: freshwater and shallow-sea catches.",
     "cast_cost": FISH_CAST_COST, "price": 0, "weights": FISH_RARITY_WEIGHTS,
     "pool": {r: [i["id"] for i in FISH_BY_RARITY[r] if not i.get("map")] for r in ("common", "uncommon", "rare", "epic", "legendary", "mythic")}},
    {"id": "reef", "name": "Coral Reef", "blurb": "Warm tropical shallows with fish found nowhere else.",
     "cast_cost": FISH_CAST_COST, "weights": [("common", 610), ("uncommon", 250), ("rare", 100), ("epic", 30), ("legendary", 8), ("mythic", 2)],
     "pool": {r: [i["id"] for i in FISH_BY_RARITY[r] if i.get("map") == "reef"] for r in ("common", "uncommon", "rare", "epic", "legendary", "mythic")},
     "price": 150},
    {"id": "abyss", "name": "Midnight Abyss", "blurb": "A dark deep-sea trench with strange creatures of its own.",
     "cast_cost": FISH_CAST_COST, "weights": [("common", 600), ("uncommon", 255), ("rare", 100), ("epic", 34), ("legendary", 9), ("mythic", 2)],
     "pool": {r: [i["id"] for i in FISH_BY_RARITY[r] if i.get("map") == "abyss"] for r in ("common", "uncommon", "rare", "epic", "legendary", "mythic")},
     "price": 500},
    {"id": "frozen", "name": "Frostbite Lake", "blurb": "An icy northern lake under the aurora.",
     "cast_cost": FISH_CAST_COST, "weights": [("common", 600), ("uncommon", 252), ("rare", 100), ("epic", 36), ("legendary", 10), ("mythic", 2)],
     "pool": {r: [i["id"] for i in FISH_BY_RARITY[r] if i.get("map") == "frozen"] for r in ("common", "uncommon", "rare", "epic", "legendary", "mythic")},
     "price": 1000},
    {"id": "bayou", "name": "Misty Bayou", "blurb": "A foggy swamp full of things with teeth.",
     "cast_cost": FISH_CAST_COST, "weights": [("common", 600), ("uncommon", 252), ("rare", 100), ("epic", 36), ("legendary", 10), ("mythic", 2)],
     "pool": {r: [i["id"] for i in FISH_BY_RARITY[r] if i.get("map") == "bayou"] for r in ("common", "uncommon", "rare", "epic", "legendary", "mythic")},
     "price": 2000},
    {"id": "volcano", "name": "Magma Lagoon", "blurb": "A lava-heated lagoon at the foot of a volcano.",
     "cast_cost": FISH_CAST_COST, "weights": [("common", 600), ("uncommon", 250), ("rare", 100), ("epic", 38), ("legendary", 10), ("mythic", 2)],
     "pool": {r: [i["id"] for i in FISH_BY_RARITY[r] if i.get("map") == "volcano"] for r in ("common", "uncommon", "rare", "epic", "legendary", "mythic")},
     "price": 4000},
    {"id": "crystal", "name": "Crystal Caverns", "blurb": "A glittering underground lake lit by glowing crystals.",
     "cast_cost": FISH_CAST_COST, "weights": [("common", 598), ("uncommon", 250), ("rare", 100), ("epic", 39), ("legendary", 11), ("mythic", 2)],
     "pool": {r: [i["id"] for i in FISH_BY_RARITY[r] if i.get("map") == "crystal"] for r in ("common", "uncommon", "rare", "epic", "legendary", "mythic")},
     "price": 8000},
    {"id": "sky", "name": "Cloud Isles", "blurb": "A calm lake high among floating islands and storm clouds.",
     "cast_cost": FISH_CAST_COST, "weights": [("common", 596), ("uncommon", 250), ("rare", 100), ("epic", 40), ("legendary", 12), ("mythic", 2)],
     "pool": {r: [i["id"] for i in FISH_BY_RARITY[r] if i.get("map") == "sky"] for r in ("common", "uncommon", "rare", "epic", "legendary", "mythic")},
     "price": 16000},
]
FISH_MAP_BY_ID = {m["id"]: m for m in FISH_MAPS}

def _fish_map(st):
    """The map the player is currently fishing on (pier unless they unlocked and travelled somewhere else)."""
    unlocked = st.get("maps_unlocked")
    if not isinstance(unlocked, list) or "pier" not in unlocked:
        unlocked = ["pier"] + [m for m in (unlocked if isinstance(unlocked, list) else []) if m in FISH_MAP_BY_ID and m != "pier"]
        st["maps_unlocked"] = unlocked
    if st.get("map") not in unlocked or st.get("map") not in FISH_MAP_BY_ID: st["map"] = "pier"
    return FISH_MAP_BY_ID[st["map"]]

def _fish_map_catalog(st):
    _fish_map(st)
    return [{"id": m["id"], "name": m["name"], "blurb": m["blurb"], "cast_cost": m["cast_cost"], "price": m["price"],
             "exclusive": sum(1 for v in FISH_EXCLUSIVE.values() if v == m["id"]), "unlocked": m["id"] in st["maps_unlocked"]} for m in FISH_MAPS]

def _fish_pick(map_id, rarity):
    """A random fish of this rarity from the map's own catch table."""
    m = FISH_MAP_BY_ID.get(map_id) or FISH_MAP_BY_ID["pier"]
    ids = (m["pool"] or {}).get(rarity)
    rng = secrets.SystemRandom()
    return FISH_BY_ID[rng.choice(ids)] if ids else rng.choice(FISH_BY_RARITY[rarity])

def _fish_roll(map_id="pier"):
    m = FISH_MAP_BY_ID.get(map_id) or FISH_MAP_BY_ID["pier"]
    weights = m["weights"]
    rng = secrets.SystemRandom()
    pick = rng.randrange(sum(w for _, w in weights))
    rarity = weights[-1][0]
    for name, w in weights:
        if pick < w: rarity = name; break
        pick -= w
    return _fish_pick(m["id"], rarity)
def _fish_state(user, now=None, full=False):
    now = now or time.time()
    st = _fish_slot(user)
    inv = {k: int(v) for k, v in st.get("inv", {}).items() if k in FISH_BY_ID and int(v) > 0}
    caught = {k: int(v) for k, v in st.get("seen", {}).items() if k in FISH_BY_ID}
    seen = dict(caught)       # what the collection shows: catches plus fish received in trades
    for k, n in (st.get("got") or {}).items():
        if k in FISH_BY_ID: seen[k] = seen.get(k, 0) + int(n)
    cooldown = 0 if is_admin(user) else max(0.0, float(st.get("last_cast", 0)) + FISH_CAST_COOLDOWN - now)
    day_key = (user.lower(), "fish_cast_day")
    used_today = len([t for t in _rate_limits.get(day_key, []) if t > now - 86400])
    _fish_ledger(st)
    bucket_cost = sum(float(st["basis"].get(k, 0)) for k in inv)
    return {**({"catalog": FISH_CATALOG} if full else {}), "inv": inv, "seen": seen, "casts": int(st.get("casts", 0)),
            "rod": _fish_rod_info(st), "rods": [dict(r, owned=int((st.get("rods") or {}).get(r["id"], 0))) for r in FISH_ROD_CATALOG],
            "spent": int(st["spent"]), "earned": int(st["earned"]), "bucket_cost": int(round(bucket_cost)),
            "total_worth": sum(n * FISH_BY_ID[k]["value"] for k, n in caught.items()), "trade_net": int(st.get("trade_net", 0)), "sold": dict(_fish_sold(st)),
            "cooldown": round(cooldown, 2), "cast_cooldown": FISH_CAST_COOLDOWN, "cast_cost": _fish_map(st)["cast_cost"], "map": st["map"], "maps": _fish_map_catalog(st),
            "daily_cap": FISH_DAILY_CAP, "casts_left_today": max(0, FISH_DAILY_CAP - used_today), "balance": get_pb(user)}

async def _fish_announce(text):
    for lid in {info.get("lobby_id") for info in clients.values() if info and info.get("lobby_id")}:
        try: await broadcast_to_lobby(lid, {"type": "system", "text": text})
        except Exception: pass

async def fishing_state_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    return web.json_response({"ok": True, "state": _fish_state(user, full=True)})

async def fishing_cast_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    st = _fish_slot(user)
    now = time.time()
    wait = float(st.get("last_cast", 0)) + FISH_CAST_COOLDOWN - now
    if wait > 0 and not is_admin(user):
        return web.json_response({"error": f"Your line is still out - wait {int(wait) + 1}s", "state": _fish_state(user, now)}, status=429)
    if _fish_rod_info(st)["broken"]:
        return web.json_response({"error": "Your rod is broken - buy a new one", "state": _fish_state(user, now)}, status=400)
    if not check_rate_limit(user, "fish_cast_day", FISH_DAILY_CAP, 86400):
        return web.json_response({"error": f"Daily cast limit reached ({FISH_DAILY_CAP} per day)", "state": _fish_state(user, now)}, status=429)
    fmap = _fish_map(st); cast_cost = fmap["cast_cost"]
    if cast_cost and not spend_pb(user, cast_cost):
        return web.json_response({"error": f"Casting here costs {cast_cost} PlaceBux", "state": _fish_state(user, now)}, status=400)
    _fish_ledger(st); st["spent"] += cast_cost
    item = _fish_roll(fmap["id"])
    inv = st.setdefault("inv", {}); seen = st.setdefault("seen", {})
    inv[item["id"]] = int(inv.get(item["id"], 0)) + 1
    first_time = item["id"] not in seen
    seen[item["id"]] = int(seen.get(item["id"], 0)) + 1
    st["basis"][item["id"]] = float(st["basis"].get(item["id"], 0)) + cast_cost
    st["casts"] = int(st.get("casts", 0)) + 1
    snapped = _fish_rod_use(st)
    st["last_cast"] = now
    await save_fishing()
    if cast_cost:
        await save_place_bucks()
        await push_pb_update(user)
    try:
        await unlock_achievement(user, "fish_first")
        if item["rarity"] in ("legendary", "mythic"): await unlock_achievement(user, "fish_legendary")
        if len(seen) >= 40: await unlock_achievement(user, "fish_collector")
    except Exception: pass
    return web.json_response({"ok": True, "item": item, "new": first_time, "rod_snapped": snapped, "state": _fish_state(user, now)})

async def fishing_map_unlock_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "fish_map", 20, 60):
        return web.json_response({"error": "Slow down"}, status=429)
    try: data = await request.json()
    except Exception: return web.json_response({"error": "Bad JSON"}, status=400)
    m = FISH_MAP_BY_ID.get(str(data.get("map_id") if isinstance(data, dict) else "").strip())
    if not m: return web.json_response({"error": "Unknown map"}, status=400)
    st = _fish_slot(user); _fish_ledger(st); _fish_map(st)
    if m["id"] in st["maps_unlocked"]:
        return web.json_response({"error": "You already unlocked this map", "state": _fish_state(user)}, status=400)
    if not spend_pb(user, m["price"]):
        return web.json_response({"error": f"{m['name']} costs {m['price']} PlaceBux", "state": _fish_state(user)}, status=400)
    st["spent"] += m["price"]          # map purchases count as fishing costs in the profit numbers
    st["maps_unlocked"].append(m["id"])
    await save_fishing(); await save_place_bucks(); await push_pb_update(user)
    return web.json_response({"ok": True, "paid": m["price"], "state": _fish_state(user)})

async def fishing_map_travel_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "fish_map", 20, 60):
        return web.json_response({"error": "Slow down"}, status=429)
    try: data = await request.json()
    except Exception: return web.json_response({"error": "Bad JSON"}, status=400)
    mid = str(data.get("map_id") if isinstance(data, dict) else "").strip()
    st = _fish_slot(user); _fish_map(st)
    if mid not in FISH_MAP_BY_ID or mid not in st["maps_unlocked"]:
        return web.json_response({"error": "You have not unlocked that map yet", "state": _fish_state(user)}, status=400)
    st["map"] = mid
    await save_fishing()
    return web.json_response({"ok": True, "state": _fish_state(user)})

# ---- Player-to-player trading: several fish plus PlaceBux on top, both sides confirm ----
# A trade is invite -> accept -> both sides edit their own offer -> both confirm -> one atomic swap. Any change to either offer
# clears both confirmations, so nobody can swap the goods after the other player has agreed. The swap re-checks everything
# (fish owned, PlaceBux held) and happens with no await in between, so it either fully happens or does not happen at all.
TRADE_MAX_PB = 100000
TRADE_MAX_FISH_KINDS = 60
TRADE_TTL = 15 * 60
trades = {}        # trade id -> trade
user_trade = {}    # lowercase account name -> trade id (a player can be in one trade at a time)

def _trade_drop(tr):
    trades.pop(tr["id"], None)
    for n in (tr["a"], tr["b"]):
        if user_trade.get(n.lower()) == tr["id"]: user_trade.pop(n.lower(), None)

def _trade_gc():
    now = time.time()
    for tr in [t for t in trades.values() if now - t["updated"] > TRADE_TTL]: _trade_drop(tr)

def _trade_mine(user):
    _trade_gc()
    tid = user_trade.get(user.lower())
    return trades.get(tid) if tid else None

def _trade_name(tr, user):
    return tr["a"] if tr["a"].lower() == user.lower() else (tr["b"] if tr["b"].lower() == user.lower() else None)

def _trade_view(tr, me):
    me = _trade_name(tr, me); other = tr["b"] if me == tr["a"] else tr["a"]
    return {"id": tr["id"], "status": tr["status"], "you": me, "partner": other, "initiator": tr["a"],
            "your_offer": {"fish": dict(tr["offers"][me]["fish"]), "pb": tr["offers"][me]["pb"]},
            "their_offer": {"fish": dict(tr["offers"][other]["fish"]), "pb": tr["offers"][other]["pb"]},
            "you_confirmed": bool(tr["confirmed"][me]), "they_confirmed": bool(tr["confirmed"][other]),
            "note": tr.get("note", ""), "expires_in": max(0, int(TRADE_TTL - (time.time() - tr["updated"])))}

async def _trade_notify(tr, kind="trade_update", extra=None):
    for n in (tr["a"], tr["b"]):
        payload = {"type": kind, "trade": _trade_view(tr, n)}
        if extra: payload.update(extra.get(n, {}))
        try: await notify_social(n, payload)
        except Exception: pass

def _trade_value(off):
    return sum(FISH_BY_ID[k]["value"] * q for k, q in off["fish"].items())

def _trade_execute(tr):
    """Swap both offers. Returns (True, summary) or (False, reason). No awaits in here on purpose."""
    a, b = tr["a"], tr["b"]
    sa, sb = _fish_slot(a), _fish_slot(b)
    _fish_ledger(sa); _fish_ledger(sb)
    oa, ob = tr["offers"][a], tr["offers"][b]
    if not oa["fish"] and not ob["fish"] and not oa["pb"] and not ob["pb"]:
        return False, "Nobody has offered anything yet"
    for who, st, off in ((a, sa, oa), (b, sb, ob)):
        inv = st.setdefault("inv", {})
        for k, q in off["fish"].items():
            if int(inv.get(k, 0)) < q: return False, f"{who} no longer has {q}x {FISH_BY_ID[k]['name']}"
        if off["pb"] > 0 and not is_admin(who) and get_pb(who) < off["pb"]: return False, f"{who} does not have enough PlaceBux"
    for who, off in ((a, oa), (b, ob)):
        if off["pb"] > 0 and not spend_pb(who, off["pb"]): return False, f"{who} does not have enough PlaceBux"
    def give(src, dst, off):
        for k, q in off["fish"].items():
            have = int(src["inv"][k]); basis = float(src["basis"].get(k, 0))
            src["basis"][k] = basis - basis * q / have
            src["inv"][k] = have - q
            if src["inv"][k] <= 0: src["inv"].pop(k, None); src["basis"].pop(k, None)
            dst.setdefault("inv", {}); dst["inv"][k] = int(dst["inv"].get(k, 0)) + q
            dst["basis"][k] = float(dst["basis"].get(k, 0)) + FISH_BY_ID[k]["value"] * q   # booked at its value: neutral for bucket profit
            dst.setdefault("got", {}); dst["got"][k] = int(dst["got"].get(k, 0)) + q       # counts towards the collection
    give(sa, sb, oa); give(sb, sa, ob)
    if oa["pb"]: credit_pb(b, oa["pb"])
    if ob["pb"]: credit_pb(a, ob["pb"])
    va, vb = _trade_value(oa), _trade_value(ob)
    sa["trade_net"] = int(sa.get("trade_net", 0)) + ob["pb"] + vb - oa["pb"] - va    # keeps "total profit" honest
    sb["trade_net"] = int(sb.get("trade_net", 0)) + oa["pb"] + va - ob["pb"] - vb
    return True, {"a": a, "b": b}

def _trade_parse_offer(user, data):
    """Validate an offer against what the player actually owns right now."""
    fish_in = data.get("fish") if isinstance(data, dict) else None
    if fish_in is None: fish_in = {}
    if not isinstance(fish_in, dict) or len(fish_in) > TRADE_MAX_FISH_KINDS: raise ValueError("Bad fish list")
    st = _fish_slot(user); inv = st.get("inv", {}); fish = {}
    for k, q in fish_in.items():
        if k not in FISH_BY_ID or isinstance(q, bool) or not isinstance(q, int) or q < 0: raise ValueError("Bad fish list")
        if q == 0: continue
        if q > int(inv.get(k, 0)): raise ValueError(f"You only have {int(inv.get(k, 0))}x {FISH_BY_ID[k]['name']}")
        fish[k] = q
    pb = data.get("pb", 0) if isinstance(data, dict) else 0
    if isinstance(pb, bool) or not isinstance(pb, int) or pb < 0 or pb > TRADE_MAX_PB: raise ValueError(f"PlaceBux must be a whole number from 0 to {TRADE_MAX_PB}")
    if pb > 0 and not is_admin(user) and pb > get_pb(user): raise ValueError("You do not have that much PlaceBux")
    return fish, pb

async def _trade_json_body(request):
    try: data = await request.json()
    except Exception: return None
    return data if isinstance(data, dict) else None

async def trade_state_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    tr = _trade_mine(user)
    return web.json_response({"ok": True, "trade": _trade_view(tr, user) if tr else None})

async def trade_invite_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "trade_invite", 10, 60): return web.json_response({"error": "Slow down"}, status=429)
    data = await _trade_json_body(request)
    if data is None: return web.json_response({"error": "Bad JSON"}, status=400)
    name = str(data.get("to") or "").strip()[:32]
    target = next((u for u in accounts if u.lower() == name.lower()), None)
    if not target: return web.json_response({"error": "No player with that name"}, status=404)
    if target.lower() == user.lower(): return web.json_response({"error": "You cannot trade with yourself"}, status=400)
    if is_banned(target): return web.json_response({"error": "That player cannot trade right now"}, status=400)
    if _trade_mine(user): return web.json_response({"error": "Finish or cancel your current trade first"}, status=400)
    if _trade_mine(target): return web.json_response({"error": f"{target} is already in a trade"}, status=400)
    me = next((u for u in accounts if u.lower() == user.lower()), user)
    tid = secrets.token_hex(6)
    tr = {"id": tid, "a": me, "b": target, "status": "pending", "created": time.time(), "updated": time.time(), "note": "",
          "offers": {me: {"fish": {}, "pb": 0}, target: {"fish": {}, "pb": 0}}, "confirmed": {me: False, target: False}}
    trades[tid] = tr; user_trade[me.lower()] = tid; user_trade[target.lower()] = tid
    await _trade_notify(tr, "trade_invite")
    return web.json_response({"ok": True, "trade": _trade_view(tr, me)})

async def trade_respond_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    data = await _trade_json_body(request)
    if data is None: return web.json_response({"error": "Bad JSON"}, status=400)
    tr = _trade_mine(user)
    if not tr or tr["status"] != "pending" or tr["b"].lower() != user.lower():
        return web.json_response({"error": "No trade request to answer"}, status=400)
    if data.get("accept"):
        tr["status"] = "open"; tr["updated"] = time.time()
        await _trade_notify(tr)
        return web.json_response({"ok": True, "trade": _trade_view(tr, user)})
    _trade_drop(tr)
    try: await notify_social(tr["a"], {"type": "trade_closed", "reason": f"{tr['b']} declined your trade request"})
    except Exception: pass
    return web.json_response({"ok": True, "trade": None})

async def trade_offer_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "trade_edit", 120, 60): return web.json_response({"error": "Slow down"}, status=429)
    data = await _trade_json_body(request)
    if data is None: return web.json_response({"error": "Bad JSON"}, status=400)
    tr = _trade_mine(user)
    if not tr or tr["status"] != "open": return web.json_response({"error": "No open trade"}, status=400)
    me = _trade_name(tr, user)
    try: fish, pb = _trade_parse_offer(user, data)
    except ValueError as e: return web.json_response({"error": str(e), "trade": _trade_view(tr, user)}, status=400)
    tr["offers"][me] = {"fish": fish, "pb": pb}
    tr["confirmed"] = {tr["a"]: False, tr["b"]: False}     # any change cancels both confirmations
    tr["note"] = ""; tr["updated"] = time.time()
    await _trade_notify(tr)
    return web.json_response({"ok": True, "trade": _trade_view(tr, user)})

async def trade_confirm_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "trade_edit", 120, 60): return web.json_response({"error": "Slow down"}, status=429)
    data = await _trade_json_body(request)
    if data is None: return web.json_response({"error": "Bad JSON"}, status=400)
    tr = _trade_mine(user)
    if not tr or tr["status"] != "open": return web.json_response({"error": "No open trade"}, status=400)
    me = _trade_name(tr, user)
    tr["confirmed"][me] = bool(data.get("confirm", True)); tr["updated"] = time.time(); tr["note"] = ""
    if all(tr["confirmed"].values()):
        if not check_rate_limit(tr["a"], "trade_done", 30, 3600) or not check_rate_limit(tr["b"], "trade_done", 30, 3600):
            tr["confirmed"] = {tr["a"]: False, tr["b"]: False}; tr["note"] = "Too many trades this hour - wait a bit"
        else:
            ok, res = _trade_execute(tr)           # everything inside happens with no await
            if ok:
                _trade_drop(tr)
                await save_fishing(); await save_place_bucks()
                await push_pb_update(tr["a"]); await push_pb_update(tr["b"])
                done = {n: {"done": True} for n in (tr["a"], tr["b"])}
                await _trade_notify(tr, "trade_done", done)
                return web.json_response({"ok": True, "done": True, "trade": _trade_view(tr, user)})
            tr["confirmed"] = {tr["a"]: False, tr["b"]: False}; tr["note"] = str(res)
    await _trade_notify(tr)
    return web.json_response({"ok": True, "trade": _trade_view(tr, user)})

async def trade_cancel_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    tr = _trade_mine(user)
    if not tr: return web.json_response({"ok": True, "trade": None})
    other = tr["b"] if tr["a"].lower() == user.lower() else tr["a"]
    _trade_drop(tr)
    try: await notify_social(other, {"type": "trade_closed", "reason": f"{_trade_name(tr, user)} cancelled the trade"})
    except Exception: pass
    return web.json_response({"ok": True, "trade": None})

async def fishing_rod_buy_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "fish_rod_buy", 20, 60):
        return web.json_response({"error": "Slow down"}, status=429)
    try: data = await request.json()
    except Exception: return web.json_response({"error": "Bad JSON"}, status=400)
    rod = FISH_ROD_BY_ID.get(str((data or {}).get("rod_id") if isinstance(data, dict) else "").strip())
    if not rod: return web.json_response({"error": "Unknown rod"}, status=400)
    st = _fish_slot(user); _fish_ledger(st)
    cur = _fish_rod(st); stash = st.setdefault("rods", {})
    if cur["type"] == rod["id"] and int(cur.get("uses", 0)) > 0:
        return web.json_response({"ok": True, "equipped": True, "state": _fish_state(user), "balance": get_pb(user)})
    if int(stash.get(rod["id"], 0)) > 0:       # a rod you already own: switch to it for free, keeping its wear
        if int(cur.get("uses", 0)) > 0: stash[cur["type"]] = int(cur["uses"])
        st["rod"] = {"type": rod["id"], "uses": int(stash.pop(rod["id"]))}
        await save_fishing()
        return web.json_response({"ok": True, "equipped": True, "state": _fish_state(user), "balance": get_pb(user)})
    if not spend_pb(user, rod["price"]):
        return web.json_response({"error": f"A {rod['name']} costs {rod['price']} PlaceBux", "state": _fish_state(user)}, status=400)
    st["spent"] += rod["price"]   # rods count as fishing costs in the profit numbers
    if int(cur.get("uses", 0)) > 0: stash[cur["type"]] = int(cur["uses"])    # keep the rod you were using
    st["rod"] = {"type": rod["id"], "uses": rod["durability"]}
    await save_fishing(); await save_place_bucks(); await push_pb_update(user)
    return web.json_response({"ok": True, "state": _fish_state(user), "balance": get_pb(user)})

# ---- Casino fishing minigame: stop the moving marker on a rarity zone ------------------------------------
# The marker sweeps a bar whose zones (Common ... Mythic) are sized by rarity; the player stops it and gets a random fish
# of the zone it landed on. The marker position is a pure function of elapsed time (mg_position), which the page mirrors,
# so the server can work out the zone itself from the reported time instead of trusting a claimed result.
MG_COST = 30
MG_DAILY_PLAYS = 100
MG_PREMIUM_DAILY = 3            # legendary/mythic results per player per day; extra ones come out as epic
MG_SEG_MS = 1100                # the marker alternates "speedy" / "very speedy" every segment
MG_SPEEDS = (1.4, 2.8)          # bar lengths per second
MG_ZONES = [("common", 0.54), ("uncommon", 0.25), ("rare", 0.12), ("epic", 0.06), ("legendary", 0.025), ("mythic", 0.005)]
mg_attempts = {}
mg_premium_day = {}

def mg_position(t_ms, first):
    seg = MG_SEG_MS / 1000.0
    k = int(t_ms // MG_SEG_MS)
    rem = (t_ms - k * MG_SEG_MS) / 1000.0
    dist = (k // 2) * seg * (MG_SPEEDS[0] + MG_SPEEDS[1])
    if k % 2 == 1: dist += seg * MG_SPEEDS[first % 2]
    dist += rem * MG_SPEEDS[(first + k) % 2]
    u = dist % 2.0
    return u if u <= 1.0 else 2.0 - u

def mg_zone(pos):
    acc = 0.0
    for name, w in MG_ZONES:
        acc += w
        if pos < acc: return name
    return MG_ZONES[-1][0]

async def mg_fish_start_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    ulow = user.lower()
    if not check_rate_limit(user, "mg_fish_start", 12, 60):
        return web.json_response({"error": "Slow down"}, status=429)
    cur = mg_attempts.get(ulow)
    if cur and not cur["done"] and time.time() - cur["start_ts"] < 60:
        return web.json_response({"error": "Finish your current cast first"}, status=400)
    if _fish_rod_info(_fish_slot(user))["broken"]:
        return web.json_response({"error": "Your rod is broken - buy a new one on the Fishing screen"}, status=400)
    if not spend_pb(user, MG_COST):
        return web.json_response({"error": f"Casting costs {MG_COST} PlaceBux"}, status=400)
    if not check_rate_limit(user, "mg_fish_day", MG_DAILY_PLAYS, 86400):
        credit_pb(user, MG_COST)
        return web.json_response({"error": f"Daily limit reached ({MG_DAILY_PLAYS} casts per day)"}, status=429)
    first = secrets.randbelow(2)
    _st = _fish_slot(user); _fish_ledger(_st); _st["spent"] += MG_COST
    mg_attempts[ulow] = {"start_ts": time.time(), "first": first, "done": False}
    await save_place_bucks(); await push_pb_update(user)
    return web.json_response({"ok": True, "first": first, "seg_ms": MG_SEG_MS, "speeds": list(MG_SPEEDS),
                              "zones": [[n, w] for n, w in MG_ZONES], "cost": MG_COST, "balance": get_pb(user)})

async def mg_fish_stop_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    ulow = user.lower()
    try: data = await request.json()
    except Exception: return web.json_response({"error": "Body must be JSON"}, status=400)
    a = mg_attempts.get(ulow)
    if not a or a["done"]:
        return web.json_response({"error": "No cast in progress"}, status=400)
    a["done"] = True            # before any await, so repeated stop requests cannot be paid twice
    mg_attempts.pop(ulow, None)
    try: elapsed = int(data.get("elapsed_ms")) if isinstance(data, dict) else -1
    except Exception: elapsed = -1
    srv_ms = (time.time() - a["start_ts"]) * 1000.0
    if elapsed < 0 or elapsed > srv_ms + 100 or elapsed < srv_ms - 4000 or srv_ms > 90000:
        _st = _fish_slot(user); _fish_ledger(_st); _st["spent"] -= MG_COST
        credit_pb(user, MG_COST)
        await save_place_bucks(); await push_pb_update(user)
        return web.json_response({"error": "Timing check failed - your cast was refunded"}, status=400)
    if _fish_rod_info(_fish_slot(user))["broken"]:
        _st = _fish_slot(user); _fish_ledger(_st); _st["spent"] -= MG_COST
        credit_pb(user, MG_COST)
        await save_place_bucks(); await push_pb_update(user)
        return web.json_response({"error": "Your rod snapped before you could reel in - cast refunded"}, status=400)
    pos = mg_position(elapsed, a["first"])
    zone = mg_zone(pos); rarity = zone; downgraded = False
    if rarity in ("legendary", "mythic"):
        day = int(time.time() // 86400)
        rec = mg_premium_day.get(ulow)
        if not rec or rec[0] != day: rec = [day, 0]
        if rec[1] >= MG_PREMIUM_DAILY: rarity = "epic"; downgraded = True
        else: rec[1] += 1
        mg_premium_day[ulow] = rec
    st = _fish_slot(user)
    item = _fish_pick(_fish_map(st)["id"], rarity)
    inv = st.setdefault("inv", {}); seen = st.setdefault("seen", {})
    inv[item["id"]] = int(inv.get(item["id"], 0)) + 1
    first_time = item["id"] not in seen
    seen[item["id"]] = int(seen.get(item["id"], 0)) + 1
    _fish_ledger(st); st["basis"][item["id"]] = float(st["basis"].get(item["id"], 0)) + MG_COST
    snapped = _fish_rod_use(st)
    await save_fishing()
    try:
        await unlock_achievement(user, "fish_first")
        await unlock_achievement(user, "casino_first")
        if item["rarity"] in ("legendary", "mythic"): await unlock_achievement(user, "fish_legendary")
        if len(seen) >= 40: await unlock_achievement(user, "fish_collector")
    except Exception: pass
    return web.json_response({"ok": True, "item": item, "new": first_time, "zone": zone, "rarity": rarity, "downgraded": downgraded,
                              "position": round(pos, 4), "balance": get_pb(user), "rod_snapped": snapped, "state": _fish_state(user)})

def _fish_sold(st):
    """Fish the player sold and has not bought back (what the buy-back button can return). Players from before this existed
    start with caught minus what is still in the bucket."""
    if st.get("sold_v") != 1:
        inv, seen = st.get("inv", {}), st.get("seen", {})
        st["sold"] = {k: int(n) - int(inv.get(k, 0)) for k, n in seen.items() if k in FISH_BY_ID and int(n) - int(inv.get(k, 0)) > 0}
        st["sold_v"] = 1
    return st.setdefault("sold", {})

# ---- Fish market: players list fish from their bucket at their own price; anyone can buy. Packs are not sold here. ----
fish_market = {}                      # listing id -> {id, seller, fish, qty, price (each), basis (total), created}
async def save_fish_market(): await db_save("store", "fish_market", fish_market)
save_fish_market = _batched(save_fish_market)
MARKET_FEE = 0.05                     # the seller receives 95% (the rest leaves the game, like a sales tax)
MARKET_MAX_LISTINGS = 20              # active listings per player
MARKET_TTL = 14 * 24 * 3600           # unsold fish are returned to the seller after 14 days
MARKET_MAX_QTY = 999
def _market_price_cap(fish_id): return max(50, 10 * FISH_BY_ID[fish_id]["value"])   # per fish; stops it being used to move big PlaceBux between accounts

def _market_return(l):
    """Give the fish of a listing back to its seller's bucket (cancel / expiry)."""
    st = _fish_slot(l["seller"]); _fish_ledger(st)
    k, q = l["fish"], int(l["qty"])
    st.setdefault("inv", {}); st["inv"][k] = int(st["inv"].get(k, 0)) + q
    st["basis"][k] = float(st["basis"].get(k, 0)) + float(l.get("basis", 0))

def _market_expire():
    now = time.time(); changed = False
    for lid in [i for i, l in fish_market.items() if now - l.get("created", now) > MARKET_TTL]:
        l = fish_market.pop(lid); _market_return(l); changed = True
        try: asyncio.ensure_future(notify_social(l["seller"], {"type": "market_expired", "fish": FISH_BY_ID[l["fish"]]["name"], "qty": l["qty"]}))
        except Exception: pass
    return changed

def _market_view(l, me=None):
    it = FISH_BY_ID[l["fish"]]
    return {"id": l["id"], "fish": l["fish"], "name": it["name"], "rarity": it["rarity"], "value": it["value"], "map": it.get("map"),
            "qty": int(l["qty"]), "price": int(l["price"]), "seller": l["seller"], "mine": bool(me) and l["seller"].lower() == me.lower(),
            "age": int(time.time() - l.get("created", time.time()))}

async def market_list_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "market_list", 60, 60): return web.json_response({"error": "Slow down"}, status=429)
    if _market_expire(): await save_fishing.real(); await save_fish_market.real()
    q = (request.query.get("q") or "").strip().lower()[:30]
    rarity = (request.query.get("rarity") or "").strip().lower()
    sort = request.query.get("sort") or "price"
    mine = request.query.get("mine") == "1"
    out = []
    for l in fish_market.values():
        ismine = l["seller"].lower() == user.lower()
        if mine != ismine: continue
        it = FISH_BY_ID.get(l["fish"])
        if not it: continue
        if q and q not in it["name"].lower(): continue
        if rarity and it["rarity"] != rarity: continue
        out.append(l)
    if sort == "newest": out.sort(key=lambda l: -l.get("created", 0))
    elif sort == "value": out.sort(key=lambda l: (-FISH_BY_ID[l["fish"]]["value"], l["price"]))
    else: out.sort(key=lambda l: (l["price"], -l.get("created", 0)))
    total = len(out)
    my_count = sum(1 for l in fish_market.values() if l["seller"].lower() == user.lower())
    return web.json_response({"ok": True, "listings": [_market_view(l, user) for l in out[:100]], "total": total,
                              "my_count": my_count, "max_listings": MARKET_MAX_LISTINGS, "fee": MARKET_FEE, "ttl_days": MARKET_TTL // 86400, "balance": get_pb(user)})

async def market_create_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "market_create", 20, 60): return web.json_response({"error": "Slow down"}, status=429)
    data = await _trade_json_body(request)
    if data is None: return web.json_response({"error": "Bad JSON"}, status=400)
    fid = str(data.get("fish_id") or ""); qty = data.get("qty"); price = data.get("price")
    if fid not in FISH_BY_ID: return web.json_response({"error": "Unknown fish"}, status=400)
    if isinstance(qty, bool) or not isinstance(qty, int) or qty < 1 or qty > MARKET_MAX_QTY: return web.json_response({"error": f"Quantity must be 1 to {MARKET_MAX_QTY}"}, status=400)
    cap = _market_price_cap(fid)
    if isinstance(price, bool) or not isinstance(price, int) or price < 1 or price > cap:
        return web.json_response({"error": f"Price per fish must be 1 to {cap} PlaceBux"}, status=400)
    _market_expire()
    if sum(1 for l in fish_market.values() if l["seller"].lower() == user.lower()) >= MARKET_MAX_LISTINGS:
        return web.json_response({"error": f"You can only have {MARKET_MAX_LISTINGS} listings at a time"}, status=400)
    st = _fish_slot(user); _fish_ledger(st)
    have = int(st.get("inv", {}).get(fid, 0))
    if have < qty: return web.json_response({"error": f"You only have {have}x {FISH_BY_ID[fid]['name']}"}, status=400)
    basis = float(st["basis"].get(fid, 0)); taken = basis * qty / have if have else 0.0     # the cost of these fish goes into the listing with them
    st["basis"][fid] = basis - taken
    st["inv"][fid] = have - qty
    if st["inv"][fid] <= 0: st["inv"].pop(fid, None); st["basis"].pop(fid, None)
    lid = secrets.token_hex(5)
    fish_market[lid] = {"id": lid, "seller": user, "fish": fid, "qty": qty, "price": price, "basis": taken, "created": time.time()}
    await save_fishing.real(); await save_fish_market.real()
    return web.json_response({"ok": True, "state": _fish_state(user)})

async def market_cancel_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "market_cancel", 30, 60): return web.json_response({"error": "Slow down"}, status=429)
    data = await _trade_json_body(request)
    if data is None: return web.json_response({"error": "Bad JSON"}, status=400)
    l = fish_market.get(str(data.get("listing_id") or ""))
    if not l or l["seller"].lower() != user.lower(): return web.json_response({"error": "Listing not found"}, status=404)
    fish_market.pop(l["id"], None); _market_return(l)
    await save_fishing.real(); await save_fish_market.real()
    return web.json_response({"ok": True, "state": _fish_state(user)})

async def market_buy_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "market_buy", 30, 60) or not check_rate_limit(user, "market_buy_hour", 60, 3600):
        return web.json_response({"error": "Slow down - too many purchases"}, status=429)
    data = await _trade_json_body(request)
    if data is None: return web.json_response({"error": "Bad JSON"}, status=400)
    _market_expire()
    l = fish_market.get(str(data.get("listing_id") or ""))
    qty = data.get("qty", 1)
    if not l: return web.json_response({"error": "That listing is gone"}, status=404)
    if l["seller"].lower() == user.lower(): return web.json_response({"error": "You cannot buy your own listing"}, status=400)
    if isinstance(qty, bool) or not isinstance(qty, int) or qty < 1: return web.json_response({"error": "Bad quantity"}, status=400)
    if qty > int(l["qty"]): return web.json_response({"error": f"Only {l['qty']} left"}, status=400)
    total = int(l["price"]) * qty
    if not spend_pb(user, total): return web.json_response({"error": f"That costs {total} PlaceBux"}, status=400)
    # ---- everything below runs without awaiting, so nobody else can touch the listing half-way ----
    fid = l["fish"]; value = FISH_BY_ID[fid]["value"] * qty
    per_basis = float(l.get("basis", 0)) / max(1, int(l["qty"]))
    receive = int(total * (1 - MARKET_FEE))
    seller = l["seller"]
    ss, bs = _fish_slot(seller), _fish_slot(user)
    _fish_ledger(ss); _fish_ledger(bs)
    bs.setdefault("inv", {}); bs["inv"][fid] = int(bs["inv"].get(fid, 0)) + qty
    bs["basis"][fid] = float(bs["basis"].get(fid, 0)) + value            # booked at its value, like a trade: neutral for bucket profit
    bs.setdefault("got", {}); bs["got"][fid] = int(bs["got"].get(fid, 0)) + qty   # counts towards the collection
    bs["trade_net"] = int(bs.get("trade_net", 0)) + value - total         # what it was worth minus what was paid: keeps total profit honest
    ss["trade_net"] = int(ss.get("trade_net", 0)) + receive - value
    credit_pb(seller, receive)
    l["qty"] = int(l["qty"]) - qty; l["basis"] = per_basis * l["qty"]
    sold_out = l["qty"] <= 0
    if sold_out: fish_market.pop(l["id"], None)
    await save_fishing.real(); await save_fish_market.real(); await save_place_bucks(); await push_pb_update(user)
    try:
        await push_pb_update(seller)
        await notify_social(seller, {"type": "market_sold", "fish": FISH_BY_ID[fid]["name"], "qty": qty, "total": receive, "buyer": user})
    except Exception: pass
    return web.json_response({"ok": True, "bought": qty, "paid": total, "state": _fish_state(user)})

async def fishing_buyback_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "fish_buyback", 30, 60):
        return web.json_response({"error": "Slow down"}, status=429)
    try: data = await request.json()
    except Exception: return web.json_response({"error": "Bad JSON"}, status=400)
    if not isinstance(data, dict): return web.json_response({"error": "Bad payload"}, status=400)
    item = FISH_BY_ID.get(str(data.get("item_id") or "").strip())
    if not item: return web.json_response({"error": "Unknown item"}, status=400)
    st = _fish_slot(user); _fish_ledger(st)
    sold = _fish_sold(st); can = int(sold.get(item["id"], 0))
    if can <= 0: return web.json_response({"error": "You have not sold any " + item["name"]}, status=400)
    qty_raw = data.get("qty", 1)
    if qty_raw == "all": qty = can
    else:
        try: qty = int(qty_raw)
        except Exception: return web.json_response({"error": "Bad quantity"}, status=400)
    if qty < 1 or qty > can: return web.json_response({"error": "Bad quantity"}, status=400)
    cost = item["value"] * qty                       # buying back costs exactly what selling paid, so it can never be farmed
    if not spend_pb(user, cost):
        return web.json_response({"error": f"Buying back {qty} {item['name']} costs {cost} PlaceBux", "state": _fish_state(user)}, status=400)
    inv = st.setdefault("inv", {})
    inv[item["id"]] = int(inv.get(item["id"], 0)) + qty
    st["basis"][item["id"]] = float(st["basis"].get(item["id"], 0)) + cost    # back in the bucket at its value: no profit, no loss
    sold[item["id"]] = can - qty
    if sold[item["id"]] <= 0: sold.pop(item["id"], None)
    await save_fishing(); await save_place_bucks(); await push_pb_update(user)
    return web.json_response({"ok": True, "bought": qty, "paid": cost, "state": _fish_state(user)})

async def fishing_sell_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "fish_sell", 30, 60):
        return web.json_response({"error": "Slow down"}, status=429)
    try: data = await request.json()
    except Exception: return web.json_response({"error": "Bad JSON"}, status=400)
    if not isinstance(data, dict): return web.json_response({"error": "Bad payload"}, status=400)
    item_id = str(data.get("item_id") or "").strip()
    item = FISH_BY_ID.get(item_id)
    if not item: return web.json_response({"error": "Unknown item"}, status=400)
    st = _fish_slot(user)
    inv = st.setdefault("inv", {})
    _fish_ledger(st)
    have = int(inv.get(item_id, 0))
    if have <= 0: return web.json_response({"error": "You don't have that item"}, status=400)
    qty_raw = data.get("qty", 1)
    if qty_raw == "all": qty = have
    else:
        try: qty = int(qty_raw)
        except Exception: return web.json_response({"error": "Bad quantity"}, status=400)
    if qty < 1 or qty > have: return web.json_response({"error": "Bad quantity"}, status=400)
    _sold = _fish_sold(st); _sold[item_id] = int(_sold.get(item_id, 0)) + qty
    b = float(st["basis"].get(item_id, 0))
    st["basis"][item_id] = b - b * qty / have
    inv[item_id] = have - qty
    if inv[item_id] <= 0: inv.pop(item_id, None); st["basis"].pop(item_id, None)
    earned = item["value"] * qty
    _fish_ledger(st); st["earned"] += earned
    credit_pb(user, earned)
    await save_fishing()
    await save_place_bucks()
    await push_pb_update(user)
    return web.json_response({"ok": True, "sold": qty, "earned": earned, "state": _fish_state(user)})

# ---- Cosmetic packs: one-time purchases; one cosmetic can be equipped at a time and shows on the profile picture ----------
PACKS = [
    {"id": "indie", "name": "The Indie Pack", "price": 5000,
     "blurb": "Characters from Deltarune, Undertale, Celeste, Cuphead, The Binding of Isaac, ULTRAKILL and Among Us.",
     "items": [("kris", "Kris"), ("ralsei", "Ralsei"), ("sans", "Sans"), ("flowey", "Flowey"), ("madeline", "Madeline"), ("badeline", "Badeline"),
               ("cuphead", "Cuphead"), ("mugman", "Mugman"), ("isaac", "Isaac"), ("v1", "V1"),
               ("crewmate_red", "Red Crewmate"), ("crewmate_cyan", "Cyan Crewmate"), ("impostor", "Impostor")]},
    {"id": "minecraft", "name": "The Minecraft Pack", "price": 2000,
     "blurb": "Diamond and netherite swords, axes and maces, an enchanted golden apple, a totem of undying, elytra, bedrock and a grass block.",
     "items": [("diamond_sword", "Diamond Sword"), ("netherite_sword", "Netherite Sword"), ("diamond_axe", "Diamond Axe"), ("netherite_axe", "Netherite Axe"),
               ("diamond_mace", "Diamond Mace"), ("netherite_mace", "Netherite Mace"), ("enchanted_golden_apple", "Enchanted Golden Apple"),
               ("totem_of_undying", "Totem of Undying"), ("elytra", "Elytra"), ("bedrock", "Bedrock"), ("grass_block", "Grass Block")]},
    {"id": "meme", "name": "The Meme Pack", "price": 2500,
     "blurb": "Trollface, Pepe the Frog, Hide the Pain Harold and Poker Face.",
     "items": [("trollface", "Trollface"), ("pepe", "Pepe the Frog"), ("harold", "Hide the Pain Harold"), ("poker_face", "Poker Face")]},
]
GMOD_PACK_ENDS = datetime(2026, 12, 24, 5, 0, 0, tzinfo=timezone.utc).timestamp()   # midnight US Eastern going into 24 Dec 2026
PACKS.append({"id": "gmod", "name": "The Garry's Mod Pack", "price": 2000, "expires": GMOD_PACK_ENDS,
     "blurb": "Limited time until 24 December! Garry's Mod and Half-Life 2: the G-Man, Gordon Freeman, Alyx, a headcrab, the crowbar, the physics, gravity and tool guns, and more. Bought items are yours to keep after it ends.",
     "items": [("gman", "G-Man"), ("gordon_freeman", "Gordon Freeman"), ("alyx", "Alyx Vance"), ("combine_soldier", "Combine Soldier"), ("headcrab", "Headcrab"), ("antlion", "Antlion"),
               ("gnome_chompski", "Gnome Chompski"), ("lambda", "Lambda"), ("crowbar", "Crowbar"), ("gravity_gun", "Gravity Gun"), ("physgun", "Physics Gun"), ("toolgun", "Tool Gun")]})
# Limited-time pack: can only be bought until midnight US Eastern at the start of 1 Nov 2026 (04:00 UTC); whoever bought it keeps the items.
HALLOWEEN_PACK_ENDS = datetime(2026, 11, 1, 4, 0, 0, tzinfo=timezone.utc).timestamp()
PACKS.append({"id": "halloween", "name": "The Halloween Pack", "price": 500, "expires": HALLOWEEN_PACK_ENDS,
     "blurb": "Limited time! Only on sale until Halloween ends. After that it is gone for good, but everyone who bought it keeps all the items.",
     "items": [("hw_jack_o_lantern", "Jack-o'-lantern"), ("hw_ghost", "Ghost"), ("hw_bat", "Bat"), ("hw_spider", "Spider"), ("hw_spider_web", "Spider Web"), ("hw_skull", "Skull"),
               ("hw_vampire", "Vampire"), ("hw_zombie", "Zombie"), ("hw_witch", "Witch"), ("hw_candy", "Candy"), ("hw_black_cat", "Black Cat"), ("hw_tombstone", "Tombstone")]})
PACKS.append({"id": "cat", "name": "The Cat Pack", "price": 500,
     "blurb": "Cats! Famous internet cats (Nyan Cat, Grumpy Cat, Maxwell, Keyboard Cat, Smudge, Banana Cat, Garfield), cat faces, and drawn cats: orange, black, gray, white, Siamese and calico, plus yarn, a fish and a paw print.",
     "items": [("cat_nyan", "Nyan Cat"), ("cat_grumpy", "Grumpy Cat"), ("cat_maxwell", "Maxwell"), ("cat_keyboard", "Keyboard Cat"), ("cat_smudge", "Smudge"), ("cat_banana", "Banana Cat"), ("cat_garfield", "Garfield"),
               ("cat_face", "Cat"), ("cat_grin", "Grinning Cat"), ("cat_joy", "Laughing Cat"), ("cat_heart_eyes", "Heart-Eyes Cat"), ("cat_smirk", "Smirking Cat"), ("cat_kiss", "Kissing Cat"), ("cat_scream", "Shocked Cat"), ("cat_cry", "Crying Cat"), ("cat_pout", "Grumpy Face Cat"), ("cat_tabby", "Tabby Cat"),
               ("cat_orange", "Orange Tabby"), ("cat_black", "Black Cat"), ("cat_gray", "Gray Cat"), ("cat_white", "White Cat"), ("cat_siamese", "Siamese"), ("cat_calico", "Calico"),
               ("cat_yarn", "Ball of Yarn"), ("cat_fish", "Fish"), ("cat_paw", "Paw Print")]})
PACK_BY_ID = {p["id"]: p for p in PACKS}
COSMETIC_PACK = {i: p["id"] for p in PACKS for i, _n in p["items"]}
cosmetics_data = {}
async def save_cosmetics(): await db_save("store", "cosmetics", cosmetics_data)

def _cos_slot(user):
    c = cosmetics_data.setdefault(user.lower(), {"packs": [], "equipped": ""})
    c.setdefault("packs", []); c.setdefault("equipped", "")
    return c

def equipped_cosmetic(user):
    c = cosmetics_data.get((user or "").lower()) or {}
    e = c.get("equipped") or ""
    return e if e in COSMETIC_PACK and COSMETIC_PACK[e] in (c.get("packs") or []) else ""

def _pack_expired(p): return bool(p.get("expires")) and time.time() >= p["expires"]

def _packs_state(user):
    c = _cos_slot(user)
    out = []
    for p in PACKS:
        owned = p["id"] in c["packs"]
        expired = _pack_expired(p)
        if expired and not owned: continue          # an ended limited pack disappears for people who never bought it
        e = {"id": p["id"], "name": p["name"], "price": p["price"], "blurb": p["blurb"], "owned": owned,
             "items": [{"id": i, "name": n} for i, n in p["items"]]}
        if p.get("expires"): e["expires_in"] = max(0, int(p["expires"] - time.time())); e["expired"] = expired
        out.append(e)
    return {"packs": out, "equipped": equipped_cosmetic(user), "balance": get_pb(user)}

async def packs_state_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    return web.json_response({"ok": True, **_packs_state(user)})

async def packs_buy_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "pack_buy", 10, 60): return web.json_response({"error": "Slow down"}, status=429)
    try: data = await request.json()
    except Exception: return web.json_response({"error": "Bad JSON"}, status=400)
    pack = PACK_BY_ID.get(str((data or {}).get("pack_id") if isinstance(data, dict) else "").strip())
    if not pack: return web.json_response({"error": "Unknown pack"}, status=400)
    c = _cos_slot(user)
    if pack["id"] in c["packs"]: return web.json_response({"error": "You already own this pack", **_packs_state(user)}, status=400)
    if _pack_expired(pack): return web.json_response({"error": f"{pack['name']} has ended and can no longer be bought", **_packs_state(user)}, status=400)
    if not spend_pb(user, pack["price"]):
        return web.json_response({"error": f"{pack['name']} costs {pack['price']} PlaceBux", **_packs_state(user)}, status=400)
    c["packs"].append(pack["id"])
    await save_cosmetics(); await save_place_bucks(); await push_pb_update(user)
    return web.json_response({"ok": True, **_packs_state(user)})

async def packs_equip_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "pack_equip", 30, 60): return web.json_response({"error": "Slow down"}, status=429)
    try: data = await request.json()
    except Exception: return web.json_response({"error": "Bad JSON"}, status=400)
    item = str((data or {}).get("item_id") if isinstance(data, dict) else "").strip()
    c = _cos_slot(user)
    if item:
        if item not in COSMETIC_PACK: return web.json_response({"error": "Unknown cosmetic"}, status=400)
        if COSMETIC_PACK[item] not in c["packs"]: return web.json_response({"error": "Buy that pack first"}, status=403)
    c["equipped"] = item                       # only one cosmetic at a time: this replaces whatever was equipped
    await save_cosmetics()
    return web.json_response({"ok": True, **_packs_state(user)})

async def cosmetics_equipped_handler(request):
    """Everyone's equipped cosmetic (only players who have one), so the page can draw the badge next to avatars."""
    out = {}
    for u in cosmetics_data:
        e = equipped_cosmetic(u)
        if e: out[u] = e
    body = json.dumps({"equipped": out}, sort_keys=True)
    etag = '"' + hashlib.md5(body.encode()).hexdigest()[:16] + '"'
    if request.headers.get("If-None-Match") == etag:
        return web.Response(status=304, headers={"ETag": etag, "Cache-Control": "no-cache"})     # nothing changed: headers only
    return web.Response(text=body, content_type="application/json", headers={"ETag": etag, "Cache-Control": "no-cache"})

COSMETIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cosmetics")
async def cosmetic_image_handler(request):
    """Cosmetic artwork (cosmetics/<id>.png). Only known cosmetic ids are served; the browser keeps them for a day."""
    name = request.match_info.get("name", "")
    if not re.fullmatch(r"[a-z0-9_]{1,40}\.png", name) or name[:-4] not in COSMETIC_PACK: return web.Response(status=404)
    path = os.path.join(COSMETIC_DIR, name)
    if not os.path.isfile(path): return web.Response(status=404)
    return web.FileResponse(path, headers={"Cache-Control": "public, max-age=604800"})

async def player_search_handler(request):
    user = get_auth_user(request)
    if not user: return web.json_response({"error": "Not authenticated"}, status=401)
    if not check_rate_limit(user, "player_search", 40, 30): return web.json_response({"error": "Slow down"}, status=429)
    q = (request.query.get("q") or "").strip().lower()[:20]
    if not q: return web.json_response({"players": []})
    starts = sorted((u for u in accounts if u.lower().startswith(q)), key=str.lower)
    has = sorted((u for u in accounts if q in u.lower() and not u.lower().startswith(q)), key=str.lower)
    return web.json_response({"players": [{"name": n, "online": is_online(n), "level": get_user_level(n)} for n in (starts + has)[:10]]})

# ---------------------------------------------------------------------------------------------------------
# EZWORLD: one shared 3D voxel world. The server owns the blocks: every place/break is validated here (reach, range,
# height limit, speed of clicking, what is actually there) and movement is checked for speed hacks and flying.
# Only blocks that differ from the flat starting terrain are stored ("edits"), saved per 128x128 region.
# ---------------------------------------------------------------------------------------------------------
# ---------------------------------------------------------------------------------------------------------
# Message reactions for every chat. Lobby and EzWorld chat are live-only: each message gets an id that is remembered for a
# while. DM and group messages are stored, so their reactions are stored on the message itself (identified by sender + time).
# ---------------------------------------------------------------------------------------------------------
from collections import OrderedDict
REACT_EMOJIS = ["\U0001F44D", "\u2764\ufe0f", "\U0001F602", "\U0001F62E", "\U0001F622", "\U0001F525", "\U0001F389", "\U0001F440"]
_msg_react = OrderedDict()         # (scope, message id) -> {emoji: [users]}
_msg_counter = 0

def new_msg_id(scope):
    global _msg_counter
    _msg_counter += 1
    _msg_react[(scope, _msg_counter)] = {}
    while len(_msg_react) > 4000: _msg_react.popitem(last=False)
    return _msg_counter

def react_toggle(store, emoji, user):
    """Add or remove this user's reaction. Returns True (added), False (removed) or None (refused)."""
    users = store.setdefault(emoji, [])
    ul = user.lower()
    for u in users:
        if u.lower() == ul:
            users.remove(u)
            if not users: store.pop(emoji, None)
            return False
    if len(users) >= 60:
        return None
    users.append(user)
    return True

WORLD_MIN = -2000                 # blocks span x,z in [WORLD_MIN, WORLD_MAX): 2000 blocks out from the middle in every direction (4000 across).
WORLD_MAX = 2000                  # Do not go past 2047: positions travel as 16-bit numbers in sixteenths of a block.
WORLD_HMAX = 400                  # build height limit: y in [0, 400)
WORLD_GROUND_TOP = 40             # base terrain: bedrock at y=0, solid up to and including y=40
WORLD_MAX_PLAYERS = 40
WORLD_MAX_EDITS = 1000000         # stops the stored world growing without limit (about 75 MB of memory when full)
WORLD_REACH = 7.0                 # blocks (the client only lets you aim 6; the extra is lag tolerance)
WORLD_EDIT_GAP = 0.09             # seconds between two block changes from one player: you cannot hold the button down
WORLD_EYE = 1.62
WORLD_SPAWN = (0.5, 41.0, 0.5)
WORLD_SPAWN_RADIUS = 30           # new players appear at a random spot within this many blocks of the spawn point
WORLD_NEAR = 48.0                 # players closer than this are updated every tick (10 times a second)
WORLD_FAR = 160.0                 # farther than this nobody can see anybody (pictures and names are hidden past about 150 blocks), so nothing is sent
WORLD_MID_EVERY = 3               # between NEAR and FAR a player is updated every 3rd tick (about 3 times a second)
ROCKET_PRICE = 5000               # PlaceBux for one rocket launcher
ROCKETS_PER_LAUNCHER = 5          # each launcher is bought loaded with this many rockets
ROCKET_MAX_HELD = 50              # most rockets one player can carry
ROCKET_RANGE = 120.0              # blocks a rocket can fly
ROCKET_SPEED = 45.0               # blocks per second
ROCKET_RADIUS = 3.2               # blocks removed around the point of impact
ROCKET_COOLDOWN = 1.2             # seconds between two shots
DRONE_PRICE = 300                 # PlaceBux for an FPV drone (bought once and kept)
DRONE_MAX_SPEED = 55.0            # blocks per second a drone may move (it flies at about 45)
DRONE_BURST = 14.0                # distance a laggy connection may "catch up" at once
DRONE_MAX_Y = 430.0               # highest a drone may fly
DRONE_CRASH_SPEED = 3.0           # hitting something slower than this is only a bump
DRONE_CRASH_BLOCKS = 0            # a crash breaks at most this many blocks (0: a crash only ends the flight; set a number to let it break blocks again)
DRONE_COOLDOWN = 3.0              # seconds before the drone can be launched again
DRONE_NEAR = 96.0                 # drones are refreshed 10 times a second within this distance of the viewer
DRONE_HP = 100.0                  # a drone's health: hits drain it, at zero it breaks
DRONE_DMG_PER_SPEED = 4.0         # damage per block/second of impact speed above DRONE_CRASH_SPEED (a 25 b/s smash into a wall is 88)
DRONE_RAM_SPEED = 12.0            # a drone flown into a player at least this fast blows up (the player is sent back to spawn)
DRONE_RAM_RADIUS = 3.5            # players within this distance of the blast are caught in it
DRONE_PROTECT = 4.0               # seconds a player who has just respawned cannot be blown up again
DRONE_MAX_LEVEL = 100             # speed upgrades: as many as you can pay for, up to this
def _drone_mult(level):
    level = max(0, min(int(level), DRONE_MAX_LEVEL))
    return 1.0 + 0.1 * min(level, 20) + 0.03 * max(0, level - 20)     # +10% top speed per level up to 20, then +3%
DRONE_UPG_PRICE = 500
def _drone_upg_price(level): return DRONE_UPG_PRICE                       # every speed upgrade costs the same
DRONE_HIT_GAP = 0.5               # seconds before another impact can hurt again (one hit is reported by both the page and the server)

# Helicopters: five real ones at real size (1 block = 1 metre), bought once and kept.
# model: (name, price, top speed b/s, best climb b/s, body reach from the mast (nose or tail), main rotor radius, rotor height)
HELIS = {"r22": ("Robinson R22", 2500, 36.0, 8.0, 4.7, 3.84, 2.7), "b206": ("Bell 206 JetRanger", 6000, 44.0, 10.0, 6.6, 5.08, 2.9),
         "uh1": ("Bell UH-1H Huey", 12000, 46.0, 11.0, 8.6, 7.3, 4.4), "uh60": ("Sikorsky UH-60 Black Hawk", 25000, 56.0, 13.0, 10.0, 8.18, 5.1),
         "ch47": ("Boeing CH-47 Chinook", 40000, 50.0, 12.0, 8.4, 9.1, 5.7)}
HELI_IDS = list(HELIS)                # the index in this list is the model number in the binary frames
HELI_BURST = 18.0                     # distance a laggy connection may "catch up" at once
HELI_CRASH_SPEED = 4.0                # hitting something slower than this is only a bump
HELI_MAX_Y = 430.0
HELI_COOLDOWN = 4.0
HELI_CRASH_RADIUS = 3.0               # a crash blows away the blocks within this (plus a quarter of the rotor radius) of the wreck
HELI_NEAR = 112.0

# Fighter jets: five real ones, bought once and kept (a crash destroys them for good). model: (name, price, top speed b/s, stall speed b/s, length, wing span, height)
JETS = {"f16xl": ("General Dynamics F-16XL", 30000, 105.0, 30.0, 16.5, 10.4, 5.1), "f15": ("McDonnell Douglas F-15 Eagle", 45000, 100.0, 31.0, 19.43, 13.05, 5.63),
        "rafale": ("Dassault Rafale", 60000, 100.0, 29.0, 15.27, 10.8, 5.34), "typhoon": ("Eurofighter Typhoon", 75000, 108.0, 29.0, 15.96, 10.95, 5.28),
        "su30": ("Sukhoi Su-30SM2", 90000, 95.0, 27.0, 21.9, 14.7, 6.4)}
JET_IDS = list(JETS)
JET_BURST = 40.0                      # distance a laggy connection may "catch up" at once
JET_CRASH_SPEED = 8.0                 # touching something slower than this is only a bump
JET_MAX_Y = 430.0
JET_COOLDOWN = 4.0
JET_RUNWAY = 90                       # open ground needed in front of the nose to start
# Cars: seven real ones, bought once and kept until they are totalled. model: (name, price, top speed b/s, length, width, height)
CARS = {"yaris": ("Toyota GR Yaris", 6000, 28.0, 3.95, 1.70, 1.50), "civic": ("Honda Civic EG6", 10000, 34.0, 4.40, 1.80, 1.41), "f150": ("Ford F-150 Raptor", 20000, 31.0, 5.89, 2.03, 1.97),
        "c5": ("Chevrolet Corvette C5", 28000, 48.0, 4.56, 1.87, 1.21), "m3": ("BMW M3 Competition", 65000, 52.0, 4.80, 1.90, 1.43), "911": ("Porsche 911 Carrera S", 70000, 52.0, 4.45, 1.80, 1.30),
        "cls63": ("Mercedes-Benz CLS 63 AMG", 55000, 50.0, 4.99, 1.88, 1.42),
        "aventador": ("Lamborghini Aventador", 150000, 62.0, 4.84, 2.03, 1.14)}
CAR_IDS = list(CARS)
CAR_CRASH_MIN = 8.0               # an impact slower than this does no damage
CAR_DMG_PER_SPEED = 2.4           # damage per block/second above that (a 25 b/s wall is about 40, a 45 b/s wall about 90)
CAR_HIT_GAP = 0.4                 # seconds between two damaging impacts (the page and the server both report one)
CAR_BURST = 12.0
CAR_ENTER_RANGE = 5.5
CAR_HIJACK_MS = 1500              # holding F next to somebody else's car for this long takes it
CAR_HIJACK_MAX_SPEED = 6.0        # a car that is flying along cannot be hijacked
CAR_MAX = 1000
JET_CRASH_RADIUS = 4.0                # a crash blows away the blocks within this (plus a quarter of the wing span) of the wreck
ROCKET_PROTECT = 0.0              # rockets break blocks everywhere; set this to a number of blocks to protect that radius around the spawn centre again
WORLD_MAX_HSPEED = 10.0           # sprinting is 7 b/s; the margin covers lag spikes
WORLD_JUMP_BUDGET = 1.7           # how far up you may rise per jump (a jump is ~1.3 blocks)
WORLD_TPA_SECONDS = 60
WORLD_REGION = 32                 # blocks per saved region side: small pieces, so a busy builder only rewrites a small part of the database
WORLD_SAVE_DELAY = 20

world_edits = {}                  # (cx, cz) -> {key: colour}; key = y << 8 | lx << 4 | lz; colour 0 = air (a broken base block), 1..PALETTE_SIZE = placed colour
world_edit_count = 0
world_players = {}                # id -> player dict
world_by_name = {}                # lowercase name -> id
world_next_id = 1
world_loaded = False
world_dirty_regions = set()
world_tick_task = None
world_save_handle = None
world_tpa = {}                    # target(lower) -> {"from": name, "t": time}
world_tick_n = 0
world_inv = {}                    # player (lowercase) -> {"rockets": n}: what people bought in the EzWorld shop
_inv_dirty = False
_inv_handle = None
world_recent = []                 # last EzWorld chat lines (sender lower, text): only these can be quoted in a reply
_world_load_lock = None

def _w_chunk_key(x, z): return (x >> 4, z >> 4)

def world_in_bounds(x, z): return WORLD_MIN <= x < WORLD_MAX and WORLD_MIN <= z < WORLD_MAX

def world_get(x, y, z):
    """0 = air, otherwise the colour (placed) or a base marker (>200). Outside the world: solid below, air above."""
    if y < 0: return 201
    if y >= WORLD_HMAX: return 0
    if not world_in_bounds(x, z): return 0
    ch = world_edits.get((x >> 4, z >> 4))
    if ch is not None:
        v = ch.get((y << 8) | ((x & 15) << 4) | (z & 15))
        if v is not None: return v
    return 201 if y <= WORLD_GROUND_TOP else 0

def world_set(x, y, z, c):
    """Store a block (c = 0 for air). Returns False if this would exceed the world storage cap."""
    global world_edit_count
    ck = (x >> 4, z >> 4)
    ch = world_edits.setdefault(ck, {})
    k = (y << 8) | ((x & 15) << 4) | (z & 15)
    base = 201 if y <= WORLD_GROUND_TOP else 0
    if c == base:                                   # same as the untouched terrain: no need to remember it
        if k in ch:
            del ch[k]; world_edit_count -= 1
    else:
        if k not in ch:
            if world_edit_count >= WORLD_MAX_EDITS: return False
            world_edit_count += 1
        ch[k] = c
    world_dirty_regions.add(((x >> 4) // (WORLD_REGION // 16), (z >> 4) // (WORLD_REGION // 16)))
    return True

def _w_region_id(rx, rz): return f"{rx}_{rz}"

async def world_load():
    """Read every saved region once, the first time anyone enters."""
    global world_loaded, world_edit_count, _world_load_lock
    if world_loaded: return
    if _world_load_lock is None: _world_load_lock = asyncio.Lock()
    async with _world_load_lock:                    # two people joining at once must not see a half-loaded world
        if world_loaded: return
        await _world_load_inner()                   # if this raises, the world stays closed: saving now could overwrite what is stored
        world_inv.update(await db_load("store", "world_inv") or {})
        try:
            for s in (await db_load("store", "world_signs") or []):
                if isinstance(s, dict) and isinstance(s.get("id"), int) and isinstance(s.get("text"), str): world_signs[s["id"]] = s
            world_sign_next[0] = max([0] + list(world_signs)) + 1
        except Exception as e: print(f"signs not loaded: {e}")
        await _veh_load()
        world_loaded = True

def _world_absorb(raw, rx, rz, size):
    """Put one saved region's blocks into memory. size = how many blocks wide that saved region is."""
    global world_edit_count
    for i in range(0, len(raw) - 4, 5):
        lx, lz, y, c = struct.unpack_from("<BBHB", raw, i)
        x = rx * size + lx; z = rz * size + lz
        if not (world_in_bounds(x, z) and 0 <= y < WORLD_HMAX and 0 <= c <= PALETTE_SIZE): continue
        ch = world_edits.setdefault((x >> 4, z >> 4), {})
        k = (y << 8) | ((x & 15) << 4) | (z & 15)
        if k not in ch: world_edit_count += 1
        ch[k] = c

async def _world_load_inner():
    legacy = 0
    try:
        # The first version saved 128-block regions in the "world" collection; saves are now 32-block pieces in "world2".
        async for doc in db["world"].find():
            try:
                rx, rz = (int(v) for v in str(doc["_id"]).split("_"))
                _world_absorb(zlib.decompress(bytes(doc["z"])), rx, rz, 128); legacy += 1
            except Exception as e:
                print(f"world legacy region load failed ({doc.get('_id')}): {e}")
        async for doc in db["world2"].find():
            try:
                rx, rz = (int(v) for v in str(doc["_id"]).split("_"))
                _world_absorb(zlib.decompress(bytes(doc["z"])), rx, rz, WORLD_REGION)
            except Exception as e:
                print(f"world region load failed ({doc.get('_id')}): {e}")
        print(f"[world] loaded {world_edit_count} edited blocks ({legacy} old-format regions)", flush=True)
    except Exception as e:
        print(f"world load failed: {e}")
        raise
    if legacy:
        # Write everything in the new layout first, and only then drop the old documents. If anything fails the old ones stay and the world stays closed.
        rpc = WORLD_REGION // 16
        for ck in world_edits: world_dirty_regions.add((ck[0] // rpc, ck[1] // rpc))
        await world_save_now()
        if world_dirty_regions: raise RuntimeError("world migration did not finish")
        await db["world"].delete_many({})
        print("[world] converted the saved world to the new layout", flush=True)

def _w_pack_region(rx, rz):
    rpc = WORLD_REGION // 16
    out = bytearray()
    for cx in range(rx * rpc, rx * rpc + rpc):
        for cz in range(rz * rpc, rz * rpc + rpc):
            ch = world_edits.get((cx, cz))
            if not ch: continue
            for k, c in ch.items():
                y = k >> 8; lx = (k >> 4) & 15; lz = k & 15
                out += struct.pack("<BBHB", (cx - rx * rpc) * 16 + lx, (cz - rz * rpc) * 16 + lz, y, c)
    return bytes(out)

WORLD_SAVE_PARALLEL = 12          # saved pieces written to the database at the same time

async def _world_save_one(rx, rz):
    try:
        packed = _w_pack_region(rx, rz)
        z = zlib.compress(packed, 6) if packed else b""
        if packed:
            await db["world2"].update_one({"_id": _w_region_id(rx, rz)}, {"$set": {"z": z}}, upsert=True)
        else:
            await db["world2"].delete_one({"_id": _w_region_id(rx, rz)})
        try: _bw_add("db", "world", len(z))
        except Exception: pass
    except Exception as e:
        print(f"world save failed ({rx},{rz}): {e}")
        world_dirty_regions.add((rx, rz))

async def world_save_now():
    global world_save_handle
    world_save_handle = None
    regions = list(world_dirty_regions); world_dirty_regions.clear()
    for i in range(0, len(regions), WORLD_SAVE_PARALLEL):
        await asyncio.gather(*[_world_save_one(rx, rz) for (rx, rz) in regions[i:i + WORLD_SAVE_PARALLEL]])

async def _world_warm():
    """Load (and convert, if needed) the saved world a few seconds after the server starts, so the first person to join EzWorld does not wait for it."""
    await asyncio.sleep(5)
    try: await world_load()
    except Exception as e: print(f"world warm-up failed (it will be tried again when someone joins): {e}")

def world_schedule_save():
    global world_save_handle
    if world_save_handle is None:
        world_save_handle = asyncio.get_event_loop().call_later(WORLD_SAVE_DELAY, lambda: asyncio.ensure_future(world_save_now()))

def _w_chunk_frame(cx, cz):
    ch = world_edits.get((cx, cz)) or {}
    out = bytearray(struct.pack("<BhhH", 0x10, cx, cz, len(ch)))
    for k, c in ch.items():
        out += struct.pack("<BHB", k & 255, k >> 8, c)
    return bytes(out)

async def _w_send(p, data):
    try:
        if isinstance(data, (bytes, bytearray)): await p["ws"].send_bytes(bytes(data))
        else: await p["ws"].send_json(data)
    except Exception: pass

async def _w_broadcast(data, near=None, exclude=None):
    """near = (x, z): only players within ~11 chunks hear it (blocks). A player counts as being where their body is and where their drone is. None: everyone."""
    for pid, p in list(world_players.items()):
        if exclude is not None and pid == exclude: continue
        if near is not None:
            spots = [(p["x"], p["z"])]
            dr = p.get("drone")
            if dr: spots.append((dr["x"], dr["z"]))
            if not any(abs((int(sx) >> 4) - (near[0] >> 4)) <= 11 and abs((int(sz) >> 4) - (near[1] >> 4)) <= 11 for sx, sz in spots): continue
        await _w_send(p, data)

async def _w_sys(p, text):
    await _w_send(p, {"t": "sys", "text": text})

def _w_body_free(x, y, z):
    """Is there room for a standing player (0.6 wide, 1.8 tall) with their feet at (x, y, z)? Looks at every block the body touches."""
    y0, y1 = int(y // 1), int((y + 1.79) // 1)
    for ox in (-0.31, 0.31):
        for oz in (-0.31, 0.31):
            bx, bz = int((x + ox) // 1), int((z + oz) // 1)
            for yy in range(y0, y1 + 1):
                if world_get(bx, yy, bz): return False
    return True

def _w_free_y(x, y, z):
    """Lift y until a whole body fits (used for /goto and spawning)."""
    yy = max(1.0, float(int(y // 1)))
    while yy < WORLD_HMAX + 4:
        if _w_body_free(x, yy, z): return yy
        yy += 1.0
    return None

def _w_find_spot(x, y, z):
    """Closest place to (x, y, z) where a player fits: the same spot lifted up, or a little way sideways. Returns (x, y, z) or None."""
    best = None
    dirs = [(0, 0)] + [(dx, dz) for dx in (-1, 0, 1) for dz in (-1, 0, 1) if dx or dz]
    for r in (0.0, 1.0, 2.0, 3.0, 5.0):
        for dx, dz in (dirs if r else dirs[:1]):
            cx, _, cz = _w_clamp_pos(x + dx * r, y, z + dz * r)
            fy = _w_free_y(cx, y, cz)
            if fy is None: continue
            cost = r + abs(fy - y)
            if best is None or cost < best[0]: best = (cost, cx, fy, cz)
        if best is not None and best[0] <= r: break
    return None if best is None else (best[1], best[2], best[3])

def _w_clamp_pos(x, y, z):
    return (min(max(x, WORLD_MIN + 0.5), WORLD_MAX - 0.5), min(max(y, 1.0), WORLD_HMAX + 5.0), min(max(z, WORLD_MIN + 0.5), WORLD_MAX - 0.5))

async def _w_teleport(p, x, y, z):
    p["grap"] = None; p["grap_grace"] = 0.0
    if p.get("drone"): await _w_drone_end(p, False)
    if p.get("heli"):
        hh = p["heli"]; p["heli"] = None
        if _w_heli_landed(hh["x"], round(hh["y"]), hh["z"]): await _veh_park("heli", hh["m"], p["name"].lower(), p["name"], hh["x"], round(hh["y"]), hh["z"], hh["yaw"])
        await _w_send(p, {"t": "hend", "crash": False, "m": "", "x": x, "y": y, "z": z}); await _w_broadcast({"t": "hr", "id": p["id"], "on": False}, exclude=p["id"])
    if p.get("jet"):
        jj = p["jet"]; p["jet"] = None
        if _w_heli_landed(jj["x"], round(jj["y"]), jj["z"]): await _veh_park("jet", jj["m"], p["name"].lower(), p["name"], jj["x"], round(jj["y"]), jj["z"], jj["yaw"])
        await _w_send(p, {"t": "jend", "crash": False, "m": "", "x": x, "y": y, "z": z}); await _w_broadcast({"t": "jr", "id": p["id"], "on": False}, exclude=p["id"])
    if p.get("car"): await _w_car_exit(p)
    if p.get("ride"): await _w_car_unride(p, True)
    x, y, z = _w_clamp_pos(x, y, z)
    p["x"], p["y"], p["z"] = x, y, z
    p["last_t"] = time.monotonic(); p["low"] = y; p["gt"] = time.monotonic(); p["hb"] = 6.0; p["q"] = (int(x * 16), int(y * 16), int(z * 16)); p["ver"] += 1
    await _w_send(p, {"t": "tp", "x": x, "y": y, "z": z})

def _w_hits_player(bx, by, bz):
    """Would a block at this cell overlap anybody standing there? (players are 0.6 wide, 1.8 tall)"""
    for q in world_players.values():
        if bx < q["x"] + 0.4 and bx + 1 > q["x"] - 0.4 and bz < q["z"] + 0.4 and bz + 1 > q["z"] - 0.4 and by < q["y"] + 1.9 and by + 1 > q["y"] - 0.1:
            return True
    return False

def _w_edit_ok(p, x, y, z, c):
    """Return None if this change is allowed, else the reason."""
    if not world_in_bounds(x, z) or not (0 <= y < WORLD_HMAX): return "out of range"
    if y == 0: return "bedrock cannot be changed"
    dx = (x + 0.5) - p["x"]; dy = (y + 0.5) - (p["y"] + WORLD_EYE); dz = (z + 0.5) - p["z"]
    if dx * dx + dy * dy + dz * dz > WORLD_REACH * WORLD_REACH: return "too far"
    cur = world_get(x, y, z)
    if c == 0:
        return None if cur != 0 else "nothing there"
    if cur != 0: return "occupied"
    if not (1 <= c <= PALETTE_SIZE): return "bad colour"
    if not (world_get(x + 1, y, z) or world_get(x - 1, y, z) or world_get(x, y + 1, z) or world_get(x, y - 1, z) or world_get(x, y, z + 1) or world_get(x, y, z - 1)):
        return "must touch another block"
    if _w_hits_player(x, y, z): return "someone is standing there"
    return None

def _w_supported(x, y, z):
    """Standing on something? True when your feet are exactly at a block top and any part of your 0.6-wide body is over a solid block."""
    if abs(y - round(y)) >= 0.02: return False
    yb = int((y - 0.01) // 1)
    for ox in (-0.32, 0.32):
        for oz in (-0.32, 0.32):
            if world_get(int((x + ox) // 1), yb, int((z + oz) // 1)) != 0: return True
    return False

def _w_move_check(p, x, y, z, now):
    """Plausibility check for a position report: speed, flying and hovering. Returns True if accepted (and records it)."""
    # Distance allowance builds up with real time (up to 6 blocks) and is spent by movement, so a slow or bursty connection that
    # delivers several reports at once is fine, while a speed hack drains the allowance and is refused.
    g = p.get("grap")
    if g and now > g["until"] + 0.5: p["grap"] = g = None
    loose = bool(g) or now < p.get("grap_grace", 0.0)                       # hooked, or still flying after letting go: fast and high movement is fine until they land
    p["hb"] = min(p["hb"] + (GRAPPLE_SPEED if loose else WORLD_MAX_HSPEED) * min(max(now - p["last_t"], 0.0), 3.0), 18.0 if loose else 6.0)
    if not world_in_bounds(int(x // 1), int(z // 1)) or y < 0 or y > WORLD_HMAX + 8: return False
    dh = ((x - p["x"]) ** 2 + (z - p["z"]) ** 2) ** 0.5
    if dh > p["hb"] + 0.5: return False
    if loose: p["low"] = max(p["low"], y); p["gt"] = now
    if y > p["low"] + WORLD_JUMP_BUDGET: return False                       # higher than any jump from the last place you stood
    grounded = _w_supported(x, y, z)
    if grounded and not g: p["grap_grace"] = 0.0
    if not grounded and now - p["gt"] > 2.0 and y >= p["y"] - 0.01: return False   # a jump lasts under a second; staying up for two is hovering
    p["hb"] -= dh
    p["low"] = y if grounded else min(p["low"], y)
    if grounded: p["gt"] = now
    return True

def _w_tick_frames():
    """One tick: for each viewer, a frame with the players who moved since that viewer last heard about them and a frame with flying drones,
    both only within sight range; far ones are only refreshed every WORLD_MID_EVERY ticks. Returns [(viewer, frame bytes)]."""
    global world_tick_n
    world_tick_n += 1
    out = []
    plist = list(world_players.values())
    for r in plist:
        rd = r.get("drone")
        vx, vz = (rd["x"], rd["z"]) if rd else (r["x"], r["z"])             # a pilot sees the world from the drone, not from their body
        seen = r["seen"]
        entries = []
        for p in plist:
            if p is r or p.get("heli") or p.get("jet"): continue                            # somebody flying is drawn as a helicopter instead
            ent = seen.get(p["id"])
            if ent is not None and ent[0] == p["ver"]: continue            # nothing new about this player
            d = ((p["x"] - vx) ** 2 + (p["z"] - vz) ** 2) ** 0.5
            if d > WORLD_FAR: continue                                      # too far to be seen
            if d > WORLD_NEAR and ent is not None and world_tick_n - ent[1] < WORLD_MID_EVERY: continue
            seen[p["id"]] = (p["ver"], world_tick_n)
            entries.append(p)
        if entries:
            body = bytearray(struct.pack("<BH", 0x11, len(entries)))
            for p in entries:
                body += struct.pack("<Hhhh BB", p["id"], int(p["x"] * 16), int(p["y"] * 16), int(p["z"] * 16), p["yaw"], p["pitch"])
            out.append((r, bytes(body)))
        dseen = r.setdefault("dseen", {})
        dent = []
        for p in plist:
            dr = p.get("drone")
            if p is r or not dr: continue
            ent = dseen.get(p["id"])
            if ent is not None and ent[0] == dr["ver"]: continue
            d = ((dr["x"] - vx) ** 2 + (dr["z"] - vz) ** 2) ** 0.5
            if d > WORLD_FAR: continue
            if d > DRONE_NEAR and ent is not None and world_tick_n - ent[1] < WORLD_MID_EVERY: continue
            dseen[p["id"]] = (dr["ver"], world_tick_n)
            dent.append((p["id"], dr))
        if dent:
            body = bytearray(struct.pack("<BH", 0x12, len(dent)))
            for pid, dr in dent:
                body += struct.pack("<Hhhh BB", pid, int(dr["x"] * 16), int(dr["y"] * 16), int(dr["z"] * 16), dr["yaw"], dr["pitch"])
            out.append((r, bytes(body)))
        hseen = r.setdefault("hseen", {})
        hent = []
        for p in plist:
            hh = p.get("heli")
            if p is r or not hh: continue
            ent = hseen.get(p["id"])
            if ent is not None and ent[0] == hh["ver"]: continue
            d = ((hh["x"] - vx) ** 2 + (hh["z"] - vz) ** 2) ** 0.5
            if d > WORLD_FAR: continue
            if d > HELI_NEAR and ent is not None and world_tick_n - ent[1] < WORLD_MID_EVERY: continue
            hseen[p["id"]] = (hh["ver"], world_tick_n)
            hent.append((p["id"], hh))
        if hent:
            body = bytearray(struct.pack("<BH", 0x13, len(hent)))
            for pid, hh in hent:
                body += struct.pack("<HhhhBBBB", pid, int(hh["x"] * 16), int(hh["y"] * 16), int(hh["z"] * 16), hh["yaw"], hh["pitch"], hh["roll"], HELI_IDS.index(hh["m"]))
            out.append((r, bytes(body)))
        jseen = r.setdefault("jseen", {})
        jent = []
        for p in plist:
            jj = p.get("jet")
            if p is r or not jj: continue
            ent = jseen.get(p["id"])
            if ent is not None and ent[0] == jj["ver"]: continue
            d = ((jj["x"] - vx) ** 2 + (jj["z"] - vz) ** 2) ** 0.5
            if d > WORLD_FAR: continue
            if d > HELI_NEAR and ent is not None and world_tick_n - ent[1] < WORLD_MID_EVERY: continue
            jseen[p["id"]] = (jj["ver"], world_tick_n)
            jent.append((p["id"], jj))
        if jent:
            body = bytearray(struct.pack("<BH", 0x14, len(jent)))
            for pid, jj in jent:
                body += struct.pack("<HhhhBBBB", pid, int(jj["x"] * 16), int(jj["y"] * 16), int(jj["z"] * 16), jj["yaw"], jj["pitch"], jj["roll"], JET_IDS.index(jj["m"]))
            out.append((r, bytes(body)))
        cseen = r.setdefault("cseen", {})
        cent = []
        for car in world_cars.values():
            if car.get("driver") == r["id"]: continue
            ent = cseen.get(car["id"])
            if ent is not None and ent[0] == car["ver"]: continue
            d = ((car["x"] - vx) ** 2 + (car["z"] - vz) ** 2) ** 0.5
            if d > WORLD_FAR: continue
            if d > WORLD_NEAR and ent is not None and world_tick_n - ent[1] < WORLD_MID_EVERY: continue
            cseen[car["id"]] = (car["ver"], world_tick_n)
            cent.append(car)
        if cent:
            body = bytearray(struct.pack("<BH", 0x15, len(cent)))
            for car in cent:
                dn = car["dents"]
                body += struct.pack("<HhhhBbBBBBBBBH", car["id"], int(car["x"] * 16), int(car["y"] * 16), int(car["z"] * 16), car["yaw"], max(-127, min(127, int(car["steer"]))), CAR_IDS.index(car["m"]),
                                    min(255, int(car["dmg"] * 2.55)), (car["flags"] & 3) | (4 if car.get("driver") is not None else 0), int(dn[0] * 255), int(dn[1] * 255), int(dn[2] * 255), int(dn[3] * 255), car.get("lost", 0))
            out.append((r, bytes(body)))
    return out

async def world_tick():
    """10 times a second. Ends by itself when the world is empty."""
    global world_tick_task
    try:
        while world_players:
            await asyncio.sleep(0.1)
            for r, frame in _w_tick_frames(): await _w_send(r, frame)
            await _w_hazards()
            if world_tick_n % 50 == 0: await _w_broadcast({"t": "online", "total": _global_online_total(), "here": len(world_players)})
    finally:
        world_tick_task = None

def _w_ray(ox, oy, oz, dx, dy, dz, maxd):
    """First solid block along a ray, walking block by block exactly like the page does for aiming. Returns ((x, y, z), distance) or None."""
    x, y, z = int(math.floor(ox)), int(math.floor(oy)), int(math.floor(oz))
    inf = float("inf")
    sx, sy, sz = (1 if dx > 0 else -1), (1 if dy > 0 else -1), (1 if dz > 0 else -1)
    tdx, tdy, tdz = (abs(1 / dx) if dx else inf), (abs(1 / dy) if dy else inf), (abs(1 / dz) if dz else inf)
    tmx = (x + 1 - ox) / dx if dx > 0 else ((ox - x) / -dx if dx < 0 else inf)
    tmy = (y + 1 - oy) / dy if dy > 0 else ((oy - y) / -dy if dy < 0 else inf)
    tmz = (z + 1 - oz) / dz if dz > 0 else ((oz - z) / -dz if dz < 0 else inf)
    t = 0.0
    for _ in range(int(maxd * 3) + 10):
        if world_get(x, y, z): return (x, y, z), t
        if tmx < tmy and tmx < tmz: x += sx; t = tmx; tmx += tdx
        elif tmy < tmz: y += sy; t = tmy; tmy += tdy
        else: z += sz; t = tmz; tmz += tdz
        if t > maxd: return None
    return None

def _inv_rockets(name): return int((world_inv.get(name.lower()) or {}).get("rockets", 0))
def _inv_drone(name): return bool((world_inv.get(name.lower()) or {}).get("drone"))
def _inv_dlevel(name): return int((world_inv.get(name.lower()) or {}).get("dlevel", 0))
INV_MAX_COPIES = 5                     # how many of one model a person can own
def _inv_count(ul, kind, mid):
    v = ((world_inv.get(ul) or {}).get(kind) or {}).get(mid, 0)
    if isinstance(v, bool): return 1 if v else 0
    return max(0, min(INV_MAX_COPIES, int(v))) if isinstance(v, (int, float)) else 0
def _inv_give(ul, kind, mid): world_inv.setdefault(ul, {}).setdefault(kind, {})[mid] = _inv_count(ul, kind, mid) + 1
def _inv_take(ul, kind, mid):          # one copy is lost (crashed, totaled)
    n = _inv_count(ul, kind, mid) - 1; d = world_inv.setdefault(ul, {}).setdefault(kind, {})
    if n <= 0: d.pop(mid, None)
    else: d[mid] = n
def _inv_kind(name, kind, table): return {k: _inv_count(name.lower(), kind, k) for k in table if _inv_count(name.lower(), kind, k) > 0}     # model -> how many you own
def _inv_heli(name): return _veh_counts(name.lower())["heli"]

async def _inv_save():
    global _inv_dirty, _inv_handle
    _inv_handle = None
    if not _inv_dirty: return
    _inv_dirty = False
    try: await db_save("store", "world_inv", world_inv)
    except Exception as e:
        print(f"world inventory save failed: {e}"); _inv_dirty = True

def _inv_touch():
    """Something in the inventories changed: save soon (shots are batched, purchases save at once)."""
    global _inv_dirty, _inv_handle
    _inv_dirty = True
    if _inv_handle is None: _inv_handle = asyncio.get_event_loop().call_later(15, lambda: asyncio.ensure_future(_inv_save()))

def _inv_car(name): return _veh_counts(name.lower())["car"]

def _inv_jet(name): return _veh_counts(name.lower())["jet"]
GRAPPLE_PRICE = 4000
def _inv_grapple(name): return bool((world_inv.get(name.lower()) or {}).get("grapple"))
SLOT_COUNT = 9
def _inv_slots(name):
    """The hotbar arrangement the player chose: SLOT_COUNT entries, each "" or an item: rocket, drone, grapple, or heli / jet / car (the one you picked last) or heli:r22 etc. for one model."""
    raw = (world_inv.get(name.lower()) or {}).get("slots")
    return [_slot_clean(s) for s in (list(raw) if isinstance(raw, list) else [])[:SLOT_COUNT]] + [""] * max(0, SLOT_COUNT - len(raw if isinstance(raw, list) else []))
def _slot_clean(s):
    if not isinstance(s, str): return ""
    return s if s in ("rocket", "drone", "grapple") else ""                  # vehicles are in the world, not on the hotbar

async def _w_send_inv(p):
    await _w_send(p, {"t": "inv", "rockets": _inv_rockets(p["name"]), "armed": bool(p.get("armed")), "price": ROCKET_PRICE, "per": ROCKETS_PER_LAUNCHER, "max": ROCKET_MAX_HELD,
                      "drone": _inv_drone(p["name"]), "dprice": DRONE_PRICE, "flying": bool(p.get("drone")),
                      "car": _inv_car(p["name"]), "ccid": world_owner_car.get(p["name"].lower()), "cp": {k: v[1] for k, v in CARS.items()}, "cdrive": (world_cars[p["car"]]["m"] if p.get("car") in world_cars else None), "dlevel": _inv_dlevel(p["name"]), "dupg": (_drone_upg_price(_inv_dlevel(p["name"])) if _inv_dlevel(p["name"]) < DRONE_MAX_LEVEL else None), "dmult": _drone_mult(_inv_dlevel(p["name"])), "jet": _inv_jet(p["name"]), "jp": {k: v[1] for k, v in JETS.items()}, "jfly": (p["jet"]["m"] if p.get("jet") else None), "heli": _inv_heli(p["name"]), "hp": {k: v[1] for k, v in HELIS.items()}, "hfly": (p["heli"]["m"] if p.get("heli") else None),
                      "grapple": _inv_grapple(p["name"]), "gprice": GRAPPLE_PRICE, "slots": _inv_slots(p["name"])})

async def _w_explode(cell, ex, ey, ez, by=None, radius=None, scale=None):
    """A rocket arrived: remove the blocks in a ball around it (never bedrock, never near spawn) and tell everybody nearby."""
    cx, cy, cz = cell
    R = radius or ROCKET_RADIUS; r = int(math.ceil(R)); changed = []
    for dx in range(-r, r + 1):
        for dy in range(-r, r + 1):
            for dz in range(-r, r + 1):
                if dx * dx + dy * dy + dz * dz > R * R: continue
                x, y, z = cx + dx, cy + dy, cz + dz
                if y <= 0 or y >= WORLD_HMAX or not world_in_bounds(x, z): continue
                if math.hypot(x + 0.5 - WORLD_SPAWN[0], z + 0.5 - WORLD_SPAWN[2]) < ROCKET_PROTECT: continue
                if world_get(x, y, z) == 0: continue
                if world_set(x, y, z, 0): changed.append([x, y, z, 0])
    if changed: world_schedule_save()
    elif by and math.hypot(cx + 0.5 - WORLD_SPAWN[0], cz + 0.5 - WORLD_SPAWN[2]) < ROCKET_PROTECT:
        shooter = _w_find(by)
        if shooter: await _w_sys(shooter, "Rockets do not break blocks near the spawn area.")
    msg = {"t": "bs", "e": [round(ex, 2), round(ey, 2), round(ez, 2)], "d": changed}
    if scale: msg["s"] = scale
    await _w_broadcast(msg, near=(cx, cz))
    for car in list(world_cars.values()):                               # a blast hurts cars close to it
        dx, dz = car["x"] - ex, car["z"] - ez
        if dx * dx + dz * dz < 7.0 ** 2 and abs(car["y"] - ey) < 5.0:
            ln = math.hypot(dx, dz) or 1.0
            await _w_car_hurt(car, 38.0, -dx / ln, -dz / ln)

def _w_drone_move(p, x, y, z, yaw, pitch, now):
    """Check one position report from a flying drone. Returns ("ok", None), ("reject", None) or ("crash", (x, y, z))."""
    dr = p["drone"]
    dt = min(max(now - dr["t"], 0.0), 2.0)
    mult = dr.get("mult", 1.0)
    dr["hb"] = min(dr["hb"] + DRONE_MAX_SPEED * mult * dt, DRONE_BURST * mult)
    fx, fy, fz = int(math.floor(x)), int(math.floor(y)), int(math.floor(z))
    if not world_in_bounds(fx, fz) or y < 0.5 or y > DRONE_MAX_Y: return ("reject", None)
    dx, dy, dz = x - dr["x"], y - dr["y"], z - dr["z"]
    dist = math.sqrt(dx * dx + dy * dy + dz * dz)
    if dist > dr["hb"] + 1.0: return ("reject", None)                     # faster than any drone can fly
    dr["hb"] = max(0.0, dr["hb"] - dist)
    speed = dist / max(dt, 0.03)
    dr["t"] = now
    hit = None
    if dist > 1e-6: hit = _w_ray(dr["x"], dr["y"], dr["z"], dx / dist, dy / dist, dz / dist, dist)     # walk the whole path: no flying through walls
    if hit is None and world_get(fx, fy, fz): hit = ((fx, fy, fz), dist)
    if hit is None:
        for q in world_players.values():
            if q is p: continue
            for f in (0.5, 1.0):
                mx, my, mz = dr["x"] + dx * f, dr["y"] + dy * f, dr["z"] + dz * f
                if abs(mx - q["x"]) < 0.62 and abs(mz - q["z"]) < 0.62 and q["y"] - 0.32 < my < q["y"] + 2.12:        # a player's body plus the drone's own size
                    ax, ay, az = dr["x"] - q["x"], dr["y"] - (q["y"] + 0.9), dr["z"] - q["z"]
                    ln = math.sqrt(ax * ax + ay * ay + az * az) or 1.0
                    if speed >= DRONE_RAM_SPEED and time.monotonic() >= q.get("protect", 0.0) and not q.get("heli") and not q.get("jet"): return ("ram", (mx, my, mz))
                    return ("bounce", (ax / ln * 9.0, ay / ln * 9.0, az / ln * 9.0))
    if hit is not None:
        if speed >= DRONE_CRASH_SPEED:
            dr["hitv"] = speed; dr["hitdir"] = (dx / dist, dy / dist, dz / dist) if dist > 1e-6 else (0.0, 0.0, 0.0)
            t = max(0.0, hit[1] - 0.01)
            if dist > 1e-6: return ("crash", (dr["x"] + dx / dist * t, dr["y"] + dy / dist * t, dr["z"] + dz / dist * t))
            return ("crash", (dr["x"], dr["y"], dr["z"]))
        return ("reject", None)                                           # a gentle touch: it simply stays where it was
    dr["x"], dr["y"], dr["z"], dr["yaw"], dr["pitch"] = x, y, z, yaw, pitch
    dr["v"] = max(speed, dr.get("v", 0.0) * 0.5)                      # remembers how fast it was going a moment ago, for judging a crash
    if dist > 1e-4: dr["ver"] += 1
    return ("ok", None)

async def _w_drone_end(p, crashed):
    if not p.get("drone"): return
    p["drone"] = None
    p["drone_ready"] = time.monotonic() + DRONE_COOLDOWN
    await _w_send(p, {"t": "dend", "crash": bool(crashed)})
    await _w_send_inv(p)
    await _w_broadcast({"t": "dr", "id": p["id"], "on": False}, exclude=p["id"])

async def _w_drone_crash(p, pt):
    """The drone hit something at speed: a tiny explosion that breaks the (up to) three closest solid blocks, and the drone is gone for now."""
    px, py, pz = pt
    cx, cy, cz = int(math.floor(px)), int(math.floor(py)), int(math.floor(pz))
    cands = []
    for dx in (-1, 0, 1):
        for dy in (-1, 0, 1):
            for dz in (-1, 0, 1):
                x, y, z = cx + dx, cy + dy, cz + dz
                if y <= 0 or y >= WORLD_HMAX or not world_in_bounds(x, z) or world_get(x, y, z) == 0: continue
                cands.append(((x + 0.5 - px) ** 2 + (y + 0.5 - py) ** 2 + (z + 0.5 - pz) ** 2, x, y, z))
    cands.sort()
    changed = []
    for _, x, y, z in cands[:DRONE_CRASH_BLOCKS]:
        if world_set(x, y, z, 0): changed.append([x, y, z, 0])
    if changed: world_schedule_save()
    await _w_broadcast({"t": "bs", "e": [round(px, 2), round(py, 2), round(pz, 2)], "d": changed, "s": 0.35}, near=(cx, cz))
    await _w_drone_end(p, True)

def _w_jet_clear(x, y, z, yawb, spec):
    """A strip of open ground in front of (and room behind) the jet: wide as its wings, tall as its fin, JET_RUNWAY long ahead of the nose."""
    a = yawb / 256.0 * 2 * math.pi
    fx, fz, rx, rz = -math.sin(a), -math.cos(a), math.cos(a), -math.sin(a)
    length, span, h = spec[4], spec[5], spec[6]
    y0, y1 = int(math.floor(y + 0.05)), int(math.floor(y + h + 0.5))
    for s in range(-int(length * 0.5) - 1, int(length * 0.55) + JET_RUNWAY):
        for w in range(-int(span / 2) - 1, int(span / 2) + 2):
            bx, bz = int(math.floor(x + fx * s + rx * w)), int(math.floor(z + fz * s + rz * w))
            if not world_in_bounds(bx, bz): return False
            for by in range(y0, y1 + 1):
                if world_get(bx, by, bz): return False
    return True

def _w_jet_heading(x, y, z, yawb, spec):
    """The heading (yaw byte) closest to the one asked for that has a clear runway, or None. Tries the way you face first, then turns in steps of 45 degrees."""
    for off in (0, 32, -32, 64, -64, 96, -96, 128):
        h = (yawb + off) & 255
        if _w_jet_clear(x, y, z, h, spec): return h
    return None

def _w_jet_move(p, x, y, z, yaw, pitch, roll, now):
    """One position report from a flying jet. Returns ("ok", None), ("reject", None) or ("crash", (x, y, z))."""
    j = p["jet"]; spec = JETS[j["m"]]
    dt = min(max(now - j["t"], 0.0), 2.0)
    j["hb"] = min(j["hb"] + spec[2] * 1.35 * dt, JET_BURST)
    fx, fy, fz = int(math.floor(x)), int(math.floor(y)), int(math.floor(z))
    if not world_in_bounds(fx, fz) or y < 0.5 or y > JET_MAX_Y: return ("reject", None)
    dx, dy, dz = x - j["x"], y - j["y"], z - j["z"]
    dist = math.sqrt(dx * dx + dy * dy + dz * dz)
    if dist > j["hb"] + 1.0: return ("reject", None)
    j["hb"] = max(0.0, j["hb"] - dist)
    speed = dist / max(dt, 0.03)
    j["t"] = now
    hit = None
    if dist > 1e-6: hit = _w_ray(j["x"], j["y"] + 0.6, j["z"], dx / dist, dy / dist, dz / dist, dist)
    if hit is None and world_get(fx, int(math.floor(y + 0.6)), fz): hit = ((fx, fy, fz), dist)
    if hit is not None:
        if speed >= JET_CRASH_SPEED or j.get("v", 0.0) >= JET_CRASH_SPEED * 1.5:
            t = max(0.0, hit[1] - 0.01)
            if dist > 1e-6: return ("crash", (j["x"] + dx / dist * t, j["y"] + dy / dist * t, j["z"] + dz / dist * t))
            return ("crash", (j["x"], j["y"], j["z"]))
        return ("reject", None)
    j["x"], j["y"], j["z"], j["yaw"], j["pitch"], j["roll"] = x, y, z, yaw, pitch, roll
    j["v"] = max(speed, j.get("v", 0.0) * 0.5)
    j["ver"] += 1
    p["x"], p["y"], p["z"] = x, y, z
    p["last_t"] = now; p["q"] = (int(x * 16), int(y * 16), int(z * 16))
    return ("ok", None)

async def _w_jet_end(p, crashed, at=None):
    """The flight is over. A crash destroys the jet for good (deleted from the inventory) and blows up blocks around it; a landing keeps it."""
    j = p.get("jet")
    if not j: return
    p["jet"] = None
    now = time.monotonic()
    p["jet_ready"] = now + JET_COOLDOWN
    px, py, pz = (at if at else (j["x"], j["y"], j["z"]))
    if crashed:
        spot = _w_find_spot(px, py, pz) or _w_pick_spawn()                                  # destroyed: gone for good
        await _w_teleport(p, spot[0], spot[1], spot[2])
        if "vx" in j: vel = [j["vx"], j["vy"], j["vz"]]
        else:
            ang = j["yaw"] / 256.0 * 2 * math.pi; pit = (j["pitch"] - 128) / 127.0 * math.pi / 2; spd = j.get("v", 0.0)
            vel = [-math.sin(ang) * math.cos(pit) * spd, math.sin(pit) * spd, -math.cos(ang) * math.cos(pit) * spd]
        await _w_broadcast({"t": "jx", "id": p["id"], "m": j["m"], "x": round(px, 2), "y": round(py, 2), "z": round(pz, 2),
                            "v": [round(c, 1) for c in vel]}, near=(int(px), int(pz)))
        spec = JETS[j["m"]]
        await _w_explode((int(math.floor(px)), int(math.floor(py + 1)), int(math.floor(pz))), px, py + 1, pz, radius=JET_CRASH_RADIUS + spec[5] * 0.25, scale=1.6)
    else:
        await _veh_park("jet", j["m"], p["name"].lower(), p["name"], px, py, pz, j["yaw"])
        px, py, pz = _veh_exit_spot(px, py, pz, j["yaw"], JETS[j["m"]][5] / 2.0 + 2.5)
        p["x"], p["y"], p["z"] = px, py, pz
        p["low"] = py; p["gt"] = now; p["hb"] = 6.0; p["last_t"] = now; p["q"] = (int(px * 16), int(py * 16), int(pz * 16)); p["ver"] += 1
    await _w_send(p, {"t": "jend", "crash": bool(crashed), "m": j["m"], "x": p["x"], "y": p["y"], "z": p["z"]})
    await _w_send_inv(p)
    await _w_broadcast({"t": "jr", "id": p["id"], "on": False}, exclude=p["id"])

world_cars = {}            # car id -> car; cars stay where they are parked until they are driven, recalled or totalled
world_owner_car = {}       # owner (lower case) -> the car id they have out
world_car_next = 1

def _w_car_dir(yawb):
    a = yawb / 256.0 * 2 * math.pi
    return -math.sin(a), -math.cos(a), math.cos(a), -math.sin(a)       # forward x, z and right x, z

def _w_car_ground(x, y, z, depth=14):
    """Height of the ground under a point within `depth` blocks below y+1.1 (a one block step may be driven up), or None."""
    by = int(math.floor(y + 1.1))
    for k in range(depth + 2):
        if world_get(int(math.floor(x)), by - k, int(math.floor(z))): return by - k + 1.0
    return None

def _w_car_clear(x, y, z, yawb, spec):
    """Room for the whole car: its footprint, a little taller than itself."""
    fx, fz, rx, rz = _w_car_dir(yawb)
    L, W, H = spec[3], spec[4], spec[5]
    y0, y1 = int(math.floor(y + 0.05)), int(math.floor(y + H + 0.3))
    for s in range(-int(L / 2) - 1, int(L / 2) + 2):
        for w in range(-int(W / 2) - 1, int(W / 2) + 2):
            bx, bz = int(math.floor(x + fx * s + rx * w)), int(math.floor(z + fz * s + rz * w))
            if not world_in_bounds(bx, bz): return False
            for by in range(y0, y1 + 1):
                if world_get(bx, by, bz): return False
    return True

def _w_car_by_driver(p):
    c = world_cars.get(p.get("car"))
    return c if c and c.get("driver") == p["id"] else None

def _w_car_pos_for(p, car):
    p["x"], p["y"], p["z"] = car["x"], car["y"], car["z"]
    p["q"] = (int(car["x"] * 16), int(car["y"] * 16), int(car["z"] * 16)); p["ver"] += 1       # the driver is still drawn (their picture rides in the car)
    if car.get("pass"): _w_car_riders_place(car)

CAR_PARTS_BY_SIDE = {                     # side hit -> [(part bit, damage the hit needs, chance)]
    "front": [(64, 9, 0.9), (1024, 14, 0.4), (2048, 14, 0.4), (16, 26, 0.55), (1, 38, 0.5), (2, 38, 0.5)],
    "back":  [(128, 9, 0.9), (32, 26, 0.55), (4, 38, 0.5), (8, 38, 0.5)],
    "left":  [(1024, 7, 0.85), (256, 18, 0.7), (1, 40, 0.4), (4, 40, 0.4)],
    "right": [(2048, 7, 0.85), (512, 18, 0.7), (2, 40, 0.4), (8, 40, 0.4)]}

async def _w_car_shed(car, side, dmg, pt):
    """A hard enough hit knocks parts off the end of the car that took it (bumper, mirrors, hood, doors, wheels), and they fly away."""
    new = 0
    for bit, need, chance in CAR_PARTS_BY_SIDE[side]:
        if not car.get("lost", 0) & bit and dmg >= need and random.random() < chance: new |= bit
    if car["dmg"] > 55 and random.random() < dmg / 90.0:               # a car that is already wrecked loses more
        extra = [b for b in (16, 32, 64, 128, 256, 512, 1, 2, 4, 8) if not (car.get("lost", 0) | new) & b]
        if extra: new |= random.choice(extra)
    if not new: return 0
    car["lost"] = car.get("lost", 0) | new; car["ver"] += 1
    await _w_broadcast({"t": "cpart", "id": car["id"], "m": car["m"], "bits": new, "x": round(pt[0], 2), "y": round(pt[1], 2), "z": round(pt[2], 2), "yaw": car["yaw"],
                        "v": [round(car.get("vx", 0.0), 1), round(car.get("vy", 0.0), 1), round(car.get("vz", 0.0), 1)]}, near=(int(pt[0]), int(pt[2])))
    return new

async def _w_car_info(p, car):
    await _w_send(p, {"t": "cdmg", "id": car["id"], "dmg": round(car["dmg"], 1), "dents": [round(c, 2) for c in car["dents"]], "lost": car.get("lost", 0)})

async def _w_car_exit(p, forced=False, why=None):
    """The driver leaves the car, which stays parked where it is."""
    car = world_cars.get(p.get("car"))
    p["car"] = None
    if not car or car.get("driver") != p["id"]: return
    car["driver"] = None; car["v"] = 0.0; car["flags"] &= ~5; car["ver"] += 1
    if car.get("pass"): await _w_car_riders_out(car, "The driver got out.")
    _veh_touch()
    fx, fz, rx, rz = _w_car_dir(car["yaw"])
    spec = CARS[car["m"]]
    spot = None
    for side in (-1.0, 1.0, 0.0):
        sx, sz = car["x"] + rx * side * (spec[4] / 2 + 1.1) - fx * (side == 0.0) * (spec[3] / 2 + 1.0), car["z"] + rz * side * (spec[4] / 2 + 1.1) - fz * (side == 0.0) * (spec[3] / 2 + 1.0)
        spot = _w_find_spot(sx, car["y"], sz)
        if spot: break
    if not spot: spot = _w_find_spot(car["x"], car["y"], car["z"]) or (car["x"], car["y"], car["z"])
    now = time.monotonic()
    p["x"], p["y"], p["z"] = spot
    p["low"] = spot[1]; p["gt"] = now; p["hb"] = 6.0; p["last_t"] = now; p["q"] = (int(spot[0] * 16), int(spot[1] * 16), int(spot[2] * 16)); p["ver"] += 1
    await _w_send(p, {"t": "cend", "id": car["id"], "x": spot[0], "y": spot[1], "z": spot[2], "forced": bool(forced), "why": why or ""})
    await _w_send_inv(p)

async def _w_car_enter(p, car):
    now = time.monotonic()
    car["driver"] = p["id"]; p["car"] = car["id"]; p["armed"] = False
    car["t"] = now; car["hb"] = CAR_BURST; car["v"] = 0.0; car["ver"] += 1
    _w_car_pos_for(p, car)
    await _w_send(p, {"t": "cstart", "id": car["id"], "m": car["m"], "x": car["x"], "y": car["y"], "z": car["z"], "yaw": car["yaw"], "dmg": round(car["dmg"], 1), "dents": [round(c, 2) for c in car["dents"]], "lost": car.get("lost", 0), "mine": car["owner"] == p["name"].lower()})
    await _w_send_inv(p)

def _w_car_remove(car):
    world_cars.pop(car["id"], None)
    if world_owner_car.get(car["owner"]) == car["id"]: world_owner_car.pop(car["owner"], None)

async def _w_car_total(car, pt):
    """Too much damage: the car is a wreck. It is deleted from its owner's inventory, the driver climbs out unhurt."""
    px, py, pz = pt
    drv = next((q for q in world_players.values() if q["id"] == car.get("driver")), None)
    owner = car["owner"]; mid = car["m"]
    if car.get("pass"): await _w_car_riders_out(car, "The car was totaled.")
    _w_car_remove(car)
    _veh_touch()                                                                        # the wreck is gone for good
    if drv:
        drv["car"] = None
        spot = _w_find_spot(px, py, pz) or (px, py, pz)
        await _w_teleport(drv, spot[0], spot[1], spot[2])
        await _w_send(drv, {"t": "cend", "id": car["id"], "x": spot[0], "y": spot[1], "z": spot[2], "forced": False, "why": "totaled"})
        await _w_send_inv(drv)
    await _w_broadcast({"t": "cx", "id": car["id"], "m": mid, "x": round(px, 2), "y": round(py, 2), "z": round(pz, 2), "yaw": car["yaw"], "dents": [round(c, 2) for c in car["dents"]], "lost": car.get("lost", 0)}, near=(int(px), int(pz)))
    await _w_broadcast({"t": "bs", "e": [round(px, 2), round(py + 0.8, 2), round(pz, 2)], "d": [], "s": 0.9}, near=(int(px), int(pz)))
    own = _w_find(owner)
    if own:
        await _w_sys(own, f"Your {CARS[mid][0]} was totaled.")
        await _w_send_inv(own)
    await _w_broadcast({"t": "cgone", "id": car["id"]})

async def _w_car_hurt(car, dmg, dirx, dirz, pt=None):
    """An impact: damage grows, the end of the car that took it is dented. `dir` is the way the car (or the thing that hit it) was travelling."""
    now = time.monotonic()
    if dmg <= 0 or now - car.get("hit_t", 0.0) < CAR_HIT_GAP: return False
    car["hit_t"] = now
    fx, fz, rx, rz = _w_car_dir(car["yaw"])
    along, side = dirx * fx + dirz * fz, dirx * rx + dirz * rz
    if abs(along) >= abs(side): car["dents"][0 if along > 0 else 1] = min(1.0, car["dents"][0 if along > 0 else 1] + dmg / 70.0)        # moving forward into something dents the front
    else: car["dents"][3 if side > 0 else 2] = min(1.0, car["dents"][3 if side > 0 else 2] + dmg / 80.0)
    car["dmg"] += dmg; car["ver"] += 1; _veh_touch()
    side = ("front" if along > 0 else "back") if abs(along) >= abs(side) else ("right" if side > 0 else "left")
    if car["dmg"] >= 100.0:
        await _w_car_total(car, pt or (car["x"], car["y"], car["z"])); return True
    await _w_car_shed(car, side, dmg, pt or (car["x"], car["y"], car["z"]))
    drv = next((q for q in world_players.values() if q["id"] == car.get("driver")), None)
    if drv: await _w_car_info(drv, car)
    return False

def _w_car_move(p, car, x, y, z, yaw, steer, flags, now):
    """Check one position report from a driven car. Returns ("ok", None), ("reject", None) or ("crash", (x, y, z, speed, dirx, dirz))."""
    spec = CARS[car["m"]]
    dt = min(max(now - car["t"], 0.0), 2.0)
    car["hb"] = min(car["hb"] + spec[2] * 1.4 * dt, CAR_BURST)
    fx, fz = int(math.floor(x)), int(math.floor(z))
    if not world_in_bounds(fx, fz) or y < 0.5 or y > WORLD_HMAX: return ("reject", None)
    dx, dy, dz = x - car["x"], y - car["y"], z - car["z"]
    dist = math.sqrt(dx * dx + dy * dy + dz * dz)
    if dist > car["hb"] + 1.0: return ("reject", None)
    g = _w_car_ground(x, y, z)
    if g is None or y > g + 14.0: return ("reject", None)                         # cars drive on the ground; a jump off a ramp is fine, flying is not
    car["hb"] = max(0.0, car["hb"] - dist)
    speed = dist / max(dt, 0.03)
    car["t"] = now
    hit = None
    if dist > 1e-6: hit = _w_ray(car["x"], car["y"] + 1.25, car["z"], dx / dist, dy / dist, dz / dist, dist)      # above a one block step, below the roof
    if hit is not None:
        if speed >= CAR_CRASH_MIN:
            t = max(0.0, hit[1] - 0.05)
            return ("crash", (car["x"] + dx / dist * t, car["y"] + dy / dist * t, car["z"] + dz / dist * t, speed, dx / dist, dz / dist))
        return ("reject", None)
    car["x"], car["y"], car["z"], car["yaw"], car["steer"], car["flags"] = x, y, z, yaw, steer, (car["flags"] & 4) | (flags & 3)
    car["v"] = speed; car["vx"], car["vy"], car["vz"] = dx / max(dt, 0.03), dy / max(dt, 0.03), dz / max(dt, 0.03); car["ver"] += 1
    _w_car_pos_for(p, car)
    p["last_t"] = now
    return ("ok", None)

CAR_RUNOVER_SPEED = 9.0             # a car this fast (b/s) that touches somebody on foot runs them over
def _w_car_circles(car):
    """A car as two circles, one towards each end (the page uses the same shape to push cars apart)."""
    spec = CARS[car["m"]]; fx, fz, rx, rz = _w_car_dir(car["yaw"])
    r = spec[4] * 0.5 + 0.12; off = max(0.0, spec[3] * 0.5 - r - 0.05)
    return [(car["x"] + fx * off, car["z"] + fz * off, r), (car["x"] - fx * off, car["z"] - fz * off, r)]

async def _w_car_clash(p, car):
    """Two cars that touch hurt each other, the harder the faster they close in on each other; a fast car that touches somebody on foot runs them over."""
    mine = _w_car_circles(car); vx, vz = car.get("vx", 0.0), car.get("vz", 0.0)
    for oc in list(world_cars.values()):
        if oc is car or abs(oc["y"] - car["y"]) > 1.8: continue
        if (oc["x"] - car["x"]) ** 2 + (oc["z"] - car["z"]) ** 2 > 36.0: continue
        best = None
        for a_ in mine:
            for b_ in _w_car_circles(oc):
                dx, dz = b_[0] - a_[0], b_[1] - a_[1]; d = math.hypot(dx, dz); gap = d - (a_[2] + b_[2])
                if gap < 0.35 and (best is None or gap < best[0]): best = (gap, dx / d if d > 1e-4 else 1.0, dz / d if d > 1e-4 else 0.0)
        if best is None: continue
        cdx, cdz = oc["x"] - car["x"], oc["z"] - car["z"]; cdl = math.hypot(cdx, cdz)
        nx, nz = (cdx / cdl, cdz / cdl) if cdl > 1e-4 else (best[1], best[2])     # from the middle of this car towards the middle of the other
        ovx, ovz = (oc.get("vx", 0.0), oc.get("vz", 0.0)) if oc.get("driver") is not None else (0.0, 0.0)
        approach = (vx - ovx) * nx + (vz - ovz) * nz                          # how fast they are closing in on each other
        if approach < 3.0: continue
        dmg = max(3.0, (approach - 4.0) * CAR_DMG_PER_SPEED)
        await _w_car_hurt(oc, dmg, nx, nz)
        await _w_car_hurt(car, dmg * 0.8, nx, nz)
        break
    spd = car.get("v", 0.0)
    if spd >= CAR_RUNOVER_SPEED:
        now = time.monotonic()
        for v in list(world_players.values()):
            if v is p or v.get("car") or v.get("ride") or v.get("heli") or v.get("jet") or v.get("drone") or now < v.get("protect", 0.0) or abs(v["y"] - car["y"]) > 1.8: continue
            if (v["x"] - car["x"]) ** 2 + (v["z"] - car["z"]) ** 2 > 36.0: continue
            if not any(math.hypot(v["x"] - c[0], v["z"] - c[1]) < c[2] + 0.45 for c in mine): continue
            v["protect"] = now + DRONE_PROTECT
            spot = _w_pick_spawn()
            await _w_teleport(v, spot[0], spot[1], spot[2])
            await _w_sys(v, f"{p['name']} ran you over.")
            await _w_sys(p, f"You ran {v['name']} over.")
            await _w_broadcast({"t": "sys", "text": f"{v['name']} was run over by {p['name']}."}, exclude=v["id"])

# ---- Vehicles are things in the world. Buying one puts it down in front of you, and it stays where it is left (it is saved, so it survives a restart) until it is destroyed.
MAX_VEHICLES = 8                       # per player, cars and aircraft together
world_parked = {}                      # id -> a parked helicopter or jet: {"id", "k": "heli" | "jet", "m", "own" (lower case), "by" (display name), "x", "y", "z", "yaw"}
world_parked_next = [1]
_veh_state = {"dirty": False, "handle": None}

def _veh_touch():
    """Something about the vehicles changed: save it soon."""
    _veh_state["dirty"] = True
    if _veh_state["handle"] is None:
        try: _veh_state["handle"] = asyncio.get_event_loop().call_later(6, lambda: asyncio.ensure_future(_veh_save()))
        except RuntimeError: pass

async def _veh_save():
    _veh_state["handle"] = None
    if not _veh_state["dirty"]: return
    _veh_state["dirty"] = False
    doc = {"cars": [{k: c[k] for k in ("id", "owner", "m", "x", "y", "z", "yaw", "dmg", "dents", "lost")} for c in world_cars.values()],
           "parked": [dict(v) for v in world_parked.values()], "next": [world_car_next, world_parked_next[0]]}
    try: await db_save("store", "world_vehicles", doc)
    except Exception as e:
        print(f"vehicles not saved: {e}", flush=True); _veh_state["dirty"] = True

async def _veh_load():
    global world_car_next
    try:
        doc = await db_load("store", "world_vehicles") or {}
        for c in doc.get("cars", []):
            if isinstance(c, dict) and c.get("m") in CARS and isinstance(c.get("id"), int) and isinstance(c.get("owner"), str):
                _veh_make_car(c["owner"], c["m"], float(c["x"]), float(c["y"]), float(c["z"]), int(c["yaw"]) & 255, float(c.get("dmg", 0.0)), c.get("dents"), int(c.get("lost", 0)) & 0xFFF, cid=c["id"])
        for v in doc.get("parked", []):
            table = HELIS if isinstance(v, dict) and v.get("k") == "heli" else JETS
            if isinstance(v, dict) and v.get("m") in table and isinstance(v.get("id"), int):
                world_parked[v["id"]] = {"id": v["id"], "k": v["k"], "m": v["m"], "own": str(v.get("own", "")), "by": str(v.get("by", ""))[:30], "x": float(v["x"]), "y": float(v["y"]), "z": float(v["z"]), "yaw": int(v.get("yaw", 0)) & 255}
        nx = doc.get("next") or [1, 1]
        world_car_next = max([int(nx[0])] + [c + 1 for c in world_cars]) % 60000 or 1
        world_parked_next[0] = max([int(nx[1])] + [i + 1 for i in world_parked]) % 60000 or 1
        print(f"[vehicles] {len(world_cars)} cars and {len(world_parked)} aircraft loaded", flush=True)
    except Exception as e: print(f"vehicles not loaded: {e}", flush=True)

def _veh_make_car(ul, mid, x, y, z, yawb, dmg=0.0, dents=None, lost=0, cid=None):
    global world_car_next
    if cid is None:
        cid = world_car_next
        for _ in range(60001):
            if cid not in world_cars: break
            cid = cid % 60000 + 1
        world_car_next = cid % 60000 + 1
    d4 = [min(1.0, max(0.0, float(q))) for q in (list(dents or []) + [0.0, 0.0, 0.0, 0.0])[:4]]
    car = {"id": cid, "owner": ul, "m": mid, "x": x, "y": y, "z": z, "yaw": yawb, "steer": 0, "flags": 0, "dmg": min(99.0, max(0.0, float(dmg))), "dents": d4, "lost": int(lost), "vx": 0.0, "vy": 0.0, "vz": 0.0,
           "driver": None, "ver": 1, "t": time.monotonic(), "hb": CAR_BURST, "v": 0.0, "hit_t": 0.0}
    world_cars[cid] = car; world_owner_car[ul] = cid
    return car

def _veh_pub(v): return {"id": v["id"], "k": v["k"], "m": v["m"], "by": v["by"], "x": v["x"], "y": v["y"], "z": v["z"], "yaw": v["yaw"]}

async def _veh_park(kind, mid, ul, by, x, y, z, yawb):
    vid = world_parked_next[0]
    for _ in range(60001):
        if vid not in world_parked: break
        vid = vid % 60000 + 1
    world_parked_next[0] = vid % 60000 + 1
    v = world_parked[vid] = {"id": vid, "k": kind, "m": mid, "own": ul, "by": by, "x": round(float(x), 2), "y": round(float(y), 2), "z": round(float(z), 2), "yaw": int(yawb) & 255}
    _veh_touch()
    await _w_broadcast(dict(_veh_pub(v), t="pk"))
    return v

async def _veh_unpark(vid):
    v = world_parked.pop(vid, None)
    if v: _veh_touch(); await _w_broadcast({"t": "pgone", "id": vid})
    return v

def _veh_counts(ul):
    """What a player owns: model -> how many, for cars, helicopters and jets (parked, parked as cars, or flying right now)."""
    out = {"car": {}, "heli": {}, "jet": {}}
    for c in world_cars.values():
        if c["owner"] == ul: out["car"][c["m"]] = out["car"].get(c["m"], 0) + 1
    for v in world_parked.values():
        if v["own"] == ul: out[v["k"]][v["m"]] = out[v["k"]].get(v["m"], 0) + 1
    for q in world_players.values():
        if q["name"].lower() == ul:
            for k in ("heli", "jet"):
                if q.get(k): out[k][q[k]["m"]] = out[k].get(q[k]["m"], 0) + 1
    return out
def _veh_total(ul): return sum(sum(d.values()) for d in _veh_counts(ul).values())

def _veh_spot_free(x, z, r):
    for c in world_cars.values():
        if (c["x"] - x) ** 2 + (c["z"] - z) ** 2 < r * r: return False
    for v in world_parked.values():
        if (v["x"] - x) ** 2 + (v["z"] - z) ** 2 < r * r: return False
    return True

def _veh_footprint_clear(x, y, z, yawb, length, width, height):
    a = yawb / 256.0 * 2 * math.pi
    fx, fz, rx, rz = -math.sin(a), -math.cos(a), math.cos(a), -math.sin(a)
    y0, y1 = int(math.floor(y + 0.05)), int(math.floor(y + height + 0.5))
    for s in range(-int(length / 2) - 1, int(length / 2) + 2):
        for w in range(-int(width / 2) - 1, int(width / 2) + 2):
            bx, bz = int(math.floor(x + fx * s + rx * w)), int(math.floor(z + fz * s + rz * w))
            if not world_in_bounds(bx, bz): return False
            for by in range(y0, y1 + 1):
                if world_get(bx, by, bz): return False
    return True

def _veh_dims(kind, spec):
    """length, width, height and how much room to leave between two parked vehicles."""
    if kind == "car": return spec[3], spec[4], spec[5], 6.0
    if kind == "jet": return spec[4], spec[5], spec[6], max(spec[4], spec[5]) + 3.0
    return spec[4] * 2.0 + 1.0, spec[5] * 2.0 + 1.0, spec[6] + 1.0, spec[5] * 2.0 + 4.0

VEH_ANGLES = (0.0, 0.7, -0.7, 1.4, -1.4, 2.1, -2.1, 3.14)               # straight ahead first, then fanning out round the player
def _veh_find_spot(me, kind, spec, angles=VEH_ANGLES):
    """Open flat ground in front of the player where this vehicle fits and nothing else is parked. Returns (x, y, z, yaw byte) or None."""
    ln, wd, ht, gap = _veh_dims(kind, spec)
    base = me["yaw"] / 256.0 * 2 * math.pi
    for ao in angles:
        a = base + ao; yb = int(me["yaw"]) & 255                              # it always faces the way the buyer does
        for dist in (ln / 2 + 3.0, ln / 2 + 6.0, ln / 2 + 10.0, ln / 2 + 16.0, ln / 2 + 24.0, ln / 2 + 34.0):
            sx, sz = me["x"] - math.sin(a) * dist, me["z"] - math.cos(a) * dist
            g = _w_car_ground(sx, me["y"], sz, 6)
            if g is None or abs(g - me["y"]) > 2.0: continue
            if _veh_spot_free(sx, sz, gap) and _veh_footprint_clear(sx, g + 0.03, sz, yb, ln, wd, ht):
                return (sx, (g + 0.03) if kind == "car" else float(round(g)), sz, yb)
    return None

def _veh_exit_spot(x, y, z, yawb, d):
    a = yawb / 256.0 * 2 * math.pi
    for side in (1.0, -1.0):
        spot = _w_find_spot(x + math.cos(a) * side * d, y, z - math.sin(a) * side * d)
        if spot: return spot
    return _w_find_spot(x, y, z) or (x, y, z)

async def _veh_buy(me, kind, mid):
    """Buy a vehicle: it is put down in front of you, parked, ready to get into."""
    table = CARS if kind == "car" else JETS if kind == "jet" else HELIS
    spec = table[mid]; ul = me["name"].lower()
    if (me.get("car") or me.get("ride")) or me.get("heli") or me.get("jet") or me.get("drone"):
        return await _w_sys(me, "Get out of your vehicle first: the new one is put down next to you.")
    if _veh_total(ul) >= MAX_VEHICLES: return await _w_sys(me, f"You already have {MAX_VEHICLES} vehicles, the most you can own. Crash one first.")
    if kind == "car" and len(world_cars) >= CAR_MAX: return await _w_sys(me, "The world is full of cars right now. Try again later.")
    spot = _veh_find_spot(me, kind, spec)
    if spot is None: return await _w_sys(me, f"No room for a {spec[0]} here. Find some open ground (a car needs a few blocks, a helicopter its rotor span, a jet its wings).")
    if not spend_pb(me["name"], spec[1]): return await _w_sys(me, f"A {spec[0]} costs {spec[1]:,} PlaceBux.")
    x, y, z, yb = spot                                                          # no await between paying and receiving
    if kind == "car": _veh_make_car(ul, mid, x, y, z, yb); _veh_touch()
    else: await _veh_park(kind, mid, ul, me["name"], x, y, z, yb)
    await save_place_bucks(); await push_pb_update(me["name"]); await _w_send_inv(me)
    await _w_sys(me, f"Bought a {spec[0]}. It is parked just in front of you: walk up to it and press F to " + ("get in." if kind == "car" else "fly it.") + " It stays where you leave it until it is destroyed.")

async def _veh_migrate(me):
    """People who bought vehicles when they lived in an inventory get them put down around them, once."""
    ul = me["name"].lower(); inv = world_inv.get(ul)
    if not inv: return
    placed = 0; angles = VEH_ANGLES
    for kind, table in (("car", CARS), ("jet", JETS), ("heli", HELIS)):
        legacy = inv.get(kind)
        if not isinstance(legacy, dict) or not legacy: continue
        wear = {}
        if kind == "car" and isinstance(inv.get("cwear"), dict):
            for m, l in inv["cwear"].items():
                l = [l] if isinstance(l, dict) else l
                if isinstance(l, list): wear[m] = [w for w in l if isinstance(w, dict)]
        for mid in list(legacy):
            if mid not in table: legacy.pop(mid, None); continue
            for _ in range(_inv_count(ul, kind, mid)):
                if _veh_total(ul) >= MAX_VEHICLES: break
                spot = _veh_find_spot(me, kind, table[mid], angles)
                if spot is None: break
                x, y, z, yb = spot
                if kind == "car":
                    w = (wear.get(mid) or [None]).pop(0) if wear.get(mid) else None
                    _veh_make_car(ul, mid, x, y, z, yb, (w or {}).get("dmg", 0.0), (w or {}).get("dents"), (w or {}).get("lost", 0))
                else: await _veh_park(kind, mid, ul, me["name"], x, y, z, yb)
                _inv_take(ul, kind, mid); placed += 1
        if not inv.get(kind): inv.pop(kind, None)
        if kind == "car": inv["cwear"] = wear if any(wear.values()) else {}
        if kind == "car" and not inv.get("cwear"): inv.pop("cwear", None)
    if placed:
        _inv_touch(); _veh_touch()
        await _w_send_inv(me)
        await _w_sys(me, f"Vehicles are not kept in an inventory any more. Your {placed} vehicle{'s are' if placed != 1 else ' is'} parked around you now, and stay where they are until destroyed.")

CAR_SEATS = {"yaris": 4, "civic": 4, "f150": 5, "c5": 2, "m3": 4, "911": 4, "cls63": 4, "aventador": 2}     # seats in each model, the driver's included
SEAT_SPOTS = [(0.55, 0.0), (-0.55, -1.0), (0.55, -1.0), (0.0, -1.0)]                                       # where each passenger's picture sits in the car (right, forward)
def _w_car_seats(car): return CAR_SEATS.get(car["m"], 4)
def _w_car_riders(car): return [q for q in (world_players.get(i) for i in car.get("pass", [])) if q is not None]
def _w_car_riders_place(car):
    fx, fz, rx, rz = _w_car_dir(car["yaw"])
    for n, q in enumerate(_w_car_riders(car)):
        sr, sf = SEAT_SPOTS[n % len(SEAT_SPOTS)]
        q["x"], q["y"], q["z"] = car["x"] + rx * sr + fx * sf, car["y"], car["z"] + rz * sr + fz * sf
        q["q"] = (int(q["x"] * 16), int(q["y"] * 16), int(q["z"] * 16)); q["ver"] += 1; q["last_t"] = time.monotonic(); q["hb"] = 6.0; q["low"] = q["y"]; q["gt"] = q["last_t"]

def _w_car_exit_spot(car):
    fx, fz, rx, rz = _w_car_dir(car["yaw"]); spec = CARS[car["m"]]
    for side in (1.0, -1.0, 0.0):
        sx, sz = car["x"] + rx * side * (spec[4] / 2 + 1.1) - fx * (side == 0.0) * (spec[3] / 2 + 1.0), car["z"] + rz * side * (spec[4] / 2 + 1.1) - fz * (side == 0.0) * (spec[3] / 2 + 1.0)
        spot = _w_find_spot(sx, car["y"], sz)
        if spot: return spot
    return _w_find_spot(car["x"], car["y"], car["z"]) or (car["x"], car["y"], car["z"])

async def _w_car_ride(me, car):
    """Get in a car somebody else is driving, as a passenger (a short tap of F; holding F hijacks the car instead)."""
    if me.get("car") or me.get("ride") or me.get("heli") or me.get("jet") or me.get("drone"): return
    if (car["x"] - me["x"]) ** 2 + (car["z"] - me["z"]) ** 2 > CAR_ENTER_RANGE ** 2 or abs(car["y"] - me["y"]) > 3.0:
        await _w_sys(me, "You are too far from the car."); return
    drv = next((q for q in world_players.values() if q["id"] == car.get("driver")), None)
    if drv is None:
        await _w_sys(me, "Nobody is driving that car. Hold F to take it."); return
    if car.get("v", 0.0) > CAR_HIJACK_MAX_SPEED:
        await _w_sys(me, "It is going too fast to jump in."); return
    riders = car.setdefault("pass", [])
    if len(riders) + 1 >= _w_car_seats(car):
        await _w_sys(me, "That car is full."); return
    riders.append(me["id"]); me["ride"] = car["id"]; me["armed"] = False; me["grap"] = None
    _w_car_riders_place(car)
    await _w_send(me, {"t": "rstart", "id": car["id"], "m": car["m"], "seat": len(riders), "by": drv["name"]})
    await _w_send_inv(me)
    await _w_sys(me, f"You are riding in {drv['name']}'s {CARS[car['m']][0]}. Press F to get out.")
    await _w_sys(drv, f"{me['name']} got in your car ({len(riders) + 1}/{_w_car_seats(car)} seats).")

async def _w_car_unride(me, forced=False, why=""):
    car = world_cars.get(me.get("ride")); me["ride"] = None
    if car and me["id"] in car.get("pass", []): car["pass"].remove(me["id"])
    spot = _w_car_exit_spot(car) if car else (me["x"], me["y"], me["z"])
    now = time.monotonic()
    me["x"], me["y"], me["z"] = spot
    me["low"] = spot[1]; me["gt"] = now; me["hb"] = 6.0; me["last_t"] = now; me["q"] = (int(spot[0] * 16), int(spot[1] * 16), int(spot[2] * 16)); me["ver"] += 1
    await _w_send(me, {"t": "rend", "x": spot[0], "y": spot[1], "z": spot[2], "forced": bool(forced), "why": why or ""})
    await _w_send_inv(me)

async def _w_car_riders_out(car, why=""):
    for q in list(_w_car_riders(car)): await _w_car_unride(q, True, why)
    car["pass"] = []

async def _w_car_try_enter(me, car, confirm):
    """Get into a car: yours at once, anybody else's by hijacking it (hold F for a moment; whoever is at the wheel is pulled out)."""
    now = time.monotonic()
    if (me.get("car") or me.get("ride")) or me.get("heli") or me.get("jet") or me.get("drone"): return
    if (car["x"] - me["x"]) ** 2 + (car["z"] - me["z"]) ** 2 > CAR_ENTER_RANGE ** 2 or abs(car["y"] - me["y"]) > 3.0:
        await _w_sys(me, "You are too far from the car."); return
    mine = car["owner"] == me["name"].lower()
    if car.get("driver") is None and mine:
        await _w_car_enter(me, car); return
    if car.get("v", 0.0) > CAR_HIJACK_MAX_SPEED:
        await _w_sys(me, "It is going too fast to jump in."); return
    if not confirm:
        me["hijack"] = (car["id"], now + CAR_HIJACK_MS / 1000.0)
        await _w_send(me, {"t": "chj", "id": car["id"], "ms": CAR_HIJACK_MS}); return
    hj = me.get("hijack")
    if not hj or hj[0] != car["id"] or now < hj[1] - 0.05:
        await _w_sys(me, "Hold F a little longer."); return
    me["hijack"] = None
    victim = next((q for q in world_players.values() if q["id"] == car.get("driver")), None)
    if victim and victim is not me:
        await _w_car_exit(victim, forced=True, why=f"{me['name']} hijacked your car!")
        await _w_sys(victim, f"{me['name']} hijacked your {CARS[car['m']][0]}!")
    own = _w_find(car["owner"])
    if own and own is not me and own is not victim: await _w_sys(own, f"{me['name']} is driving your {CARS[car['m']][0]}!")
    await _w_car_enter(me, car)
    await _w_sys(me, f"You hijacked {car['owner']}'s {CARS[car['m']][0]}. Press F to get out.")

async def _w_drone_hurt(p, dmg, pt, bounce=None, impact=True):
    """Take health off a drone. Returns True if that broke it. A drone that survives an impact is put at the point it hit (and knocked back)."""
    dr = p.get("drone")
    if not dr or dmg <= 0: return False
    now = time.monotonic()
    if impact:
        if now - dr.get("hit_t", 0.0) < DRONE_HIT_GAP: return False
        dr["hit_t"] = now
    dr["hp"] = dr.get("hp", DRONE_HP) - dmg
    if dr["hp"] <= 0:
        await _w_drone_crash(p, pt); return True
    msg = {"t": "dhp", "hp": round(dr["hp"], 1)}
    if impact:
        dr["x"], dr["y"], dr["z"] = pt
        dr["v"] = 0.0; dr["ver"] += 1
        msg.update({"x": pt[0], "y": pt[1], "z": pt[2], "v": [round(c, 2) for c in (bounce or (0.0, 0.0, 0.0))]})
    await _w_send(p, msg)
    return False

async def _w_drone_ram(p, pt):
    """The drone hit a player at speed: it explodes, and anyone standing in the blast is blown up and respawns at the spawn area."""
    px, py, pz = pt
    victims = [v for v in world_players.values() if v is not p and not v.get("heli") and not v.get("jet") and time.monotonic() >= v.get("protect", 0.0)
               and (v["x"] - px) ** 2 + (v["y"] + 0.9 - py) ** 2 + (v["z"] - pz) ** 2 < DRONE_RAM_RADIUS ** 2]
    await _w_drone_crash(p, pt)
    await _w_broadcast({"t": "bs", "e": [round(px, 2), round(py, 2), round(pz, 2)], "d": [], "s": 1.1}, near=(int(px), int(pz)))
    for v in victims:
        v["protect"] = time.monotonic() + DRONE_PROTECT
        spot = _w_pick_spawn()
        await _w_teleport(v, spot[0], spot[1], spot[2])
        await _w_sys(v, f"{p['name']}'s drone blew you up.")
        await _w_broadcast({"t": "sys", "text": f"{v['name']} was blown up by {p['name']}'s drone."}, exclude=v["id"])
    if victims: await _w_sys(p, "Direct hit!")

async def _w_hazards():
    """Every tick: a drone caught in a helicopter's downwash or behind a jet's exhaust is damaged while it stays there."""
    drones = [p for p in world_players.values() if p.get("drone")]
    if not drones: return
    for p in drones:
        dr = p["drone"]; rate = 0.0
        for q in world_players.values():
            if q is p: continue
            h = q.get("heli")
            if h:
                sp = HELIS[h["m"]]; reach = sp[5] * 1.3
                dx, dz, dy = dr["x"] - h["x"], dr["z"] - h["z"], dr["y"] - h["y"]
                dist = math.hypot(dx, dz)
                if dist < reach and -14.0 < dy < sp[6] + 1.0: rate += 22.0 * (1.0 - 0.6 * dist / reach)
                continue
            j = q.get("jet")
            if j and j.get("v", 0.0) > 8.0:
                ang = j["yaw"] / 256.0 * 2 * math.pi; pit = (j["pitch"] - 128) / 127.0 * math.pi / 2
                fx, fy, fz = -math.sin(ang) * math.cos(pit), math.sin(pit), -math.cos(ang) * math.cos(pit)
                rx, ry, rz = dr["x"] - j["x"], dr["y"] - (j["y"] + 1.5), dr["z"] - j["z"]
                along = -(rx * fx + ry * fy + rz * fz)
                if 1.0 < along < 16.0:
                    perp2 = rx * rx + ry * ry + rz * rz - along * along
                    if perp2 < (2.5 + along * 0.2) ** 2: rate += 40.0 * (1.0 - along / 16.0)
        if rate > 0:
            await _w_drone_hurt(p, rate * 0.1, (dr["x"], dr["y"], dr["z"]), impact=False)

def _w_flyer(p):
    """A flying vehicle as a sphere: (x, y, z, radius) around its middle, or None."""
    d = p.get("drone")
    if d: return (d["x"], d["y"], d["z"], 0.6, 0.0)
    h = p.get("heli")
    if h:
        sp = HELIS[h["m"]]; return (h["x"], h["y"] + sp[6] * 0.5, h["z"], max(2.0, sp[5] * 0.75), sp[6] * 0.5)
    j = p.get("jet")
    if j:
        sp = JETS[j["m"]]; return (j["x"], j["y"] + sp[6] * 0.4, j["z"], max(3.0, max(sp[4], sp[5]) * 0.4), sp[6] * 0.4)
    return None

async def _w_destroy(p, pt):
    if p.get("drone"): await _w_drone_crash(p, pt)
    elif p.get("heli"): await _w_heli_end(p, True, pt)
    elif p.get("jet"): await _w_jet_end(p, True, pt)

async def _w_midair(p, prev):
    """Two aircraft (drone, helicopter or jet) that meet in the air destroy each other. Checked along the path the mover just flew."""
    a = _w_flyer(p)
    if not a: return
    cx, cy, cz, ar, oy = a
    px, py, pz = prev
    for q in list(world_players.values()):
        if q is p: continue
        b = _w_flyer(q)
        if not b: continue
        for t in (0.25, 0.5, 0.75, 1.0):
            sx, sy, sz = px + (cx - px) * t, py + oy + (cy - oy - py) * t, pz + (cz - pz) * t
            if (sx - b[0]) ** 2 + (sy - b[1]) ** 2 + (sz - b[2]) ** 2 < (ar + b[3]) ** 2:
                pa, pb = (cx, cy - oy, cz), (b[0], b[1] - b[4], b[2])
                await _w_sys(p, "Mid-air collision!"); await _w_sys(q, "Mid-air collision!")
                if p.get("drone") and q.get("drone"):
                    dmg = 25.0 + 0.6 * (p["drone"].get("v", 0.0) + q["drone"].get("v", 0.0))
                    ax, ay, az = pa[0] - pb[0], pa[1] - pb[1], pa[2] - pb[2]; ln = math.sqrt(ax * ax + ay * ay + az * az) or 1.0
                    kx, ky, kz = ax / ln * 6.0, ay / ln * 6.0, az / ln * 6.0
                    await _w_drone_hurt(q, dmg, pb, bounce=(-kx, -ky, -kz))
                    await _w_drone_hurt(p, dmg, pa, bounce=(kx, ky, kz))
                    return
                await _w_destroy(q, pb)
                await _w_destroy(p, pa)
                return

def _w_heli_clear(x, y, z, spec):
    """Room for the whole helicopter standing with its skids at y: the body (out to its nose or tail) up to the rotor, and the rotor's disc."""
    rb, rr, top = spec[4], spec[5], spec[6]
    R = int(math.ceil(max(rb, rr)))
    cx, cz = int(math.floor(x)), int(math.floor(z))
    y0, y1 = int(math.floor(y + 0.05)), int(math.floor(y + top))
    r0, r1 = int(math.floor(y + top - 0.4)), int(math.floor(y + top + 0.3))
    for bx in range(cx - R, cx + R + 1):
        for bz in range(cz - R, cz + R + 1):
            d = math.hypot(bx + 0.5 - x, bz + 0.5 - z)
            if d > max(rb, rr) + 0.7: continue
            if not world_in_bounds(bx, bz): return False
            if d <= rb + 0.5:
                for by in range(y0, y1 + 1):
                    if world_get(bx, by, bz): return False
            if d <= rr:
                for by in range(r0, r1 + 1):
                    if world_get(bx, by, bz): return False
    return True

def _w_heli_move(p, x, y, z, yaw, pitch, roll, now):
    """One position report from a flying helicopter. Returns ("ok", None), ("reject", None) or ("crash", (x, y, z))."""
    h = p["heli"]; spec = HELIS[h["m"]]
    dt = min(max(now - h["t"], 0.0), 2.0)
    h["hb"] = min(h["hb"] + spec[2] * 1.3 * dt, HELI_BURST)
    fx, fy, fz = int(math.floor(x)), int(math.floor(y)), int(math.floor(z))
    if not world_in_bounds(fx, fz) or y < 0.5 or y > HELI_MAX_Y: return ("reject", None)
    dx, dy, dz = x - h["x"], y - h["y"], z - h["z"]
    if dy > spec[3] * 1.6 * max(dt, 0.05) + 1.0: return ("reject", None)                  # climbing faster than the engine allows
    dist = math.sqrt(dx * dx + dy * dy + dz * dz)
    if dist > h["hb"] + 1.0: return ("reject", None)
    h["hb"] = max(0.0, h["hb"] - dist)
    speed = dist / max(dt, 0.03)
    h["t"] = now
    hit = None
    if dist > 1e-6: hit = _w_ray(h["x"], h["y"] + 0.5, h["z"], dx / dist, dy / dist, dz / dist, dist)      # no flying through walls
    if hit is None and world_get(fx, int(math.floor(y + 0.5)), fz): hit = ((fx, fy, fz), dist)
    if hit is not None:
        if speed >= HELI_CRASH_SPEED or h.get("v", 0.0) >= HELI_CRASH_SPEED * 1.5:
            t = max(0.0, hit[1] - 0.01)
            if dist > 1e-6: return ("crash", (h["x"] + dx / dist * t, h["y"] + dy / dist * t, h["z"] + dz / dist * t))
            return ("crash", (h["x"], h["y"], h["z"]))
        return ("reject", None)
    h["x"], h["y"], h["z"], h["yaw"], h["pitch"], h["roll"] = x, y, z, yaw, pitch, roll
    h["v"] = max(speed, h.get("v", 0.0) * 0.5)
    h["ver"] += 1
    p["x"], p["y"], p["z"] = x, y, z                                      # the pilot travels with the helicopter
    p["last_t"] = now; p["q"] = (int(x * 16), int(y * 16), int(z * 16))
    return ("ok", None)

async def _w_heli_end(p, crashed, wreck_at=None):
    """The flight is over. A crash destroys the helicopter for good (it is deleted from the inventory); a normal landing keeps it."""
    h = p.get("heli")
    if not h: return
    p["heli"] = None
    now = time.monotonic()
    p["heli_ready"] = now + HELI_COOLDOWN
    px, py, pz = (wreck_at if wreck_at else (h["x"], h["y"], h["z"]))
    if crashed:
        spot = _w_find_spot(px, py, pz) or _w_pick_spawn()                                  # destroyed: gone for good
        await _w_teleport(p, spot[0], spot[1], spot[2])
        await _w_broadcast({"t": "hx", "id": p["id"], "m": h["m"], "x": round(px, 2), "y": round(py, 2), "z": round(pz, 2)}, near=(int(px), int(pz)))
        spec = HELIS[h["m"]]
        await _w_explode((int(math.floor(px)), int(math.floor(py + 1)), int(math.floor(pz))), px, py + 1, pz, radius=HELI_CRASH_RADIUS + spec[5] * 0.25, scale=1.0)
    else:
        await _veh_park("heli", h["m"], p["name"].lower(), p["name"], px, py, pz, h["yaw"])
        px, py, pz = _veh_exit_spot(px, py, pz, h["yaw"], 4.0)
        p["x"], p["y"], p["z"] = px, py, pz
        p["low"] = py; p["gt"] = now; p["hb"] = 6.0; p["last_t"] = now; p["q"] = (int(px * 16), int(py * 16), int(pz * 16)); p["ver"] += 1
    await _w_send(p, {"t": "hend", "crash": bool(crashed), "m": h["m"], "x": p["x"], "y": p["y"], "z": p["z"]})
    await _w_send_inv(p)
    await _w_broadcast({"t": "hr", "id": p["id"], "on": False}, exclude=p["id"])

def _w_heli_landed(x, gy, z):
    """Resting on the ground? Any solid block under the skids counts (they can be wide, and the middle may overhang an edge)."""
    cx, cz = int(math.floor(x)), int(math.floor(z))
    return any(world_get(cx + a, int(gy) - 1, cz + c) for a in range(-2, 3) for c in range(-2, 3))

def _w_find(name):
    pid = world_by_name.get(str(name).strip().lower())
    return world_players.get(pid) if pid is not None else None

def _w_pick_spawn():
    """A random point within WORLD_SPAWN_RADIUS blocks of the spawn centre where the whole body fits, preferring one that stands on something."""
    cx, cy, cz = WORLD_SPAWN
    best = None
    for _ in range(12):
        ang = random.uniform(0, 2 * math.pi); rad = WORLD_SPAWN_RADIUS * math.sqrt(random.random())      # sqrt: even spread over the disc
        spot = _w_find_spot(cx + rad * math.cos(ang), cy, cz + rad * math.sin(ang))
        if spot is None: continue
        best = spot
        if _w_supported(*spot): break
    return best if best is not None else (cx, cy, cz)

# Signs: anyone can leave a short message standing in the world. Free, saved, at most WORLD_SIGNS_EACH per person and WORLD_SIGNS_MAX overall (the oldest go first).
WORLD_SIGNS_EACH = 8
WORLD_SIGNS_MAX = 400
world_signs = {}                      # id -> {"id", "x", "y", "z", "yaw", "text", "by" (display name), "own" (lower case)}
world_sign_next = [1]
async def _w_earn_for_block(me, x, y, z, prev, c):
    """Placing a block in EzWorld counts like placing a pixel in a lobby: it adds to the lifetime count (levels) and earns PlaceBux. Only a block put in empty space counts, and the same
    spot does not count again for 30 seconds, so breaking and re-placing one block over and over earns nothing."""
    if c == 0 or prev != 0: return
    now = time.monotonic(); cells = me.setdefault("earn_cells", {}); key = (x, y, z)
    if now - cells.get(key, -1e9) < 30.0: return
    cells[key] = now
    if len(cells) > 600:
        for k in [k for k, t in cells.items() if now - t > 30.0]: del cells[k]
    ul = me["name"].lower(); old = int(lifetime_pixels.get(ul, 0))
    await award_pixel_placement(me["name"], 1)
    new = int(lifetime_pixels.get(ul, 0))
    if now - me.get("earn_sent", 0.0) >= 2.0 or new // 1000 != old // 1000:      # tell the page now and then, and at once on a new level
        me["earn_sent"] = now
        await _w_send(me, {"t": "earn", "px": new})

GRAPPLE_RANGE = 70.0
GRAPPLE_SPEED = 36.0                  # b/s the movement check allows while hooked
GRAPPLE_MAX_TIME = 9.0
async def _w_grapple(me, data):
    """Hook on (the player says where, the server checks there is a block there in reach and in sight) or hook off. While hooked the movement check allows fast, high movement, and
    for a few seconds after, until they are standing again, because a swing ends in the air."""
    now = time.monotonic()
    if not bool(data.get("on")):
        if me.get("grap"): me["grap"] = None; me["grap_grace"] = now + 8.0
        return
    if not _inv_grapple(me["name"]): return await _w_sys(me, "You do not own a grappling hook. Buy one in the shop (B).")
    if (me.get("car") or me.get("ride")) or me.get("heli") or me.get("jet") or me.get("drone"): return
    if not check_rate_limit(me["name"], "world_grap", 8, 10): return
    try: ax, ay, az = float(data.get("x")), float(data.get("y")), float(data.get("z"))
    except (TypeError, ValueError): return
    if not all(math.isfinite(v) for v in (ax, ay, az)): return
    ex, ey, ez = me["x"], me["y"] + 1.6, me["z"]
    d = math.sqrt((ax - ex) ** 2 + (ay - ey) ** 2 + (az - ez) ** 2)
    if d > GRAPPLE_RANGE + 2.0 or d < 1.0: return await _w_send(me, {"t": "gno"})
    if not world_get(int(math.floor(ax)), int(math.floor(ay)), int(math.floor(az))): return await _w_send(me, {"t": "gno"})
    hit = _w_ray(ex, ey, ez, (ax - ex) / d, (ay - ey) / d, (az - ez) / d, d + 0.2)
    if hit is not None and hit[1] < d - 1.6: return await _w_send(me, {"t": "gno"})      # something is in the way
    me["grap"] = {"x": ax, "y": ay, "z": az, "until": now + GRAPPLE_MAX_TIME}
    me["grap_grace"] = now + GRAPPLE_MAX_TIME + 8.0

async def _w_sign_save():
    try: await db_save("store", "world_signs", list(world_signs.values()))
    except Exception as e: print(f"signs save failed: {e}")
def _w_sign_public(s): return {"id": s["id"], "x": s["x"], "y": s["y"], "z": s["z"], "yaw": s["yaw"], "text": s["text"], "by": s["by"]}
async def _w_sign_place(me, data):
    if (me.get("car") or me.get("ride")) or me.get("heli") or me.get("jet") or me.get("drone"): return await _w_sys(me, "Get out of your vehicle to leave a sign.")
    if not check_rate_limit(me["name"], "world_sign", 4, 30): return await _w_sys(me, "Slow down: you are placing signs too fast.")
    text = re.sub(r"\s+", " ", re.sub(r"[\x00-\x1f\x7f]", " ", str(data.get("text") or ""))).strip()[:90]
    if not text: return await _w_sys(me, "Usage: /sign [what the sign says]")
    try: yaw = float(data.get("yaw") or 0.0)
    except (TypeError, ValueError): yaw = 0.0
    if not math.isfinite(yaw): yaw = 0.0
    ul = me["name"].lower(); mine = [s for s in world_signs.values() if s["own"] == ul]
    if len(mine) >= WORLD_SIGNS_EACH: return await _w_sys(me, f"You already have {WORLD_SIGNS_EACH} signs standing. Use /unsign next to one to pick it up.")
    sx, sz = me["x"] - math.sin(yaw) * 1.5, me["z"] - math.cos(yaw) * 1.5
    fy = _w_free_y(sx, me["y"], sz)
    if fy is None or abs(fy - me["y"]) > 3: sx, sz, fy = me["x"], me["z"], me["y"]
    while len(world_signs) >= WORLD_SIGNS_MAX:
        oldest = min(world_signs); world_signs.pop(oldest); await _w_broadcast({"t": "signdel", "id": oldest})
    sid = world_sign_next[0]; world_sign_next[0] += 1
    s = world_signs[sid] = {"id": sid, "x": round(sx, 2), "y": round(float(fy), 2), "z": round(sz, 2), "yaw": round(yaw, 3), "text": text, "by": me["name"], "own": ul}
    await _w_broadcast(dict(_w_sign_public(s), t="sign"))
    await _w_sign_save()
    await _w_sys(me, f"Sign placed ({len(mine) + 1}/{WORLD_SIGNS_EACH}). Type /unsign next to it to pick it up.")
async def _w_sign_remove(me):
    near, bd = None, 8.0 * 8.0
    for s in world_signs.values():
        d = (s["x"] - me["x"]) ** 2 + (s["z"] - me["z"]) ** 2 + (s["y"] - me["y"]) ** 2
        if d < bd: near, bd = s, d                                              # anybody can pick up any sign
    if near is None: return await _w_sys(me, "There is no sign within 8 blocks.")
    world_signs.pop(near["id"], None)
    await _w_broadcast({"t": "signdel", "id": near["id"]})
    await _w_sign_save()
    await _w_sys(me, "Sign picked up." if near["own"] == me["name"].lower() else f"Picked up {near['by']}'s sign.")

async def _w_command(p, text):
    parts = text[1:].split()
    cmd = parts[0].lower() if parts else ""
    args = parts[1:]
    now = time.time()
    if cmd == "sign": return await _w_sign_place(p, {"text": " ".join(args), "yaw": 0.0})
    if cmd == "unsign": return await _w_sign_remove(p)
    if cmd == "tpa":
        if not args: return await _w_sys(p, "Usage: /tpa [player name]")
        t = _w_find(args[0])
        if not t: return await _w_sys(p, f"{args[0]} is not in EzWorld right now.")
        if t is p: return await _w_sys(p, "You cannot teleport to yourself.")
        world_tpa[t["name"].lower()] = {"from": p["name"], "t": now}
        await _w_sys(p, f"Teleport request sent to {t['name']}. It expires in {WORLD_TPA_SECONDS} seconds.")
        await _w_sys(t, f"{p['name']} wants to teleport to you. Type /tpaccept to allow or /tpdeny to refuse.")
    elif cmd in ("tpaccept", "tpdeny"):
        req = world_tpa.get(p["name"].lower())
        if not req or now - req["t"] > WORLD_TPA_SECONDS:
            world_tpa.pop(p["name"].lower(), None)
            return await _w_sys(p, "You have no teleport request.")
        world_tpa.pop(p["name"].lower(), None)
        src = _w_find(req["from"])
        if not src: return await _w_sys(p, f"{req['from']} left EzWorld.")
        if cmd == "tpdeny":
            await _w_sys(p, f"Denied {src['name']}'s request.")
            await _w_sys(src, f"{p['name']} denied your teleport request.")
        else:
            await _w_teleport(src, p["x"], p["y"], p["z"])
            await _w_sys(p, f"{src['name']} teleported to you.")
            await _w_sys(src, f"Teleported to {p['name']}.")
    elif cmd == "goto":
        try:
            if len(args) != 3: raise ValueError
            gx, gy, gz = (float(a) for a in args)
            if not all(abs(v) < 1e6 for v in (gx, gy, gz)): raise ValueError
        except ValueError:
            return await _w_sys(p, "Usage: /goto [x] [y] [z]")
        gx, gy, gz = _w_clamp_pos(gx, gy, gz)
        fy = _w_free_y(gx, gy, gz)
        if fy is None: return await _w_sys(p, "There is no free space at that spot.")
        await _w_teleport(p, gx, fy, gz)
        await _w_sys(p, f"Teleported to {gx:.1f} {fy:.1f} {gz:.1f}.")
    elif cmd == "spawn":
        if not check_rate_limit(p["name"], "world_spawn", 3, 10): return await _w_sys(p, "Slow down.")
        spot = _w_pick_spawn()
        await _w_teleport(p, spot[0], spot[1], spot[2])
        await _w_sys(p, "Teleported to spawn.")
    elif cmd == "unstuck":
        if not check_rate_limit(p["name"], "world_unstuck", 3, 10): return await _w_sys(p, "Slow down.")
        spot = _w_find_spot(p["x"], p["y"], p["z"])
        if not spot: return await _w_sys(p, "Could not find free space nearby. Try /goto 0 41 0.")
        await _w_teleport(p, spot[0], spot[1], spot[2])
        await _w_sys(p, "Moved you to the nearest free spot.")
    elif cmd == "help":
        await _w_sys(p, "Commands: /tpa [player], /tpaccept, /tpdeny, /goto [x] [y] [z], /spawn, /unstuck, /sign [text] (or press G) to leave a sign, /unsign to pick up the nearest sign (anyone's)")
    else:
        await _w_sys(p, "Unknown command. Try /help.")

async def world_ws_handler(request):
    global world_next_id, world_tick_task
    _ip = get_client_ip(request)
    if not _ws_acquire(_ip): return web.Response(status=429, text="Too many connections")
    ws = web.WebSocketResponse(max_msg_size=4096, heartbeat=25)
    try: await ws.prepare(request)
    except Exception:
        _ws_release(_ip); raise
    me = None

    async def _deadline():
        await asyncio.sleep(15)
        if not ws.closed and me is None:
            try: await ws.close()
            except Exception: pass
    asyncio.ensure_future(_deadline())
    try:
        async for msg in ws:
            if msg.type == web.WSMsgType.BINARY:
                d = msg.data
                if me is not None and len(d) == 9 and d[0] == 2:
                    if me.get("drone"):
                        _, qx, qy, qz, yaw, pitch = struct.unpack("<BhhhBB", d)
                        dr0 = me["drone"]; prev = (dr0["x"], dr0["y"], dr0["z"])
                        verdict, pt = _w_drone_move(me, qx / 16.0, qy / 16.0, qz / 16.0, yaw, pitch, time.monotonic())
                        if verdict == "crash":
                            dr = me["drone"]; hd = dr.get("hitdir", (0.0, 0.0, 0.0))
                            await _w_drone_hurt(me, (dr.get("hitv", 0.0) - DRONE_CRASH_SPEED) * DRONE_DMG_PER_SPEED + 5.0, pt, bounce=(-hd[0] * 4.0, -hd[1] * 4.0, -hd[2] * 4.0))
                        elif verdict == "ram": await _w_drone_ram(me, pt)
                        elif verdict == "bounce":
                            dr = me["drone"]; await _w_send(me, {"t": "dtp", "x": dr["x"], "y": dr["y"], "z": dr["z"], "v": [round(c, 2) for c in pt]})     # knocked back off the player
                            await _w_drone_hurt(me, 6.0 + dr.get("v", 0.0) * 0.5, (dr["x"], dr["y"], dr["z"]), bounce=pt)
                        elif verdict == "reject":
                            dr = me["drone"]; await _w_send(me, {"t": "dtp", "x": dr["x"], "y": dr["y"], "z": dr["z"]})    # put the camera back where the drone really is
                        elif verdict == "ok": await _w_midair(me, prev)
                if me is not None and len(d) == 10 and d[0] == 3:
                    if me.get("heli"):
                        _, qx, qy, qz, yaw, pitch, roll = struct.unpack("<BhhhBBB", d)
                        h0 = me["heli"]; prev = (h0["x"], h0["y"], h0["z"])
                        verdict, pt = _w_heli_move(me, qx / 16.0, qy / 16.0, qz / 16.0, yaw, pitch, roll, time.monotonic())
                        if verdict == "crash": await _w_heli_end(me, True, pt)
                        elif verdict == "ok": await _w_midair(me, prev)
                        elif verdict == "reject":
                            hh = me["heli"]; await _w_send(me, {"t": "htp", "x": hh["x"], "y": hh["y"], "z": hh["z"]})
                    continue
                if me is not None and len(d) == 10 and d[0] == 5:
                    car = _w_car_by_driver(me)
                    if car:
                        _, qx, qy, qz, yaw, steer, flags = struct.unpack("<BhhhBbB", d)
                        verdict, pt = _w_car_move(me, car, qx / 16.0, qy / 16.0, qz / 16.0, yaw, steer, flags, time.monotonic())
                        if verdict == "crash":
                            cx_, cy_, cz_, spd, ddx, ddz = pt
                            car["x"], car["y"], car["z"] = cx_, cy_, cz_; car["v"] = 0.0; car["ver"] += 1; _w_car_pos_for(me, car)
                            await _w_car_hurt(car, (spd - CAR_CRASH_MIN) * CAR_DMG_PER_SPEED + 2.0, ddx, ddz, (cx_, cy_, cz_))
                            if car["id"] in world_cars: await _w_send(me, {"t": "ctp", "x": cx_, "y": cy_, "z": cz_, "v": [round(-ddx * 3.0, 2), 0.0, round(-ddz * 3.0, 2)]})
                        elif verdict == "reject": await _w_send(me, {"t": "ctp", "x": car["x"], "y": car["y"], "z": car["z"], "v": [0.0, 0.0, 0.0]})
                        else: await _w_car_clash(me, car)
                    continue
                if me is not None and len(d) == 10 and d[0] == 4:
                    if me.get("jet"):
                        _, qx, qy, qz, yaw, pitch, roll = struct.unpack("<BhhhBBB", d)
                        j0 = me["jet"]; prev = (j0["x"], j0["y"], j0["z"])
                        verdict, pt = _w_jet_move(me, qx / 16.0, qy / 16.0, qz / 16.0, yaw, pitch, roll, time.monotonic())
                        if verdict == "crash": await _w_jet_end(me, True, pt)
                        elif verdict == "ok": await _w_midair(me, prev)
                        elif verdict == "reject":
                            jj = me["jet"]; await _w_send(me, {"t": "jtp", "x": jj["x"], "y": jj["y"], "z": jj["z"]})
                    continue
                if me is not None and len(d) == 9 and d[0] == 1 and not me.get("heli") and not me.get("jet") and not me.get("ride"):
                    _, qx, qy, qz, yaw, pitch = struct.unpack("<BhhhBB", d)
                    now = time.monotonic()
                    x, y, z = qx / 16.0, qy / 16.0, qz / 16.0
                    if _w_move_check(me, x, y, z, now):
                        me["x"], me["y"], me["z"], me["yaw"], me["pitch"] = x, y, z, yaw, pitch
                        if (qx, qy, qz) != me["q"]:                     # turning your head sends nothing to anyone: only real movement does
                            me["q"] = (qx, qy, qz); me["ver"] += 1
                        me["last_t"] = now
                    else:
                        me["last_t"] = now
                        await _w_send(me, {"t": "tp", "x": me["x"], "y": me["y"], "z": me["z"]})     # rubber-band back to the last good spot
                continue
            if msg.type != web.WSMsgType.TEXT: continue
            try: data = json.loads(msg.data)
            except Exception: continue
            if not isinstance(data, dict): continue
            t = data.get("t")
            if me is None:
                if t != "auth": continue
                token = data.get("token", "")
                if not _session_user(token):
                    await ws.send_json({"t": "error", "text": "Invalid session"}); await ws.close(); break
                name = sessions[token]
                if is_banned(name) or is_ip_banned(request):
                    await ws.send_json({"t": "error", "text": "You are banned"}); await ws.close(); break
                if autoclick_locked_seconds(name):
                    await ws.send_json({"t": "error", "text": "You were removed for using an autoclicker. Try again later."}); await ws.close(); break
                if len(world_players) >= WORLD_MAX_PLAYERS and _w_find(name) is None:
                    await ws.send_json({"t": "error", "text": "EzWorld is full right now."}); await ws.close(); break
                try: await world_load()
                except Exception:
                    await ws.send_json({"t": "error", "text": "EzWorld could not load right now. Try again in a minute."}); await ws.close(); break
                old = _w_find(name)
                if old:                                         # one connection per player: the old one is dropped
                    try: await old["ws"].send_json({"t": "error", "text": "You joined EzWorld from another tab."}); await old["ws"].close()
                    except Exception: pass
                    world_players.pop(old["id"], None); world_by_name.pop(name.lower(), None)
                    for q in world_players.values(): q["seen"].pop(old["id"], None); q.get("dseen", {}).pop(old["id"], None); q.get("hseen", {}).pop(old["id"], None); q.get("jseen", {}).pop(old["id"], None); q.get("cseen", {}).pop(old["id"], None)
                    await _w_broadcast({"t": "leave", "id": old["id"]})
                sx, fy, sz = _w_pick_spawn()
                pid = world_next_id; world_next_id = world_next_id % 60000 + 1
                me = {"id": pid, "name": name, "ws": ws, "x": sx, "y": fy, "z": sz, "yaw": 0, "pitch": 128, "ver": 1, "q": (int(sx * 16), int(fy * 16), int(sz * 16)), "seen": {}, "tick": 0, "armed": False, "last_fire": 0.0, "drone": None, "drone_ready": 0.0, "dseen": {}, "heli": None, "heli_ready": 0.0, "hseen": {}, "jet": None, "jet_ready": 0.0, "jseen": {}, "car": None, "car_ready": 0.0, "cseen": {}, "hijack": None,
                      "last_t": time.monotonic(), "low": fy, "gt": time.monotonic(), "hb": 6.0, "last_edit": 0.0, "chat_times": []}
                world_players[pid] = me; world_by_name[name.lower()] = pid
                await ws.send_json({"t": "hello", "id": pid, "you": name, "x": sx, "y": fy, "z": sz, "min": WORLD_MIN, "max": WORLD_MAX, "hmax": WORLD_HMAX, "total": _global_online_total(),
                                    "players": [[q["id"], q["name"], q["x"], q["y"], q["z"]] for q in world_players.values() if q is not me]})
                await _w_sys(me, "Welcome to EzWorld! This is a shared 3D world where everyone builds together. Left click breaks a block, right click places one, and you can use all the colors from the 2D canvas. Press W twice quickly to sprint. Type /help to see the chat commands (/unstuck if you ever get stuck). The world is 2000 by 2000 blocks, so /goto is handy for getting around. Anyone can change anything, so build nicely.")
                await _w_send_inv(me)
                if world_signs: await ws.send_json({"t": "signs", "list": [_w_sign_public(s) for s in world_signs.values()]})
                if world_parked: await ws.send_json({"t": "pks", "list": [_veh_pub(v) for v in world_parked.values()]})
                await _w_broadcast({"t": "join", "id": pid, "name": name, "x": sx, "y": fy, "z": sz}, exclude=pid)
                try: await _veh_migrate(me)
                except Exception as e: print(f"vehicle migration failed: {e}", flush=True)
                await _w_broadcast({"t": "online", "total": _global_online_total(), "here": len(world_players)})
                discord_forward_event("world", name, "joined", "EzWorld")
                if world_tick_task is None: world_tick_task = asyncio.ensure_future(world_tick())
                continue
            if t == "chunks":
                lst = data.get("list")
                if not isinstance(lst, list) or not check_rate_limit(me["name"], "world_chunks", 60, 10): continue
                for it in lst[:40]:
                    if isinstance(it, list) and len(it) == 2 and all(isinstance(v, int) and not isinstance(v, bool) for v in it):
                        cx, cz = it
                        if WORLD_MIN >> 4 <= cx <= (WORLD_MAX - 1) >> 4 and WORLD_MIN >> 4 <= cz <= (WORLD_MAX - 1) >> 4:
                            await ws.send_bytes(_w_chunk_frame(cx, cz))
            elif t == "edit":
                if me.get("drone") or me.get("heli") or me.get("jet") or (me.get("car") or me.get("ride")): continue
                x, y, z, c = data.get("x"), data.get("y"), data.get("z"), data.get("c")
                if not all(isinstance(v, int) and not isinstance(v, bool) for v in (x, y, z, c)): continue
                now = time.monotonic()
                why = None
                if now - me["last_edit"] < WORLD_EDIT_GAP: why = "too fast"
                else:
                    why = _w_edit_ok(me, x, y, z, c)
                prev = world_get(x, y, z) if (why is None and world_in_bounds(x, z) and 0 <= y < WORLD_HMAX) else 0
                if why is None and not world_set(x, y, z, c): why = "the world is full"
                if why is None:
                    me["last_edit"] = now
                    world_schedule_save()
                    await _w_broadcast({"t": "b", "d": [x, y, z, c]}, near=(x, z))
                    try: await _w_earn_for_block(me, x, y, z, prev, c)
                    except Exception as e: print(f"ezworld earn failed: {e}")
                else:
                    if why == "the world is full": await _w_sys(me, "The world has reached its block limit.")
                    cur = world_get(x, y, z) if (world_in_bounds(x, z) and 0 <= y < WORLD_HMAX) else 0
                    await _w_send(me, {"t": "b", "d": [x, y, z, cur]})      # tell the client what is really there so it undoes its guess
            elif t == "chat":
                text = str(data.get("text") or "").strip()[:200]
                if not text: continue
                if not check_rate_limit(me["name"], "world_chat", 8, 6):
                    await _w_sys(me, "Slow down!"); continue
                if text.startswith("/"): await _w_command(me, text)
                else:
                    try: print(f"[chat ezworld] {me['name']}: {_logsafe(text)}", flush=True)
                    except Exception: pass
                    reply = None; rt = data.get("reply_to")
                    if isinstance(rt, dict):
                        rfrom, rtext = str(rt.get("from", ""))[:30], str(rt.get("text", ""))[:120]
                        if rfrom and rtext and any(u == rfrom.lower() and tx[:120] == rtext for u, tx in world_recent): reply = {"from": rfrom, "text": rtext}
                    world_recent.append((me["name"].lower(), text)); del world_recent[:-100]
                    nm = me["name"]
                    payload = {"t": "chat", "from": nm, "text": text, "is_vip": is_vip(nm), "rank": get_rank(nm), "clan": get_clan_tag(nm), "name_color": get_name_color(nm), "mid": new_msg_id("world")}
                    if reply: payload["reply_to"] = reply
                    await _w_broadcast(payload)
                    discord_forward("world", nm, text, reply)
            elif t == "slots":
                lst = data.get("list")
                if isinstance(lst, list) and check_rate_limit(me["name"], "world_slots", 20, 10):
                    world_inv.setdefault(me["name"].lower(), {})["slots"] = ([_slot_clean(s) for s in lst[:SLOT_COUNT]] + [""] * SLOT_COUNT)[:SLOT_COUNT]
                    _inv_touch()
            elif t == "grap": await _w_grapple(me, data)
            elif t == "sign": await _w_sign_place(me, data)
            elif t == "unsign": await _w_sign_remove(me)
            elif t == "buy":
                ul = me["name"].lower()
                item = data.get("item")
                if not isinstance(item, str) or not check_rate_limit(me["name"], "world_buy", 30, 60): continue
                if item == "drone_speed":
                    if not _inv_drone(me["name"]): await _w_sys(me, "Buy an FPV drone first."); continue
                    lvl = _inv_dlevel(me["name"])
                    if lvl >= DRONE_MAX_LEVEL: await _w_sys(me, "Your drone is fully upgraded."); continue
                    price = _drone_upg_price(lvl)
                    if not spend_pb(me["name"], price): await _w_sys(me, f"The next speed upgrade costs {price:,} PlaceBux."); continue
                    world_inv.setdefault(ul, {})["dlevel"] = lvl + 1                # no await between paying and receiving
                    await save_place_bucks(); await push_pb_update(me["name"])
                    _inv_touch(); await _inv_save(); await _w_send_inv(me)
                    await _w_sys(me, f"Drone speed level {lvl + 1}: top speed is now {round(45 * _drone_mult(lvl + 1) * 3.6)} km/h." + (" It takes effect on your next flight." if me.get("drone") else "")); continue
                if item in CARS: await _veh_buy(me, "car", item); continue
                if item in JETS: await _veh_buy(me, "jet", item); continue
                if item in HELIS: await _veh_buy(me, "heli", item); continue
                if item == "grapple":
                    if _inv_grapple(me["name"]):
                        await _w_sys(me, "You already own a grappling hook."); continue
                    if not spend_pb(me["name"], GRAPPLE_PRICE):
                        await _w_sys(me, f"A grappling hook costs {GRAPPLE_PRICE:,} PlaceBux."); continue
                    world_inv.setdefault(ul, {})["grapple"] = True               # no await between paying and receiving
                    await save_place_bucks(); await push_pb_update(me["name"])
                    _inv_touch(); await _inv_save(); await _w_send_inv(me)
                    await _w_sys(me, "Bought a grappling hook. Put it on your hotbar, equip it, then hold left click on a block to be pulled to it."); continue
                if item not in ("launcher", "drone"): continue
                if item == "drone":
                    if _inv_drone(me["name"]):
                        await _w_sys(me, "You already own an FPV drone."); continue
                    if not spend_pb(me["name"], DRONE_PRICE):
                        await _w_sys(me, f"An FPV drone costs {DRONE_PRICE:,} PlaceBux."); continue
                    world_inv.setdefault(ul, {})["drone"] = True                  # no await between paying and receiving
                    await save_place_bucks(); await push_pb_update(me["name"])
                    _inv_touch(); await _inv_save()
                    await _w_send_inv(me)
                    await _w_sys(me, "Bought an FPV drone. Press 2 to launch it; W A S D fly, Space goes up, Shift goes down. A hard crash only ends the flight.")
                    continue
                have = _inv_rockets(me["name"])
                if have + ROCKETS_PER_LAUNCHER > ROCKET_MAX_HELD:
                    await _w_sys(me, f"You can carry at most {ROCKET_MAX_HELD} rockets."); continue
                if not spend_pb(me["name"], ROCKET_PRICE):
                    await _w_sys(me, f"A rocket launcher costs {ROCKET_PRICE:,} PlaceBux."); continue
                world_inv.setdefault(ul, {})["rockets"] = have + ROCKETS_PER_LAUNCHER      # no await between paying and receiving
                await save_place_bucks(); await push_pb_update(me["name"])
                _inv_touch(); await _inv_save()
                await _w_send_inv(me)
                await _w_sys(me, f"Bought a rocket launcher with {ROCKETS_PER_LAUNCHER} rockets. Press 1 to equip it.")
            elif t == "equip":
                if me.get("drone") or me.get("heli") or me.get("jet") or (me.get("car") or me.get("ride")):
                    await _w_send_inv(me); continue
                if bool(data.get("on")) and _inv_rockets(me["name"]) <= 0:
                    me["armed"] = False; await _w_sys(me, "You have no rockets. Buy a rocket launcher in the shop.")
                else: me["armed"] = bool(data.get("on"))
                await _w_send_inv(me)
            elif t == "fire":
                now = time.monotonic()
                d = data.get("d")
                if not me.get("armed") or me.get("drone") or me.get("heli") or me.get("jet") or (me.get("car") or me.get("ride")) or now - me["last_fire"] < ROCKET_COOLDOWN: continue
                if _inv_rockets(me["name"]) <= 0:
                    me["armed"] = False; await _w_send_inv(me); continue
                if not (isinstance(d, list) and len(d) == 3 and all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) for v in d)): continue
                ln = math.sqrt(d[0] ** 2 + d[1] ** 2 + d[2] ** 2)
                if ln < 1e-6: continue
                dx, dy, dz = d[0] / ln, d[1] / ln, d[2] / ln
                ox, oy, oz = me["x"], me["y"] + WORLD_EYE, me["z"]
                me["last_fire"] = now
                world_inv[me["name"].lower()]["rockets"] = _inv_rockets(me["name"]) - 1
                if _inv_rockets(me["name"]) <= 0: me["armed"] = False
                _inv_touch()
                hit = _w_ray(ox, oy, oz, dx, dy, dz, ROCKET_RANGE)
                dist = hit[1] if hit else ROCKET_RANGE
                ex, ey, ez = ox + dx * dist, oy + dy * dist, oz + dz * dist
                await _w_broadcast({"t": "rk", "o": [round(ox, 2), round(oy, 2), round(oz, 2)], "e": [round(ex, 2), round(ey, 2), round(ez, 2)], "s": ROCKET_SPEED, "by": me["name"]}, near=(int(ox), int(oz)))
                if hit:
                    asyncio.get_event_loop().call_later(dist / ROCKET_SPEED, lambda c=hit[0], a=ex, b=ey, e=ez, who=me["name"]: asyncio.ensure_future(_w_explode(c, a, b, e, who)))
                await _w_send_inv(me)
            elif t == "drone":
                now = time.monotonic()
                if bool(data.get("on")):
                    if not _inv_drone(me["name"]):
                        await _w_sys(me, "You do not own an FPV drone. Buy one in the shop (B)."); continue
                    if me.get("drone") or me.get("heli") or me.get("jet") or (me.get("car") or me.get("ride")): continue
                    if now < me.get("drone_ready", 0.0):
                        await _w_sys(me, "The drone is recharging."); continue
                    if not _w_supported(me["x"], me["y"], me["z"]):
                        await _w_sys(me, "Stand on the ground to launch the drone."); continue
                    sx, sy, sz = me["x"], me["y"] + 2.3, me["z"]
                    if world_get(int(math.floor(sx)), int(math.floor(sy)), int(math.floor(sz))) or world_get(int(math.floor(sx)), int(math.floor(sy)) + 1, int(math.floor(sz))):
                        await _w_sys(me, "There is no room above you to launch the drone."); continue
                    me["armed"] = False
                    me["drone"] = {"x": sx, "y": sy, "z": sz, "yaw": me["yaw"], "pitch": 128, "t": now, "hb": DRONE_BURST, "v": 0.0, "ver": 1, "hp": DRONE_HP, "hit_t": 0.0, "mult": _drone_mult(_inv_dlevel(me["name"]))}
                    await _w_send(me, {"t": "dstart", "x": sx, "y": sy, "z": sz, "hp": DRONE_HP, "mult": me["drone"]["mult"]})
                    await _w_send_inv(me)
                    await _w_broadcast({"t": "dr", "id": me["id"], "on": True, "x": sx, "y": sy, "z": sz, "name": me["name"]}, exclude=me["id"])
                elif me.get("drone"):
                    await _w_drone_end(me, False)
            elif t == "car":
                act = data.get("a")
                if act == "enter":
                    cid = data.get("id")
                    if isinstance(cid, int) and not isinstance(cid, bool) and cid in world_cars:
                        await _w_car_try_enter(me, world_cars[cid], bool(data.get("confirm")))
                elif act == "ride":
                    cid = data.get("id")
                    if isinstance(cid, int) and not isinstance(cid, bool) and cid in world_cars:
                        await _w_car_ride(me, world_cars[cid])
                elif act == "exit" and me.get("ride"):
                    rc = world_cars.get(me["ride"])
                    if rc and rc.get("v", 0.0) > 6.0 and time.monotonic() - rc["t"] < 0.4:
                        await _w_sys(me, "Wait until the car slows down."); continue
                    await _w_car_unride(me)
                elif act == "exit":
                    car = _w_car_by_driver(me)
                    if not car: continue
                    if car.get("v", 0.0) > 6.0 and time.monotonic() - car["t"] < 0.4:
                        await _w_sys(me, "Slow down before you get out."); await _w_send(me, {"t": "cno"}); continue
                    await _w_car_exit(me)
            elif t == "ccrash":
                car = _w_car_by_driver(me)
                if not car: continue
                v, ddx, ddz = data.get("v"), data.get("dx", 0), data.get("dz", 0)
                if not all(isinstance(c, (int, float)) and not isinstance(c, bool) and math.isfinite(c) for c in (v, ddx, ddz)): continue
                v = min(float(v), CARS[car["m"]][2] * 1.3)
                fx, fy, fz = int(math.floor(car["x"])), int(math.floor(car["y"])), int(math.floor(car["z"]))
                if not any(world_get(fx + a, fy + b, fz + c) for b in range(0, 3) for a in range(-3, 4) for c in range(-3, 4)): continue
                ln = math.hypot(ddx, ddz) or 1.0
                await _w_car_hurt(car, (v - CAR_CRASH_MIN) * CAR_DMG_PER_SPEED + 2.0, ddx / ln, ddz / ln)
            elif t == "ccar":
                car = _w_car_by_driver(me)
                if not car: continue
                cid, cv = data.get("id"), data.get("v")
                if not (isinstance(cid, int) and not isinstance(cid, bool) and isinstance(cv, (int, float)) and not isinstance(cv, bool) and math.isfinite(cv)): continue
                oc = world_cars.get(cid)
                if not oc or oc is car or (oc["x"] - car["x"]) ** 2 + (oc["z"] - car["z"]) ** 2 > 49.0 or abs(oc["y"] - car["y"]) > 2.5: continue
                cv = min(float(cv), CARS[car["m"]][2] * 1.5)
                if cv < 3.0: continue
                cdx, cdz = oc["x"] - car["x"], oc["z"] - car["z"]; cl = math.hypot(cdx, cdz) or 1.0
                cdmg = max(3.0, (cv - 4.0) * CAR_DMG_PER_SPEED)
                await _w_car_hurt(oc, cdmg, cdx / cl, cdz / cl)
                await _w_car_hurt(car, cdmg * 0.8, cdx / cl, cdz / cl)
            elif t == "horn":
                car = _w_car_by_driver(me)
                if car and check_rate_limit(me["name"], "world_horn", 6, 5):
                    await _w_broadcast({"t": "horn", "id": car["id"]}, near=(int(car["x"]), int(car["z"])))
            elif t == "jet":
                now = time.monotonic()
                mid = data.get("m")
                if bool(data.get("on")):
                    if me.get("jet") or me.get("heli") or me.get("drone") or (me.get("car") or me.get("ride")) or mid not in JETS: continue
                    spec = JETS[mid]
                    pid = data.get("pid"); pv = world_parked.get(pid) if isinstance(pid, int) and not isinstance(pid, bool) else None
                    if not pv or pv["k"] != "jet" or pv["m"] != mid or pv["own"] != me["name"].lower():
                        await _w_sys(me, "Walk up to your jet and press F to get in."); continue
                    if (pv["x"] - me["x"]) ** 2 + (pv["z"] - me["z"]) ** 2 > 14.0 ** 2 or abs(pv["y"] - me["y"]) > 4.0:
                        await _w_sys(me, "You are too far from your jet."); continue
                    if now < me.get("jet_ready", 0.0): await _w_sys(me, "The jet is being refuelled."); continue
                    sx, sy, sz = pv["x"], pv["y"], pv["z"]
                    hd = _w_jet_heading(sx, sy, sz, pv["yaw"], spec)
                    if hd is None:
                        await _w_sys(me, f"No room for a {spec[0]} here: it needs a clear strip of flat ground {JET_RUNWAY} blocks long and as wide as its wings, with nothing built on it. Try an open area (/spawn, or /goto somewhere empty)."); continue
                    await _veh_unpark(pv["id"])
                    me["armed"] = False
                    me["jet"] = {"m": mid, "x": sx, "y": sy, "z": sz, "yaw": hd, "pitch": 128, "roll": 128, "t": now, "hb": JET_BURST, "v": 0.0, "ver": 1}
                    if hd != pv["yaw"]: await _w_sys(me, "The way it was facing was blocked, so the jet is lined up along the nearest clear strip.")
                    await _w_send(me, {"t": "jstart", "m": mid, "x": sx, "y": sy, "z": sz, "yaw": hd})
                    await _w_send_inv(me)
                    await _w_broadcast({"t": "jr", "id": me["id"], "on": True, "m": mid, "name": me["name"], "x": sx, "y": sy, "z": sz}, exclude=me["id"])
                elif me.get("jet"):
                    jj = me["jet"]
                    gy = round(jj["y"])
                    veff = jj.get("v", 0.0) if now - jj["t"] < 0.4 else 0.0
                    if not _w_heli_landed(jj["x"], gy, jj["z"]) or abs(jj["y"] - gy) > 0.3 or veff > 4.0:
                        await _w_sys(me, "Land and stop the jet before you get out."); await _w_send(me, {"t": "jno"}); continue
                    await _w_jet_end(me, False, (jj["x"], float(gy), jj["z"]))
            elif t == "jcrash":
                jj = me.get("jet")
                if not jj: continue
                if isinstance(data.get("v"), list) and len(data["v"]) == 3 and all(isinstance(c, (int, float)) and not isinstance(c, bool) and math.isfinite(c) for c in data["v"]):
                    jj["vx"], jj["vy"], jj["vz"] = (max(-200.0, min(200.0, float(c))) for c in data["v"])
                sp = JETS[jj["m"]]; px, py, pz = jj["x"], jj["y"], jj["z"]
                fx, fy, fz = int(math.floor(px)), int(math.floor(py)), int(math.floor(pz))
                reach = int(sp[5] / 2) + 3
                if not any(world_get(fx + a, fy + b, fz + c) for b in range(-2, int(sp[6]) + 2) for a in range(-reach, reach + 1) for c in range(-reach, reach + 1)): continue
                await _w_jet_end(me, True, (px, py, pz))
            elif t == "heli":
                now = time.monotonic()
                mid = data.get("m")
                if bool(data.get("on")):
                    if me.get("heli") or me.get("drone") or me.get("jet") or (me.get("car") or me.get("ride")) or mid not in HELIS: continue
                    spec = HELIS[mid]
                    pid = data.get("pid"); pv = world_parked.get(pid) if isinstance(pid, int) and not isinstance(pid, bool) else None
                    if not pv or pv["k"] != "heli" or pv["m"] != mid or pv["own"] != me["name"].lower():
                        await _w_sys(me, "Walk up to your helicopter and press F to fly it."); continue
                    if (pv["x"] - me["x"]) ** 2 + (pv["z"] - me["z"]) ** 2 > 12.0 ** 2 or abs(pv["y"] - me["y"]) > 4.0:
                        await _w_sys(me, "You are too far from your helicopter."); continue
                    if now < me.get("heli_ready", 0.0): await _w_sys(me, "The helicopter is being refuelled."); continue
                    sx, sy, sz = pv["x"], pv["y"], pv["z"]
                    if not _w_heli_clear(sx, sy, sz, spec):
                        await _w_sys(me, f"There is not enough open space around your {spec[0]} to start it. Move it to a clearing."); continue
                    hyaw = pv["yaw"]
                    await _veh_unpark(pv["id"])
                    me["armed"] = False
                    me["heli"] = {"m": mid, "x": sx, "y": sy, "z": sz, "yaw": hyaw, "pitch": 128, "roll": 128, "t": now, "hb": HELI_BURST, "v": 0.0, "ver": 1}
                    await _w_send(me, {"t": "hstart", "m": mid, "x": sx, "y": sy, "z": sz, "yaw": hyaw})
                    await _w_send_inv(me)
                    await _w_broadcast({"t": "hr", "id": me["id"], "on": True, "m": mid, "name": me["name"], "x": sx, "y": sy, "z": sz}, exclude=me["id"])
                elif me.get("heli"):
                    hh = me["heli"]
                    gy = round(hh["y"])
                    veff = hh.get("v", 0.0) if now - hh["t"] < 0.4 else 0.0                # it has been sitting still since the last report
                    if not _w_heli_landed(hh["x"], gy, hh["z"]) or abs(hh["y"] - gy) > 0.3 or veff > 3.0:
                        await _w_sys(me, "Land the helicopter before you get out."); await _w_send(me, {"t": "hno"}); continue
                    await _w_heli_end(me, False, (hh["x"], float(gy), hh["z"]))
            elif t == "hcrash":
                hh = me.get("heli")
                if not hh: continue
                px, py, pz = hh["x"], hh["y"], hh["z"]
                fx, fy, fz = int(math.floor(px)), int(math.floor(py)), int(math.floor(pz))
                sp = HELIS[hh["m"]]; reach = int(max(sp[4], sp[5])) + 2; top = int(sp[6]) + 1
                if not any(world_get(fx + a, fy + b, fz + c) for b in range(-1, top + 1) for a in range(-reach, reach + 1) for c in range(-reach, reach + 1)): continue    # nothing within reach of the body or rotor
                await _w_heli_end(me, True, (px, py, pz))
            elif t == "dcrash":
                dr = me.get("drone")
                if not dr or dr.get("v", 0.0) < DRONE_CRASH_SPEED: continue
                px, py, pz = dr["x"], dr["y"], dr["z"]
                fx, fy, fz = int(math.floor(px)), int(math.floor(py)), int(math.floor(pz))
                if not any(world_get(fx + a, fy + b, fz + c) for a in (-1, 0, 1) for b in (-1, 0, 1) for c in (-1, 0, 1)): continue     # nothing there to crash into
                await _w_drone_hurt(me, (dr.get("v", 0.0) - DRONE_CRASH_SPEED) * DRONE_DMG_PER_SPEED + 5.0, (px, py, pz))
            elif t == "typing":
                if check_rate_limit(me["name"], "world_typing", 20, 6):
                    await _w_broadcast({"t": "typing", "name": me["name"], "typing": bool(data.get("typing"))}, exclude=me["id"])
            elif t == "react":
                emoji, mid = data.get("emoji"), data.get("mid")
                if emoji not in REACT_EMOJIS or not isinstance(mid, int) or isinstance(mid, bool) or not check_rate_limit(me["name"], "react", 15, 10): continue
                store = _msg_react.get(("world", mid))
                if store is None: continue
                on = react_toggle(store, emoji, me["name"])
                if on is None: continue
                await _w_broadcast({"t": "reaction", "mid": mid, "emoji": emoji, "user": me["name"], "on": on})
    except Exception as e:
        print(f"world ws error: {type(e).__name__}: {e}")
    finally:
        _ws_release(_ip)
        if me is not None and me.get("ride"):
            rc = world_cars.get(me["ride"]); me["ride"] = None
            if rc and me["id"] in rc.get("pass", []): rc["pass"].remove(me["id"])
        if me is not None and me.get("car"):
            cc = world_cars.get(me["car"]); me["car"] = None
            if cc and cc.get("driver") == me["id"]:
                cc["driver"] = None; cc["v"] = 0.0; cc["flags"] &= ~5; cc["ver"] += 1
                if cc.get("pass"): await _w_car_riders_out(cc, "The driver left.")
        if me is not None and me.get("jet"):
            jj = me["jet"]; me["jet"] = None
            if _w_heli_landed(jj["x"], round(jj["y"]), jj["z"]): await _veh_park("jet", jj["m"], me["name"].lower(), me["name"], jj["x"], round(jj["y"]), jj["z"], jj["yaw"])      # leaving mid-flight is a crash: it is lost
        if me is not None and me.get("heli"):
            hh = me["heli"]; me["heli"] = None
            if _w_supported(hh["x"], hh["y"], hh["z"]): await _veh_park("heli", hh["m"], me["name"].lower(), me["name"], hh["x"], hh["y"], hh["z"], hh["yaw"])      # leaving mid-flight is a crash: it is lost
        if me is not None and world_players.get(me["id"]) is me:
            world_players.pop(me["id"], None)
            for q in world_players.values(): q["seen"].pop(me["id"], None); q.get("dseen", {}).pop(me["id"], None); q.get("hseen", {}).pop(me["id"], None); q.get("jseen", {}).pop(me["id"], None); q.get("cseen", {}).pop(me["id"], None)
            if world_by_name.get(me["name"].lower()) == me["id"]: world_by_name.pop(me["name"].lower(), None)
            await _w_broadcast({"t": "leave", "id": me["id"]})
            await _w_broadcast({"t": "online", "total": _global_online_total(), "here": len(world_players)})
            discord_forward_event("world", me["name"], "left", "EzWorld")
        try: await ws.close()
        except Exception: pass
    return ws

async def world_flush():
    """Server shutdown: write out any unsaved blocks."""
    if world_dirty_regions: await world_save_now()
    if _inv_dirty: await _inv_save()

# ---- the page's 3D engine is a separate file so people who never open EzWorld never download it ----
_EZW_RAW = _EZW_BR = _EZW_GZ = b""
_EZW_ETAG = ""
try:
    with open("ezworld.js", "rb") as _f: _EZW_SRC = _f.read()
    _EZW_ETAG = hashlib.md5(_EZW_SRC).hexdigest()
    _EZW_RAW = _EZW_SRC; _EZW_GZ = gzip.compress(_EZW_SRC, compresslevel=9)
    try:
        with open("ezworld.min.meta.json", "r", encoding="utf8") as _f: _m = json.load(_f)
        if _m.get("source_md5") == _EZW_ETAG:
            with open("ezworld.min.js", "rb") as _f: _EZW_RAW = _f.read()
            with open("ezworld.min.js.br", "rb") as _f: _EZW_BR = _f.read()
            _EZW_GZ = gzip.compress(_EZW_RAW, compresslevel=9)
    except Exception: pass
except Exception as _e:
    print(f"ezworld.js not found ({_e}); EzWorld disabled")

# the helicopter models are another file again, fetched only when a helicopter matters
_HELI_RAW = _HELI_BR = _HELI_GZ = b""
_HELI_ETAG = ""
try:
    with open("heli_gl.js", "rb") as _f: _HELI_SRC = _f.read()
    _HELI_ETAG = hashlib.md5(_HELI_SRC).hexdigest()
    _HELI_RAW = _HELI_SRC; _HELI_GZ = gzip.compress(_HELI_SRC, compresslevel=9)
    try:
        with open("heli_gl.min.meta.json", "r", encoding="utf8") as _f: _m = json.load(_f)
        if _m.get("source_md5") == _HELI_ETAG:
            with open("heli_gl.min.js", "rb") as _f: _HELI_RAW = _f.read()
            with open("heli_gl.min.js.br", "rb") as _f: _HELI_BR = _f.read()
            _HELI_GZ = gzip.compress(_HELI_RAW, compresslevel=9)
    except Exception: pass
except Exception as _e:
    print(f"heli_gl.js not found ({_e}); helicopters will have no 3D models")

async def heli_js_handler(request):
    if not _HELI_RAW: return web.Response(status=404)
    hdr = {"Cache-Control": "no-cache, must-revalidate", "ETag": '"' + _HELI_ETAG + '"', "Vary": "Accept-Encoding"}
    if request.headers.get("If-None-Match", "") == hdr["ETag"]: return web.Response(status=304, headers=hdr)
    ae = request.headers.get("Accept-Encoding", "")
    if _HELI_BR and "br" in ae: return web.Response(body=_HELI_BR, content_type="application/javascript", charset="utf-8", headers={**hdr, "Content-Encoding": "br"})
    if "gzip" in ae: return web.Response(body=_HELI_GZ, content_type="application/javascript", charset="utf-8", headers={**hdr, "Content-Encoding": "gzip"})
    return web.Response(body=_HELI_RAW, content_type="application/javascript", charset="utf-8", headers=hdr)

_JET_RAW = _JET_BR = _JET_GZ = b""
_JET_ETAG = ""
try:
    with open("jet_gl.js", "rb") as _f: _JET_SRC = _f.read()
    _JET_ETAG = hashlib.md5(_JET_SRC).hexdigest()
    _JET_RAW = _JET_SRC; _JET_GZ = gzip.compress(_JET_SRC, compresslevel=9)
    try:
        with open("jet_gl.min.meta.json", "r", encoding="utf8") as _f: _m = json.load(_f)
        if _m.get("source_md5") == _JET_ETAG:
            with open("jet_gl.min.js", "rb") as _f: _JET_RAW = _f.read()
            with open("jet_gl.min.js.br", "rb") as _f: _JET_BR = _f.read()
            _JET_GZ = gzip.compress(_JET_RAW, compresslevel=9)
    except Exception: pass
except Exception as _e:
    print(f"jet_gl.js not found ({_e}); jets will have no 3D models")

async def jet_js_handler(request):
    if not _JET_RAW: return web.Response(status=404)
    hdr = {"Cache-Control": "no-cache, must-revalidate", "ETag": '"' + _JET_ETAG + '"', "Vary": "Accept-Encoding"}
    if request.headers.get("If-None-Match", "") == hdr["ETag"]: return web.Response(status=304, headers=hdr)
    ae = request.headers.get("Accept-Encoding", "")
    if _JET_BR and "br" in ae: return web.Response(body=_JET_BR, content_type="application/javascript", charset="utf-8", headers={**hdr, "Content-Encoding": "br"})
    if "gzip" in ae: return web.Response(body=_JET_GZ, content_type="application/javascript", charset="utf-8", headers={**hdr, "Content-Encoding": "gzip"})
    return web.Response(body=_JET_RAW, content_type="application/javascript", charset="utf-8", headers=hdr)

_CAR_RAW = _CAR_BR = _CAR_GZ = b""
_CAR_ETAG = ""
try:
    with open("car_gl.js", "rb") as _f: _CAR_SRC = _f.read()
    _CAR_ETAG = hashlib.md5(_CAR_SRC).hexdigest()
    _CAR_RAW = _CAR_SRC; _CAR_GZ = gzip.compress(_CAR_SRC, compresslevel=9)
    try:
        with open("car_gl.min.meta.json", "r", encoding="utf8") as _f: _m = json.load(_f)
        if _m.get("source_md5") == _CAR_ETAG:
            with open("car_gl.min.js", "rb") as _f: _CAR_RAW = _f.read()
            with open("car_gl.min.js.br", "rb") as _f: _CAR_BR = _f.read()
            _CAR_GZ = gzip.compress(_CAR_RAW, compresslevel=9)
    except Exception: pass
except Exception as _e:
    print(f"car_gl.js not found ({_e}); cars will have no 3D models")

async def car_js_handler(request):
    if not _CAR_RAW: return web.Response(status=404)
    hdr = {"Cache-Control": "no-cache, must-revalidate", "ETag": '"' + _CAR_ETAG + '"', "Vary": "Accept-Encoding"}
    if request.headers.get("If-None-Match", "") == hdr["ETag"]: return web.Response(status=304, headers=hdr)
    ae = request.headers.get("Accept-Encoding", "")
    if _CAR_BR and "br" in ae: return web.Response(body=_CAR_BR, content_type="application/javascript", charset="utf-8", headers={**hdr, "Content-Encoding": "br"})
    if "gzip" in ae: return web.Response(body=_CAR_GZ, content_type="application/javascript", charset="utf-8", headers={**hdr, "Content-Encoding": "gzip"})
    return web.Response(body=_CAR_RAW, content_type="application/javascript", charset="utf-8", headers=hdr)

_CARSND_CACHE = {}
async def car_snd_handler(request):
    """The real engine recordings: small audio files, fetched once per car and cached by the browser."""
    name = request.match_info.get("name", "")
    if not re.fullmatch(r"(car_[a-z0-9]{2,12}\.(ogg|json)|[a-z0-9]{2,12}\.(bin|jpg))", name): return web.Response(status=404)
    ent = _CARSND_CACHE.get(name)
    if ent is None:
        try:
            with open(os.path.join("car_snd", name), "rb") as f: data = f.read()
        except Exception: return web.Response(status=404)
        ent = _CARSND_CACHE[name] = (data, hashlib.md5(data).hexdigest(), gzip.compress(data, compresslevel=9) if name.endswith(".bin") else None)
    hdr = {"Cache-Control": "public, max-age=604800", "ETag": '"' + ent[1] + '"', "Vary": "Accept-Encoding"}
    if request.headers.get("If-None-Match", "") == hdr["ETag"]: return web.Response(status=304, headers=hdr)
    ct = "audio/ogg" if name.endswith(".ogg") else "image/jpeg" if name.endswith(".jpg") else "application/octet-stream" if name.endswith(".bin") else "application/json"
    if ent[2] and "gzip" in request.headers.get("Accept-Encoding", ""): return web.Response(body=ent[2], content_type=ct, headers={**hdr, "Content-Encoding": "gzip"})
    return web.Response(body=ent[0], content_type=ct, headers=hdr)

async def ezworld_js_handler(request):
    if not _EZW_RAW: return web.Response(status=404)
    hdr = {"Cache-Control": "no-cache, must-revalidate", "ETag": '"' + _EZW_ETAG + '"', "Vary": "Accept-Encoding"}
    if request.headers.get("If-None-Match", "") == hdr["ETag"]: return web.Response(status=304, headers=hdr)
    ae = request.headers.get("Accept-Encoding", "")
    if _EZW_BR and "br" in ae: return web.Response(body=_EZW_BR, content_type="application/javascript", charset="utf-8", headers={**hdr, "Content-Encoding": "br"})
    if "gzip" in ae: return web.Response(body=_EZW_GZ, content_type="application/javascript", charset="utf-8", headers={**hdr, "Content-Encoding": "gzip"})
    return web.Response(body=_EZW_RAW, content_type="application/javascript", charset="utf-8", headers=hdr)

app = web.Application(middlewares=[cors_middleware, json_guard_middleware, ban_guard_middleware])
app.on_startup.append(on_startup)
app.on_cleanup.append(on_cleanup)
app.on_startup.append(discord_start)
app.on_cleanup.append(discord_stop)
_g, _p = app.router.add_get, app.router.add_post
_g("/cosmetics/{name}", cosmetic_image_handler)
_g("/ezworld.js", ezworld_js_handler)
_g("/heli_gl.js", heli_js_handler)
_g("/jet_gl.js", jet_js_handler)
_g("/car_gl.js", car_js_handler)
_g("/car_snd/{name}", car_snd_handler)
_g("/ws/world", world_ws_handler)
_p("/api/admin/emergency", admin_emergency_handler)
_admin_json_view = lambda key, src: (lambda r: web.json_response({key: src()}) if is_admin(get_auth_user(r)) else web.json_response({"error": "Forbidden"}, status=403))
for _path, _h in (
    ("/api/health", health_handler), ("/api/captcha", captcha_handler), ("/api/version", version_handler),
    ("/api/avatar", avatar_handler),
    ("/api/auth/suggest-mode", auth_suggest_mode_handler), ("/api/lobbies", lobbies_handler),
    ("/api/my-lobbies", my_lobbies_handler), ("/api/lobbies/info", lobby_detail_handler),
    ("/api/lobbies/timelapse", lobby_timelapse_handler), ("/api/lobbies/preview", lobby_preview_handler),
    ("/api/leaderboard", leaderboard_handler), ("/api/friends", friends_list_handler),
    ("/api/dm/history", dm_history_handler), ("/api/dm/unread", dm_unread_handler),
    ("/api/admin/accounts", admin_accounts_handler), ("/api/admin/friends", admin_friends_handler),
    ("/api/admin/lobbies", admin_lobbies_handler), ("/api/admin/bans", admin_bans_handler),
    ("/api/admin/ips", admin_ips_handler), ("/api/admin/vips", admin_vips_handler),
    ("/api/admin/richest", admin_richest_handler), ("/api/admin/device-bans", admin_device_bans_handler),
    ("/api/admin/mod-list", admin_mod_list_handler), ("/api/admin/mod-ban-log", admin_mod_ban_log_handler),
    ("/api/admin/ipbans", _admin_json_view("ip_bans", lambda: ip_bans)),
    ("/api/admin/ranks", admin_ranks_handler), ("/api/online-summary", online_summary_handler), ("/api/admin/bandwidth", admin_bandwidth_handler), ("/api/admin/emergency", admin_emergency_handler), ("/api/packs/state", packs_state_handler), ("/api/market/list", market_list_handler), ("/api/cosmetics/equipped", cosmetics_equipped_handler), ("/api/players/search", player_search_handler), ("/api/trade/state", trade_state_handler),
    ("/api/me", me_handler), ("/api/streak/progress", streak_progress_handler),
    ("/api/uno/list", uno_list_handler), ("/api/chess/list", chess_list_handler), ("/api/chess/mine", chess_mine_handler),
    ("/api/uno/peek", uno_peek_handler), ("/api/uno/state", uno_state_handler),
    ("/api/battle/list", battle_list_handler), ("/api/battle/state", battle_state_handler),
    ("/api/sketch/list", sketch_list_handler), ("/api/sketch/state", sketch_state_handler),
    ("/api/global-leaderboard", global_leaderboard_handler), ("/api/economy/stats", economy_stats_handler),
    ("/api/auth/status", auth_status_handler), ("/api/night-event/state", night_event_state_handler),
    ("/api/groups/my", groups_my_handler), ("/api/groups/messages", group_messages_handler),
    ("/api/clans", clans_list_handler), ("/api/clans/my", clan_my_handler),
    ("/api/admin/clans", admin_clans_handler),
    ("/api/admin/brush-perms", _admin_json_view("brush_perms", lambda: brush_perms)),
    ("/api/admin/fake-admins", _admin_json_view("fake_admins", lambda: fake_admins)),
    ("/api/admin/fake-log", admin_view_fake_log_handler),
    ("/api/mod/reports", reports_list_handler),
    ("/api/casino/gd/levels", gd_list_levels_handler),
    ("/api/achievements", achievements_list_handler),
    ("/api/notifications", notifications_list_handler),
    ("/api/profile", profile_handler), ("/api/fishing/state", fishing_state_handler),
    ("/ws", websocket_handler), ("/ws/social", social_ws_handler), ("/", index_handler),
): _g(_path, _h)
for _path, _h in (
    ("/api/register", register_handler), ("/api/logout", logout_handler), ("/api/login", login_handler),
    ("/api/lobbies/create", create_lobby_handler), ("/api/lobbies/delete", delete_lobby_handler),
    ("/api/lobbies/update", update_lobby_handler), ("/api/lobbies/join-code", join_lobby_by_code_handler),
    ("/api/friends/add", friend_add_handler), ("/api/friends/accept", friend_accept_handler),
    ("/api/friends/decline", friend_decline_handler), ("/api/friends/remove", friend_remove_handler),
    ("/api/dm/send", dm_send_handler), ("/api/upload-image", upload_image_handler),
    ("/api/admin/ban", admin_ban_handler), ("/api/admin/unban", admin_unban_handler),
    ("/api/admin/kick", admin_kick_handler), ("/api/admin/alert", admin_alert_handler),
    ("/api/admin/relay", admin_relay_handler), ("/api/admin/pb_grant", admin_pb_grant_handler),
    ("/api/admin/replace_color", admin_replace_color_handler),
    ("/api/admin/clear_economy_history", admin_clear_economy_history_handler),
    ("/api/admin/redirect", admin_redirect_handler), ("/api/admin/delete-account", admin_delete_account_handler),
    ("/api/admin/reset-password", admin_reset_password_handler),
    ("/api/account/change-password", change_password_handler),
    ("/api/admin/session-for", admin_session_for_handler), ("/api/admin/ipban", admin_ipban_handler),
    ("/api/admin/device-ban", admin_device_ban_handler), ("/api/admin/device-unban", admin_device_unban_handler),
    ("/api/admin/mod-add", admin_mod_add_handler), ("/api/admin/mod-remove", admin_mod_remove_handler),
    ("/api/mod/school-ban", mod_school_ban_handler), ("/api/mod/regular-ban", mod_regular_ban_handler),
    ("/api/mod/unban", mod_unban_handler), ("/api/admin/ip-unban", admin_ip_unban_handler),
    ("/api/admin/vip-add", admin_vip_add_handler), ("/api/admin/vip-remove", admin_vip_remove_handler),
    ("/api/admin/rank-set", admin_rank_set_handler), ("/api/admin/rank-remove", admin_rank_remove_handler),
    ("/api/streak/heartbeat", streak_heartbeat_handler), ("/api/shop/buy", shop_buy_handler),
    ("/api/shop/sell", shop_sell_handler),
    ("/api/pb/transfer", pb_transfer_handler), ("/api/casino/slots", casino_slots_handler),
    ("/api/casino/roulette", casino_roulette_handler), ("/api/casino/coinflip", casino_coinflip_handler),
    ("/api/casino/plinko", casino_plinko_handler), ("/api/casino/mines", casino_mines_handler),
    ("/api/casino/gd/start", casino_gd_start_handler), ("/api/casino/gd/result", casino_gd_result_handler),
    ("/api/casino/gd/save-level", gd_save_level_handler), ("/api/casino/gd/delete-level", gd_delete_level_handler),
    ("/api/notifications/seen", notifications_seen_handler),
    ("/api/casino/blackjack", casino_blackjack_handler),
    ("/api/flappy/pass", flappy_pass_handler), ("/api/uno/create", uno_create_handler),
    ("/api/uno/join", uno_join_handler), ("/api/uno/start", uno_start_handler),
    ("/api/uno/play", uno_play_handler), ("/api/uno/jump-in", uno_jump_in_handler),
    ("/api/uno/modify-hand", uno_modify_hand_handler), ("/api/uno/draw", uno_draw_handler),
    ("/api/chess/create", chess_create_handler), ("/api/chess/join", chess_join_handler), ("/api/chess/move", chess_move_handler), ("/api/chess/resign", chess_resign_handler), ("/api/chess/draw", chess_draw_handler),
    ("/api/uno/leave", uno_leave_handler), ("/api/uno/spectate", uno_spectate_handler),
    ("/api/uno/unspectate", uno_unspectate_handler), ("/api/uno/say", uno_say_handler),
    ("/api/battle/create", battle_create_handler), ("/api/battle/join", battle_join_handler),
    ("/api/battle/assign", battle_assign_handler), ("/api/battle/accept", battle_accept_handler), ("/api/battle/start", battle_start_handler),
    ("/api/battle/paint", battle_paint_handler), ("/api/battle/done", battle_done_handler),
    ("/api/battle/judge", battle_judge_handler), ("/api/battle/leave", battle_leave_handler),
    ("/api/battle/say", battle_say_handler),
    ("/api/sketch/create", sketch_create_handler), ("/api/sketch/join", sketch_join_handler),
    ("/api/sketch/start", sketch_start_handler), ("/api/sketch/draw", sketch_draw_handler),
    ("/api/sketch/clear", sketch_clear_handler), ("/api/sketch/guess", sketch_guess_handler),
    ("/api/sketch/leave", sketch_leave_handler), ("/api/night-event/join", night_event_join_handler),
    ("/api/admin/night-event-trigger", admin_night_event_trigger_handler),
    ("/api/clans/remove-member", clan_remove_member_handler), ("/api/groups/create", group_create_handler),
    ("/api/groups/leave", group_leave_handler), ("/api/groups/rename", group_rename_handler), ("/api/groups/add-member", group_add_member_handler),
    ("/api/clans/create", clan_create_handler), ("/api/clans/request-join", clan_request_join_handler),
    ("/api/clans/handle-request", clan_handle_request_handler),
    ("/api/clans/update-color", clan_update_color_handler),
    ("/api/clans/set-member-rank", clan_set_member_rank_handler),
    ("/api/clans/transfer-owner", clan_transfer_owner_handler), ("/api/clans/leave", clan_leave_handler),
    ("/api/admin/clan-disband", admin_clan_disband_handler),
    ("/api/admin/brush-perm-set", admin_brush_perm_set_handler),
    ("/api/admin/brush-perm-remove", admin_brush_perm_remove_handler),
    ("/api/admin/fake-admin-add", admin_fake_admin_add_handler),
    ("/api/admin/fake-admin-remove", admin_fake_admin_remove_handler),
    ("/api/admin/fake-action-log", fake_action_log_handler),
    ("/api/report", report_submit_handler),
    ("/api/mod/report-resolve", report_resolve_handler),
    ("/api/account/set-avatar", set_avatar_handler),
    ("/api/fishing/cast", fishing_cast_handler), ("/api/fishing/sell", fishing_sell_handler), ("/api/packs/buy", packs_buy_handler), ("/api/packs/equip", packs_equip_handler), ("/api/fishing/buyback", fishing_buyback_handler), ("/api/market/create", market_create_handler), ("/api/market/buy", market_buy_handler), ("/api/market/cancel", market_cancel_handler),
    ("/api/fishing/rod/buy", fishing_rod_buy_handler), ("/api/trade/invite", trade_invite_handler), ("/api/trade/respond", trade_respond_handler), ("/api/trade/offer", trade_offer_handler), ("/api/trade/confirm", trade_confirm_handler), ("/api/trade/cancel", trade_cancel_handler), ("/api/fishing/map/unlock", fishing_map_unlock_handler), ("/api/fishing/map/travel", fishing_map_travel_handler), ("/api/minigame/fish/start", mg_fish_start_handler), ("/api/minigame/fish/stop", mg_fish_stop_handler),
    ("/api/account/clear-avatar", clear_avatar_handler),
): _p(_path, _h)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    print(f"Starting EzPlace server on port {port}")
    try:
        import uvloop; asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
    except Exception: pass
    web.run_app(app, host="0.0.0.0", port=port)
