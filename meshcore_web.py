#!/usr/bin/env python3
"""Schlankes Web-UI + Auto-Responder + Stündlicher Nachbar-Monitor über MeshCore."""
import asyncio, hmac, json, math, os, re, time, sys
from collections import deque
import aiohttp
from aiohttp import web
from meshcore import MeshCore, EventType

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("MESH_DATA_DIR", os.path.join(BASE_DIR, "data"))
sys.path.insert(0, BASE_DIR)
import meshtrace
import meshadmin

PORT_SERIAL = os.environ.get("MESH_PORT", "/dev/ttyUSB0")
BAUD = int(os.environ.get("MESH_BAUD", "115200"))
HTTP_HOST = os.environ.get("WEB_HOST", "0.0.0.0")
HTTP_PORT = int(os.environ.get("WEB_PORT", "8080"))
# Eigener Repeater (voller oeffentlicher Schluessel, 64 Hex-Zeichen) und sein
# Admin-Passwort. Ohne REPEATER_KEY bleiben Nachbar-Monitor und Uhren-Wache aus.
REPEATER_KEY = os.environ.get("REPEATER_KEY", "").strip().lower()
REPEATER_NAME = os.environ.get("REPEATER_NAME", "Mein-Repeater")
REPEATER_PW = os.environ.get("REPEATER_ADMIN_PW", "")
AUTO_REPLY_ENABLED = os.environ.get("AUTO_REPLY_ENABLED", "0") == "1"
PUBLIC_TEST_REPLY_ENABLED = os.environ.get("PUBLIC_TEST_REPLY_ENABLED", "0") == "1"
PUBLIC_CHANNEL_IDX = int(os.environ.get("PUBLIC_CHANNEL_IDX", "0"))
CHANNEL_ADMIN_TOKEN = os.environ.get("CHANNEL_ADMIN_TOKEN", "")
PENDING_CHANNEL_SLOT = os.environ.pop("PENDING_CHANNEL_SLOT", "")
PENDING_CHANNEL_NAME = os.environ.pop("PENDING_CHANNEL_NAME", "")
PENDING_CHANNEL_SECRET = os.environ.pop("PENDING_CHANNEL_SECRET", "")
MESHMAP_ENABLED = os.environ.get("MESHMAP_ENABLED", "0") == "1"
MESHMAP_URL = os.environ.get("MESHMAP_URL", "")
MESHMAP_TOKEN = os.environ.get("MESHMAP_TOKEN", "")

mc = None
lock = asyncio.Lock()
messages = deque(maxlen=300)
contacts = {}
names = {}
link = {"ts": None}
boot_ts = time.time()
known_neighbours = set()
ready = asyncio.Event()
public_replied = deque(maxlen=300)
pending_drain_task = None


def name_for(kp):
    if not kp:
        return "?"
    k = kp.lower()
    if k in names and names[k]:
        return names[k]
    for fk, nm in names.items():
        if (fk.startswith(k) or k.startswith(fk[:8])) and nm:
            return nm
    return kp[:12]


# ----------------------------------------------------------- Pfad-Auswertung
# Die Nachrichten-Events liefern nur path_len (Hopzahl). Die eigentliche
# Hop-Liste steckt ausschliesslich in RX_LOG_DATA (Feld "path" = Hex der
# 1-Byte-Hashes je Hop). Wir puffern die RX-Log-Eintraege und ordnen sie der
# eingehenden Nachricht ueber Zeitfenster + Pakettyp + Hopzahl zu.
PATH_DM_ENABLED = os.environ.get("PATH_DM_ENABLED", "0") == "1"
# Eigener Companion (Handy), der die ausfuehrliche Auswertung als DM bekommt.
PATH_DM_TARGET_KEY = os.environ.get("PATH_DM_TARGET_KEY", "").strip().lower()
PATH_DM_TARGET_NAME = os.environ.get("PATH_DM_TARGET_NAME", "")
CONTACT_ARCHIVE = os.environ.get(
    "CONTACT_ARCHIVE", os.path.join(DATA_DIR, "contacts_archive_latest.json"))
MAX_MSG_CHARS = int(os.environ.get("MAX_MSG_CHARS", "150"))
# Die Firmware sendet Kanal-Nachrichten als "<eigener Name>: <Text>" und kappt
# das GANZE bei 160 Byte (MAX_TEXT_LEN). Bei "MeinKnoten: " bleiben 148 Byte.
# 05.12.2026: mit 150 fehlte am Ende das letzte Zeichen -> Kartenlink kaputt.
FW_MAX_TEXT_LEN = 160


def msg_budget():
    name = ((getattr(mc, "self_info", None) or {}).get("name") if mc else None) or "MeinKnoten"
    return min(MAX_MSG_CHARS, FW_MAX_TEXT_LEN - _blen(f"{name}: "))
# Name des eigenen Knotens als letzte Station in der Wegangabe ("...->MeinKnoten").
PATH_DISPLAY_DEST = os.environ.get("PATH_DISPLAY_DEST", "MeinKnoten")

rx_log = deque(maxlen=80)
_FILLER = {"relais", "repeater", "node", "base", "heltec", "rak", "solar"}


def short_name(nm, limit=11):
    """DE-XX-YY-Musterdorf-Heltec -> Musterdorf, XX0XXX-Relais-Beispielort -> Beispielort."""
    if not nm:
        return ""
    s = re.sub(r"[^0-9A-Za-z\u00c4\u00d6\u00dc\u00e4\u00f6\u00fc\u00df\s_-]", " ", nm)
    s = re.sub(r"^\s*DE-[A-Z]{2}-[A-Z0-9]{1,4}-?", " ", s, flags=re.IGNORECASE)
    toks = [t for t in re.split(r"[-_\s]+", s) if t]
    cand = [t for t in toks if not re.search(r"\d", t) and t.lower() not in _FILLER]
    pick = max(cand, key=len) if cand else (toks[0] if toks else nm)
    return pick[:limit]


NAME_DB_PATH = os.environ.get("NAME_DB_PATH", os.path.join(DATA_DIR, "name_db.json"))
NAME_DB_SAVE_EVERY = float(os.environ.get("NAME_DB_SAVE_EVERY", "30"))
name_db = {}                # pubkey(hex) -> {name,type,last_advert,lat,lon,seen}
_name_db_dirty = False
_name_db_saved = 0.0


def name_db_note(c):
    """Einen Kontakt-Record uebernehmen. Nie loeschen, nur ergaenzen/auffrischen."""
    global _name_db_dirty
    if not isinstance(c, dict):
        return
    pk = (c.get("public_key") or "").lower()
    nm = (c.get("adv_name") or "").strip()
    if len(pk) < 2 or not nm:
        return
    rec = name_db.get(pk) or {"first_seen": int(time.time())}
    changed = rec.get("name") != nm or rec.get("type") != c.get("type")
    rec["name"] = nm
    rec["type"] = c.get("type")
    la = c.get("last_advert") or 0
    if la and la > (rec.get("last_advert") or 0):
        rec["last_advert"] = la
        changed = True
    for src_key, dst in (("adv_lat", "lat"), ("adv_lon", "lon")):
        v = c.get(src_key)
        if v not in (None, 0):
            if rec.get(dst) != v:
                changed = True
            rec[dst] = v
    rec["seen"] = int(time.time())
    name_db[pk] = rec
    if changed:
        _name_db_dirty = True


def name_db_save(force=False):
    global _name_db_dirty, _name_db_saved
    if not _name_db_dirty and not force:
        return
    if not force and (time.time() - _name_db_saved) < NAME_DB_SAVE_EVERY:
        return
    try:
        os.makedirs(os.path.dirname(NAME_DB_PATH), exist_ok=True)
        tmp = NAME_DB_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"updated": int(time.time()), "count": len(name_db),
                       "nodes": name_db}, fh, ensure_ascii=False)
        os.replace(tmp, NAME_DB_PATH)
        _name_db_dirty = False
        _name_db_saved = time.time()
    except Exception as exc:
        print(f"name_db_save: {exc}", flush=True)


# Eigene Knoten, die in der Namens-DB immer bekannt sein sollen. Der eigene
# Repeater ist der letzte Hop fast jedes Pakets und fehlte im Kontakt-Archiv -
# ohne ihn blieb jeder Pfad hinten unbenannt. JSON-Liste, z. B.
# [{"public_key": "<64 Hex>", "adv_name": "Mein-Repeater", "type": 2}]
try:
    KNOWN_OWN_NODES = json.loads(os.environ.get("KNOWN_OWN_NODES", "") or "[]")
except ValueError:
    print("KNOWN_OWN_NODES ist kein gueltiges JSON - ignoriert", flush=True)
    KNOWN_OWN_NODES = []
ADVERT_REFRESH = float(os.environ.get("ADVERT_REFRESH", str(3 * 86400)))


async def resolve_advert(pubkey_hex):
    """Zu einem gehoerten Advert den vollen Kontaktsatz beim Geraet abfragen."""
    pk = (pubkey_hex or "").lower()
    if len(pk) != 64:
        return
    rec = name_db.get(pk)
    if rec and rec.get("name") and (time.time() - (rec.get("seen") or 0)) < ADVERT_REFRESH:
        return                      # kennen wir und ist frisch genug
    try:
        async with lock:
            if not mc:
                return
            res = await mc.commands.get_contact_by_key(bytes.fromhex(pk))
    except Exception as exc:
        print(f"resolve_advert {pk[:8]}: {exc}", flush=True)
        return
    c = getattr(res, "payload", None)
    if not isinstance(c, dict) or not c.get("adv_name"):
        return
    c.setdefault("public_key", pk)
    before = len(name_db)
    name_db_note(c)
    name_db_save()
    if len(name_db) > before:
        print(f"name_db: neu {c.get('adv_name')!r} ({pk[:2]}, type {c.get('type')}) "
              f"-> {len(name_db)} Knoten", flush=True)


def on_advertisement(event):
    pk = (event.payload or {}).get("public_key")
    if pk:
        asyncio.create_task(resolve_advert(pk))


def name_db_load():
    """DB laden; beim ersten Start aus dem Kontakt-Archiv seeden."""
    seeded = 0
    try:
        with open(NAME_DB_PATH, encoding="utf-8") as fh:
            data = json.load(fh)
        for pk, rec in (data.get("nodes") or {}).items():
            name_db[pk.lower()] = rec
    except FileNotFoundError:
        pass
    except Exception as exc:
        print(f"name_db_load: {exc}", flush=True)
    try:
        with open(CONTACT_ARCHIVE, encoding="utf-8") as fh:
            arc = json.load(fh)
        for k, c in (arc.get("contacts") or {}).items():
            c = dict(c or {})
            c.setdefault("public_key", k)
            if (c.get("public_key") or "").lower() not in name_db:
                seeded += 1
            name_db_note(c)
    except Exception as exc:
        print(f"name_db_load: Archiv: {exc}", flush=True)
    for own in KNOWN_OWN_NODES:
        name_db_note(own)
    name_db_save(force=True)
    print(f"name_db: {len(name_db)} Knoten bekannt ({seeded} aus dem Archiv "
          f"nachgezogen), Datei {NAME_DB_PATH}", flush=True)
    return name_db


def hop_candidates(hexhash):
    """Alle Namens-DB-Eintraege, deren public_key mit dem Hop-Hash beginnt,
    zuletzt gehoerte zuerst. Ein Hop ist IMMER ein Repeater (type 2) - das
    filtert viele Kollisionen weg.
    27.11.2026: Seit Firmware 1.17.1 (27.09.) tragen die meisten Flood-Pfade
    2-Byte-Hashes (path_hash_mode 1). Bis dahin wurde nur das ERSTE Byte
    verglichen -> praktisch jeder Hop war mehrdeutig und fiel aus der Karte.
    Gemessen an 5215 echten Pfaden: 1 Byte 0,05 % eindeutig, volle Laenge 82 %."""
    h = (hexhash or "").lower()
    if not h:
        return []
    # Kopien mit Schluessel ('pk'): die Seite verlinkt damit auf mapme.sh, und
    # die Onlinekarte darf Positionen ergaenzen, ohne die Namens-DB zu aendern.
    cands = [dict(rec, pk=pk) for pk, rec in name_db.items() if pk.startswith(h) and rec.get("name")]
    reps = [c for c in cands if c.get("type") == 2]
    pool = reps or cands
    onl = online_nodes()
    if not reps:
        # Keinen Repeater mit dieser Kennung selbst gehoert -> offizielle Karte
        extra = [dict(onl["nodes"][k], pk=k, type=2, src="online")
                 for k in onl["by2"].get(h[:2], []) if k.startswith(h)]
        if extra:
            pool = extra
    else:
        for c in pool:
            o = onl["nodes"].get(c["pk"])
            if o and not _has_pos(c):
                c["lat"], c["lon"], c["src"] = o["lat"], o["lon"], "online_pos"
    pool.sort(key=lambda c: (c.get("last_advert") or 0, c.get("seen") or 0), reverse=True)
    return pool


# Optionaler Auszug der offiziellen MeshCore-Karte (map.meshcore.io), den ein
# externes Skript (nicht Teil dieses Repos) regelmaessig nach data/ schreibt.
# Format: {"stand": "...", "nodes": {"<pubkey>": {"name", "lat", "lon",
# "last_advert"}}}. Genutzt NUR fuer Hops, die wir selbst nicht oder ohne
# Position kennen (27.11.2026); eigene Daten haben Vorrang.
ONLINE_NODES_PATH = os.environ.get("ONLINE_NODES_PATH", os.path.join(DATA_DIR, "online_nodes.json"))
_online = {"mtime": None, "checked": 0.0, "nodes": {}, "by2": {}}


def online_nodes():
    now = time.time()
    if now - _online["checked"] < 60:
        return _online
    _online["checked"] = now
    try:
        mtime = os.stat(ONLINE_NODES_PATH).st_mtime
    except OSError:
        return _online
    if mtime == _online["mtime"]:
        return _online
    try:
        with open(ONLINE_NODES_PATH, encoding="utf-8") as fh:
            data = json.load(fh)
        nodes = {k.lower(): v for k, v in (data.get("nodes") or {}).items()}
        by2 = {}
        for k in nodes:
            by2.setdefault(k[:2], []).append(k)
        _online.update(mtime=mtime, nodes=nodes, by2=by2)
        print(f"Onlinekarte: {len(nodes)} Repeater geladen (Stand {data.get('stand')})", flush=True)
    except Exception as exc:
        print(f"Onlinekarte nicht lesbar: {exc}", flush=True)
        _online["mtime"] = mtime
    return _online


def hop_label_and_rec(hexhash):
    """Hop-Hash -> (Name, name_db-Datensatz oder None, mehrdeutig?).
    Bleibt es mehrdeutig, gewinnt der zuletzt gehoerte Knoten und wird mit '?'
    markiert - der Datensatz ist dann nur eine beste Vermutung. Fuer ganze
    Pfade resolve_hops() nehmen, das waehlt unter Mehrdeutigen nach Geografie."""
    pool = hop_candidates(hexhash)
    if not pool:
        return hexhash.lower(), None, False
    nm = short_name(pool[0]["name"])
    ambiguous = len(pool) > 1
    return (nm + "?" if ambiguous else nm), pool[0], ambiguous


def hop_label(hexhash):
    return hop_label_and_rec(hexhash)[0]


def split_path(path_hex, hash_size=1):
    step = max(1, int(hash_size or 1)) * 2
    path_hex = path_hex or ""
    return [path_hex[i:i + step] for i in range(0, len(path_hex), step) if path_hex[i:i + step]]


def _has_pos(rec):
    return bool(rec) and rec.get("lat") not in (None, 0) and rec.get("lon") not in (None, 0)


# Geografische Plausibilitaet fuer resolve_hops (Werte aus 23 183 eindeutig
# aufgeloesten Teilstrecken, 27.11.2026: Median 22 km, 90 % <= 75 km,
# 99 % <= 103 km). Laengere Spruenge sind fast immer falsche GPS-Angaben im
# Advert oder ein falscher Kandidat.
MAX_HOP_KM = float(os.environ.get("MAX_HOP_KM", "120"))
HOP_SKIP_COST = float(os.environ.get("HOP_SKIP_COST", "80"))
HOP_MAX_CANDS = 8
HOP_WINDOW = 6
# Unter MEHRDEUTIGEN Kandidaten kostet ein seit STALE_DAYS stummer Knoten
# zusaetzlich (27.11.: gut die Haelfte der ~2000 Repeater in der DB war
# >30 Tage still). Eindeutige Treffer bleiben unberuehrt.
STALE_DAYS = float(os.environ.get("HOP_STALE_DAYS", "30"))
STALE_COST = float(os.environ.get("HOP_STALE_COST", "25"))
DEVICE_INFO = {}


def is_stale(rec):
    la = (rec or {}).get("last_advert") or 0
    return bool(la) and (time.time() - la) > STALE_DAYS * 86400


def _leg_cost(a, b):
    d = haversine_km(a["lat"], a["lon"], b["lat"], b["lon"])
    return d if d <= MAX_HOP_KM else d + (d - MAX_HOP_KM) * 10


def resolve_hops(path_hex, hash_size=1, sender_rec=None):
    """Pfad -> Liste je Hop: {hash, rec, placed, ambiguous}.
    Unter mehrdeutigen Kandidaten wird der Weg gewaehlt, der vom Absender
    ueber die Hops bis nach Hause am kuerzesten ist (kuerzester Weg ueber
    alle Kandidaten mit Position). Ein Hop darf ausgelassen werden (Kosten
    HOP_SKIP_COST) - so fliegen auch EINDEUTIGE Knoten mit offensichtlich
    falscher Position (200 km Sprung) aus der Karte, statt die Linie
    quer durchs Land zu ziehen. placed=False -> nicht auf die Karte."""
    hashes = split_path(path_hex, hash_size)
    pools = [hop_candidates(h) for h in hashes]
    located = [[c for c in pool if _has_pos(c)][:HOP_MAX_CANDS] for pool in pools]
    n = len(hashes)
    start = sender_rec if _has_pos(sender_rec) else None
    home = {"lat": HOME_LAT, "lon": HOME_LON}

    def skip(i_from, i_to):
        return HOP_SKIP_COST * sum(1 for j in range(i_from + 1, i_to) if located[j])

    def pen(i, c):
        return STALE_COST if len(pools[i]) > 1 and is_stale(c) else 0.0

    best = {}
    for i in range(n):
        for k, c in enumerate(located[i]):
            p = pen(i, c)
            bc = (_leg_cost(start, c) if start else 0.0) + skip(-1, i) + p
            bp = None
            for j in range(max(0, i - HOP_WINDOW), i):
                for kk, cc in enumerate(located[j]):
                    prev = best.get((j, kk))
                    if prev is None:
                        continue
                    cst = prev[0] + _leg_cost(cc, c) + skip(j, i) + p
                    if cst < bc:
                        bc, bp = cst, (j, kk)
            best[(i, k)] = (bc, bp)
    end_cost = (_leg_cost(start, home) if start else 0.0) + skip(-1, n)
    node = None
    for (i, k), (cst, _prev) in best.items():
        tot = cst + _leg_cost(located[i][k], home) + skip(i, n)
        if tot < end_cost:
            end_cost, node = tot, (i, k)
    chosen = {}
    while node is not None:
        chosen[node[0]] = located[node[0]][node[1]]
        node = best[node][1]
    out = []
    for i, h in enumerate(hashes):
        rec = chosen.get(i)
        amb = len(pools[i]) > 1
        if rec is not None:
            status = "gewaehlt" if amb else "eindeutig"
        elif not pools[i]:
            status = "unbekannt"
        elif located[i]:
            # Kandidat mit Position vorhanden, aber unplausibel weit -> verworfen
            status = "verworfen"
        else:
            status = "ohne_position"
        shown = rec or (pools[i][0] if pools[i] else None)
        out.append({"hash": h, "rec": shown,
                    "placed": rec is not None, "ambiguous": amb, "status": status,
                    "n_cands": len(pools[i]), "src": (shown or {}).get("src")})
    return out


def format_hops(resolved):
    parts = []
    for hop in resolved:
        rec = hop["rec"]
        if not rec:
            parts.append(hop["hash"].lower())
            continue
        nm = short_name(rec["name"])
        parts.append(nm + "?" if hop["ambiguous"] else nm)
    return "\u2192".join(parts)


def format_path(path_hex, hash_size=1, sender_rec=None):
    if not path_hex:
        return ""
    return format_hops(resolve_hops(path_hex, hash_size, sender_rec))


def on_contact_record(event):
    """Jeder Advert, den die Firmware als Kontakt hochreicht, wandert in die
    persistente Namens-DB - unabhaengig davon, ob das Geraet ihn behaelt."""
    c = event.payload or {}
    before = len(name_db)
    name_db_note(c)
    name_db_save()
    if len(name_db) > before:
        print(f"name_db: neu {c.get('adv_name')} "
              f"({(c.get('public_key') or '')[:2]}, type {c.get('type')}) "
              f"-> {len(name_db)} Knoten", flush=True)


def note_rx_log(event):
    p = event.payload or {}
    if not isinstance(p, dict):
        return
    rx_log.append({"ts": time.time(), "path": p.get("path") or "",
                   "path_len": p.get("path_len"),
                   "hash_size": p.get("path_hash_size") or 1,
                   "ptype": p.get("payload_typename") or "",
                   "route": p.get("route_typename") or "",
                   "snr": p.get("snr"), "rssi": p.get("rssi"),
                   "pkt_hash": p.get("pkt_hash")})
    if (p.get("payload_typename") or "") in ("TEXT_MSG", "GRP_TXT"):
        print(f"RXLOG txt type={p.get('payload_typename')} route={p.get('route_typename')} "
              f"hops={p.get('path_len')} path={p.get('path')} snr={p.get('snr')} "
              f"rssi={p.get('rssi')}", flush=True)


def match_rx_log(hops, ptypes, max_age=25.0):
    now = time.time()
    for e in reversed(rx_log):
        if now - e["ts"] > max_age:
            break
        if e["ptype"] not in ptypes:
            continue
        if hops is not None and e["path_len"] != hops:
            continue
        return e
    return None


def _blen(s):
    """UTF-8-Byte-Laenge. Das Funkpaket ist byte-, nicht zeichenbegrenzt -
    Pfeile (\u2192, 3 Byte), Mittelpunkte (\u00b7, 2 Byte) und Umlaute wiegen
    mehr als 1 Byte pro Zeichen; auf Zeichenanzahl zu budgetieren reisst das
    Limit und die Firmware kappt dann hart mitten in einem Mehrbyte-Zeichen."""
    return len(s.encode("utf-8"))


def _btrim(s, max_bytes):
    """s auf hoechstens `max_bytes` UTF-8-Bytes kappen, ohne ein Mehrbyte-
    Zeichen zu zerschneiden (sonst kommt am Empfaenger ein kaputtes Byte an)."""
    if max_bytes <= 0:
        return ""
    b = s.encode("utf-8")
    if len(b) <= max_bytes:
        return s
    return b[:max_bytes].decode("utf-8", errors="ignore")


def _shorten_hops(parts, width):
    """Jeden Hop-Namen auf hoechstens `width` UTF-8-Bytes bringen (mit Punkt-Marker)."""
    dot_bytes = _blen("\u00b7")
    out = []
    for p in parts:
        if _blen(p) <= width:
            out.append(p)
        else:
            out.append(_btrim(p, max(1, width - dot_bytes)) + "\u00b7")
    return out


def _clip_path(path_str, room):
    """Pfad auf `room` UTF-8-Bytes bringen, OHNE Namen mitten durchzuschneiden.

    Stufe 1: Namen schrittweise kuerzen (Musterdorf -> Muster\u00b7).
    Stufe 2: reicht das nicht, ganze Hops aus der MITTE weglassen und ihre
             Anzahl anzeigen. Anfang und Empfangsknoten bleiben sichtbar.
    So bleibt immer erkennbar, wo der Weg begann und wo er endete.
    """
    if room <= 0:
        return ""
    if _blen(path_str) <= room:
        return path_str
    parts = [p for p in path_str.split("\u2192") if p]
    if not parts:
        return ""
    for width in (10, 8, 6, 4):
        cand = "\u2192".join(_shorten_hops(parts, width))
        if _blen(cand) <= room:
            return cand
    short = _shorten_hops(parts, 4)
    n = len(short)
    for keep_each in range(max(1, n // 2), 0, -1):
        skipped = n - 2 * keep_each
        if skipped <= 0:
            continue
        cand = ("\u2192".join(short[:keep_each]) + f"\u2192+{skipped}\u2192"
                + "\u2192".join(short[-keep_each:]))
        if _blen(cand) <= room:
            return cand
    return f"{n} Hops"


def find_contact(spec):
    """Kontakt per Key(-Praefix) oder Namensteil suchen: erst Live-Tabelle,
    dann Kontakt-Archiv. Gibt ein Dict zurueck oder None."""
    if not spec:
        return None
    q = spec.strip().lower()
    for k, c in contacts.items():
        if not isinstance(c, dict):
            continue
        pk = (c.get("public_key") or k or "").lower()
        nm = (c.get("adv_name") or "").lower()
        if pk.startswith(q) or q.startswith(pk[:8]) or (q and q in nm):
            return c
    try:
        with open(CONTACT_ARCHIVE, encoding="utf-8") as fh:
            data = json.load(fh)
    except Exception as exc:
        print(f"find_contact: Archiv nicht lesbar: {exc}", flush=True)
        return None
    for k, c in (data.get("contacts") or {}).items():
        c = c or {}
        pk = (c.get("public_key") or k or "").lower()
        nm = (c.get("adv_name") or "").lower()
        if pk.startswith(q) or q.startswith(pk[:8]) or (q and q in nm):
            out = dict(c)
            out.setdefault("public_key", pk)
            return out
    return None


# Standort des eigenen Companions (Dezimalgrad). Ohne Angabe (0/0) liegt jeder
# Absender weiter als 3000 km weg - die Entfernungsangabe entfaellt dann.
HOME_LAT = float(os.environ.get("HOME_LAT", "0"))
HOME_LON = float(os.environ.get("HOME_LON", "0"))
# Fuer die OEFFENTLICHE Karte NIE die echten Heltec-Koordinaten zeigen - die
# zeigen direkt aufs Haus. Fester Versatz auf einen
# Punkt in der Naehe (Distanz-Text/-Berechnung bleibt bei HOME_LAT/HOME_LON,
# nur der Karten-Pin nutzt diese verschobene Position).
MAP_HOME_LAT = float(os.environ.get("MAP_HOME_LAT", str(HOME_LAT + 0.0025)))
MAP_HOME_LON = float(os.environ.get("MAP_HOME_LON", str(HOME_LON + 0.0030)))
DUP_WINDOW = float(os.environ.get("DUP_WINDOW", "40"))


def rx_duplicates(entry):
    """Alle Kopien desselben Pakets im Zeitfenster (gleicher pkt_hash)."""
    if not entry:
        return []
    h = entry.get("pkt_hash")
    if h is None:
        return [entry]
    now = time.time()
    return [e for e in rx_log
            if e.get("pkt_hash") == h and (now - e["ts"]) <= DUP_WINDOW]


def strip_sender_prefix(text):
    """'Mein Test: Guten Morgen' -> 'Guten Morgen'.
    Kanal-Posts tragen den Absendernamen im Text; ohne dieses Abschneiden
    trifft der Test-Trigger auch NAMEN (ein Knoten namens 'Mein Test' bekam
    sonst auf jede seiner Nachrichten eine Antwort)."""
    return re.sub(r"^\s*[^:]{1,24}:\s*", "", text or "")


def sender_from_text(text):
    """Kanal-Posts tragen den Absendernamen als Praefix: 'Knoten1: Test'."""
    m = re.match(r"^\s*([^:]{1,24}):\s", text or "")
    return m.group(1).strip() if m else None


def lookup_node_by_name(nm):
    if not nm:
        return None
    q = nm.strip().lower()
    fuzzy = None
    for rec in name_db.values():
        n = (rec.get("name") or "").strip().lower()
        if not n:
            continue
        if n == q:
            return rec
        if fuzzy is None and (n.startswith(q) or q.startswith(n)):
            fuzzy = rec
    return fuzzy


def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def distance_text(text_recv):
    """Luftlinie zum Absender, sofern er in der Namens-DB mit Position steht."""
    rec = lookup_node_by_name(sender_from_text(text_recv))
    if not rec:
        return ""
    lat, lon = rec.get("lat"), rec.get("lon")
    if lat in (None, 0) or lon in (None, 0):
        return ""
    km = haversine_km(HOME_LAT, HOME_LON, lat, lon)
    if km < 0.3 or km > 3000:
        return ""
    return f" \u00b7 {km:.0f} km" if km >= 10 else f" \u00b7 {km:.1f} km"


MAP_SAFE_RADIUS_KM = 0.5


def _near_home(lat, lon):
    """True, wenn lat/lon nahe an der ECHTEN Heltec-Position liegt. Punkte,
    die hierauf treffen, werden aus der Karte AUSGELASSEN (nicht ersetzt) -
    sonst leckt z.B. der eigene Companion (testet von zuhause, meldet
    dieselbe GPS-Position wie das Heltec selbst) die echte Adresse ueber den
    Sender-Punkt, obwohl der Home-Punkt selbst schon verschoben ist
    (04.08.2026 gefunden: der eigene Companion hatte exakt HOME_LAT/HOME_LON
    als Koordinate). Ein zweiter Marker exakt auf dem verschobenen
    Home-Punkt waere ohnehin nur redundant."""
    return haversine_km(HOME_LAT, HOME_LON, lat, lon) < MAP_SAFE_RADIUS_KM


def pick_entry(hops, ptypes):
    """RX-Log-Eintrag zur Nachricht; bei mehreren Flood-Kopien der kuerzeste
    Weg. -> (entry oder None, hops, Anzahl Wege). Text und Karte nutzen
    denselben Eintrag, damit beide denselben Weg zeigen."""
    entry = match_rx_log(hops, ptypes)
    ways = 1
    if entry:
        dups = rx_duplicates(entry)
        if len(dups) > 1:
            ways = len(dups)
            best = min(dups, key=lambda e: (e.get("path_len") if isinstance(
                e.get("path_len"), int) else 99))
            if isinstance(best.get("path_len"), int) and best["path_len"] < (hops or 99):
                hops = best["path_len"]
            entry = best
    return entry, hops, ways


def sender_record(text_recv):
    return lookup_node_by_name(sender_from_text(text_recv) or "")


def _map_points_for(resolved, sender_point):
    """Kartenpunkte eines aufgeloesten Pfads (ohne Punkte am Haus)."""
    pts = [sender_point] if sender_point else []
    for i, hop in enumerate(resolved):
        rec = hop["rec"]
        if hop["placed"] and not _near_home(rec["lat"], rec["lon"]):
            pts.append({"name": rec.get("name"), "short": short_name(rec.get("name") or "", 16),
                        "lat": rec["lat"], "lon": rec["lon"],
                        "role": "repeater_unsure" if hop["ambiguous"] else "repeater",
                        "nr": i + 1, "hash": hop["hash"], "src": hop.get("src")})
    return pts


def resolve_path_points(text_recv, hops, ptypes):
    """Punktliste Absender -> Hops -> Home fuer die Karte, plus Kopfdaten.
    Hops kommen aus resolve_hops (volle Hash-Laenge + geografische Wahl).
    Eindeutige Hops -> role 'repeater', unter mehreren Kandidaten nach
    Geografie gewaehlte -> 'repeater_unsure' (heller Punkt, gestrichelt).
    'nr' = Position im Pfad (Absender 0, Home hops+1) - die Karte erkennt
    daran Luecken (nicht verortbare Hops dazwischen).
    info["path"] = ALLE Stationen (auch unbekannte) mit Status fuer die
    Liste; info["alt"] = weitere empfangene Wege (Flood-Kopien) als Linien.
    Datenschutz unveraendert: Punkte nahe der echten Heltec-Position fallen
    raus (in der Liste nur der Name, ohne Lage), der Home-Pin sitzt auf
    MAP_HOME_LAT/LON."""
    sender_rec = sender_record(text_recv)
    sender_point = None
    if _has_pos(sender_rec) and not _near_home(sender_rec["lat"], sender_rec["lon"]):
        sender_point = {"name": sender_rec.get("name"), "lat": sender_rec["lat"],
                        "lon": sender_rec["lon"], "role": "sender", "nr": 0}
    entry, hops, ways = pick_entry(hops, ptypes)
    resolved = []
    if entry:
        resolved = resolve_hops(entry.get("path"), entry.get("hash_size"), sender_rec)
    points = _map_points_for(resolved, sender_point)
    n_hops = len(resolved) if resolved else (hops if isinstance(hops, int) else 0)
    home = {"name": PATH_DISPLAY_DEST, "lat": MAP_HOME_LAT, "lon": MAP_HOME_LON,
            "role": "home", "nr": n_hops + 1}
    points.append(home)

    path = []
    for i, hop in enumerate(resolved):
        rec = hop["rec"] or {}
        path.append({
            "nr": i + 1, "hash": hop["hash"].upper(), "name": rec.get("name"),
            "status": hop["status"], "n_cands": hop["n_cands"],
            "last": int(rec.get("last_advert") or 0) or None,
            "stale": is_stale(rec) if rec else False,
            "home": bool(hop["placed"] and _near_home(rec["lat"], rec["lon"])),
            "src": hop.get("src"),
            "pk12": (rec.get("pk") or "")[:12] or None,
            # voller Schluessel nur, wenn der Repeater auf der offiziellen Karte
            # steht - die Seite verlinkt dann map.meshcore.io/?public_key=...
            "pk": rec.get("pk") if rec.get("pk") in online_nodes()["nodes"] else None,
        })

    alt = []
    if entry:
        for e in rx_duplicates(entry):
            if e is entry or e.get("path") == entry.get("path") or len(alt) >= 5:
                continue
            r2 = resolve_hops(e.get("path"), e.get("hash_size"), sender_rec)
            pts = _map_points_for(r2, sender_point) + [home]
            if len(pts) >= 2:
                alt.append({"hops": e.get("path_len"),
                            "pts": [[round(q["lat"], 5), round(q["lon"], 5)] for q in pts]})

    rt = (entry or {}).get("route") or ""
    info = {
        "sender": sender_from_text(text_recv) or "",
        "sender_known": bool(sender_point),
        "hops": hops if isinstance(hops, int) else None,
        "route": "Flood" if "FLOOD" in rt else ("Direkt" if "DIRECT" in rt else ""),
        "scope": rt.startswith("TC_") if rt else None,
        "bytes": int((entry or {}).get("hash_size") or 0) or None,
        "snr": (entry or {}).get("snr"),
        "rssi": (entry or {}).get("rssi"),
        "ways": ways,
        "placed": sum(1 for h in resolved if h["placed"]),
        "time": time.strftime("%d.%m.%Y %H:%M"),
        "device": " ".join(str(DEVICE_INFO.get(k) or "") for k in ("model", "ver")).strip(),
        "path": path,
        "alt": alt,
    }
    km = distance_text(text_recv)
    if km:
        info["km"] = km.replace("\u00b7", "").strip()
    return points, info


async def request_route_map(points, img_id, info=None):
    """Fragt den externen Karten-Dienst (MESHMAP_URL, nicht Teil dieses Repos)
    nach einem Link. Seit 27.11.2026 mit html=True: Link zeigt auf eine
    zoombare Seite mit Namen und Hop-Nummern (PNG bleibt als Vorschaubild).
    Bei Fehlern/Timeout gibt es einfach keine Karte - die Textantwort geht
    trotzdem raus, das ist kein Grund den Bot zu blockieren."""
    if not MESHMAP_ENABLED or len(points) < 2:
        return None
    try:
        # 8 s waren zu knapp: ~1x/Tag lief die Anfrage leer (Kacheln + sftp).
        timeout = aiohttp.ClientTimeout(total=float(os.environ.get("MESHMAP_TIMEOUT", "15")))
        async with aiohttp.ClientSession(timeout=timeout) as sess:
            async with sess.post(MESHMAP_URL, json={"id": img_id, "points": points,
                                                    "info": info or {}, "html": True},
                                  headers={"X-Auth": MESHMAP_TOKEN}) as resp:
                data = await resp.json()
                if resp.status == 200 and data.get("ok"):
                    return data.get("short_url")
                print(f"meshmap Fehler: {resp.status} {data}", flush=True)
    except Exception as exc:
        print(f"meshmap Anfrage fehlgeschlagen: {type(exc).__name__} {exc}", flush=True)
    return None


def build_report(text_recv, hops, snr, ptypes, public=False, map_url=None):
    """Einheitliche Auswertung fuer Kanal-Quittung und DM.
    WICHTIG: der Pfeil '↩' am Anfang des public-Kopfs ist zugleich die
    Schleifen-Sperre in on_channel_msg (Praesenz-Check, nicht mehr an einen
    festen Wortlaut gekoppelt) - er muss in JEDEM public-Zweig vorkommen.
    04.08.2026: erst 'Test in <Ort> angekommen' (Name kam zweimal
    vor: @Mention + Fliesstext) -> Ortskuerzel -> ganz weg, SNR raus (misst nur
    die letzte Teilstrecke, im Kanal irrefuehrend)."""
    budget = msg_budget()
    # kuerzesten Weg zeigen, nicht den zufaellig zuerst eingetroffenen
    entry, hops, ways = pick_entry(hops, ptypes)
    if hops == 0:
        hop_text = "direkt"
    elif isinstance(hops, int):
        hop_text = "1 Hop" if hops == 1 else f"{hops} Hops"
    else:
        hop_text = "? Hops"
    route, path_str, ways_text = "", "", ""
    if entry:
        rt = entry.get("route") or ""
        route = " Flood" if "FLOOD" in rt else (" Direkt" if "DIRECT" in rt else "")
        if ways > 1:
            ways_text = f" \u00b7 \u00fcber {ways} Wege"
        path_str = format_path(entry.get("path"), entry.get("hash_size"),
                               sender_record(text_recv))
        # Der Funkpfad enthält Repeater, aber nie den empfangenden Companion.
        # Für Menschen den letzten Luftabschnitt daher sichtbar abschließen.
        if path_str:
            path_str += f"\u2192{PATH_DISPLAY_DEST}"
        if snr is None and entry.get("snr") is not None:
            snr = entry["snr"]
    # SNR/RSSI misst IMMER nur die LETZTE Teilstrecke zum Heltec - bei Mehrhop
    # also den eigenen Repeater, nicht den Absender. Im Kanal deshalb nur
    # ausgeben, wenn direkt empfangen (dann ist es wirklich der Absender-Link).
    direkt = (hops == 0)
    _t = re.sub(r"^[^:]{1,24}:\s*", "", (text_recv or ""))
    if public:
        # SNR bewusst weggelassen (04.08.2026): misst immer
        # nur die letzte Teilstrecke zum eigenen Heltec, nicht die
        # Verbindungsqualitaet des Absenders - im Kanal irrefuehrend.
        # Echte Reply/Quote gibt es im Kanal nicht -> "@Name" ist die
        # Netz-Konvention, die Clients als Mention hervorheben. Absendername
        # gedeckelt (16 Byte) - ein einzelner langer Companion-Name soll nicht
        # das ganze Byte-Budget der Antwort auffressen.
        _who = sender_from_text(text_recv)
        if _who:
            _who = _btrim(_who, 16)
        mention = f"@{_who} " if _who else ""
        head = f"{mention}\u21a9 {hop_text}{route}{distance_text(text_recv)}{ways_text}"
    else:
        if snr is None:
            snr_text = ""
        elif direkt:
            snr_text = f" | SNR {snr} dB"
        else:
            snr_text = f" | letzte Strecke {snr} dB"
        rssi_text = ""
        if entry and entry.get("rssi") is not None:
            rssi_text = f"/{entry['rssi']} dBm"
        snippet = " ".join(_t.split())[:22]
        head = (f"\u21a9 \u2018{snippet}\u2019 | {hop_text}{route}{snr_text}{rssi_text}"
                f"{distance_text(text_recv)}{ways_text}")
    # "🗺 " belegt 5 UTF-8-Bytes statt 8 für "Karte: " und bleibt auf
    # Android als Link-Markierung gut erkennbar. Die URL ist der große Anteil.
    map_suffix = f"\n🗺 {map_url}" if map_url else ""

    def _assemble(reserve_map):
        extra = _blen(map_suffix) if reserve_map else 0
        room = budget - _blen(head) - 6 - extra      # "\nWeg: " (ASCII, 6 Byte)
        if hops == 0:
            weg = "direkt, ohne Repeater"
        elif path_str:
            weg = _clip_path(path_str, room)
        else:
            weg = "unbekannt"
        b = head + "\nWeg: " + weg if room >= 8 else head
        return b + map_suffix if reserve_map else b

    body = _assemble(reserve_map=True)
    if _blen(body) > budget:
        # Karte + volle Wegstrecke passen nicht zusammen -> Karte weglassen,
        # Weg mit vollem Budget neu aufbauen (kommt dann als eigene Nachricht).
        body = _assemble(reserve_map=False)
    return _btrim(body, budget)


async def send_dm_ensured(dest, text, label=""):
    """DM senden. Meldet das Geraet ERR_CODE_NOT_FOUND, fehlt der Kontakt in
    seiner Tabelle (Firmware rotiert sie) -> aus dem Archiv nachtragen und
    genau einmal erneut senden. Rueckgabe: (result, delivered)."""
    result = await mc.commands.send_msg_with_retry(dest, text, max_attempts=2,
                                                   timeout=15, min_timeout=8)
    delivered = result is not None and not result.is_error()
    if delivered or not isinstance(dest, dict):
        return result, delivered
    # Die Lib reicht den Geraete-Fehlercode nicht durch (payload bleibt leer),
    # deshalb wird bei JEDEM Fehlschlag einmal der Kontakt nachgetragen.
    payload = getattr(result, "payload", {}) or {}
    print(f"send_dm_ensured{label}: 1. Versuch fehlgeschlagen {payload}", flush=True)
    print(f"send_dm_ensured{label}: trage Kontakt nach: "
          f"{dest.get('adv_name')}", flush=True)
    try:
        add = await mc.commands.add_contact(dest)
        print(f"send_dm_ensured{label}: add_contact -> "
              f"{getattr(add, 'type', add)} {getattr(add, 'payload', '')}", flush=True)
    except Exception as exc:
        print(f"send_dm_ensured{label}: add_contact fehlgeschlagen: {exc}", flush=True)
        return result, False
    result = await mc.commands.send_msg_with_retry(dest, text, max_attempts=2,
                                                   timeout=15, min_timeout=8)
    delivered = result is not None and not result.is_error()
    print(f"send_dm_ensured{label}: zweiter Versuch "
          f"{'ok' if delivered else getattr(result, 'payload', result)}", flush=True)
    return result, delivered


def path_dm_target():
    """Vollen Kontakt-Datensatz besorgen. send_msg_with_retry will ein Dict;
    ein blosser Hex-String wird von dieser Lib-Version abgelehnt."""
    return find_contact(PATH_DM_TARGET_KEY) or PATH_DM_TARGET_KEY


async def send_path_dm(text_recv, hops, snr, ptypes):
    """Erweiterte Auswertung inkl. Wegstrecke an den eigenen Companion
    (PATH_DM_TARGET_KEY)."""
    await asyncio.sleep(3.0)          # nach der Public-Antwort senden
    body = build_report(text_recv, hops, snr, ptypes, public=False)
    try:
        async with lock:
            if not mc:
                return
            dest = path_dm_target()
            result, delivered = await send_dm_ensured(dest, body, " [pathdm]")
        if not delivered:
            print(f"Path DM destination={type(dest).__name__} "
                  f"key={(dest.get('public_key') if isinstance(dest, dict) else dest)[:16]} "
                  f"result={getattr(result, 'payload', result)}", flush=True)
        messages.append({"t": time.time(), "dir": "out", "from": PATH_DM_TARGET_NAME,
                         "text": body, "kind": "dm", "ack": delivered})
        print(f"Path DM {'delivered' if delivered else 'failed'} "
              f"({len(body)} chars): {body!r}", flush=True)
    except Exception as exc:
        print(f"Path DM error: {exc}", flush=True)


async def send_auto_reply(src_prefix, text_recv, snr=None):
    await asyncio.sleep(1.5)
    target = None
    for k, c in contacts.items():
        if isinstance(c, dict) and (k.lower().startswith(src_prefix.lower()) or src_prefix.lower() in k.lower()):
            target = c
            break
    snr_str = f" | SNR {snr} dB" if snr is not None else ""
    reply = f"✓ Empfangen{snr_str}"
    try:
        async with lock:
            if not mc:
                return
            destination = target if target else src_prefix
            result = await mc.commands.send_msg_with_retry(destination, reply, max_attempts=2, timeout=15, min_timeout=8)
            delivered = result is not None and not result.is_error()
            messages.append({"t": time.time(), "dir": "out", "from": (target or {}).get("adv_name", src_prefix),
                             "text": reply, "kind": "dm", "ack": delivered})
            print(f"Auto-reply {'delivered' if delivered else 'failed'} to {src_prefix}: {getattr(result, 'payload', result)}", flush=True)
    except Exception as e:
        print(f"Auto-reply error to {src_prefix}: {e}", flush=True)


def on_contact_msg(event):
    p = event.payload or {}
    print(f"INBOUND CONTACT_MSG payload={p}", flush=True)
    src = p.get("pubkey_prefix") or p.get("public_key") or p.get("sender") or ""
    txt = p.get("text", p.get("msg", p.get("message", "")))
    messages.append({"t": time.time(), "dir": "in", "from": name_for(src),
                     "text": txt, "kind": "dm"})
    if AUTO_REPLY_ENABLED and src and txt and not txt.startswith("ACK /"):
        snr = p.get("SNR")
        asyncio.create_task(send_auto_reply(src, txt, snr=snr))


def on_mesh_event(event):
    if event.type not in (EventType.NO_MORE_MSGS, EventType.RX_LOG_DATA):
        print(f"MESH EVENT {event.type}: {event.payload}", flush=True)


async def drain_pending_messages():
    global pending_drain_task
    try:
        while True:
            async with lock:
                result = await mc.commands.get_msg(timeout=12)
            print(f"CUSTOM GET_MSG result: {result.type} {result.payload}", flush=True)
            if result.type in (EventType.NO_MORE_MSGS, EventType.ERROR):
                break
            await asyncio.sleep(0.1)
    except Exception as exc:
        print(f"CUSTOM GET_MSG error: {exc}", flush=True)
    finally:
        pending_drain_task = None


def on_messages_waiting(event):
    global pending_drain_task
    print("CUSTOM MESSAGES_WAITING handler triggered", flush=True)
    if pending_drain_task is None or pending_drain_task.done():
        pending_drain_task = asyncio.create_task(drain_pending_messages())
    else:
        print("CUSTOM MESSAGES_WAITING coalesced into active drain", flush=True)


async def send_public_test_reply(channel_idx, text_recv, path_len, snr=None):
    """Quittung in den Public-Kanal, jetzt inkl. aufgeloester Wegstrecke.
    Kanal-Broadcasts haben keinen Funk-ACK."""
    # Etwas warten: Flood-Kopien ueber andere Wege treffen verzoegert ein,
    # erst danach ist der Mehrwege-Zaehler aussagekraeftig.
    await asyncio.sleep(float(os.environ.get("PUBLIC_REPLY_DELAY", "5")))
    hops = 0 if path_len == 255 else (path_len if isinstance(path_len, int) else None)
    ptypes = ("GRP_TXT", "GRP_DATA")
    # Karte VOR dem Text anfragen: nur so kann build_report entscheiden, ob
    # der Link noch mit in die Textantwort passt (eine Nachricht) oder nicht
    # (dann zwei - Text zuerst, Karte separat als Fallback unten).
    map_url = None
    if MESHMAP_ENABLED:
        points, info = resolve_path_points(text_recv, hops, ptypes)
        map_url = await request_route_map(points, f"{int(time.time())}", info)
    reply = build_report(text_recv, hops, snr, ptypes, public=True, map_url=map_url)
    try:
        async with lock:
            if not mc:
                return
            result = await mc.commands.send_chan_msg(channel_idx, reply)
        accepted = result is not None and not result.is_error()
        messages.append({"t": time.time(), "dir": "out", "from": f"#{channel_idx}",
                         "text": reply, "kind": "chan", "ack": None, "accepted": accepted})
        print(f"Public Test reply {'accepted' if accepted else 'failed'} on channel {channel_idx}: "
              f"{getattr(result, 'payload', result)}", flush=True)
        if accepted and map_url and map_url not in reply:
            # Karte passte nicht mit in die Textantwort -> als eigene Nachricht.
            async with lock:
                if not mc:
                    return
                map_result = await mc.commands.send_chan_msg(channel_idx, f"Karte: {map_url}")
            map_accepted = map_result is not None and not map_result.is_error()
            messages.append({"t": time.time(), "dir": "out", "from": f"#{channel_idx}",
                             "text": f"Karte: {map_url}", "kind": "chan", "ack": None,
                             "accepted": map_accepted})
            print(f"Karten-Link {'accepted' if map_accepted else 'failed'} on channel "
                  f"{channel_idx}: {map_url}", flush=True)
    except Exception as exc:
        print(f"Public Test reply error on channel {channel_idx}: {exc}", flush=True)


# Drossel fuer die Test-Antwort (27.11.2026): jede Antwort flutet das
# ganze Mesh. Pro Absender hoechstens eine Antwort alle 10 Minuten, insgesamt
# hoechstens eine pro Minute. Eigene Knoten (PUBLIC_REPLY_EXEMPT) nur ohne
# Absender-Sperre, die Minuten-Sperre gilt auch fuer sie. Zustand nur im
# Speicher (nach Neustart frei).
PUBLIC_REPLY_SENDER_GAP = float(os.environ.get("PUBLIC_REPLY_SENDER_GAP", "600"))
PUBLIC_REPLY_GLOBAL_GAP = float(os.environ.get("PUBLIC_REPLY_GLOBAL_GAP", "60"))
PUBLIC_REPLY_EXEMPT = {n.strip().lower() for n in
                       os.environ.get("PUBLIC_REPLY_EXEMPT", "").split(",") if n.strip()}
_reply_last_by_sender = {}
_reply_last_any = [0.0]


def public_reply_allowed(text):
    """-> (erlaubt?, Grund). Bei True wird die Antwort sofort verbucht."""
    now = time.time()
    who = (sender_from_text(text) or "?").strip().lower()
    if now - _reply_last_any[0] < PUBLIC_REPLY_GLOBAL_GAP:
        return False, f"global, letzte Antwort vor {now - _reply_last_any[0]:.0f} s"
    last = _reply_last_by_sender.get(who, 0.0)
    if who not in PUBLIC_REPLY_EXEMPT and now - last < PUBLIC_REPLY_SENDER_GAP:
        return False, f"Absender, letzte Antwort vor {now - last:.0f} s"
    _reply_last_any[0] = now
    _reply_last_by_sender[who] = now
    if len(_reply_last_by_sender) > 500:
        for k in [k for k, t in _reply_last_by_sender.items() if now - t > PUBLIC_REPLY_SENDER_GAP]:
            del _reply_last_by_sender[k]
    return True, ""


def on_channel_msg(event):
    p = event.payload or {}
    channel_idx = p.get("channel_idx")
    text = p.get("text", p.get("msg", ""))
    print(f"INBOUND CHANNEL_MSG payload={p}", flush=True)
    messages.append({"t": time.time(), "dir": "in", "from": "#%s" % channel_idx,
                     "text": text, "kind": "chan"})
    # Firmware 1.16 exposes no sender key or reply-message ID for channel posts.
    # Use a quoted channel response, only for the whole word 'Test'. Timestamp-based
    # de-duplication prevents poll/event duplicates and our receipt contains no trigger.
    msg_id = (channel_idx, p.get("sender_timestamp"), text)
    # NUR den Nachrichtentext pruefen, nicht den Absendernamen (s. strip_sender_prefix)
    _body = strip_sender_prefix(text) if isinstance(text, str) else ""
    if (PUBLIC_TEST_REPLY_ENABLED and channel_idx == PUBLIC_CHANNEL_IDX and
            isinstance(text, str) and re.search(r"\btest\b", _body, re.IGNORECASE) and
            "↩" not in text and
            msg_id not in public_replied):
        public_replied.append(msg_id)
        allowed, why = public_reply_allowed(text)
        if allowed:
            asyncio.create_task(send_public_test_reply(channel_idx, text, p.get("path_len"), p.get("SNR")))
        else:
            print(f"Public Test reply gedrosselt ({why}): {text!r}", flush=True)
        if PATH_DM_ENABLED:
            _pl = p.get("path_len")
            _hops = 0 if _pl == 255 else (_pl if isinstance(_pl, int) else None)
            asyncio.create_task(send_path_dm(text, _hops, p.get("SNR"), ("GRP_TXT", "GRP_DATA")))


async def refresh_contacts():
    global contacts, names
    if not mc:
        return False
    try:
        async with lock:
            res = await mc.commands.get_contacts(timeout=30)
            if hasattr(res, "is_error") and res.is_error():
                cached = getattr(mc, "contacts", None)
                if isinstance(cached, dict) and cached:
                    print(f"refresh_contacts: device error {res.payload}; using {len(cached)} cached contacts", flush=True)
                    cts = cached
                else:
                    print(f"refresh_contacts: device error {res.payload}; keeping {len(contacts)} existing contacts", flush=True)
                    return False
            else:
                cts = getattr(res, "payload", None) or getattr(mc, "contacts", None) or res
        if isinstance(cts, list):
            cd = {}
            for item in cts:
                if isinstance(item, dict):
                    pk = item.get("public_key") or item.get("pubkey") or item.get("key") or item.get("pubkey_prefix") or ""
                    if pk:
                        cd[pk.lower()] = item
            cts = cd
        if isinstance(cts, dict) and cts and not (set(cts) == {"reason"}):
            contacts = cts
            names = {k.lower(): (c.get("adv_name", "") if isinstance(c, dict) else "") for k, c in cts.items()}
            print(f"refresh_contacts: loaded {len(contacts)} contacts", flush=True)
            return True
        print(f"refresh_contacts: invalid/empty result; keeping {len(contacts)} existing contacts", flush=True)
        return False
    except Exception as e:
        print(f"refresh_contacts exception: {e}; keeping {len(contacts)} existing contacts", flush=True)
        return False


async def poll_msgs():
    await ready.wait()
    while True:
        try:
            async with lock:
                result = await mc.commands.get_msg(timeout=5)
            if result and result.type not in (EventType.NO_MORE_MSGS, EventType.ERROR):
                print(f"Message poll result: {result.type} {result.payload}", flush=True)
        except Exception as e:
            print(f"poll_msgs: {e}", flush=True)
        await asyncio.sleep(1.0)


async def trace_loop():
    await ready.wait()
    while True:
        try:
            async with lock:
                r = await meshtrace.trace_once(mc, REPEATER_KEY)
            if r and r.get("dn_snr") is not None:
                r["ts"] = time.time()
                link.update(r)
        except Exception:
            pass
        await asyncio.sleep(120)


async def contacts_loop():
    await ready.wait()
    await asyncio.sleep(3)
    while True:
        await refresh_contacts()
        await asyncio.sleep(300)


TG_TOKEN = os.environ.get("TG_TOKEN", "")
TG_CHAT = os.environ.get("TG_CHAT", "")
NEIGHBOUR_EVERY = float(os.environ.get("NEIGHBOUR_EVERY", "3600"))
KNOWN_NB_PATH = os.environ.get("KNOWN_NB_PATH", os.path.join(DATA_DIR, "known_neighbours.json"))
REPEATER_CLI_WRITE = os.environ.get("REPEATER_CLI_WRITE", "0") == "1"


def tg_notify(text):
    """Meldung in die Telegram-Gruppe (nur SENDEN, kein Polling - ein Bot, der
    anderswo schon abgefragt wird, liefert sonst 409)."""
    if not TG_TOKEN or not TG_CHAT:
        return False
    try:
        import urllib.request, urllib.parse
        data = urllib.parse.urlencode({"chat_id": TG_CHAT, "text": text}).encode()
        urllib.request.urlopen(urllib.request.Request(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage", data=data), timeout=15)
        return True
    except Exception as exc:
        print(f"tg_notify: {exc}", flush=True)
        return False


def load_known_neighbours():
    """Kumulativer Stand - waechst nur, schrumpft nie (sonst Flap-Spam)."""
    try:
        with open(KNOWN_NB_PATH, encoding="utf-8") as fh:
            d = json.load(fh)
        if isinstance(d, dict):
            d = d.get("keys") or []
        return {str(k).lower() for k in d if k}
    except Exception:
        return set()


def save_known_neighbours(keys):
    try:
        os.makedirs(os.path.dirname(KNOWN_NB_PATH), exist_ok=True)
        tmp = KNOWN_NB_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"updated": int(time.time()), "keys": sorted(keys)}, fh)
        os.replace(tmp, KNOWN_NB_PATH)
    except Exception as exc:
        print(f"save_known_neighbours: {exc}", flush=True)


def node_name(pubkey_prefix):
    """Nachbar-Key -> lesbarer Name aus der persistenten Namens-DB."""
    p = (pubkey_prefix or "").lower()
    if not p:
        return "?"
    for pk, rec in name_db.items():
        if pk.startswith(p) or p.startswith(pk[:len(p)]):
            if rec.get("name"):
                return rec["name"]
    return p[:8]


def repeater_contact():
    """Der eigene Repeater - ueber find_contact(), NICHT ueber die leere contacts-Liste."""
    return find_contact(REPEATER_KEY) or {
        "public_key": REPEATER_KEY, "adv_name": REPEATER_NAME, "type": 2,
        "out_path_len": 0, "out_path": "", "out_path_hash_mode": 0, "flags": 0}


async def repeater_neighbours():
    """Nachbarliste des eigenen Repeaters holen (aufbereitet)."""
    rep = repeater_contact()
    async with lock:
        if not mc:
            return None
        await meshadmin.login(mc, rep, REPEATER_PW)
        nbs = await meshadmin.read_neighbours(mc, rep, timeout=15)
    if not nbs:
        return None
    out = []
    for nb in nbs:
        pk = (nb.get("pubkey") or "").lower()
        out.append({"key": pk, "name": node_name(pk), "snr": nb.get("snr"),
                    "mins_ago": round((nb.get("secs_ago") or 0) / 60)})
    out.sort(key=lambda x: (x["snr"] is None, -(x["snr"] or -99)))
    return out


async def repeater_cli(cmd):
    """Admin-CLI-Befehl an den Repeater; Antwort kommt als Textnachricht zurueck."""
    rep = repeater_contact()
    got = []

    def _on(ev):
        t = (ev.payload or {}).get("text") or ""
        if t:
            got.append(t)

    mc.subscribe(EventType.CONTACT_MSG_RECV, _on)
    try:
        async with lock:
            await meshadmin.login(mc, rep, REPEATER_PW)
        # Zwei Versuche: der ERSTE Request nach dem Login wird gelegentlich
        # verschluckt (gleiche Falle wie in meshadmin._read dokumentiert).
        for attempt in range(2):
            async with lock:
                await mc.commands.send_cmd(rep, cmd)
            for _ in range(24):
                if got:
                    break
                await asyncio.sleep(0.5)
                try:
                    async with lock:
                        await mc.commands.get_msg(timeout=3)
                except Exception:
                    pass
            if got:
                break
            print(f"repeater_cli: {cmd!r} Versuch {attempt+1} ohne Antwort, wiederhole", flush=True)
    finally:
        try:
            mc.unsubscribe(_on)
        except Exception:
            pass
    return got[0].lstrip("> ").strip() if got else None


CLOCK_CHECK_ENABLED = os.environ.get("CLOCK_CHECK_ENABLED", "1") == "1"
CLOCK_MAX_DRIFT = int(os.environ.get("CLOCK_MAX_DRIFT", "300"))   # Sekunden
CLOCK_CSV = os.environ.get("CLOCK_CSV", os.path.join(DATA_DIR, "repeater_clock.csv"))


def parse_repeater_clock(raw):
    """'16:11 - 1/8/2026 UTC' -> Sekunden seit Epoch (UTC). None wenn unlesbar.
    Das Format ist Tag/Monat/Jahr (am 1. August meldete der Repeater '1/8/2026')."""
    m = re.match(r"\s*(\d{1,2}):(\d{2})\s*-\s*(\d{1,2})/(\d{1,2})/(\d{4})", raw or "")
    if not m:
        return None
    hh, mm, day, mon, year = (int(x) for x in m.groups())
    try:
        import calendar
        return calendar.timegm((year, mon, day, hh, mm, 0, 0, 0, 0))
    except Exception:
        return None


def _clock_log(drift, raw, action):
    try:
        new = not os.path.exists(CLOCK_CSV)
        with open(CLOCK_CSV, "a", encoding="utf-8") as f:
            if new:
                f.write("ts,repeater_clock,drift_s,action\n")
            f.write(f"{int(time.time())},{(raw or '').replace(',', ' ')},"
                    f"{'' if drift is None else int(drift)},{action}\n")
    except Exception as e:
        print(f"clock_watch: CSV {e}", flush=True)


async def clock_check():
    """Repeater-Uhr pruefen und bei Abweichung per 'clock sync' stellen.

    WICHTIG: Die Firmware akzeptiert nur Korrekturen NACH VORN
    (MeshCore Issue #1332). Geht die Uhr vor, hilft nur Stromlos-Machen -
    dann wird nur gewarnt, nicht gestellt. 'clock sync' uebertraegt die Zeit
    UNSERES Knotens, die kommt vom Host (NTP).
    """
    raw = await repeater_cli("clock")
    if not raw:
        print("clock_watch: keine Antwort auf 'clock'", flush=True)
        return None
    rep_ts = parse_repeater_clock(raw)
    if rep_ts is None:
        print(f"clock_watch: Antwort unlesbar: {raw!r}", flush=True)
        _clock_log(None, raw, "unlesbar")
        return None
    drift = rep_ts - time.time()          # positiv = Repeater geht VOR
    print(f"clock_watch: Repeater meldet {raw!r}, Abweichung {drift:+.0f}s", flush=True)

    if abs(drift) <= CLOCK_MAX_DRIFT:
        _clock_log(drift, raw, "ok")
        return drift

    if drift > 0:
        # Uhr in der Zukunft -> Firmware nimmt keine Rueckkorrektur an
        _clock_log(drift, raw, "zukunft-nicht-korrigierbar")
        tg_notify(
            "\u23F0 Repeater-Uhr geht VOR um "
            f"{drift/3600:.1f} h ({raw}).\n"
            "Die Firmware laesst sich nicht zurueckstellen (Issue #1332) - "
            "hilft nur: Repeater komplett stromlos machen (Akku UND Solar).")
        return drift

    # Uhr geht nach -> stellen
    print(f"clock_watch: stelle Uhr (nach um {-drift/3600:.1f} h)", flush=True)
    await asyncio.sleep(2)
    await repeater_cli("clock sync")
    await asyncio.sleep(3)
    raw2 = await repeater_cli("clock")
    ts2 = parse_repeater_clock(raw2)
    drift2 = None if ts2 is None else ts2 - time.time()
    if drift2 is not None and abs(drift2) <= CLOCK_MAX_DRIFT:
        _clock_log(drift2, raw2, "korrigiert")
        tg_notify(
            "\u23F0 Repeater-Uhr korrigiert.\n"
            f"vorher: {raw} (lag {-drift/3600:.1f} h zurueck)\n"
            f"jetzt:  {raw2}")
        print(f"clock_watch: korrigiert -> {raw2!r}", flush=True)
    else:
        _clock_log(drift2, raw2, "sync-fehlgeschlagen")
        tg_notify(
            "\u26A0\uFE0F Repeater-Uhr liess sich NICHT stellen.\n"
            f"gemeldet: {raw2 or 'keine Antwort'} (Soll-Abweichung {-drift/3600:.1f} h)")
        print(f"clock_watch: sync fehlgeschlagen, jetzt {raw2!r}", flush=True)
    return drift2


CLOCK_EVERY = int(os.environ.get("CLOCK_EVERY", "21600"))      # 6 h
CLOCK_FIRST_DELAY = int(os.environ.get("CLOCK_FIRST_DELAY", "900"))


async def clock_watch_loop():
    """Eigener, SEHR sparsamer Takt fuer die Repeater-Uhr.

    Der Repeater drosselt Admin-Zugriffe hart und verweigert dann sogar den
    Login (01.08. reproduziert). Die Uhr laeuft aber nur nach einem Reboot
    weg - eine Kontrolle alle paar Stunden reicht voellig. Bewusst NICHT an
    die stuendliche Nachbar-Schleife gekoppelt, damit sich beide nie in die
    Quere kommen.
    """
    if not CLOCK_CHECK_ENABLED:
        return
    if not REPEATER_KEY:
        print("clock_watch: aus (REPEATER_KEY nicht gesetzt)", flush=True)
        return
    await ready.wait()
    await asyncio.sleep(CLOCK_FIRST_DELAY)
    print(f"clock_watch: aktiv (alle {CLOCK_EVERY/3600:.1f} h)", flush=True)
    while True:
        try:
            await clock_check()
        except Exception as e:
            print(f"clock_watch: {e}", flush=True)
        await asyncio.sleep(CLOCK_EVERY)


async def neighbour_watch_loop():
    """Periodisch die Nachbarn des eigenen Repeaters pruefen und NEUE per Telegram melden."""
    global known_neighbours
    if not REPEATER_KEY:
        print("neighbour_watch: aus (REPEATER_KEY nicht gesetzt)", flush=True)
        return
    await ready.wait()
    await asyncio.sleep(20)
    known_neighbours = load_known_neighbours()
    print(f"neighbour_watch: {len(known_neighbours)} Nachbarn bereits bekannt "
          f"(Intervall {NEIGHBOUR_EVERY:.0f}s)", flush=True)
    while True:
        try:
            nbs = await repeater_neighbours()
            if nbs:
                current = {n["key"] for n in nbs if n["key"]}
                if not known_neighbours:
                    # Erstlauf: nur seeden, nicht melden (sonst 11 Meldungen auf einmal)
                    known_neighbours = current
                    save_known_neighbours(known_neighbours)
                    print(f"neighbour_watch: Erstlauf, {len(current)} Nachbarn geseedet", flush=True)
                else:
                    new = current - known_neighbours
                    if new:
                        known_neighbours |= new
                        save_known_neighbours(known_neighbours)
                        det = [f"{n['name']} ({n['snr']} dB)" for n in nbs if n["key"] in new]
                        notice = ("\U0001F4E1 Neue Nachbarn am Repeater: "
                                  + ", ".join(det)
                                  + f"\nGesamt jetzt: {len(current)}")
                        ok = tg_notify(notice)
                        print(f"neighbour_watch: {len(new)} neu -> Telegram {'ok' if ok else 'FEHLER'}: "
                              f"{'; '.join(det)}", flush=True)
        except Exception as e:
            print(f"neighbour_watch: {e}", flush=True)
        await asyncio.sleep(NEIGHBOUR_EVERY)



async def fetch_and_send_neighbours():
    global contacts, names
    if not mc:
        return "Not connected to serial"
    if not REPEATER_KEY or not PATH_DM_TARGET_KEY:
        return "REPEATER_KEY und PATH_DM_TARGET_KEY setzen"

    target_rep = None
    user_target = None

    for k, c in contacts.items():
        if isinstance(c, dict):
            if REPEATER_KEY[:8] in k.lower():
                target_rep = c
            if PATH_DM_TARGET_KEY[:8] in k.lower():
                user_target = c

    if not target_rep:
        target_rep = {"public_key": REPEATER_KEY, "adv_name": REPEATER_NAME, "type": 2, "out_path_len": 0, "out_path": ""}
    if not user_target:
        user_target = {"public_key": PATH_DM_TARGET_KEY, "adv_name": PATH_DM_TARGET_NAME or "?", "type": 1, "out_path_len": 0, "out_path": ""}

    print("Fetching neighbour list from repeater...", flush=True)

    nb_lines = []
    try:
        async with lock:
            await meshadmin.login(mc, target_rep, REPEATER_PW)
            nbs = await meshadmin.read_neighbours(mc, target_rep, timeout=12)
            if nbs:
                for idx, nb in enumerate(nbs, 1):
                    pk = nb.get("pubkey", "").lower()
                    nm = name_for(pk)
                    snr = nb.get("snr")
                    mins = round(nb.get("secs_ago", 0) / 60)
                    nb_lines.append(f"{idx}. {nm} ({snr}dB, vor {mins}m)")
    except Exception as e:
        print("Error reading neighbours:", e, flush=True)
        
    if nb_lines:
        msg = f"📡 Repeater-Nachbarn ({len(nb_lines)}):\n" + "\n".join(nb_lines)
    else:
        msg = "📡 Repeater-Nachbarn: keine Antwort vom Repeater"

    try:
        async with lock:
            await mc.commands.send_msg(user_target, msg)
            messages.append({"t": time.time(), "dir": "out", "from": user_target.get("adv_name", "?"),
                             "text": msg, "kind": "dm", "ack": True})
        print(f"SUCCESS sent neighbour DM to {user_target.get('adv_name')}:\n{msg}", flush=True)
        return msg
    except Exception as e:
        print("Error sending DM:", e, flush=True)
        return f"Error sending DM: {e}"


async def h_repeater(req):
    """Nachbarn + Kernwerte des eigenen Repeaters auf Abruf - ohne Dienst-Stop."""
    if not REPEATER_KEY:
        return web.json_response({"ok": False, "err": "REPEATER_KEY nicht gesetzt"}, status=400)
    try:
        nbs = await repeater_neighbours()
        if nbs is None:
            return web.json_response({"ok": False, "err": "keine Antwort vom Repeater"}, status=504)
        body = {"ok": True, "neighbours": nbs, "count": len(nbs),
                "known_total": len(known_neighbours)}
        if req.query.get("cli"):
            body["cli"] = {}
            for c in ("get tx", "get radio"):
                body["cli"][c] = await repeater_cli(c)
        return web.json_response(body)
    except Exception as e:
        return web.json_response({"ok": False, "err": str(e)}, status=500)


async def h_repeater_cli(req):
    """Admin-CLI. Schreibbefehle nur mit REPEATER_CLI_WRITE=1 (Web-UI lauscht auf 0.0.0.0)."""
    try:
        data = await req.json()
    except Exception:
        return web.json_response({"ok": False, "err": "bad json"}, status=400)
    cmd = (data.get("cmd") or "").strip()
    if not cmd:
        return web.json_response({"ok": False, "err": "cmd fehlt"}, status=400)
    if not REPEATER_KEY:
        return web.json_response({"ok": False, "err": "REPEATER_KEY nicht gesetzt"}, status=400)
    # 'clock' liest nur; 'clock sync' stellt die Uhr -> nur mit REPEATER_CLI_WRITE=1
    readonly = bool(re.match(r"^(get|ver|status)\b", cmd, re.IGNORECASE)
                    or re.fullmatch(r"clock", cmd, re.IGNORECASE))
    if not readonly and not REPEATER_CLI_WRITE:
        return web.json_response({"ok": False, "err": "Schreibbefehle gesperrt "
                                  "(REPEATER_CLI_WRITE=1 setzen)"}, status=403)
    print(f"repeater_cli via API: {cmd!r}", flush=True)
    try:
        r = await repeater_cli(cmd)
        return web.json_response({"ok": r is not None, "cmd": cmd, "response": r})
    except Exception as e:
        return web.json_response({"ok": False, "err": str(e)}, status=500)


async def h_trigger_neighbours(req):
    asyncio.create_task(fetch_and_send_neighbours())
    return web.json_response({"ok": True, "status": "neighbour scan started in background"})


async def h_state(req):
    cl = []
    for k, c in contacts.items():
        if not isinstance(c, dict):
            continue
        cl.append({"key": k[:16], "name": c.get("adv_name", "?"),
                   "type": c.get("type"), "path": c.get("out_path_len")})
    cl.sort(key=lambda x: (x["type"] or 9, x["name"].lower()))
    msgs = list(messages)[-120:]
    self_info = dict(getattr(mc, "self_info", {}) or {}) if mc else {}
    for key, value in list(self_info.items()):
        if isinstance(value, (bytes, bytearray)):
            self_info[key] = bytes(value).hex()
    return web.json_response({"contacts": cl, "messages": msgs, "link": link,
                              "self": self_info,
                              "uptime": round(time.time() - boot_ts)})


async def h_send(req):
    try:
        data = await req.json()
    except Exception:
        return web.json_response({"ok": False, "err": "bad json"}, status=400)
    to = (data.get("to") or "").strip()
    text = (data.get("text") or "").strip()
    if not to or not text:
        return web.json_response({"ok": False, "err": "to+text noetig"}, status=400)
    target = contacts.get(to)
    if target is None:
        for k, c in contacts.items():
            if isinstance(c, dict) and (to.lower() in k.lower() or to.lower() in (c.get("adv_name", "") or "").lower()):
                target = c
                break
    if target is None:
        target = find_contact(to)
    if target is None and len(to) == 64 and all(ch in "0123456789abcdefABCDEF" for ch in to):
        target = to
    if target is None:
        return web.json_response({"ok": False, "err": "Kontakt nicht gefunden"}, status=404)
    try:
        async with lock:
            sent, ack = await send_dm_ensured(target, text, " [api]")
        label = target.get("adv_name", "?") if isinstance(target, dict) else to[:12]
        messages.append({"t": time.time(), "dir": "out", "from": label,
                         "text": text, "kind": "dm", "ack": ack})
        return web.json_response({"ok": True, "ack": ack})
    except Exception as e:
        return web.json_response({"ok": False, "err": str(e)[:140]})


async def h_set_channel(req):
    """One-shot, loopback-only channel import for maintenance."""
    global CHANNEL_ADMIN_TOKEN, PUBLIC_CHANNEL_IDX
    if req.remote not in {"127.0.0.1", "::1"} or not CHANNEL_ADMIN_TOKEN:
        raise web.HTTPNotFound()
    token = req.headers.get("X-Channel-Admin-Token", "")
    if not hmac.compare_digest(token, CHANNEL_ADMIN_TOKEN):
        return web.json_response({"ok": False, "err": "unauthorized"}, status=401)
    try:
        data = await req.json()
        idx = int(data.get("slot"))
        name = str(data.get("name") or "").strip()
        secret_hex = str(data.get("secret") or "").strip()
        secret = bytes.fromhex(secret_hex)
    except (TypeError, ValueError):
        return web.json_response({"ok": False, "err": "bad request"}, status=400)
    if not 0 <= idx < 40 or not name or len(secret) != 16:
        return web.json_response({"ok": False, "err": "invalid channel"}, status=400)
    try:
        async with lock:
            result = await mc.commands.set_channel(idx, name, secret)
            if result is None or result.type != EventType.OK:
                raise RuntimeError("set_channel failed")
            check = await mc.commands.get_channel(idx)
        if (check is None or check.type != EventType.CHANNEL_INFO or
                check.payload.get("channel_name") != name or
                bytes(check.payload.get("channel_secret") or b"") != secret):
            raise RuntimeError("channel verification failed")
        PUBLIC_CHANNEL_IDX = idx
        CHANNEL_ADMIN_TOKEN = ""
        print(f"Local one-shot channel import completed: slot={idx} name={name}; "
              "test responder moved to this slot", flush=True)
        return web.json_response({"ok": True, "slot": idx, "name": name})
    except Exception as e:
        print(f"Local one-shot channel import failed: {type(e).__name__}: {e}", flush=True)
        return web.json_response({"ok": False, "err": str(e)[:140]}, status=500)


INDEX = """<!doctype html><html lang=de><head><meta charset=utf-8>
<meta name=viewport content="width=device-width,initial-scale=1">
<title>MeshCore Heltec</title><style>
body{font-family:system-ui,sans-serif;margin:0;background:#0f1420;color:#e6e6e6}
header{background:#1b2740;padding:10px 14px;font-weight:600}
#link{font-size:.85em;color:#9fb3d1;padding:6px 14px;background:#141c2e}
#msgs{padding:8px 14px;height:50vh;overflow:auto}
.m{padding:4px 8px;margin:4px 0;border-radius:8px;max-width:85%}
.in{background:#22304d}.out{background:#274a2a;margin-left:auto}
.meta{font-size:.72em;color:#9fb3d1}
#bar{display:flex;gap:6px;padding:8px 14px;background:#141c2e;align-items:center}
#bar input[type=text]{flex:1}
#bar label{display:flex;align-items:center;gap:4px;white-space:nowrap;cursor:pointer}
form{display:flex;gap:6px;padding:10px 14px;background:#141c2e;position:sticky;bottom:0}
select,input,button{padding:8px;border-radius:6px;border:1px solid #33405c;background:#0f1420;color:#e6e6e6}
input[type=text]{flex:1}button{background:#2a6df0;border:0;cursor:pointer}
.ackok{color:#5fd35f}.ackno{color:#e0a33a}
</style></head><body>
<header>📡 MeshCore Heltec V3 <span id=up class=meta></span></header>
<div id=link>Link: …</div>
<div id=msgs></div>
<div id=bar>
<input type=text id=filter placeholder="🔍 Kontakt suchen (Name oder Key)…" autocomplete=off>
<label class=meta><input type=checkbox id=onlyp checked> nur Personen</label>
</div>
<form id=f>
<select id=to></select>
<input type=text id=t placeholder="Nachricht…" autocomplete=off>
<button>Senden</button>
</form>
<script>
let lastTo=null,allContacts=[],lastN=-1;
function fmt(ts){let d=new Date(ts*1000);return d.toLocaleTimeString('de-DE',{hour:'2-digit',minute:'2-digit'})}
function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
function renderContacts(){
 let q=document.getElementById('filter').value.trim().toLowerCase();
 let onlyp=document.getElementById('onlyp').checked;
 let sel=document.getElementById('to'),cur=sel.value||lastTo;
 let list=allContacts.filter(c=>(!onlyp||c.type===1)&&(!q||c.name.toLowerCase().includes(q)||(c.key||'').includes(q)));
 sel.innerHTML='';
 list.forEach(c=>{
   let o=document.createElement('option');
   o.value=c.key;
   o.textContent=c.name + " [t" + c.type + (c.path>=0?" p"+c.path:"") + "]";
   sel.appendChild(o);
 });
 if(cur&&list.some(c=>c.key===cur))sel.value=cur;
 let lbl=document.querySelector('#bar label');
 if(lbl)lbl.style.display=q?'none':'';
}
function renderMsgs(msgs){
 let box=document.getElementById('msgs');
 box.innerHTML='';
 msgs.forEach(m=>{
  let d=document.createElement('div');
  d.className='m '+(m.dir==='in'?'in':'out');
  let ak=m.kind==='dm'&&m.dir==='out'?(m.ack?' <span class=ackok>✓ ACK</span>':' <span class=ackno>⏳ NOACK</span>'):'';
  d.innerHTML="<div class=meta>" + fmt(m.t) + " — <b>" + esc(m.from) + "</b>" + ak + "</div><div>" + esc(m.text) + "</div>";
  box.appendChild(d);
 });
 box.scrollTop=box.scrollHeight;
}
async function refresh(){
 try{
  let r=await fetch('/api/state');
  let data=await r.json();
  allContacts=data.contacts||[];
  renderContacts();
  if((data.messages||[]).length!==lastN){lastN=(data.messages||[]).length;renderMsgs(data.messages||[]);}
  let l=data.link||{};
  document.getElementById('link').textContent=l.dn_snr!=null?"Link Repeater: ↑ " + l.up_snr + " dB | ↓ " + l.dn_snr + " dB (" + l.dn_rssi + " dBm)":"Link Repeater: …";
  document.getElementById('up').textContent="(up " + Math.round(data.uptime/60) + "m)";
 }catch(e){}
}
document.getElementById('filter').addEventListener('input',renderContacts);
document.getElementById('onlyp').addEventListener('change',renderContacts);
document.getElementById('f').addEventListener('submit',async e=>{
 e.preventDefault();
 let to=document.getElementById('to').value,t=document.getElementById('t').value.trim();
 if(!to||!t)return;
 lastTo=to;
 document.getElementById('t').value='';
 try{
  await fetch('/api/send',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({to,text:t})});
  refresh();
 }catch(e){}
});
refresh();setInterval(refresh,3000);
</script></body></html>"""


async def h_index(req):
    return web.Response(text=INDEX, content_type="text/html")


async def init_serial():
    global mc, PUBLIC_CHANNEL_IDX
    global PENDING_CHANNEL_SLOT, PENDING_CHANNEL_NAME, PENDING_CHANNEL_SECRET
    # Never toggle DTR/RTS on Heltec V3 here: the CP2102 auto-reset circuit can
    # appear as a boot-button long press and activate CLI Rescue, disabling the
    # binary Companion protocol shortly after startup.
    print("Connecting to Heltec without DTR/RTS reset...", flush=True)
    mc = await MeshCore.create_serial(PORT_SERIAL, baudrate=BAUD, auto_reconnect=False)
    if mc is None or not mc.is_connected:
        raise RuntimeError("Heltec did not answer the MeshCore serial handshake")

    mc.subscribe(None, on_mesh_event)
    mc.subscribe(EventType.MESSAGES_WAITING, on_messages_waiting)
    mc.subscribe(EventType.CONTACT_MSG_RECV, on_contact_msg)
    mc.subscribe(EventType.CHANNEL_MSG_RECV, on_channel_msg)
    mc.subscribe(EventType.RX_LOG_DATA, note_rx_log)
    mc.subscribe(EventType.ADVERTISEMENT, on_advertisement)
    mc.subscribe(EventType.NEW_CONTACT, on_contact_record)
    mc.subscribe(EventType.NEXT_CONTACT, on_contact_record)
    info = await mc.commands.send_device_query()
    print(f"Heltec device: {info.payload}", flush=True)
    if isinstance(getattr(info, "payload", None), dict):
        DEVICE_INFO.update({k: info.payload.get(k) for k in ("model", "ver")})
    identity = getattr(mc, "self_info", {}) or {}
    pubkey = identity.get("public_key", b"")
    if isinstance(pubkey, (bytes, bytearray)):
        pubkey = bytes(pubkey).hex()
    print(f"Heltec identity: name={identity.get('name')} public_key={pubkey}", flush=True)
    if PENDING_CHANNEL_SLOT or PENDING_CHANNEL_NAME or PENDING_CHANNEL_SECRET:
        try:
            idx = int(PENDING_CHANNEL_SLOT)
            secret = bytes.fromhex(PENDING_CHANNEL_SECRET)
            if not 0 <= idx < 40 or not PENDING_CHANNEL_NAME or len(secret) != 16:
                raise ValueError("invalid pending channel")
            result = await mc.commands.set_channel(idx, PENDING_CHANNEL_NAME, secret)
            if result is None or result.type != EventType.OK:
                reason = getattr(result, "payload", None)
                raise RuntimeError(f"set_channel failed: {reason}")
            check = await mc.commands.get_channel(idx)
            if (check is None or check.type != EventType.CHANNEL_INFO or
                    check.payload.get("channel_name") != PENDING_CHANNEL_NAME or
                    bytes(check.payload.get("channel_secret") or b"") != secret):
                raise RuntimeError("channel verification failed")
            PUBLIC_CHANNEL_IDX = idx
            print(f"Startup channel import completed: slot={idx} "
                  f"name={PENDING_CHANNEL_NAME}; test responder moved", flush=True)
        finally:
            PENDING_CHANNEL_SLOT = ""
            PENDING_CHANNEL_NAME = ""
            PENDING_CHANNEL_SECRET = ""
    # Contact streaming is intentionally NOT part of startup. With a full 350-slot
    # table the firmware/library iterator can time out and used to block all RX.
    # Auto replies use the sender key from CONTACT_MSG_RECV and need no contact cache.
    name_db_load()
    print(f"Custom MESSAGES_WAITING fetch enabled; auto_reply={AUTO_REPLY_ENABLED}; "
          f"public_test_reply={PUBLIC_TEST_REPLY_ENABLED} channel={PUBLIC_CHANNEL_IDX}", flush=True)
    ready.set()
    print(f"Serial connection initialized successfully; contacts={len(contacts)}", flush=True)


async def on_startup(app):
    await init_serial()
    # Empty the persisted queue before other maintenance commands start. Further
    # queue notifications are coalesced into one event-driven drain; a permanent
    # GET_MSG poll used to create overlapping readers and starve channel replies.
    await drain_pending_messages()
    # Keep trace/contact scans disabled.
    # Nachbar-Watcher AKTIV (war frueher nie gestartet -> keine Meldungen).
    # Trace-/Contact-Scans bleiben bewusst aus (blockierten frueher die RX).
    app["tasks"] = [asyncio.create_task(neighbour_watch_loop()),
                    asyncio.create_task(clock_watch_loop())]


app = web.Application()
app.add_routes([web.get("/", h_index), web.get("/api/state", h_state), web.post("/api/send", h_send), web.post("/api/local/set-channel", h_set_channel), web.post("/api/trigger_neighbours", h_trigger_neighbours), web.get("/api/repeater", h_repeater), web.post("/api/repeater/cli", h_repeater_cli)])
app.on_startup.append(on_startup)

if __name__ == "__main__":
    web.run_app(app, host=HTTP_HOST, port=HTTP_PORT)
