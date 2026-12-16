"""
Spoolman integration: filament database and spool deduction.
"""

import asyncio
import base64
import http.client
import json
import logging
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import config
import features
import state as _state
from persistence import FILAMENT_DENSITY
import notify
from push import load_notif_settings
from state import broadcast_to_browsers

log = logging.getLogger(__name__)


SPOOLMAN_AUTO_CREATE = os.getenv("SPOOLMAN_AUTO_CREATE", "true").lower() in (
    "1", "true", "yes", "on",
)
try:
    SPOOLMAN_DEFAULT_SPOOL_WEIGHT = float(
        os.getenv("SPOOLMAN_DEFAULT_SPOOL_WEIGHT", "1000")
    )
except ValueError:
    SPOOLMAN_DEFAULT_SPOOL_WEIGHT = 1000.0
if SPOOLMAN_DEFAULT_SPOOL_WEIGHT <= 0:
    SPOOLMAN_DEFAULT_SPOOL_WEIGHT = 1000.0

_auto_create_lock = threading.Lock()

_MATERIAL_DENSITIES = {
    "ABS": 1.04,
    "ASA": 1.07,
    "PA": 1.14,
    "PC": 1.20,
    "PETG": 1.27,
    "PLA": FILAMENT_DENSITY,
    "PVA": 1.23,
    "TPU": 1.21,
}


def parse_cc2_filename(filename: str) -> dict:
    """Parse the configured ECC2 output filename format.

    Preferred format uses explicit, order-independent KEY=value fields:
    ECC2@VENDOR=...@NAME=...@MATERIAL=...@COLOR=...@NOZZLE=...@MODEL=...@TIME=...

    The legacy literal-asterisk variant is accepted as well. For the underscore
    format, input names may contain underscores; filament profile names should
    not contain underscores so the boundary remains unambiguous.
    """
    name = str(filename or "").rsplit("/", 1)[-1]
    if name.lower().endswith(".gcode"):
        name = name[:-6]
    if name.startswith("ECC2@") and "=" in name:
        fields = {}
        bare_parts = []
        for part in name.split("@")[1:]:
            if "=" not in part:
                if part.strip():
                    bare_parts.append(part.strip())
                continue
            key, value = part.split("=", 1)
            fields[key.strip().upper()] = value.strip()
        color = fields.get("COLOR", "").lstrip("#").upper()[:6]
        material = fields.get("MATERIAL", "").upper()
        profile_name = fields.get("PROFILE", "") or (
            bare_parts[0] if bare_parts else ""
        )
        identity = split_filament_profile(profile_name, material)
        vendor_name = fields.get("VENDOR", "") or identity["vendor_name"]
        display_name = fields.get("NAME", "") or identity["display_name"]
        if (
            not re.fullmatch(r"[0-9A-F]{6}", color)
            or not material
            or not vendor_name
        ):
            return {}
        return {
            "nozzle_diameter": fields.get("NOZZLE", ""),
            "input_filename_base": fields.get("MODEL", ""),
            "filament_name": profile_name or display_name,
            "vendor_name": vendor_name,
            "display_name": display_name,
            "material": material,
            "color_hex": color,
            "print_time": fields.get("TIME", ""),
        }
    elif name.startswith("ECC2@"):
        parts = name.split("@")
        if len(parts) != 7:
            return {}
        _, nozzle, input_name, filament_name, material, raw_color, print_time = parts
        material = material.strip().upper()
    elif "*" in name:
        parts = name.split("*")
        if len(parts) != 5 or not parts[0].startswith("ECC2_"):
            return {}
        nozzle = parts[0][len("ECC2_"):].strip()
        input_name = parts[1].strip()
        filament_name = parts[2].strip()
        raw_color = parts[3]
        print_time = parts[4].strip()
        material = ""
    else:
        if not name.startswith("ECC2_"):
            return {}
        try:
            nozzle, remainder = name[len("ECC2_"):].split("_", 1)
            before_color, raw_color, print_time = remainder.rsplit("_", 2)
            input_name, filament_name = before_color.rsplit("_", 1)
        except ValueError:
            return {}
        nozzle = nozzle.strip()
        input_name = input_name.strip()
        filament_name = filament_name.strip()
        print_time = print_time.strip()
        material = ""

    color = raw_color.strip().lstrip("#").upper()[:6]
    if not re.fullmatch(r"[0-9A-F]{6}", color):
        return {}
    identity = split_filament_profile(filament_name, material)
    return {
        "nozzle_diameter": nozzle,
        "input_filename_base": input_name,
        "filament_name": filament_name,
        "vendor_name": identity["vendor_name"],
        "display_name": identity["display_name"],
        "material": identity["material"],
        "color_hex": color,
        "print_time": print_time,
    }


def infer_material_from_name(filament_name: str) -> str:
    """Extract a common material token from a slicer filament profile name."""
    words = re.findall(r"[A-Za-z0-9+-]+", str(filament_name or "").upper())
    known = set(_MATERIAL_DENSITIES) | {"HIPS", "PEEK", "PEI", "PET", "PP"}
    return next((word for word in words if word in known), "")


def split_filament_profile(profile_name: str, material: str = "") -> dict:
    """Split 'Bambu Lab PETG Basic Gray' into vendor/material/display name."""
    profile = str(profile_name or "").strip()
    wanted_material = str(material or "").strip().upper()
    words = profile.split()
    material_index = next(
        (
            index for index, word in enumerate(words)
            if word.upper() == wanted_material
        ),
        None,
    ) if wanted_material else None

    if material_index is None:
        inferred = infer_material_from_name(profile)
        if inferred:
            wanted_material = inferred
            material_index = next(
                index for index, word in enumerate(words)
                if word.upper() == inferred
            )

    if material_index is None:
        return {
            "vendor_name": "",
            "material": wanted_material,
            "display_name": profile,
        }

    vendor_name = " ".join(words[:material_index]).strip()
    vendor_name = {
        "elegoo": "ELEGOO",
        "bambu lab": "Bambu Lab",
    }.get(vendor_name.casefold(), vendor_name)
    product_words = words[material_index + 1:]
    if product_words and product_words[0].casefold() == "basic":
        product_words = product_words[1:]
    display_name = " ".join(product_words).strip()
    return {
        "vendor_name": vendor_name,
        "material": wanted_material,
        "display_name": display_name or profile,
    }

def spoolman_find_by_material_color(
    material: str,
    color_hex: str,
    printer_id: str | None = None,
    filament_name: str = "",
    vendor_name: str = "",
) -> dict | None:
    """
    Find exactly one active Spoolman spool by filament material + color.

    If several spools match, prefer exactly one already located at this
    printer. Otherwise return None because the physical spool is ambiguous.
    """

    def normalize_color(value: str) -> str:
        return str(value or "").strip().lstrip("#").upper()[:6]

    wanted_material = str(material or "").strip().upper()
    wanted_color = normalize_color(color_hex)
    wanted_name = str(filament_name or "").strip().casefold()
    wanted_vendor = str(vendor_name or "").strip().casefold()

    if not wanted_material or len(wanted_color) != 6:
        log.info(
            f"[Spoolman] Auto-match skipped: invalid material/color "
            f"({material!r}, {color_hex!r})"
        )
        return None

    try:
        base = get_spoolman_url()
        url = f"{base}/api/v1/spool?allow_archived=false"
        with urllib.request.urlopen(_spoolman_request(url), timeout=5) as resp:
            spools = json.loads(resp.read())

        matches = []
        for spool in spools:
            if spool.get("archived"):
                continue

            filament = spool.get("filament") or {}
            spool_material = str(filament.get("material") or "").strip().upper()
            spool_color = normalize_color(filament.get("color_hex") or "")
            if spool_material != wanted_material or spool_color != wanted_color:
                continue
            if wanted_name and str(filament.get("name") or "").strip().casefold() != wanted_name:
                continue
            spool_vendor = filament.get("vendor") or {}
            if wanted_vendor and str(spool_vendor.get("name") or "").strip().casefold() != wanted_vendor:
                continue

            remaining = spool.get("remaining_weight")
            if remaining is not None:
                try:
                    if float(remaining) <= 0:
                        continue
                except (TypeError, ValueError):
                    pass
            matches.append(spool)

        if not matches:
            log.info(
                f"[Spoolman] Auto-match: no spool found for "
                f"{wanted_material} #{wanted_color}"
            )
            return None

        if len(matches) == 1:
            spool = matches[0]
            filament = spool.get("filament") or {}
            log.info(
                f"[Spoolman] Auto-match: {wanted_material} #{wanted_color} → "
                f"spool {spool['id']} ({filament.get('name', 'unknown')})"
            )
            return spool

        if printer_id:
            location = _printer_location(printer_id)
            located = [
                spool for spool in matches
                if (spool.get("location") or "") == location
            ]
            if len(located) == 1:
                spool = located[0]
                log.info(
                    f"[Spoolman] Auto-match: {wanted_material} #{wanted_color} → "
                    f"spool {spool['id']} (preferred by location {location})"
                )
                return spool

        ids = [spool.get("id") for spool in matches]
        log.info(
            f"[Spoolman] Auto-match ambiguous: {wanted_material} "
            f"#{wanted_color}, matching spools: {ids}"
        )
        return None
    except Exception as e:
        log.info(f"[Spoolman] Auto-match failed: {e}")
        return None


def spoolman_find_or_create_by_material_color(
    material: str,
    color_hex: str,
    printer_id: str,
    filament_name: str = "",
    vendor_name: str = "",
) -> dict | None:
    """Find an active spool, or create one and its filament when absent."""
    with _auto_create_lock:
        spool = spoolman_find_by_material_color(
            material,
            color_hex,
            printer_id,
            filament_name,
            vendor_name,
        )
        if spool or not SPOOLMAN_AUTO_CREATE:
            return spool

        wanted_material = str(material or "").strip().upper()
        wanted_color = str(color_hex or "").strip().lstrip("#").upper()[:6]
        if not wanted_material or not re.fullmatch(r"[0-9A-F]{6}", wanted_color):
            return None

        try:
            base = get_spoolman_url()
            # A None result can also mean multiple matching physical spools.
            # Never create another one in that case.
            with urllib.request.urlopen(
                _spoolman_request(f"{base}/api/v1/spool?allow_archived=false"), timeout=5
            ) as resp:
                active_spools = json.loads(resp.read())
            existing = []
            for item in active_spools:
                filament = item.get("filament") or {}
                item_material = str(
                    filament.get("material") or ""
                ).strip().upper()
                item_color = str(
                    filament.get("color_hex") or ""
                ).strip().lstrip("#").upper()[:6]
                if item_material != wanted_material or item_color != wanted_color:
                    continue
                if filament_name and str(
                    filament.get("name") or ""
                ).strip().casefold() != str(filament_name).strip().casefold():
                    continue
                item_vendor = filament.get("vendor") or {}
                if vendor_name and str(
                    item_vendor.get("name") or ""
                ).strip().casefold() != str(vendor_name).strip().casefold():
                    continue
                try:
                    if float(item.get("remaining_weight")) <= 0:
                        continue
                except (TypeError, ValueError):
                    pass
                existing.append(item)
            if existing:
                log.info(
                    f"[Spoolman] Auto-create skipped: {len(existing)} matching "
                    f"spool(s) already exist"
                )
                return None

            with urllib.request.urlopen(
                _spoolman_request(f"{base}/api/v1/filament?limit=9999"), timeout=5
            ) as resp:
                filaments = json.loads(resp.read())

            wanted_name = str(filament_name or "").strip()
            wanted_vendor = str(vendor_name or "").strip()
            matching = [
                item for item in filaments
                if str(item.get("material") or "").strip().upper() == wanted_material
                and str(item.get("color_hex") or "").strip().lstrip("#").upper()[:6]
                == wanted_color
                and (
                    not wanted_vendor
                    or str(
                        (item.get("vendor") or {}).get("name") or ""
                    ).strip().casefold() == wanted_vendor.casefold()
                )
            ]
            named = [
                item for item in matching
                if wanted_name
                and str(item.get("name") or "").strip().casefold()
                == wanted_name.casefold()
                and (
                    not wanted_vendor
                    or str(
                        (item.get("vendor") or {}).get("name") or ""
                    ).strip().casefold() == wanted_vendor.casefold()
                )
            ]

            if len(named) == 1:
                filament = named[0]
            elif len(matching) == 1 and not wanted_name:
                filament = matching[0]
            elif len(matching) > 1:
                log.info(
                    f"[Spoolman] Auto-create skipped: ambiguous filament types "
                    f"for {wanted_material} #{wanted_color}"
                )
                return None
            else:
                vendor_id = None
                wanted_vendor = str(vendor_name or "").strip()
                if wanted_vendor:
                    with urllib.request.urlopen(
                        _spoolman_request(f"{base}/api/v1/vendor?limit=9999"), timeout=5
                    ) as resp:
                        vendors = json.loads(resp.read())
                    vendor = next(
                        (
                            item for item in vendors
                            if str(item.get("name") or "").strip().casefold()
                            == wanted_vendor.casefold()
                        ),
                        None,
                    )
                    if vendor is None:
                        req = _spoolman_request(
                            f"{base}/api/v1/vendor",
                            body=json.dumps({"name": wanted_vendor}).encode(),
                            method="POST",
                        )
                        with urllib.request.urlopen(req, timeout=5) as resp:
                            vendor = json.loads(resp.read())
                        log.info(
                            f"[Spoolman] Auto-created vendor {vendor['id']}: "
                            f"{wanted_vendor}"
                        )
                    vendor_id = int(vendor["id"])

                filament_payload = {
                    "name": wanted_name or f"Auto {wanted_material} #{wanted_color}",
                    "material": wanted_material,
                    "color_hex": wanted_color,
                    "density": _MATERIAL_DENSITIES.get(
                        wanted_material, FILAMENT_DENSITY
                    ),
                    "diameter": 1.75,
                    "weight": SPOOLMAN_DEFAULT_SPOOL_WEIGHT,
                    "comment": "Automatically created from CC2 print metadata",
                }
                if vendor_id is not None:
                    filament_payload["vendor_id"] = vendor_id
                req = _spoolman_request(
                    f"{base}/api/v1/filament",
                    body=json.dumps(filament_payload).encode(),
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    filament = json.loads(resp.read())
                log.info(
                    f"[Spoolman] Auto-created filament {filament['id']}: "
                    f"{filament_payload['name']}"
                )

            spool_payload = {
                "filament_id": int(filament["id"]),
                "remaining_weight": SPOOLMAN_DEFAULT_SPOOL_WEIGHT,
                "location": _printer_location(printer_id),
                "comment": "Automatically created at CC2 print start",
            }
            req = _spoolman_request(
                f"{base}/api/v1/spool",
                body=json.dumps(spool_payload).encode(),
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                spool = json.loads(resp.read())
            log.info(
                f"[Spoolman] Auto-created spool {spool['id']} for "
                f"{wanted_material} #{wanted_color} "
                f"({SPOOLMAN_DEFAULT_SPOOL_WEIGHT:g}g)"
            )
            return spool
        except Exception as e:
            log.info(f"[Spoolman] Auto-create failed: {e}")
            return None


def _printer_location(printer_id: str) -> str:
    """Return the Spoolman location string for a printer — its name, not its UUID."""
    p = _state.printers.get(printer_id)
    return p.name if p else printer_id

SPOOLMAN_DB_URL = "https://donkie.github.io/SpoolmanDB/filaments.json"


def get_spoolman_url() -> str:
    # Read live every call (not a module constant) so a change made in
    # Settings -> Integrations takes effect immediately, no restart needed --
    # every one of this module's Spoolman calls already funnels through here.
    return config.get("spoolman.url")


def spoolman_ui_url() -> str:
    """What the browser's "Open Spoolman UI" button points at.

    Server-side Spoolman calls always use the internal spoolman.url; this is
    only the link the browser follows. When Spooler runs where the browser
    can't reach (e.g. Spoolman on a cluster-internal address), the optional
    spoolman.external_url is the address the browser should use instead —
    set it and it wins over both the proxy path and the internal URL.
    """
    external = config.get("spoolman.external_url")
    if external:
        return external.rstrip("/") + "/"
    if config.get("spoolman.proxy"):
        return "/spoolman/"
    return get_spoolman_url().rstrip("/") + "/"


def spoolman_auth_header() -> dict:
    """Basic-auth header for Spoolman, if configured (e.g. Spoolman sitting
    behind a reverse proxy that requires it) -- empty dict otherwise."""
    user = config.get("spoolman.auth_user")
    if not user:
        return {}
    pw = config.get("spoolman.auth_pass")
    token = base64.b64encode(f"{user}:{pw}".encode()).decode()
    return {"Authorization": f"Basic {token}"}


def _spoolman_request(url: str, method: str = "GET", body: bytes | None = None) -> urllib.request.Request:
    """Build a Request with the configured basic-auth header attached (a
    no-op header-wise when none is configured) -- every direct Spoolman call
    in this module goes through this so reverse-proxy basic auth, once set,
    covers all of them uniformly, not just the browser-facing UI proxy."""
    headers = spoolman_auth_header()
    if body is not None:
        headers["Content-Type"] = "application/json"
    return urllib.request.Request(url, data=body, headers=headers, method=method)


def test_spoolman_connection() -> dict:
    """GET /api/v1/health -- verified directly against a real running Spoolman
    instance (not guessed), returns {"status": "healthy"}. Lightest possible
    check that still proves the URL, network path, and basic auth (if any)
    all actually work."""
    url = get_spoolman_url()
    start = time.time()
    try:
        req = _spoolman_request(f"{url}/api/v1/health")
        with urllib.request.urlopen(req, timeout=5):
            pass
        elapsed_ms = round((time.time() - start) * 1000)
        return {"ok": True, "message": f"Connected in {elapsed_ms} ms"}
    except urllib.error.HTTPError as e:
        return {"ok": False, "message": f"HTTP {e.code} from {url}"}
    except Exception as e:
        return {"ok": False, "message": f"Could not reach {url}: {e}"}


SPOOLMAN_DB_TTL  = 3600  # re-fetch at most once per hour

_spoolman_db: list | None = None
_spoolman_db_fetched: float = 0.0


def get_spoolman_db() -> list:
    global _spoolman_db, _spoolman_db_fetched
    if _spoolman_db is not None and time.time() - _spoolman_db_fetched < SPOOLMAN_DB_TTL:
        return _spoolman_db
    try:
        with urllib.request.urlopen(SPOOLMAN_DB_URL, timeout=10) as resp:
            _spoolman_db = json.loads(resp.read())
            _spoolman_db_fetched = time.time()
            log.info(f"[SpoolmanDB] Loaded {len(_spoolman_db)} filaments")
    except Exception as e:
        log.warning(f"[SpoolmanDB] Fetch failed: {e}")
        if _spoolman_db is None:
            _spoolman_db = []
    return _spoolman_db


_spool_index_cache: tuple = (0.0, {})
SPOOL_INDEX_TTL = 60.0


def fetch_spool_index() -> dict:
    """Fetch the spool index from Spoolman (blocking, raises on failure).

    {spool id: {name, material, vendor, color_hex, remaining_g, total_g,
    location, archived}} for every spool (archived ones too). total_g is the
    spool's initial weight -- the denominator of the remaining percentage,
    the same value the browser and the spool_low logic use."""
    url = f"{get_spoolman_url()}/api/v1/spool?allow_archived=true"
    started = time.monotonic()
    with urllib.request.urlopen(_spoolman_request(url), timeout=3) as resp:
        data = json.loads(resp.read())
    log.debug("[Spoolman] fetched %d spool(s) in %.0f ms",
              len(data), (time.monotonic() - started) * 1000)
    index = {}
    for sp in data:
        f = sp.get("filament") or {}
        index[sp.get("id")] = {
            "name": " ".join(x for x in ((f.get("vendor") or {}).get("name"), f.get("material"), f.get("name")) if x) or None,
            "filament_name": f.get("name") or None,
            "material": f.get("material") or None,
            "vendor": (f.get("vendor") or {}).get("name") or None,
            "color_hex": f.get("color_hex") or None,
            "remaining_g": sp.get("remaining_weight"),
            "total_g": sp.get("initial_weight"),
            "location": sp.get("location") or None,
            "archived": bool(sp.get("archived")),
        }
    return index


def get_spool_index(force: bool = False) -> dict:
    """The cached spool index, fetched when stale (60 s) or when forced.
    {} when Spoolman can't be reached and nothing was ever fetched (asked
    again after a minute, not on every call); the last good index otherwise.
    Blocking: call from a request thread or executor."""
    global _spool_index_cache
    at, cached = _spool_index_cache
    if not force and cached and time.time() - at < SPOOL_INDEX_TTL:
        return cached
    try:
        index = fetch_spool_index()
        _spool_index_cache = (time.time(), index)
        return index
    except Exception:
        _spool_index_cache = (time.time(), cached)
        return cached or {}


# ── tray inventory snapshot ─────────────────────────────────────────────────
# One shared, non-blocking view for every consumer (browser state, external
# API, MQTT/HA). A background refresher fills it; readers never block on
# Spoolman. Rebuilt after every fetch and whenever a tray link changes.

_spool_snapshot: dict = {}
_spool_snapshot_at: float = 0.0
_spool_snapshot_stale: bool = False


def _remaining_pct(remaining, total) -> int | None:
    try:
        r, t = float(remaining), float(total)
    except (TypeError, ValueError):
        return None
    if t <= 0:
        return None
    return max(0, min(100, round(r / t * 100)))


def _color(value):
    if not value:
        return None
    return value if str(value).startswith("#") else f"#{value}"


def rebuild_tray_spools() -> None:
    """Join _state.tray_map with the snapshot into state.tray_spools.

    Pure memory work (no fetch), so it is cheap on every link change. One
    entry per link, sorted by tray id; link_status says why data is missing:
    unlinked entries never appear (the MQTT projection adds those nulls).
    """
    enabled = features.is_enabled("spoolman")
    index = _spool_snapshot if enabled else {}
    stale = _spool_snapshot_stale if enabled else False
    fetched = _spool_snapshot_at > 0
    # Snapshot the link table before iterating: the refresher thread calls this
    # while the event loop edits state.tray_map, and iterating a dict another
    # thread mutates raises RuntimeError. A copied view is a consistent read.
    links_by_printer = {
        pid: dict(links)
        for pid, links in list((_state.tray_map or {}).items())
        if isinstance(links, dict)
    }
    out: dict = {}
    for pid, links in links_by_printer.items():
        trays = []
        for key, spool_id in links.items():
            try:
                tray_id = int(key)
            except (TypeError, ValueError):
                continue
            if tray_id < 0:
                continue
            sp = index.get(spool_id) if isinstance(spool_id, int) else None
            entry = {
                "tray_id":       tray_id,
                "spool_id":      spool_id,
                "name":          None,
                "vendor":        None,
                "material":      None,
                "color_hex":     None,
                "remaining_g":   None,
                "total_g":       None,
                "remaining_pct": None,
                "archived":      None,
                "link_status":   "unlinked",
                "stale":         stale,
            }
            if not enabled:
                entry["link_status"] = "disabled"
            elif sp is None:
                # A stale/never-fetched snapshot cannot prove the spool is gone.
                entry["link_status"] = "unreachable" if (stale or not fetched) else "missing"
            else:
                entry.update({
                    "name":          sp.get("name"),
                    "vendor":        sp.get("vendor"),
                    "material":      sp.get("material"),
                    "color_hex":     _color(sp.get("color_hex")),
                    "remaining_g":   sp.get("remaining_g"),
                    "total_g":       sp.get("total_g"),
                    "remaining_pct": _remaining_pct(sp.get("remaining_g"), sp.get("total_g")),
                    "archived":      bool(sp.get("archived")),
                    "link_status":   "archived" if sp.get("archived") else "ok",
                })
            trays.append(entry)
        trays.sort(key=lambda t: t["tray_id"])
        out[pid] = trays
    _state.tray_spools = out
    log.debug("[Spoolman] tray join: %d printer(s), %d link(s), %d stale",
              len(out), sum(len(t) for t in out.values()), int(stale))


def refresh_spool_snapshot() -> None:
    """Fetch the index and rebuild the joined tray inventory. Blocking; the
    background refresher runs this, and tests call it directly. A failed fetch
    keeps the last-known snapshot and marks it stale instead of blanking it."""
    global _spool_snapshot, _spool_snapshot_at, _spool_snapshot_stale, _spool_index_cache
    if not features.is_enabled("spoolman"):
        _spool_snapshot = {}
        _spool_snapshot_at = 0.0
        _spool_snapshot_stale = False
        rebuild_tray_spools()
        return
    try:
        index = fetch_spool_index()
    except Exception:
        _spool_snapshot_stale = True
        rebuild_tray_spools()
        return
    _spool_snapshot = index
    _spool_snapshot_at = time.time()
    _spool_snapshot_stale = False
    # One fetch feeds both views: keep get_spool_index()'s cache in step so a
    # request in the next minute reuses this data instead of fetching again.
    _spool_index_cache = (_spool_snapshot_at, index)
    rebuild_tray_spools()


def refresh_after_deduction() -> None:
    """A deduction just changed a spool in Spoolman: refresh the shared
    snapshot now instead of waiting for the next minute, so the card's tray
    grams and gauge show the booked amount. Blocking (the ledger sender calls
    this from its thread)."""
    refresh_spool_snapshot()


SPOOL_REFRESH_INTERVAL = 60.0

_refresher_thread: threading.Thread | None = None
_refresher_stop = threading.Event()


def start_refresher(interval: float = SPOOL_REFRESH_INTERVAL) -> None:
    """Start the one background refresher (idempotent). It runs immediately so
    the inventory exists before the first status event, then every interval.
    Started from server startup; tests disable it by never calling this (and
    drive refresh_spool_snapshot() directly)."""
    global _refresher_thread, _refresher_stop
    if _refresher_thread is not None and _refresher_thread.is_alive():
        return
    _refresher_stop = threading.Event()

    def loop() -> None:
        stop = _refresher_stop
        while not stop.is_set():
            try:
                refresh_spool_snapshot()
            except Exception as e:
                log.warning(f"[Spoolman] inventory refresh failed ({type(e).__name__}: {e})")
            if stop.wait(interval):
                return

    _refresher_thread = threading.Thread(target=loop, name="spoolman-refresh", daemon=True)
    _refresher_thread.start()


def stop_refresher() -> None:
    global _refresher_thread
    _refresher_stop.set()
    t = _refresher_thread
    if t is not None:
        t.join(timeout=2)
    _refresher_thread = None


def refresher_running() -> bool:
    return _refresher_thread is not None and _refresher_thread.is_alive()


_last_spool_info: dict = {}   # printer_id -> what the last density lookup saw


def last_spool_info(printer_id: str) -> dict:
    """What get_spool_density() last saw for this printer: {"status": "found" |
    "none" | "unreachable", and for "found" also spool_id, material, vendor}.
    {} if it was never called. "none" = Spoolman answered but no spool has this
    printer's name as location; "unreachable" = it didn't answer."""
    return dict(_last_spool_info.get(printer_id) or {})


def _tray_filament_target(printer_id: str) -> tuple[bool, int | None]:
    """(is a tray printer, the active tray's linked spool id).

    A printer is a tray printer when it reports Canvas trays or has tray links,
    unless it has confirmed a direct single-spool assignment.
    On one, the filament feeding the extruder is the active tray's linked
    spool — not "whichever spool Spoolman returns first for the printer's
    location", which is ambiguous once every linked spool shares that
    location."""
    p = _state.printers.get(printer_id)
    status = getattr(p, "status", None) or {}
    if status.get("canvas_present") is False:
        return False, None
    ci = status.get("canvas_info") or {}
    links = _state.tray_map.get(printer_id) or {}
    is_tray = bool(ci.get("canvas_list")) or bool(links)
    active = ci.get("active_tray_id", -1)
    spool_id = links.get(str(active)) if isinstance(active, int) and active >= 0 else None
    return is_tray, spool_id


def get_spool_density(printer_id: str) -> float:
    """Return the filament density (g/cm³) for the filament feeding the printer.

    On a tray printer that is the active tray's linked spool; on a single-spool
    printer it is the spool whose location is the printer's name. Falls back to
    the PLA default when no spool is linked/assigned, when Spoolman is
    unreachable, or when the spool has no density. Designed to run in a thread
    pool executor.
    """
    loc = _printer_location(printer_id)
    _last_spool_info[printer_id] = {"status": "unreachable"}
    try:
        base = get_spoolman_url()
        is_tray, spool_id = _tray_filament_target(printer_id)
        if is_tray and spool_id is None:
            # Nothing is linked to the active tray. The location is shared by
            # every linked spool, so picking one would be a guess.
            _last_spool_info[printer_id] = {"status": "none"}
            return FILAMENT_DENSITY
        if spool_id is not None:
            url = f"{base}/api/v1/spool/{int(spool_id)}"
        else:
            url = f"{base}/api/v1/spool?location={urllib.parse.quote(loc)}"
        with urllib.request.urlopen(_spoolman_request(url), timeout=3) as resp:
            data = json.loads(resp.read())
        if not isinstance(data, list):
            data = [data]
        if not data or not data[0]:
            _last_spool_info[printer_id] = {"status": "none"}
        else:
            filament = data[0].get("filament", {}) or {}
            _last_spool_info[printer_id] = {
                "status":   "found",
                "spool_id": data[0].get("id"),
                "material": filament.get("material") or None,
                "vendor":   (filament.get("vendor") or {}).get("name") or None,
            }
            density = filament.get("density")
            if density and float(density) > 0:
                return float(density)
    except Exception:
        pass
    return FILAMENT_DENSITY


def find_spool_at_location(printer_id: str) -> tuple:
    """("found", spool_id) | ("none", None) | ("unreachable", None): the spool
    that has this printer's name as its Spoolman location right now."""
    loc = _printer_location(printer_id)
    try:
        url = f"{get_spoolman_url()}/api/v1/spool?location={urllib.parse.quote(loc)}"
        with urllib.request.urlopen(_spoolman_request(url), timeout=3) as resp:
            data = json.loads(resp.read())
    except Exception:
        return "unreachable", None
    return ("found", data[0].get("id")) if data else ("none", None)


def spoolman_set_location(spool_id: int, printer_id: str) -> None:
    """Set location on a single spool without touching any other spools."""
    loc = _printer_location(printer_id)
    try:
        base = get_spoolman_url()
        req = _spoolman_request(
            f"{base}/api/v1/spool/{spool_id}",
            method="PATCH", body=json.dumps({"location": loc}).encode(),
        )
        urllib.request.urlopen(req, timeout=3).close()
        log.info(f"[Spoolman] Spool {spool_id} location → {loc}")
    except Exception as e:
        log.warning(f"[Spoolman] Set location skipped ({e})")


def spoolman_assign(printer_id: str, spool_id: int) -> bool:
    """Assign one spool to a printer without Canvas, replacing its previous spool."""
    loc = _printer_location(printer_id)
    base = get_spoolman_url()
    try:
        url = f"{base}/api/v1/spool?location={urllib.parse.quote(loc)}"
        with urllib.request.urlopen(_spoolman_request(url), timeout=3) as resp:
            current = json.loads(resp.read())
        if not any(spool["id"] == spool_id for spool in current):
            req = _spoolman_request(
                f"{base}/api/v1/spool/{spool_id}",
                method="PATCH", body=json.dumps({"location": loc}).encode(),
            )
            urllib.request.urlopen(req, timeout=3).close()
        for spool in current:
            if spool["id"] != spool_id:
                spoolman_release(spool["id"], printer_id)
    except Exception as e:
        log.warning(f"[Spoolman] Assign skipped ({e})")
        return False
    return True


def spoolman_release(spool_id: int, printer_id: str) -> None:
    """Clear a spool's Spoolman location when it still names this printer.

    Called when a tray stops linking a spool (unlinked, or relinked to a
    different one) and no other tray on this printer links it. The location is
    cleared only if it still names this printer, so a spool moved elsewhere in
    Spoolman meanwhile is left alone. Blocking — run in an executor.
    """
    loc = _printer_location(printer_id)
    try:
        base = get_spoolman_url()
        with urllib.request.urlopen(
                _spoolman_request(f"{base}/api/v1/spool/{int(spool_id)}"), timeout=3) as resp:
            spool = json.loads(resp.read())
        if (spool.get("location") or "") != loc:
            return
        req = _spoolman_request(
            f"{base}/api/v1/spool/{int(spool_id)}",
            method="PATCH", body=json.dumps({"location": ""}).encode(),
        )
        urllib.request.urlopen(req, timeout=3).close()
        log.info(f"[Spoolman] Spool {spool_id} location cleared (no longer in {loc})")
    except Exception as e:
        log.warning(f"[Spoolman] Release skipped ({e})")


def _notify_spool_level(
    result: dict,
    printer_id: str,
    loop: asyncio.AbstractEventLoop,
) -> None:
    """Broadcast low/empty spool warnings from a thread-pool executor."""
    remaining = result.get("remaining_weight", 0)
    total     = result.get("initial_weight", 0)
    name      = result.get("filament", {}).get("name") or f"Spool {result.get('id', '?')}"

    if remaining <= 0:
        msg: dict | None = {"type": "spool_empty", "spool": result, "printer_id": printer_id}
    elif total > 0 and (remaining / total) < 0.1:
        msg = {"type": "spool_low", "spool": result, "printer_id": printer_id}
    else:
        msg = None
    if msg:
        asyncio.run_coroutine_threadsafe(broadcast_to_browsers(msg), loop)

    notif = load_notif_settings()
    spool_low_cfg = notif.get("spool_low", {})
    if remaining > 0 and notify.key_wanted("spool_low"):
        threshold = float(spool_low_cfg.get("threshold", 100))
        if remaining <= threshold:
            notify.notify(notify.Notification(
                event="spool_low", printer_id=printer_id,
                title=f"Spool almost empty — {name}",
                body=f"{round(remaining)}g remaining on {printer_id}.",
                extra={"spool_id": result.get("id"), "remaining_g": round(remaining)},
            ))


def spoolman_use(spool_id: int, grams: float) -> dict:
    """Tell Spoolman that `grams` were used from a spool (PUT /spool/{id}/use).
    Not idempotent on Spoolman's side, so callers must only call it once per
    ledger entry (see ledger.py). Blocking; run it in an executor.

    Returns {"outcome": "ok", "result": <spool json>} | {"outcome": "not_found",
    "message": ...} (404: the spool is gone) | {"outcome": "error", "message": ...}.
    """
    try:
        body = json.dumps({"use_weight": round(float(grams), 1)}).encode()
        req = _spoolman_request(f"{get_spoolman_url()}/api/v1/spool/{int(spool_id)}/use", method="PUT", body=body)
        with urllib.request.urlopen(req, timeout=5) as resp:
            return {"outcome": "ok", "result": json.loads(resp.read())}
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return {"outcome": "not_found", "message": f"Spoolman has no spool with id {spool_id} (was it deleted?)"}
        return {"outcome": "error", "message": f"Spoolman answered HTTP {e.code}"}
    except urllib.error.URLError as e:
        # Never connected (refused, no route, DNS): nothing was sent, safe to retry.
        return {"outcome": "error", "message": f"Could not reach Spoolman ({type(e.reason).__name__})"}
    except (TimeoutError, http.client.HTTPException, ConnectionError) as e:
        # The request may have been sent and applied before the connection died.
        return {"outcome": "uncertain",
                "message": ("Spoolman did not answer after the request was sent, so it may or may not have been "
                            f"applied ({type(e).__name__}). Check the spool in Spoolman, then Retry or Discard.")}
    except Exception as e:
        return {"outcome": "error", "message": f"Could not send to Spoolman ({type(e).__name__})"}
