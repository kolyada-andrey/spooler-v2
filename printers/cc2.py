"""
CC2 printer connection via MQTT (Klipper-based firmware).
"""

import asyncio
import json
import logging
import math
import secrets
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

import config
import state
from features import is_enabled
from persistence import dump_raw_message, save_tray_map
from printers.base import PrinterConnection
from printers.error_codes import is_api_result_code, lookup as lookup_error_code
from spoolman import (
    fetch_spool_index,
    infer_material_from_name,
    parse_cc2_filename,
    spoolman_find_or_create_by_material_color,
    spoolman_release,
    spoolman_set_location,
    spoolman_assign,
)
from printers.protocol import (
    CMD_LIGHT, CMD_PAUSE, CMD_RESUME, CMD_STOP,
    deep_merge,
)

log = logging.getLogger(__name__)

try:
    import aiomqtt
    AIOMQTT_AVAILABLE = True
except ImportError:
    AIOMQTT_AVAILABLE = False


def _serial_cache_path(printer_id: str) -> Path:
    from persistence import DATA_DIR
    return DATA_DIR / f"cc2_serial_{printer_id}.txt"

def _load_cached_serial(printer_id: str) -> str | None:
    try:
        v = _serial_cache_path(printer_id).read_text().strip()
        return v or None
    except FileNotFoundError:
        return None

def _save_cached_serial(printer_id: str, serial: str) -> None:
    try:
        _serial_cache_path(printer_id).write_text(serial)
    except Exception:
        pass

# Official CC2 method codes (elegooofficial/CentauriCarbon2 method.h)
_CC2_METHODS = {
    CMD_PAUSE:  1021,
    CMD_STOP:   1022,
    CMD_RESUME: 1023,
    CMD_LIGHT:  1029,
}

_CC2_STATE_KEYS = {
    "machine_status", "print_status", "extruder",
    "heater_bed", "ztemperature_sensor", "gcode_move", "led",
    "external_device", "tool_head", "fans",
    # {"exception_code": {"<code>": {"time": ...}}} -- when each fault was raised
    "exception",
    # Canvas / filament
    "canvas", "canvas_info", "channel_info", "channels",
    "filament", "filament_info", "extruder_filament",
    "mmu", "ams",
    # Device attributes (method 1001 response)
    "software_version",
}


# machine_status.status values that mean "busy, but not printing" -> the
# Spooler status codes the "preparing" display state is built from.
# 3/4 filament load/unload, 5 auto-leveling, 6 PID, 7 resonance test,
# 8 self-check, 10 homing, 13 extruder maintenance.
_MS_PREPARING = {3: 10, 4: 10, 5: 20, 6: 10, 7: 10, 8: 10, 10: 10, 13: 10}
# 0 starting, 1 idle, 2 printing (handled by print_status), 9 updating,
# 11 file transfer, 12 timelapse export: shown as before, no log noise.
_MS_KNOWN_IDLE_OR_HANDLED = {0, 1, 2, 9, 11, 12}
# Homing/levelling sub_status codes that linger after the job is over.
_SUB_LEFTOVER_WHEN_IDLE = {2801, 2802, 2901, 2902}
_logged_ms_status: set = set()
_logged_sub_status: set = set()
# gcode_move.speed_mode -> speed factor (firmware table behind method 1031)
_SPEED_MODE_FACTOR = {0: 0.5, 1: 1.0, 2: 1.3, 3: 1.6}
# Nozzle target G28 sets before homing (safe_home_temp in the firmware log)
_SAFE_HOME_TEMP = 140
_HOMING_SUBS = {2801, 1045, 1066}
# Spooler fan name → key under the status "fans" object
_FAN_KEYS = {"part": "fan", "aux": "aux_fan", "chamber": "box_fan"}


def _fan_percents(fans: dict) -> dict:
    # fans.<name>.speed: PWM 0–255 is what method 1030 takes; values up to 1
    # are read as a 0–1 fraction (Klipper style) until the scale is confirmed.
    out = {}
    for name, key in _FAN_KEYS.items():
        speed = (fans.get(key) or {}).get("speed")
        if isinstance(speed, (int, float)) and not isinstance(speed, bool):
            pct = speed * 100 if speed <= 1 else speed * 100 / 255
            out[name] = round(max(0, min(100, pct)))
    return out
# sub_status values that mean material is (or is about to be) laid down.
_EXTRUDING_SUBS = {2075, 2401, 2402, 2077, 2501, 2502, 2503, 2504, 2505}

# What a busy-but-not-printing printer is doing, from sub_status (Elegoo
# elegoo-link SDK codes) or, failing that, machine_status.status.
_PHASE_BY_SUB = {
    1045: "Heating nozzle", 1096: "Heating nozzle",
    1405: "Heating bed",    1906: "Heating bed",
    2801: "Homing", 2802: "Homing", 2803: "Homing failed",
    2901: "Leveling", 2902: "Leveling",
    1133: "Loading filament", 1134: "Loading filament", 1135: "Loading filament",
    1136: "Filament loaded",
    1143: "Unloading filament", 1144: "Unloading filament", 1145: "Filament unloaded",
    1061: "Loading filament", 1063: "Filament loaded",
    1062: "Unloading filament", 1064: "Filament unloaded",
    1503: "PID calibration", 1504: "PID calibration",
    5934: "Resonance test",
}
_PHASE_BY_MS = {
    3: "Filament change", 4: "Filament change", 5: "Leveling", 6: "PID calibration",
    7: "Resonance test", 8: "Self-check", 10: "Homing", 13: "Extruder maintenance",
    14: "Emergency stop", 15: "Recovering after power loss",
}


def _cc2_phase(ms_status, sub_status, status_code) -> str:
    # Only meaningful for pre-print/maintenance work and the odd modes that
    # have no print_status of their own; during plain printing it stays empty.
    # While printing/paused, only the sub_status phases are shown (e.g. a
    # nozzle re-heat during a filament swap), never the machine mode.
    if status_code in (3, 5, 6, 9, 0) and ms_status not in _PHASE_BY_MS:
        return _PHASE_BY_SUB.get(sub_status, "") if status_code == 3 else ""
    return _PHASE_BY_SUB.get(sub_status) or _PHASE_BY_MS.get(ms_status, "")


# Requests (polled every 5 s) without any answer before we register again.
UNANSWERED_LIMIT = 6


class CC2Connection(PrinterConnection):
    estimated_filament = True
    # Advanced control: every command below was tested on a real CC2 in Nov 2026
    # (1028 temperatures, 1030 fans, 1026 home, 1027 move, 1032 leveling,
    # 1034 PID, 1033 resonance test). Limits are assumed, not taken from Elegoo.
    controls_verified = True
    capabilities = frozenset({"temp_nozzle", "temp_bed", "fan_part", "fan_aux", "fan_chamber", "move", "home", "level", "pid", "shaper"})
    tray_slots = 4
    limits = {"nozzle": {"max": 300, "assumed": True}, "bed": {"max": 100, "assumed": True},
              # Firmware refuses box_fan (error 1009) while printing
              "fan_chamber": {"idle_only": True}}

    def __init__(self, printer_id: str, ip: str, name: str,
                 mainboard_id: str = "", access_code: str = "") -> None:
        super().__init__(printer_id, ip, name, mainboard_id,
                         printer_type="cc2", access_code=access_code)
        self._mqtt_client: Any = None
        self._mqtt_serial: str | None = None
        self._mqtt_client_id: str | None = None
        self._mqtt_request_id: str | None = None
        self._mqtt_registered  = False
        self._mqtt_registration_ready = False
        self._cc2_state: dict  = {}
        self._filament_mm_max  = 0.0
        self._prev_state_str   = ""
        self._extruder_offset  = 0.0
        self._last_extruder    = 0.0
        self._awaiting_file_list  = False
        self._current_filename    = ""
        self._mqtt_serial         = _load_cached_serial(self.id)
        self._extruded_this_print = False  # this print has had a non-zero duration
        self._unanswered          = 0  # requests sent since the printer last answered this client
        self._prev_active_tray_id = -2  # sentinel: not yet seen
        self._canvas_report: dict[str, tuple[str, str, str, str | None] | None] = {}
        self._canvas_synced: dict[str, tuple[str, str, str, str | None] | None] = {}
        self._canvas_sync_task: asyncio.Task | None = None
        self._canvas_retry_at = 0.0
        self._canvas_sync_active_tray = -1
        self._canvas_job_hint: tuple[str, str, str, str, str, str] | None = None
        self._single_spool_confirmed = False
        self._pending_thumb_fut: asyncio.Future | None = None
        self._pending_meta_fut:  asyncio.Future | None = None
        self._pending_thumb_filename = ""
        self._pending_meta_filename  = ""
        self._file_info_lock = asyncio.Lock()
        self._expected_filament_g    = 0.0  # from method 1046 at print start
        self._expected_print_time_s  = 0    # from method 1046 at print start
        self._expected_total_layer   = 0    # from method 1046 at print start: the
                                            # 6000 partials carry current_layer only
        self._last_active_filament_mm = 0.0 # snapshot for cancelled prints
        self._tracked_print_filename = ""
        self._current_print_metadata: dict | None = None
        self._print_metadata_task: asyncio.Task | None = None
        self._print_metadata_event: asyncio.Event | None = None

    async def connect(self) -> None:
        self._prev_active_tray_id = -2
        self._canvas_report = {}
        self._canvas_sync_active_tray = -1
        self._canvas_job_hint = None
        self._cc2_state.pop("canvas_info", None)
        if not AIOMQTT_AVAILABLE:
            log.warning(f"[Printer {self.name}] aiomqtt not installed — CC2 unavailable")
            await self._broadcast_state()
            return
        try:
            self._plog(f"Connecting via MQTT to {self.ip}:1883 …")
            ts_hex  = format(int(time.time() * 1000), "x")[-5:]
            rnd_hex = format(secrets.randbelow(4096), "x")
            self._mqtt_client_id  = f"0cli{ts_hex}{rnd_hex}"[:10]
            self._mqtt_request_id = uuid.uuid4().hex[:16]
            self._mqtt_registered = False
            self._unanswered = 0
            self._mqtt_registration_ready = False
            # Keep the cached serial as a hint only.  Every MQTT session must
            # observe a fresh status message before registering; otherwise the
            # printer may acknowledge the client without routing later API
            # responses (notably method 1046) to it.

            async with aiomqtt.Client(
                hostname=self.ip,
                port=1883,
                username="elegoo",
                password=self.access_code,
            ) as client:
                self._mqtt_client = client
                self.camera_url = f"http://{self.ip}:8080/mjpeg"

                # A cached serial must not bypass the printer's session startup
                # sequence.  Discover/confirm it from a live status message on
                # every connection, exactly as on a cold container start.
                await client.subscribe("elegoo/+/api_status")
                if self._mqtt_serial:
                    log.info(
                        f"[Printer {self.name}] MQTT open — waiting for status "
                        f"before full registration (cached SN {self._mqtt_serial})…"
                    )
                else:
                    log.info(f"[Printer {self.name}] MQTT open — listening for serial (cold start)…")
                poll_task = asyncio.create_task(self._mqtt_status_poller())
                try:
                    async for message in client.messages:
                        await self._handle_mqtt_message(message)
                finally:
                    poll_task.cancel()
                    try:
                        await poll_task
                    except asyncio.CancelledError:
                        pass
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._plog(f"MQTT failed: {e}")
        finally:
            self._mqtt_client     = None
            self._mqtt_registered = False
            self._unanswered = 0
            self._mqtt_registration_ready = False
            self.connected        = False
            self.camera_url       = f"http://{self.ip}:8080/mjpeg"
            await self._broadcast_state()

    async def send_cmd(self, cmd: int, data: dict | None = None) -> bool:
        if not self._mqtt_client or not self._mqtt_serial:
            return False
        if isinstance(cmd, int) and cmd > 1000:
            method = cmd  # already a CC2 method code
        else:
            method = _CC2_METHODS.get(cmd, 0)
            if not method:
                return False
        if not self._mqtt_registered and method != 1003:
            log.debug(f"[Printer {self.name}] CC2 not registered yet, dropping method {method}")
            return False
        topic   = f"elegoo/{self._mqtt_serial}/{self._mqtt_client_id}/api_request"
        payload: dict[str, object] = {"id": uuid.uuid4().int & 0xFFFF, "method": method}
        if cmd == CMD_LIGHT and data:
            light_on = data.get("LightStatus", {}).get("SecondLight", False)
            payload["params"] = {"brightness": 255 if light_on else 0, "power": 1 if light_on else 0}
        elif method in (1020, 1026, 1027, 1028, 1030, 1031, 1032, 1034, 1044, 1045, 1046, 1047) and data:
            payload["params"] = data
        try:
            await self._mqtt_client.publish(topic, json.dumps(payload))
            self._unanswered += 1
            return True
        except Exception as e:
            log.warning(f"[Printer {self.name}] MQTT send error: {e}")
            return False

    async def _send_registration(self) -> bool:
        """Publish the CC2 registration handshake for the current MQTT session."""
        if (
            not self._mqtt_client
            or not self._mqtt_serial
            or not self._mqtt_client_id
            or not self._mqtt_request_id
        ):
            return False
        try:
            await self._mqtt_client.publish(
                f"elegoo/{self._mqtt_serial}/api_register",
                json.dumps({
                    "client_id": self._mqtt_client_id,
                    "request_id": self._mqtt_request_id,
                }),
            )
            return True
        except Exception as e:
            log.info(f"[Printer {self.name}] MQTT registration send error: {e}")
            return False

    async def _prepare_registration(self, serial: str) -> bool:
        """Finish subscriptions and register after this session's first status."""
        if self._mqtt_registration_ready or not self._mqtt_client:
            return False

        serial_changed = serial != self._mqtt_serial
        self._mqtt_serial = serial
        if serial_changed:
            _save_cached_serial(self.id, serial)
            log.info(f"[Printer {self.name}] SN discovered: {serial} (saved to cache)")
        else:
            log.info(f"[Printer {self.name}] SN confirmed: {serial}")

        # Subscribe to every session-specific reply before publishing the
        # registration.  Keep the exact status subscription before removing
        # discovery so there is no gap in status delivery.
        await self._mqtt_client.subscribe(f"elegoo/{serial}/api_status")
        await self._mqtt_client.subscribe(
            f"elegoo/{serial}/{self._mqtt_request_id}/register_response"
        )
        await self._mqtt_client.subscribe(
            f"elegoo/{serial}/{self._mqtt_client_id}/api_response"
        )
        await self._mqtt_client.unsubscribe("elegoo/+/api_status")
        self._mqtt_registration_ready = True

        sent = await self._send_registration()
        if sent:
            log.info(f"[Printer {self.name}] CC2 full registration sent")
        return sent

    async def _reregister(self) -> None:
        client = self._mqtt_client
        if client is None or not self._mqtt_serial:
            return
        self._mqtt_registered = False
        self._unanswered = 0
        prefix = f"elegoo/{self._mqtt_serial}"
        old_topic = f"{prefix}/{self._mqtt_request_id}/register_response"
        request_id = uuid.uuid4().hex[:16]
        await client.subscribe(f"{prefix}/{request_id}/register_response")
        self._mqtt_request_id = request_id
        await client.unsubscribe(old_topic)
        await self._send_registration()

    async def _mqtt_status_poller(self) -> None:
        # Full state (1002), not just machine_status (1003) -- the printer's
        # unsolicited api_status pushes (method 6000) are a delta stream, and
        # Elegoo's own client resyncs via 1002 whenever it detects a gap in
        # that stream. We don't track delta continuity, so poll 1002 on a
        # timer instead: without it, a single dropped delta (e.g. the one
        # that would clear print_status.state from "complete" back to "" /
        # idle after the user confirms on the printer) leaves Spooler showing
        # a stale status forever, since nothing else ever re-requests it.
        # Verified live (2026-10-06): 1002's response is a strict superset of
        # 1003's (same machine_status block, plus print_status/extruder/etc).
        tick = 0
        while True:
            await asyncio.sleep(5)
            if not self._mqtt_registered:
                if self._mqtt_registration_ready:
                    await self._send_registration()
                continue
            if self._unanswered >= UNANSWERED_LIMIT:
                log.info(f"[Printer {self.name}] No answer to {self._unanswered} requests — registering again")
                await self._reregister()
                continue
            await self.send_cmd(1002)  # full state (includes machine_status)
            if tick % 2 == 0:
                await self.send_cmd(2005)  # canvas channel info
            tick += 1

    async def _handle_mqtt_message(self, message) -> None:
        topic = str(message.topic)
        dump_raw_message(self.id, f"cc2_mqtt:{topic}", message.payload)
        log.debug("[Printer %s] mqtt %s", self.name, topic.rsplit("/", 1)[-1])
        if topic.endswith(("/api_status", "/api_response", "/register_response")):
            self._mark_seen()

        # Registration is deliberately gated on a live status message from the
        # current MQTT session.  This applies to both cached and newly
        # discovered serial numbers.
        parts = topic.split("/")
        if (
            not self._mqtt_registration_ready
            and len(parts) == 3
            and parts[0] == "elegoo"
            and parts[1]
            and parts[2] == "api_status"
        ):
            await self._prepare_registration(parts[1])

        expected_register_topic = (
            f"elegoo/{self._mqtt_serial}/{self._mqtt_request_id}/register_response"
            if self._mqtt_serial and self._mqtt_request_id else ""
        )
        if topic == expected_register_topic:
            try:
                p = json.loads(message.payload.decode())
                if p.get("client_id") not in (None, self._mqtt_client_id):
                    return
                if p.get("error") == "ok":
                    if self._mqtt_registered:
                        return
                    self._mqtt_registered = True
                    self.connected = True
                    log.info(f"[Printer {self.name}] CC2 registered OK — ready")
                    await self._broadcast_state()
                    await self.send_cmd(1001)  # device attributes (model/firmware/sn)
                    await self.send_cmd(1002)  # full state
                    await self.send_cmd(1003)  # machine_status
                    await self.send_cmd(1042)  # camera URL
                    await self.send_cmd(2005)  # canvas channel info
                    await self.send_cmd(1056)  # extruder filament info
                    if self._current_filename and self._print_is_active():
                        # Status pushes may arrive before the printer is ready
                        # to acknowledge registration. Ensure metadata is requested.
                        self._begin_print_tracking(
                            self._current_filename
                        )
                else:
                    log.warning(f"[Printer {self.name}] CC2 registration failed: {p}")
            except Exception:
                pass
            return

        try:
            payload = json.loads(message.payload.decode())
        except Exception:
            return

        if "api_response" in topic:
            self._unanswered = 0
            inner  = payload.get("result")

            if self._awaiting_file_list and isinstance(inner, dict) and "file_list" in inner:
                self._awaiting_file_list = False
                raw_list = inner.get("file_list") or []
                if raw_list:
                    log.debug(f"[CC2 file_list] first item keys: {list(raw_list[0].keys())}")
                    log.debug(f"[CC2 file_list] first item: {json.dumps(raw_list[0])[:400]}")
                from printers.cc1 import _parse_print_time
                files = [
                    {
                        "name":       f.get("filename", ""),
                        "path":       f.get("filename", ""),
                        "size":       f.get("size", 0),
                        "is_dir":     f.get("type") == "dir",
                        "print_time": f.get("print_time") or _parse_print_time(f.get("filename", "")),
                        "layers":     f.get("layer"),
                        "filament_g": f.get("total_filament_used"),
                        "color_map":  f.get("color_map"),
                        "printed":    f.get("total_print_times", 0),
                    }
                    for f in raw_list
                    if isinstance(f, dict)
                ]
                await state.broadcast_to_browsers({
                    "type": "file_list", "printer_id": self.id, "files": files,
                })
                return

            # Camera URL response (method 1042 GET_MONITOR_VIDENO_URL)
            _method = payload.get("method")
            if _method == 1042 and isinstance(inner, dict):
                url = inner.get("url") or inner.get("video_url") or inner.get("mjpeg_url")
                if url:
                    self.camera_url = url
                    await self._broadcast_state()
                return

            # Delete-file answer (method 1047): the printer says no with a non-zero code when it
            # does not accept the request, and the file then simply stays in the list. Say so.
            if _method == 1047 and isinstance(inner, dict):
                code = inner.get("error_code")
                log.warning(f"[Printer {self.name}] delete file (1047) answer: error_code={code}")
                if code:
                    await state.broadcast_to_browsers({
                        "type": "error", "printer_id": self.id,
                        "message": f"The printer refused to delete the file (error {code}). "
                                   "You can delete it on the printer's touchscreen.",
                    })
                return

            # Thumbnail response (method 1045)
            if _method == 1045 and isinstance(inner, dict):
                if self._pending_thumb_fut and not self._pending_thumb_fut.done():
                    response_filename = str(inner.get("filename") or "")
                    if (not response_filename or self._same_filename(
                            response_filename, self._pending_thumb_filename)):
                        b64 = inner.get("thumbnail") or inner.get("data") or inner.get("image")
                        self._pending_thumb_fut.set_result(b64 if isinstance(b64, str) else None)
                return

            # File metadata response (method 1046)
            if _method == 1046 and isinstance(inner, dict):
                response_filename = str(inner.get("filename") or "")
                if (self._pending_meta_fut and not self._pending_meta_fut.done()
                        and self._same_filename(
                            response_filename, self._pending_meta_filename)):
                    self._pending_meta_fut.set_result(inner)
                log.debug(f"[Printer {self.name}] 1046 full response: {json.dumps(inner)[:600]}")
                if self._same_filename(response_filename, self._current_filename):
                    # Only metadata for the current job can influence its
                    # progress, spool selection, and deduction.
                    self._current_print_metadata = inner
                    fila_g = inner.get("total_filament_used")
                    if fila_g is not None and float(fila_g or 0) > 0:
                        self._expected_filament_g = float(fila_g)
                    pt = inner.get("print_time")
                    if pt is not None and int(pt or 0) > 0:
                        self._expected_print_time_s = int(pt)
                    layers = inner.get("layer")
                    if layers is not None and int(layers or 0) > 0:
                        self._expected_total_layer = int(layers)
                    if self._expected_filament_g or self._expected_print_time_s:
                        log.info(f"[Printer {self.name}] File metadata: "
                              f"{self._expected_filament_g}g / {self._expected_print_time_s}s")
                    if self._print_metadata_event:
                        self._print_metadata_event.set()
                    asyncio.create_task(self._auto_link_spools_from_metadata(inner))
                return

            source = inner if isinstance(inner, dict) else payload
            _method = payload.get("method")
            if _method in (2005, 1056, 1044):
                log.debug(f"[CC2 probe] method={_method} full response: "
                          f"{json.dumps(payload)[:800]}")
            else:
                unknown = {k for k in source if k not in _CC2_STATE_KEYS
                           and k not in ("error_code",) and isinstance(source[k], (dict, list))}
                if unknown:
                    log.info(f"[CC2] method={_method} unknown keys: {unknown} — "
                             f"raw: {json.dumps({k: source[k] for k in unknown})[:600]}")
            updates = {k: v for k, v in source.items()
                       if k in _CC2_STATE_KEYS and isinstance(v, dict)}
            # Strip stale filament_used from the 1002 full-state snapshot
            if inner is not None and isinstance(updates.get("print_status"), dict):
                updates["print_status"].pop("filament_used", None)
            # error_code is a scalar, not one of _CC2_STATE_KEYS's dict values,
            # so the comprehension above skips it — capture it separately so
            # it isn't silently dropped (previously it was excluded from the
            # "unknown keys" debug warning above but never actually stored
            # anywhere).
            if "error_code" in source:
                self._cc2_state["error_code"] = source["error_code"]
            # machine_model/sn/hostname are scalars from method 1001's response,
            # same "not a dict so the comprehension above skips it" situation
            # as error_code.
            for key in ("machine_model", "sn", "hostname"):
                if key in source:
                    self._cc2_state[key] = source[key]
            if updates:
                deep_merge(self._cc2_state, updates)
                self._apply_cc2_status()
                # This is the 5s status poller's method 1003 response, not the
                # printer's unsolicited api_status push handled below — it still
                # carries fresh print_status, so transitions must be checked
                # here too or a print start/end seen only via polling is missed.
                await self._check_print_transition()
                if "canvas_info" in updates or self._current_print_metadata:
                    self._queue_canvas_sync()
                await self._broadcast_state()
            return

        result = payload.get("result", {})
        if not isinstance(result, dict) or not result:
            return

        deep_merge(self._cc2_state, result)
        self._apply_cc2_status()
        await self._check_print_transition()
        if "canvas_info" in result or self._current_print_metadata:
            self._queue_canvas_sync()
        await self._broadcast_state()

    async def request_file_list(self) -> bool:
        if not self._mqtt_registered:
            msg = ("Printer MQTT not ready yet — wait a moment and try again."
                   if self.connected else "Printer not connected.")
            await state.broadcast_to_browsers({
                "type": "file_list", "printer_id": self.id, "files": [],
                "error": msg,
            })
            return False
        self._awaiting_file_list = True
        ok = await self.send_cmd(1044, {"storage_media": "local", "offset": 0, "limit": 50})
        if not ok:
            self._awaiting_file_list = False
            await state.broadcast_to_browsers({
                "type": "file_list", "printer_id": self.id, "files": [],
                "error": "Failed to send file list request.",
            })
        else:
            asyncio.create_task(self._file_list_timeout())
        return ok

    async def fetch_file_info(self, filename: str) -> None:
        """Fetch thumbnail (1045) + metadata (1046) via MQTT and broadcast file_info."""
        if not self._mqtt_registered:
            return
        # MQTT responses do not expose a request id reliably, so do not allow
        # two browser lookups to overwrite each other's single response futures.
        async with self._file_info_lock:
            loop = asyncio.get_running_loop()
            self._pending_thumb_fut = loop.create_future()
            self._pending_meta_fut  = loop.create_future()
            self._pending_thumb_filename = filename
            self._pending_meta_filename = filename
            # Firmware reads file_name for the thumbnail and filename for the details.
            await self.send_cmd(1045, {"storage_media": "local", "file_name": filename, "filename": filename})
            await self.send_cmd(1046, {"storage_media": "local", "filename": filename})
            try:
                results: tuple[object, ...] | list[object] = await asyncio.wait_for(
                    asyncio.gather(self._pending_thumb_fut, self._pending_meta_fut,
                                   return_exceptions=True),
                    timeout=10,
                )
            except TimeoutError:
                results = [None, {}]
            finally:
                self._pending_thumb_fut = None
                self._pending_meta_fut  = None
                self._pending_thumb_filename = ""
                self._pending_meta_filename = ""

        thumb_b64 = results[0] if isinstance(results[0], str) else None
        meta      = results[1] if isinstance(results[1], dict) else {}
        await state.broadcast_to_browsers({
            "type":         "file_info",
            "printer_id":   self.id,
            "filename":     filename,
            "thumbnail_b64": thumb_b64,
            "print_time":   meta.get("print_time"),
            "layers":       meta.get("layer"),
            "filament_g":   meta.get("total_filament_used"),
            "color_map":    meta.get("color_map"),
        })

    def _canvas_trays(self) -> list[dict]:
        """Read physical trays, including when a connected Canvas is idle."""
        info = self._cc2_state.get("canvas_info") or {}
        if not isinstance(info, dict) or not isinstance(info.get("canvas_list"), list):
            return []
        active = self._active_canvas_tray()
        trays = []
        for unit in info["canvas_list"]:
            if not isinstance(unit, dict) or not isinstance(unit.get("tray_list"), list):
                continue
            reported = [tray for tray in unit["tray_list"] if isinstance(tray, dict)]
            connected = unit.get("connected")
            if connected in (1, "1") or (
                connected is None and active >= 0
                and any(tray.get("tray_id") in (active, str(active)) for tray in reported)
            ):
                trays.extend(reported)
        return trays

    def _active_canvas_tray(self) -> int:
        try:
            return int(self._cc2_state["canvas_info"].get("active_tray_id", -1))
        except (AttributeError, KeyError, TypeError, ValueError):
            return -1

    def _has_canvas(self) -> bool:
        return bool(self._canvas_trays())

    def _canvas_print_hint(self) -> tuple[str, str, str, str, str, str] | None:
        """Use a named single-material job to disambiguate its actual active tray."""
        metadata = self._current_print_metadata or {}
        colors = metadata.get("color_map")
        filename = self._current_filename
        tray = self._active_canvas_tray()
        if (tray < 0 or not self._print_is_active()
                or not self._same_filename(str(metadata.get("filename") or ""), filename)
                or not isinstance(colors, list) or len(colors) != 1 or not isinstance(colors[0], dict)):
            return None
        profile = parse_cc2_filename(filename)
        name = profile.get("display_name", "").casefold()
        vendor = profile.get("vendor_name", "").casefold()
        if not name or not vendor:
            return None
        material, color = profile["material"], profile["color_hex"]
        reported_color = str(colors[0].get("color") or "").strip().lstrip("#").upper()
        if reported_color and reported_color != color:
            return None
        return filename, str(tray), material, color, vendor, name

    def _queue_canvas_sync(self) -> None:
        trays = self._canvas_trays()
        palette = {}
        try:
            if trays:
                palette = config.parse_cc2_canvas_palette(str(config.get("spoolman.cc2_canvas_palette")))
        except config.ConfigError:
            pass
        report: dict[str, tuple[str, str, str, str | None] | None] = {}
        for tray in trays:
            tray_id = tray.get("tray_id")
            if type(tray_id) is not int or not 0 <= tray_id < self.tray_slots:
                continue
            status = tray.get("status")
            if status in (0, "0"):
                report[str(tray_id)] = None
            elif status in (1, 2, "1", "2"):
                material = str(tray.get("filament_type") or "").strip().upper()
                color = str(tray.get("filament_color") or "").strip().lstrip("#").upper()
                brand = str(tray.get("brand") or "").strip().casefold()
                if material and len(color) == 6 and all(c in "0123456789ABCDEF" for c in color):
                    mapped_color = palette.get((material, color)) if brand in ("", "generic", "elegoo") else None
                    report[str(tray_id)] = (material, color, brand, mapped_color)
        hint = self._canvas_print_hint()
        active = self._active_canvas_tray()
        if (report != self._canvas_report or hint != self._canvas_job_hint
                or (active >= 0 and active != self._canvas_sync_active_tray)):
            self._canvas_report = report
            self._canvas_job_hint = hint
            self._canvas_retry_at = 0.0
        self._canvas_sync_active_tray = active
        if not is_enabled("spoolman") or time.monotonic() < self._canvas_retry_at:
            return
        if self._canvas_sync_task and not self._canvas_sync_task.done():
            return
        manual = state.cc2_manual_tray_links.get(self.id, {})
        pending = {key: value for key, value in report.items() if key not in manual
                   and (key not in self._canvas_synced or self._canvas_synced[key] != value)}
        if pending:
            self._canvas_sync_task = asyncio.create_task(self._sync_canvas_spools(report, pending))

    async def _sync_canvas_spools(self, report: dict, pending: dict) -> None:
        loop = asyncio.get_running_loop()
        before = dict(state.tray_map.get(self.id) or {})
        self._canvas_retry_at = time.monotonic() + 30
        try:
            index = await loop.run_in_executor(None, fetch_spool_index)
        except Exception as exc:
            log.debug("[Printer %s] Canvas inventory lookup failed: %s", self.name, type(exc).__name__)
            return
        if report != self._canvas_report or not self.connected:
            return
        hint = self._canvas_print_hint()

        links = state.tray_map.get(self.id, {})
        manual = state.cc2_manual_tray_links.get(self.id, {})
        taken = Counter(spool for slots in state.tray_map.values() for spool in slots.values())
        other_locations = {value for pid, printer in state.printers.items() if pid != self.id
                           for value in (pid, printer.name)}
        proposals: dict[str, int | None] = {}
        for key, profile in pending.items():
            if key in manual:
                continue
            previous = links.get(key)
            if previous != before.get(key):
                # The user selected a spool while the inventory was loading.
                self._canvas_synced[key] = profile
                continue
            if profile is None:
                if key in self._canvas_synced or previous is None:
                    proposals[key] = None
                else:
                    self._canvas_synced[key] = None
                continue
            material, color, brand, mapped_color = profile
            target_color = mapped_color or color
            matches = [
                spool_id for spool_id, spool in index.items()
                if type(spool_id) is int and taken[spool_id] <= int(spool_id == previous)
                and spool.get("location") not in other_locations and not spool.get("archived")
                and str(spool.get("material") or "").upper() == material
                and str(spool.get("color_hex") or "").lstrip("#").upper() == target_color
                and (spool.get("remaining_g") is None or spool["remaining_g"] > 0)
                and (mapped_color or not brand or brand == "generic"
                     or str(spool.get("vendor") or "").strip().casefold() == brand)
            ]
            if not mapped_color and previous is None and len(matches) != 1 and hint and hint[1:4] == (key, material, color):
                _, _, _, _, vendor, name = hint
                named = [spool_id for spool_id in matches
                         if str(index[spool_id].get("vendor") or "").strip().casefold() == vendor
                         and str(index[spool_id].get("filament_name") or "").strip().casefold() == name]
                if named:
                    matches = named
            if previous in matches:
                proposals[key] = previous
            elif len(matches) == 1:
                proposals[key] = matches[0]
            elif previous is not None and key in self._canvas_synced:
                proposals[key] = None
            elif previous is not None:
                # With no clear replacement, retain the saved link on startup.
                self._canvas_synced[key] = profile

        counts = Counter(spool_id for spool_id in proposals.values() if spool_id is not None)
        changed = {}
        for key, spool_id in proposals.items():
            if spool_id is not None and counts[spool_id] > 1:
                continue
            if spool_id is not None or pending[key] is None:
                self._canvas_synced[key] = pending[key]
            if links.get(key) != spool_id:
                changed[key] = spool_id
                if spool_id is None:
                    links.pop(key, None)
                else:
                    links[key] = spool_id
        if not changed:
            return
        state.tray_map[self.id] = links
        try:
            await loop.run_in_executor(None, save_tray_map, state.tray_map, state.cc2_manual_tray_links)
        except OSError:
            manual = state.cc2_manual_tray_links.get(self.id, {})
            for key, spool_id in changed.items():
                if key not in manual and links.get(key) == spool_id:
                    if key in before:
                        links[key] = before[key]
                    else:
                        links.pop(key, None)
                    self._canvas_synced.pop(key, None)
            log.warning("[Printer %s] Could not save CANVAS spool links", self.name, exc_info=True)
            return
        self._on_tray_change(self._tray_spool(), from_idle=True)
        await state.publish_now("tray_map_changed", printer_id=self.id)
        await state.broadcast_to_browsers({"type": "tray_map", "tray_map": state.tray_map})
        for key, spool_id in changed.items():
            if spool_id is not None and links.get(key) == spool_id:
                log.info("[Printer %s] CANVAS slot %s auto-assigned spool %s", self.name, int(key) + 1, spool_id)
                await loop.run_in_executor(None, spoolman_set_location, spool_id, self.id)
            previous = before.get(key)
            if previous is not None and previous not in links.values():
                await loop.run_in_executor(None, spoolman_release, previous, self.id)
        await loop.run_in_executor(None, self._update_filament_density)
        await self._broadcast_state()

    def _active_error_codes(self) -> list:
        """Printer fault codes currently reported, in report order.

        Sources: the scalar error_code (seen on real hardware, 704) and
        machine_status.exception_status, the list Elegoo's own SDK reads.
        exception_status is replaced wholesale by each update (it's a list),
        so it drops codes once cleared; exception.exception_code is a dict
        that deep-merges and so keeps stale keys -- it's used only for the
        timestamp of a code that's still active. Command result codes
        (api_response result.error_code, e.g. 1009 busy) are not faults.
        """
        codes = []
        scalar = self._cc2_state.get("error_code")
        ms = self._cc2_state.get("machine_status") or {}
        listed = ms.get("exception_status")
        for c in [scalar] + (listed if isinstance(listed, list) else []):
            if not c or isinstance(c, bool) or is_api_result_code(c) or c in codes:
                continue
            codes.append(c)
        return codes

    def _protocol_reason_hint(self) -> dict | None:
        # Only codes present in printers/error_codes.py have a confirmed
        # category/message; everything else surfaces raw with "unknown"
        # rather than guessing.
        codes = self._active_error_codes()
        if not codes:
            return None
        ms = self._cc2_state.get("machine_status") or {}
        # Prefer the first code we can explain; otherwise show the first raw one.
        error_code = next((c for c in codes if lookup_error_code(c)), codes[0])
        known = lookup_error_code(error_code)
        raw = {"error_code": self._cc2_state.get("error_code"), "sub_status": ms.get("sub_status")}
        if ms.get("exception_status"):
            raw["exception_status"] = ms["exception_status"]
            # exception.exception_code (the timestamped dict form) has not been
            # observed on real hardware in LAN mode -- the firmware's own strings
            # suggest it's for reporting to Elegoo's cloud (Matrix), not the local
            # MQTT status a LAN client reads. Kept here in case that ever changes;
            # when absent this is just an empty dict and costs nothing.
            times = (self._cc2_state.get("exception") or {}).get("exception_code") or {}
            raw["exception_times"] = {str(c): (times.get(str(c)) or {}).get("time") for c in codes if str(c) in times}
        return {
            "code":     error_code,
            "category": known["category"] if known else "unknown",
            "message":  known["message"] if known else "",
            "action":   known.get("action", "") if known else "",
            "raw":      raw,
        }

    async def _file_list_timeout(self) -> None:
        await asyncio.sleep(10)
        if self._awaiting_file_list:
            self._awaiting_file_list = False
            await state.broadcast_to_browsers({
                "type": "file_list", "printer_id": self.id, "files": [],
                "error": "File list request timed out.",
            })

    @staticmethod
    def _same_filename(left: str, right: str) -> bool:
        """Compare printer paths without treating an empty response as a match."""
        return bool(left and right and Path(left).name == Path(right).name)

    def _print_is_active(self) -> bool:
        """Return whether either raw or normalized CC2 state shows an active job."""
        print_state = self._cc2_state.get("print_status", {}).get("state", "")
        normalized_status = self._decoded_printinfo().get("Status")
        return (
            print_state in ("printing", "paused")
            or normalized_status in (2, 3, 4, 5, 6, 7, 13)
        )

    def _begin_print_tracking(self, filename: str, *, force: bool = False) -> None:
        """Reset one CC2 job and fetch its 1046 metadata with bounded retries."""
        if not filename:
            return
        same_job = self._same_filename(filename, self._tracked_print_filename)
        fetch_in_progress = (
            self._print_metadata_task is not None
            and not self._print_metadata_task.done()
        )
        if not force and same_job and (fetch_in_progress or self._current_print_metadata):
            return
        if self._print_metadata_task and not self._print_metadata_task.done():
            self._print_metadata_task.cancel()
        self._tracked_print_filename = filename
        self._current_print_metadata = None
        if force or not same_job:
            self._reset_per_print_extrusion()
        self._print_metadata_task = asyncio.create_task(
            self._fetch_print_metadata(filename)
        )

    async def _fetch_print_metadata(self, filename: str) -> None:
        """Request 1046 until it arrives, the job changes, or retries are exhausted."""
        event: asyncio.Event | None = None
        try:
            for attempt in range(1, 4):
                if not self._same_filename(filename, self._current_filename):
                    return
                event = asyncio.Event()
                self._print_metadata_event = event
                sent = await self.send_cmd(
                    1046, {"storage_media": "local", "filename": filename}
                )
                if sent:
                    try:
                        await asyncio.wait_for(event.wait(), timeout=4)
                        return
                    except TimeoutError:
                        pass
                if attempt < 3:
                    await asyncio.sleep(2)
            if self._mqtt_registered:
                log.info(f"[Printer {self.name}] 1046 unavailable for {filename!r} after 3 attempts")
        finally:
            if self._print_metadata_event is event:
                self._print_metadata_event = None

    def _start_auto_link_for_current_metadata(self) -> None:
        if self._current_print_metadata:
            asyncio.create_task(
                self._auto_link_spools_from_metadata(self._current_print_metadata)
            )

    async def _auto_link_spools_from_metadata(self, meta: dict) -> None:
        """Auto-assign an external spool using filename and file metadata."""
        if self._has_canvas():
            self._queue_canvas_sync()
            return
        color_map = meta.get("color_map")
        meta_filename = str(meta.get("filename") or "")
        current_filename = str(self._current_filename or "")
        filename_meta = parse_cc2_filename(meta_filename or current_filename)
        if not isinstance(color_map, list):
            color_map = []
        if not color_map and filename_meta:
            material = (
                filename_meta.get("material")
                or infer_material_from_name(filename_meta.get("filament_name", ""))
            )
            color = filename_meta.get("color_hex")
            if material and color:
                color_map = [{"name": material, "color": color}]
        if not color_map or not is_enabled("spoolman"):
            return

        # Newer firmware may omit print_status.state and expose the active
        # phase only through machine_status.sub_status.  _apply_cc2_status()
        # has already normalized that value into PrintInfo.Status.
        if not self._print_is_active():
            return

        if (
            meta_filename
            and current_filename
            and Path(meta_filename).name != Path(current_filename).name
        ):
            log.info(
                f"[Printer {self.name}] Auto-match ignored: metadata file "
                f"{meta_filename!r} != current file {current_filename!r}"
            )
            return

        loop = asyncio.get_running_loop()

        # There is no physical slot to map.  Only a single material can
        # be safely auto-assigned to this printer; a multi-colour file
        # requires real Canvas slot telemetry.
        if len(color_map) != 1 or not isinstance(color_map[0], dict):
            return
        item = color_map[0]
        material = str(
            filename_meta.get("material") or item.get("name") or ""
        ).strip()
        color = str(
            filename_meta.get("color_hex") or item.get("color") or ""
        ).strip()
        filament_name = str(
            filename_meta.get("display_name")
            or filename_meta.get("filament_name")
            or ""
        ).strip()
        vendor_name = str(filename_meta.get("vendor_name") or "").strip()
        if not material or not color:
            return
        spool = await loop.run_in_executor(
            None,
            spoolman_find_or_create_by_material_color,
            material,
            color,
            self.id,
            filament_name,
            vendor_name,
        )
        if (
            not spool or self._has_canvas() or not self._print_is_active()
            or not self._same_filename(current_filename, self._current_filename)
        ):
            return
        spool_id = int(spool["id"])
        assigned = await loop.run_in_executor(None, spoolman_assign, self.id, spool_id)
        if (
            not assigned or not self._print_is_active()
            or not self._same_filename(current_filename, self._current_filename)
        ):
            return
        density = (spool.get("filament") or {}).get("density")
        if density:
            try:
                self.filament_density = float(density)
            except (TypeError, ValueError):
                pass
        self._on_tray_change(spool_id, from_idle=True)
        self._single_spool_confirmed = True
        self.status["canvas_present"] = False
        log.info(
            f"[Printer {self.name}] Auto-assigned spool {spool_id} "
            f"({material} {color})"
        )
        await state.broadcast_to_browsers({"type": "spool_assignment_changed", "printer_id": self.id})
        await self._broadcast_state()

    # Verified on a real CC2 (fw 02.01.00.00) by the owner, 2026-10-08. Follows what
    # Elegoo's own elegoo-link SDK (the library ElegooSlicer uses) does -- chunked
    # PUT /upload on port 80, see uploads.put_file_chunked and spooler-cc2-research.md.
    supports_upload = True
    supports_light = True

    async def set_light(self, on: bool) -> bool:
        return await self.send_cmd(CMD_LIGHT, {"LightStatus": {"SecondLight": bool(on)}})

    async def upload_file(self, local_path, remote_name: str, start_after: bool = False) -> bool:
        from uploads import UploadError, forward_timeout, put_file_chunked
        size = local_path.stat().st_size
        loop = asyncio.get_running_loop()
        token = self.access_code or "123456"   # the SDK's default when no code is set

        def _send():
            return put_file_chunked(self.ip, 80, "/upload", local_path, remote_name, token,
                                    timeout=forward_timeout(size))
        try:
            reply = await loop.run_in_executor(None, _send)
        except OSError as e:
            raise UploadError(f"Could not reach the printer: {e}") from e
        log.info(f"[Printer {self.name}] CC2 upload -> {reply}")
        if start_after and not await self.start_print_file(remote_name):
            raise UploadError("File uploaded, but the printer didn't accept the start command.")
        return True

    def _clean_slot_map(self, raw) -> list[dict]:
        """Keep only tool -> Canvas tray pairs that point at a tray that exists.
        The printer silently prints from tray 0 on a partial or out-of-range map
        (docs: elegoo-homeassistant CC2_PROTOCOL.md), so anything doubtful is
        dropped and the printer chooses as before."""
        if not isinstance(raw, list) or not raw or len(raw) > 16:
            return []
        known = set()
        for c in (self._cc2_state.get("canvas_info") or {}).get("canvas_list") or []:
            if isinstance(c, dict) and c.get("connected", 1):
                for t in c.get("tray_list") or []:
                    if isinstance(t, dict) and isinstance(t.get("tray_id"), int):
                        known.add((c.get("canvas_id", 0), t["tray_id"]))
        out, seen = [], set()
        for e in raw:
            if not isinstance(e, dict):
                return []
            t, cid, tid = e.get("t"), e.get("canvas_id", 0), e.get("tray_id")
            if not (isinstance(t, int) and not isinstance(t, bool)
                    and isinstance(cid, int) and not isinstance(cid, bool)
                    and isinstance(tid, int) and not isinstance(tid, bool)):
                return []
            if t < 0 or t in seen or (cid, tid) not in known:
                return []
            seen.add(t)
            out.append({"t": t, "canvas_id": cid, "tray_id": tid})
        return out

    async def delete_files(self, names: list[str]) -> bool:
        """Delete files from the printer's local storage (method 1047).

        The firmware (elegoo_printer, APIPrinter::handle_del_file) reads the names from a
        list called "file_path" and answers error 1003 when that list is missing or empty --
        a single "filename" string, as the Elegoo docs show, is not read at all.
        Found by reading the program on firmware 02.01.01.07 (ota_version) and confirmed there
        on a real printer; other firmware versions have not been checked.
        """
        names = [n for n in names if isinstance(n, str) and n]
        if not names:
            return False
        data = {"storage_media": "local", "file_path": names}
        if len(names) == 1:
            # Older firmware is documented to take a single "filename"; a firmware that reads
            # "file_path" ignores it, and one that reads "filename" ignores the list.
            data["filename"] = names[0]
        return await self.send_cmd(1047, data)

    async def move_axis(self, axis: str, distance_mm: float) -> bool:
        # Method 1027 → MANUAL_MOVE (relative); the firmware refuses moves on
        # axes that are not homed and moves outside the axis range.
        return await self.send_cmd(1027, {"axes": axis.lower(), "distance": distance_mm})

    async def auto_level(self) -> bool:
        # Method 1032 runs "BED_MESH_CALIBRATE PROFILE=default BED_TEMP=60"
        # (idle only: error 1009 otherwise). "layout" picks the mesh profile:
        # "A" = default, "B" = default1. Tested on a real CC2 on 2026-11-12.
        # The bed temperature is fixed by the firmware; the printer's own screen
        # can choose it only because it talks to Klipper locally, which isn't
        # reachable over the network on stock firmware.
        return await self.send_cmd(1032, {"layout": "A"})

    async def home(self, axes: str = "XYZ") -> bool:
        # Method 1026 always runs a plain G28 (all axes) and only when the
        # printer is idle; control.validate_command refuses partial homing.
        nozzle_was_off = not (self._cc2_state.get("extruder", {}).get("target") or 0)
        ok = await self.send_cmd(1026, {"homed_axes": "xyz"})
        if ok and nozzle_was_off:
            asyncio.create_task(self._nozzle_off_after_homing())
        return ok

    async def _nozzle_off_after_homing(self, poll_s: float = 2.0, timeout_s: float = 300.0) -> None:
        # G28 heats the nozzle to its safe homing temperature and leaves it
        # there. Switch it off again once homing is done -- but only if the
        # target is still the one homing set, so a preheat or print started
        # meanwhile is left alone.
        # Homing shows as 2801 (homing), 1045 (heating nozzle), 1066 (heated);
        # the closing 2802 is too brief to be polled reliably, so homing is
        # done once those have been seen and the printer has moved on.
        deadline = time.monotonic() + timeout_s
        started = False
        while time.monotonic() < deadline:
            await asyncio.sleep(poll_s)
            sub = self._cc2_state.get("machine_status", {}).get("sub_status")
            if sub in _HOMING_SUBS:
                started = True
            elif started:
                break
        if self._cc2_state.get("extruder", {}).get("target") == _SAFE_HOME_TEMP:
            await self.send_cmd(1028, {"extruder": 0})

    async def set_temperature(self, heater: str, target: float) -> bool:
        # Method 1028: "extruder" -> M104, "heater_bed" -> M140, whole degrees.
        # The firmware does not range-check; control.validate_command does.
        key = {"nozzle": "extruder", "bed": "heater_bed"}.get(heater)
        if key is None:
            return False
        return await self.send_cmd(1028, {key: round(target)})

    async def set_fan(self, fan: str, percent: int) -> bool:
        # Method 1030 takes PWM 0-255 per fan: "fan" (part cooling), "aux_fan",
        # "box_fan" (chamber; idle only, see limits).
        key = _FAN_KEYS.get(fan)
        if key is None:
            return False
        return await self.send_cmd(1030, {key: round(max(0, min(100, percent)) * 255 / 100)})

    async def pid_calibrate(self, target: int) -> bool:
        # Method 1034 (handle_pid_check) runs "PID_CALIBRATE HEATER=extruder
        # TARGET=<target_temp>" (200 when missing). Read from the firmware
        # binary; not yet tested on a real printer.
        return await self.send_cmd(1034, {"target_temp": int(target)})

    async def shaper_calibrate(self) -> bool:
        # Method 1033 (handle_ringing_optimize) runs SHAPER_CALIBRATE, the
        # resonance test for input shaping. No parameters. Read from the
        # firmware binary; not yet tested on a real printer.
        return await self.send_cmd(1033, {})

    async def heaters_off(self, heaters: list) -> bool:
        # Method 1028 reads "extruder" (M104) and "heater_bed" (M140) independently,
        # so one request switches both off.
        return await self.send_cmd(1028, {"extruder": 0, "heater_bed": 0})

    async def start_print_file(self, filename: str, print_opts: dict | None = None) -> bool:
        opts = print_opts or {}
        leveling = bool(opts.get("leveling"))
        config: dict[str, object] = {
            "delay_video":   bool(opts.get("timelapse")),
            # The firmware only reads bedlevel_force for files without their
            # own BED_MESH_CALIBRATE; for sliced files with one, printer_check
            # decides whether that command runs (EXECUTE_CALIBRATE_FROM_SLICER).
            "bedlevel_force": leveling,
            "printer_check":  leveling,
            "print_layout":  "B" if opts.get("smooth_plate") else "A",
        }
        slot_map = self._clean_slot_map(opts.get("slot_map"))
        if slot_map:
            config["slot_map"] = slot_map
        ok = await self.send_cmd(1020, {
            "filename":      filename,
            "storage_media": "local",
            "config":        config,
        })
        if ok:
            self._current_filename = filename
            # Do not rely on a subsequent state push: some firmware revisions
            # report only a sub_status while starting a job.
            self._begin_print_tracking(filename, force=True)
        return ok

    def _reset_per_print_extrusion(self) -> None:
        """A new print starts at the base level (the accounting is created).
        Mirror the reset _apply_cc2_status does on a state:"printing"
        transition — a print whose pre-heat is cancelled never gets there,
        and the previous print's figure would otherwise be debited to it."""
        self._filament_mm_max         = 0.0
        self._extruder_offset         = 0.0
        self._last_extruder           = 0.0
        self._expected_filament_g     = 0.0
        self._expected_print_time_s   = 0
        self._expected_total_layer = 0
        self._last_active_filament_mm = 0.0

    def _apply_cc2_status(self) -> None:
        s     = self._cc2_state
        ps    = s.get("print_status", {})
        gm    = s.get("gcode_move", {})
        ext   = s.get("extruder", {})
        bed   = s.get("heater_bed", {})
        ztemp = s.get("ztemperature_sensor", {})
        ms    = s.get("machine_status", {})

        # Device attributes (method 1001) -- same self.attrs shape CC1 already
        # populates, so the existing "fw {version}" subtitle in the frontend
        # just works for CC2 too. Verified live against real hardware
        # (2026-10-05): software_version.ota_version is the user-facing
        # firmware version shown on Elegoo's own app; mcu_version/soc_version
        # exist but aren't what "firmware version" means to a user here.
        sw_version = s.get("software_version")
        if s.get("machine_model") or sw_version or s.get("sn") or s.get("hostname"):
            self.attrs = {
                "Model":           s.get("machine_model", self.attrs.get("Model", "")),
                "FirmwareVersion": (sw_version or {}).get("ota_version", self.attrs.get("FirmwareVersion", "")),
                "MainboardID":     s.get("sn", self.attrs.get("MainboardID", "")),
                "Hostname":        s.get("hostname", self.attrs.get("Hostname", "")),
            }
            self._note_firmware()

        print_duration = ps.get("print_duration", 0) or 0
        remaining      = ps.get("remaining_time_sec", 0) or 0
        self._note_remaining_estimate(remaining, ps.get("current_layer"))
        state_str      = ps.get("state", "")
        filename_from_ps = (ps.get("filename") or ps.get("task_name") or
                            ps.get("file_name") or ps.get("file", {}).get("filename", ""))
        if filename_from_ps:
            self._current_filename = filename_from_ps
        sub_status     = ms.get("sub_status", 0)

        # external_device.camera -- verified against Elegoo's elegoo-link SDK
        # (externalDeviceStatus.cameraConnected) as the printer's own signal
        # for whether a camera module is physically connected right now.
        # Only set when the printer has actually reported this key at least
        # once; stays None (unknown) otherwise rather than defaulting to
        # "disconnected" on a guess.
        ext_device = s.get("external_device")
        if isinstance(ext_device, dict) and "camera" in ext_device:
            self.camera_connected = bool(ext_device["camera"])

        # sub_status numbers verified against Elegoo's own open-source network SDK
        # (github.com/elegooofficial/elegoo-link,
        # src/lan/adapters/elegoo_fdm_cc2/elegoo_fdm_cc2_message_adapter.cpp's
        # machine_status.sub_status switch) -- not guessed. That SDK observes
        # 2801/2802 (homing) and 2901/2902 (auto-leveling) alongside its own
        # top-level status==PRINTING, i.e. during a print's pre-print phase --
        # we don't read that top-level status field ourselves, but placing
        # them in _SUB_STABLE follows the exact same pattern already verified
        # correct for the sibling preheating codes below (which only take
        # effect when our own print_status.state string doesn't already say
        # "printing", i.e. before the print has actually started extruding).
        _SUB_TRANSIENT = {2501: 5, 2503: 7}
        _SUB_STABLE    = {
            1045: 15, 1096: 15, 1405: 15, 1906: 15,  # extruder/bed preheating
            2801: 1,  2802: 1,                       # homing
            2901: 20, 2902: 20,                      # auto-leveling
            2075: 3,  2401: 3,  2402: 3,
            2077: 9,
            2502: 6,  2505: 6,
            2504: 8,
        }
        _STATE_STR = {
            "printing":  3,
            "paused":    6,
            "complete":  9,
            "cancelled": 8,
            "error":     14,
            "standby":   0,
        }

        if state_str not in ("printing", "paused"):
            self._extruded_this_print = False

        # Terminal states win over transient sub_status: the firmware sets
        # sub_status 2077 (task completed) / 2504 (error) in the same step as
        # the state string (elegoo_printer DeviceStatus::update_base_status),
        # so a transient from a neighbouring frame must not mask a terminal
        # state that arrived with it.
        if state_str in ("complete", "cancelled", "error"):
            status_code = _STATE_STR[state_str]
        elif sub_status in _SUB_TRANSIENT:
            status_code = _SUB_TRANSIENT[sub_status]
        elif state_str in _STATE_STR:
            status_code = _STATE_STR[state_str]
            # Verified live (2026-10-06): while the printer heats up before a
            # print, print_status.state already says "printing" (duration 0,
            # layer 0) with sub_status 1045 (nozzle) / 1405 (bed) -- showing
            # "printing" then is wrong. Before extruding has begun, let the
            # more specific sub_status decide (heating, homing, leveling).
            if state_str == "printing" and print_duration:
                self._extruded_this_print = True
            # Once a print has been under way, a zero duration (seen as the print
            # wraps up) must not turn it back into "preparing": the end of the
            # print would then never be recognised (history, light, notification).
            if (state_str == "printing" and not print_duration and not self._extruded_this_print
                    and sub_status not in _EXTRUDING_SUBS):
                if sub_status in _SUB_STABLE:
                    status_code = _SUB_STABLE[sub_status]
                else:
                    # Nothing has been extruded yet, so whatever the printer is
                    # doing it isn't "printing": show preparing, and log the
                    # sub_status once so it can be given a proper label
                    # (1066 was seen during bed leveling on 2026-10-06).
                    status_code = 15
                    if sub_status not in _logged_sub_status:
                        _logged_sub_status.add(sub_status)
                        log.info(f"[Printer {self.name}] CC2 sub_status {sub_status} before extrusion "
                              f"isn't mapped -- shown as Preparing.")
        elif sub_status in _SUB_STABLE:
            status_code = _SUB_STABLE[sub_status]
        elif remaining > 0:
            status_code = 3
        else:
            status_code = 0

        # machine_status.status is the printer's top-level mode (codes from
        # Elegoo's elegoo-link SDK, documented in spooler-cc2-research.md).
        # The print_status/sub_status logic above only knows about print
        # phases, so anything outside a print used to show as idle.
        ms_status = ms.get("status")
        # After homing or levelling the printer goes back to status 1 (idle)
        # but leaves sub_status at 2802/2902 ("done") until something else
        # happens. Seen live 2026-11-12: idle + 2902 kept the card on
        # "Leveling". The top-level idle wins over such a leftover.
        if ms_status == 1 and sub_status in _SUB_LEFTOVER_WHEN_IDLE and state_str not in ("printing", "paused"):
            status_code = 0
        if ms_status == 14:                      # emergency stop
            status_code = 14
        elif ms_status == 15:                    # recovering after power loss
            status_code = 12
        elif status_code == 0 and ms_status in _MS_PREPARING:
            status_code = _MS_PREPARING[ms_status]
        elif status_code == 0 and ms_status is not None and ms_status not in _MS_KNOWN_IDLE_OR_HANDLED \
                and ms_status not in _logged_ms_status:
            _logged_ms_status.add(ms_status)
            log.info(f"[Printer {self.name}] CC2 machine_status.status {ms_status!r} not mapped -- "
                  f"showing idle. Please report this on GitHub.")

        self.phase = _cc2_phase(ms_status, sub_status, status_code)

        if status_code == 0:
            print_duration = 0
            remaining      = 0

        # CC2 doesn't report remaining_time_sec — estimate from file's expected duration
        if remaining == 0 and status_code == 3 and self._expected_print_time_s > 0:
            remaining = max(0, self._expected_print_time_s - print_duration)

        total    = print_duration + remaining
        progress = min(100, round(print_duration / total * 100)) if total > 0 else 0
        # machine_status.progress is the printer's own percentage (verified live
        # 2026-10-19: steps up 1% at a time and differs from the time-based
        # estimate by 8-12 points because remaining_time_sec only moves in
        # 60 s steps). Prefer it while a print is active; keep the estimate as
        # fallback for firmware that doesn't send it.
        reported = ms.get("progress")
        if (state_str in ("printing", "paused") and status_code != 0
                and isinstance(reported, (int, float)) and not isinstance(reported, bool)
                and 0 <= reported <= 100):
            progress = round(reported)

        # Some firmware versions omit print_status.state and expose the active
        # phase only through sub_status.  Keep a normalized state edge for
        # metadata fetching and per-print cleanup in that case.
        tracking_state = state_str
        if not tracking_state:
            if status_code == 3:
                tracking_state = "printing"
            elif status_code == 9:
                tracking_state = "complete"
            elif status_code == 8:
                tracking_state = "cancelled"
            elif status_code == 14:
                tracking_state = "error"
            elif status_code == 0 and self._prev_state_str in ("printing", "paused"):
                tracking_state = "standby"

        prev_state_str = self._prev_state_str
        print_ending = (
            tracking_state in ("complete", "standby", "cancelled", "error")
            and prev_state_str in ("printing", "paused")
        )
        new_print = (
            tracking_state == "printing"
            and prev_state_str not in ("printing", "paused")
        )
        if new_print:
            fname = self._current_filename
            if fname:
                self._begin_print_tracking(fname)
                self._start_auto_link_for_current_metadata()

        # CC2 MQTT never sends filament_used or reliable gcode_move.extruder.
        # Use time-progress × expected grams (from method 1046) instead.
        if self._expected_filament_g > 0:
            density = self.filament_density or 1.24
            expected_mm = self._expected_filament_g * 10.0 / (math.pi * 0.0875 ** 2 * density)
            just_finished = (
                tracking_state in ("complete", "standby")
                and prev_state_str in ("printing", "paused")
            )
            if tracking_state == "printing" and (print_duration + remaining) > 0:
                # The share of time drops when the printer raises its time-left
                # estimate mid-print (#62: 71503 -> 59153 mm). Filament already
                # extruded can't come back, so the figure only ever goes up.
                filament_mm = max(self._last_active_filament_mm,
                                  print_duration / (print_duration + remaining) * expected_mm)
                self._last_active_filament_mm = filament_mm
            elif just_finished:
                filament_mm = expected_mm
            else:
                filament_mm = self._last_active_filament_mm
        else:
            # Fallback: legacy live tracking (usually 0 for CC2 but kept for safety)
            filament_from_push = ps.get("filament_used") or 0
            if filament_from_push > self._filament_mm_max:
                self._filament_mm_max = filament_from_push
            raw_ext = gm.get("extruder") or 0
            if raw_ext < self._last_extruder * 0.5 and self._last_extruder > 1.0:
                self._extruder_offset += self._last_extruder
            self._last_extruder = raw_ext
            filament_mm = max(self._filament_mm_max, self._extruder_offset + raw_ext)

        if print_ending:
            self._tracked_print_filename = ""
            if self._print_metadata_task and not self._print_metadata_task.done():
                self._print_metadata_task.cancel()

        if tracking_state:
            self._prev_state_str = tracking_state

        led    = s.get("led", {})
        led_on = 1 if (led.get("status", 0) or 0) > 0 else 0

        # CC2 reports the speed as gcode_move.speed_mode (0-3), not speed_factor
        sf = gm.get("speed_factor")
        mode = gm.get("speed_mode")
        if isinstance(mode, int) and mode in _SPEED_MODE_FACTOR:
            speed_factor = _SPEED_MODE_FACTOR[mode]
        else:
            speed_factor = sf if sf is not None else 1.0

        self.status = {
            "PrintInfo": {
                "Status":         status_code,
                # Verified 2026-10-22 against a real CC2 (Tharje): the printer
                # does push current_layer/total_layer in print_status.
                "CurrentLayer":   ps.get("current_layer", 0),
                # The 6000 partials don't carry total_layer (only the full
                # 1002 frame does) — the 1046 file metadata's sliced layer
                # count fills the gap (§4b).
                "TotalLayer":     ps.get("total_layer", 0) or self._expected_total_layer,
                "CurrentTicks":   progress,
                "TotalTicks":     100,
                "PrintTime":      print_duration,
                "RemainTime":     remaining,
                "TotalExtrusion": filament_mm,
                "Filename":       self._current_filename,
            },
            "TempOfNozzle":     ext.get("temperature", 0),
            "TempTargetNozzle": ext.get("target", 0),
            "TempOfHotbed":     bed.get("temperature", 0),
            "TempTargetHotbed": bed.get("target", 0),
            "TempOfBox":        ztemp.get("temperature", 0),
            "LightStatus":      {"SecondLight": led_on},
            "SpeedFactor":      round(speed_factor * 100),
            "FanSpeed":         _fan_percents(s.get("fans", {})),
        }

        # Expose and synchronize tray mappings only after the protocol has
        # confirmed physical Canvas trays.  Empty canvas_info is normal on a
        # single-material printer and must keep its regular spool UI intact.
        ci = s.get("canvas_info", {})
        if self._has_canvas():
            active_tray = self._active_canvas_tray()
            self.status["canvas_info"] = {**ci, "active_tray_id": active_tray}
            self._single_spool_confirmed = False
            if active_tray != self._prev_active_tray_id:
                from_idle = self._prev_active_tray_id < 0
                self._prev_active_tray_id = active_tray
                spool_id = (state.tray_map.get(self.id) or {}).get(str(active_tray)) if active_tray >= 0 else None
                loop = asyncio.get_running_loop()
                loop.run_in_executor(None, self._update_filament_density)
                self._on_tray_change(spool_id, from_idle=from_idle)
                log.info(f"[Printer {self.name}] Active tray changed → {active_tray}, spool {spool_id}")
        elif self._single_spool_confirmed:
            self.status["canvas_present"] = False
