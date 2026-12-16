"""printers/cc2.py — error_code capture and reason surfacing."""

import json

import pytest

import features
import push
import state
from printaccount import PrintAccounting
from printers.cc2 import CC2Connection


class _FakePayload:
    def __init__(self, data: dict):
        self._raw = json.dumps(data).encode()

    def decode(self):
        return self._raw.decode()


class _FakeMessage:
    def __init__(self, topic: str, data: dict):
        self.topic = topic
        self.payload = _FakePayload(data)


@pytest.fixture
def printer():
    p = CC2Connection("pid1", "10.0.0.5", "Test CC2")
    p.connected = True
    p._mqtt_serial = "SN123"
    p._mqtt_client_id = "cli1"
    p._mqtt_request_id = "req1"
    p._mqtt_registered = True
    return p


def test_protocol_reason_hint_none_without_error_code(printer):
    assert printer._protocol_reason_hint() is None


def test_protocol_reason_hint_none_when_error_code_is_zero(printer):
    printer._cc2_state["error_code"] = 0
    assert printer._protocol_reason_hint() is None


def test_protocol_reason_hint_surfaces_raw_code_only(printer):
    printer._cc2_state["error_code"] = 42
    printer._cc2_state["machine_status"] = {"sub_status": 2501}
    hint = printer._protocol_reason_hint()
    assert hint["code"] == 42
    assert hint["category"] == "unknown"  # never guessed -- not in error_codes.py
    assert hint["message"] == ""
    assert hint["raw"] == {"error_code": 42, "sub_status": 2501}


def test_protocol_reason_hint_resolves_known_error_code(printer):
    printer._cc2_state["error_code"] = 704
    hint = printer._protocol_reason_hint()
    assert hint["code"] == 704
    assert hint["category"] == "leveling"
    assert hint["message"] == "Leveling failed. Please try again."


def test_apply_cc2_status_maps_bed_preheating_sub_status_1906(printer):
    # Verified against Elegoo's own elegoo-link SDK -- 1906 was missing from
    # our sub_status table even though 1405/1096 (also preheating) were there.
    printer._cc2_state["machine_status"] = {"sub_status": 1906}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == 15


@pytest.mark.parametrize("sub_status,expected_code", [
    (2801, 1),   # homing
    (2802, 1),   # homing
    (2901, 20),  # auto-leveling
    (2902, 20),  # auto-leveling
])
def test_apply_cc2_status_maps_homing_and_leveling_sub_statuses(printer, sub_status, expected_code):
    printer._cc2_state["machine_status"] = {"sub_status": sub_status}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == expected_code


@pytest.mark.parametrize("mode,pct", [(0, 50), (1, 100), (2, 130), (3, 160)])
def test_apply_cc2_status_reads_speed_from_speed_mode(printer, mode, pct):
    printer._cc2_state["gcode_move"] = {"speed_mode": mode}
    printer._apply_cc2_status()
    assert printer.status["SpeedFactor"] == pct


@pytest.mark.parametrize("sub_status", [2801, 2802, 2901, 2902])
def test_leftover_homing_or_leveling_sub_status_is_idle_when_printer_says_idle(printer, sub_status):
    # Seen live 2026-11-12 after a failed leveling (704): status 1 (idle) with
    # sub_status 2902 left behind kept the card stuck on "Leveling".
    printer._cc2_state["machine_status"] = {"status": 1, "sub_status": sub_status}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == 0


def test_leveling_on_its_own_still_shows_while_running(printer):
    printer._cc2_state["machine_status"] = {"status": 5, "sub_status": 2901}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == 20


@pytest.mark.asyncio
async def test_error_code_captured_from_api_response_poll_path(printer):
    # Simulates the 5s status poller's method 1003 response, which goes
    # through _CC2_STATE_KEYS filtering that would otherwise drop a scalar
    # like error_code entirely.
    msg = _FakeMessage(
        "elegoo/SN123/cli1/api_response",
        {"method": 1003, "result": {"machine_status": {"sub_status": 0}, "error_code": 7}},
    )
    await printer._handle_mqtt_message(msg)
    assert printer._cc2_state.get("error_code") == 7


@pytest.mark.asyncio
async def test_error_code_captured_from_api_status_push_path(printer):
    msg = _FakeMessage(
        "elegoo/SN123/api_status",
        {"result": {"print_status": {"state": "printing"}, "error_code": 13}},
    )
    await printer._handle_mqtt_message(msg)
    assert printer._cc2_state.get("error_code") == 13


# ── external_device.camera ───────────────────────────────────────────────────

def test_camera_connected_defaults_to_unknown(printer):
    assert printer.camera_connected is None


def test_camera_connected_true_when_reported(printer):
    printer._cc2_state["external_device"] = {"camera": True}
    printer._apply_cc2_status()
    assert printer.camera_connected is True


def test_camera_connected_false_when_reported(printer):
    printer._cc2_state["external_device"] = {"camera": False}
    printer._apply_cc2_status()
    assert printer.camera_connected is False


def test_camera_connected_stays_unknown_without_external_device(printer):
    printer._apply_cc2_status()
    assert printer.camera_connected is None


# ── Canvas detection and spool mapping ──────────────────────────────────────

def test_has_canvas_ignores_placeholder_trays_and_accepts_connected_idle_unit(printer):
    assert not printer._has_canvas()

    printer._cc2_state["canvas_info"] = {"canvas_list": []}
    assert not printer._has_canvas()

    # CC2 reports placeholder slots even with no physical Canvas.  An
    # inactive tray ID must keep this printer in single-material mode.
    printer._cc2_state["canvas_info"] = {
        "active_tray_id": -1,
        "canvas_list": [{"tray_list": [{"tray_id": 0}]}],
    }
    assert not printer._has_canvas()

    printer._cc2_state["canvas_info"]["active_tray_id"] = 0
    assert printer._has_canvas()
    printer._cc2_state["canvas_info"]["active_tray_id"] = -1
    printer._cc2_state["canvas_info"]["canvas_list"][0]["connected"] = 1
    assert printer._has_canvas()


@pytest.mark.asyncio
@pytest.mark.parametrize("old_links", [{}, {"pid1": {"0": 8}}])
async def test_canvas_telemetry_syncs_idle_slots_and_preserves_manual_changes(printer, monkeypatch, old_links):
    index = {
        11: {"material": "PLA", "color_hex": "112233", "vendor": "Elegoo"},
        12: {"material": "PETG", "color_hex": "556677", "vendor": "Elegoo"},
    }
    moves = []
    monkeypatch.setattr(state, "tray_map", old_links)
    monkeypatch.setattr("printers.cc2.fetch_spool_index", lambda: index)
    monkeypatch.setattr("printers.cc2.spoolman_set_location", lambda spool, _: moves.append(("set", spool)))
    monkeypatch.setattr("printers.cc2.spoolman_release", lambda spool, _: moves.append(("release", spool)))
    monkeypatch.setattr(printer, "_update_filament_density", lambda: None)

    async def report(material, color, status=1):
        response = _FakeMessage("elegoo/SN123/cli1/api_response", {
            "method": 2005,
            "result": {"canvas_info": {"active_tray_id": -1, "canvas_list": [{
                "connected": 1, "tray_list": [{
                    "tray_id": 0, "status": status, "brand": "ELEGOO",
                    "filament_type": material, "filament_color": color,
                }],
            }]}},
        })
        await printer._handle_mqtt_message(response)
        if printer._canvas_sync_task:
            await printer._canvas_sync_task

    stale_spool = bool(old_links)
    await report("PLA", "#112233")
    assert printer.status["canvas_info"]["active_tray_id"] == -1
    assert state.tray_map["pid1"] == {"0": 11}
    await report("PETG", "#556677")
    assert state.tray_map["pid1"] == {"0": 12}
    expected_moves = [("set", 11), ("release", 8)] if stale_spool else [("set", 11)]
    assert moves == [*expected_moves, ("set", 12), ("release", 11)]

    state.tray_map["pid1"]["0"] = 42  # manual change for the same loaded filament
    await report("PETG", "#556677")
    assert state.tray_map["pid1"] == {"0": 42}
    await report("", "", status=0)
    assert state.tray_map["pid1"] == {}
    assert moves[-1] == ("release", 42)


@pytest.mark.asyncio
@pytest.mark.parametrize("spool_count,tray_count", [(2, 1), (1, 2)])
async def test_canvas_does_not_guess_ambiguous_spool_links(printer, monkeypatch, spool_count, tray_count):
    monkeypatch.setattr(state, "tray_map", {})
    monkeypatch.setattr("printers.cc2.fetch_spool_index", lambda: {
        sid: {"material": "PLA", "color_hex": "112233"} for sid in range(1, spool_count + 1)
    })
    printer._cc2_state["canvas_info"] = {"canvas_list": [{
        "connected": 1, "tray_list": [
            {"tray_id": tid, "status": 1, "filament_type": "PLA", "filament_color": "#112233"}
            for tid in range(tray_count)
        ],
    }]}
    printer._queue_canvas_sync()
    await printer._canvas_sync_task
    assert not state.tray_map


@pytest.mark.asyncio
@pytest.mark.parametrize("duplicate_gray", [False, True])
async def test_canvas_applies_palette_mappings_to_loaded_slots_before_printing(printer, monkeypatch, duplicate_gray):
    from config import set as set_config

    palette = "PETG:#C0C0C0=#6C6B70; PLA:#CC00CC=#800080; PLA:#077747=#20B270"
    index = {
        6: {"material": "PETG", "color_hex": "6C6B70", "vendor": "Bambu Lab"},
        11: {"material": "PLA", "color_hex": "800080", "vendor": "Kingroon"},
        3: {"material": "PLA", "color_hex": "20B270", "vendor": "ELEGOO"},
    }
    if duplicate_gray:
        index[16] = dict(index[6])
    monkeypatch.setattr(state, "tray_map", {})
    monkeypatch.setattr("printers.cc2.fetch_spool_index", lambda: index)
    monkeypatch.setattr("printers.cc2.save_tray_map", lambda *_: None)
    monkeypatch.setattr("printers.cc2.spoolman_set_location", lambda *_: None)
    monkeypatch.setattr(printer, "_update_filament_density", lambda: None)
    printer._cc2_state["canvas_info"] = {"active_tray_id": -1, "canvas_list": [{
        "connected": 1, "tray_list": [
            {"tray_id": slot, "status": 1, "brand": "ELEGOO", "filament_type": material, "filament_color": color}
            for slot, material, color in [(3, "PETG", "#C0C0C0"), (0, "PLA", "#CC00CC"), (2, "PLA", "#077747")]
        ],
    }]}
    printer._queue_canvas_sync()
    await printer._canvas_sync_task
    assert not state.tray_map

    set_config("spoolman.cc2_canvas_palette", palette)
    printer._queue_canvas_sync()
    await printer._canvas_sync_task

    expected = {"0": 11, "2": 3}
    if not duplicate_gray:
        expected["3"] = 6
    assert state.tray_map["pid1"] == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("other_spool", [False, True])
async def test_canvas_retries_an_unlinked_tray_when_it_becomes_active(printer, monkeypatch, other_spool):
    index = {3: {"material": "PLA", "color_hex": "20B270"}} if other_spool else {}
    existing = {"1": 3} if other_spool else {}
    monkeypatch.setattr(state, "tray_map", {})
    monkeypatch.setattr("printers.cc2.fetch_spool_index", lambda: index)
    monkeypatch.setattr("printers.cc2.save_tray_map", lambda *_: None)
    monkeypatch.setattr("printers.cc2.spoolman_set_location", lambda *_: None)
    monkeypatch.setattr(printer, "_update_filament_density", lambda: None)
    canvas = {"active_tray_id": -1, "canvas_list": [{"connected": 1, "tray_list": [{
        "tray_id": 0, "status": 1, "filament_type": "PETG", "filament_color": "#6C6B70",
    }]}]}
    if other_spool:
        canvas["canvas_list"][0]["tray_list"].append({
            "tray_id": 1, "status": 1, "filament_type": "PLA", "filament_color": "#20B270",
        })
    printer._cc2_state["canvas_info"] = canvas

    printer._queue_canvas_sync()
    await printer._canvas_sync_task
    assert state.tray_map.get("pid1", {}) == existing

    index[6] = {"material": "PETG", "color_hex": "6C6B70"}
    canvas["active_tray_id"] = 0
    canvas["canvas_list"][0]["tray_list"][0]["status"] = 2
    printer._queue_canvas_sync()
    await printer._canvas_sync_task

    assert state.tray_map["pid1"] == {"0": 6, **existing}


@pytest.mark.asyncio
@pytest.mark.parametrize("colors, matching_spools, expected", [(1, 1, 6), (2, 1, None), (1, 2, None)])
async def test_canvas_active_tray_uses_current_job_profile_to_break_a_tie(
    printer, monkeypatch, colors, matching_spools, expected,
):
    filename = "ECC2@VENDOR=Bambu Lab@PROFILE=Bambu PETG Basic Gray@MATERIAL=PETG@COLOR=#6C6B70.gcode"
    printer._current_filename = filename
    printer._cc2_state["print_status"] = {"state": "printing"}
    printer._cc2_state["canvas_info"] = {"active_tray_id": 0, "canvas_list": [{
        "connected": 1, "tray_list": [{
            "tray_id": 0, "status": 2, "brand": "Generic", "filament_type": "PETG", "filament_color": "#6C6B70",
        }],
    }]}
    printer.status["canvas_info"] = printer._cc2_state["canvas_info"]
    index = {sid: {"material": "PETG", "color_hex": "6C6B70", "vendor": "Bambu Lab", "filament_name": name}
             for sid, name in [(6, "Gray"), (7, "Other Gray" if matching_spools == 1 else "Gray")]}
    monkeypatch.setattr(state, "tray_map", {})
    monkeypatch.setattr("printers.cc2.fetch_spool_index", lambda: index)
    monkeypatch.setattr("printers.cc2.save_tray_map", lambda *_: None)
    monkeypatch.setattr("printers.cc2.spoolman_set_location", lambda *_: None)
    monkeypatch.setattr(printer, "_update_filament_density", lambda: None)
    printer._acct = PrintAccounting(filename=filename)
    printer._acct.observe(724)

    printer._queue_canvas_sync()
    await printer._canvas_sync_task
    assert not state.tray_map

    metadata = {"filename": filename, "color_map": [{"t": t, "color": "#6C6B70"} for t in range(colors)]}
    printer._current_print_metadata = metadata
    await printer._auto_link_spools_from_metadata(metadata)
    await printer._canvas_sync_task

    assert state.tray_map.get("pid1", {}).get("0") == expected
    assert printer._acct.finish() == {expected: 724}


@pytest.mark.asyncio
async def test_metadata_assigns_single_spool_without_creating_a_canvas_slot(
    printer, monkeypatch,
):
    """Single-material metadata assigns the printer, never a fake Slot 1."""
    printer._current_filename = "single-material.gcode"
    printer._cc2_state["print_status"] = {"state": "printing"}
    old_links = {"pid1": {"0": 8, "1": 8}}
    monkeypatch.setattr(state, "tray_map", old_links)
    monkeypatch.setattr(state, "tray_spools", {"pid1": [{"spool_id": 8}]})
    assigned = []
    messages = []
    printer._acct = PrintAccounting(filename=printer._current_filename)
    printer._acct.observe(10)

    def find_spool(*args, **kwargs):
        return {"id": 42, "filament": {"density": 1.24}}

    monkeypatch.setattr(
        "printers.cc2.spoolman_find_or_create_by_material_color",
        find_spool,
    )
    def assign_spool(printer_id, spool_id):
        assigned.append((printer_id, spool_id))
        return True

    monkeypatch.setattr("printers.cc2.spoolman_assign", assign_spool)
    async def record_message(message):
        messages.append(message)

    monkeypatch.setattr(state, "broadcast_to_browsers", record_message)

    await printer._auto_link_spools_from_metadata({
        "filename": "single-material.gcode",
        "color_map": [{"t": 0, "name": "PLA", "color": "FFFFFF"}],
    })

    assert state.tray_map == {"pid1": {"0": 8, "1": 8}}
    assert assigned == [("pid1", 42)]
    assert printer._acct.finish() == {42: 10}
    assert messages[0] == {"type": "spool_assignment_changed", "printer_id": "pid1"}
    assert messages[1]["printer"]["status"]["canvas_present"] is False
    assert messages[1]["printer"]["tray_spools"] == []

    printer._prev_state_str = "printing"
    printer._apply_cc2_status()
    assert printer.status["canvas_present"] is False


# ── Device attributes (method 1001) ──────────────────────────────────────────

@pytest.mark.asyncio
async def test_device_attributes_captured_from_api_response(printer):
    msg = _FakeMessage(
        "elegoo/SN123/cli1/api_response",
        {"method": 1001, "result": {
            "machine_model": "Centauri Carbon 2",
            "software_version": {"mcu_version": "00.00.00.00", "ota_version": "02.01.00.00", "soc_version": ""},
            "sn": "F013B3B8WZZ9K11",
            "hostname": "CC_2",
        }},
    )
    await printer._handle_mqtt_message(msg)
    assert printer.attrs == {
        "Model":           "Centauri Carbon 2",
        "FirmwareVersion": "02.01.00.00",
        "MainboardID":     "F013B3B8WZZ9K11",
        "Hostname":        "CC_2",
    }


def test_attrs_untouched_without_device_attribute_fields(printer):
    printer._cc2_state["machine_status"] = {"sub_status": 0}
    printer._apply_cc2_status()
    assert printer.attrs == {}


# ── T2: exception_status, command-result codes, machine_status.status ────────
# Fixtures follow the shapes Elegoo's elegoo-link SDK reads (see
# spooler-cc2-research.md); they are NOT captured from the user's printer.

def test_reason_hint_reads_exception_status_list(printer):
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 2502, "exception_status": [1260]}
    printer._cc2_state["exception"] = {"exception_code": {"1260": {"time": 1760000000}}}
    hint = printer._protocol_reason_hint()
    assert hint["code"] == 1260
    assert hint["category"] == "filament_runout"
    assert hint["raw"]["exception_status"] == [1260]
    assert hint["raw"]["exception_times"] == {"1260": 1760000000}


def test_reason_hint_prefers_known_code_and_keeps_action(printer):
    printer._cc2_state["machine_status"] = {"exception_status": [9999999, 1241]}
    hint = printer._protocol_reason_hint()
    assert hint["code"] == 1241
    assert "PTFE" in hint["action"]


def test_reason_hint_unknown_exception_code_stays_raw(printer):
    printer._cc2_state["machine_status"] = {"exception_status": [4242]}
    hint = printer._protocol_reason_hint()
    assert hint["code"] == 4242 and hint["category"] == "unknown" and hint["message"] == ""


def test_stale_exception_dict_without_active_code_gives_no_hint(printer):
    # exception_code dict deep-merges and keeps old keys; only exception_status is current
    printer._cc2_state["machine_status"] = {"exception_status": []}
    printer._cc2_state["exception"] = {"exception_code": {"1260": {"time": 1}}}
    assert printer._protocol_reason_hint() is None


def test_command_result_error_code_is_not_a_printer_fault(printer):
    printer._cc2_state["error_code"] = 1009  # "printer busy", a reply to a command
    assert printer._protocol_reason_hint() is None


@pytest.mark.asyncio
async def test_exception_block_is_stored_from_status_push(printer):
    msg = _FakeMessage(
        "elegoo/SN123/api_status",
        {"result": {"exception": {"exception_code": {"803": {"time": 5}}}}},
    )
    await printer._handle_mqtt_message(msg)
    assert printer._cc2_state["exception"]["exception_code"]["803"]["time"] == 5


@pytest.mark.parametrize("ms_status,expected", [
    (14, 14),  # emergency stop -> error
    (15, 12),  # power-loss recovery -> recovering
    (3, 10), (4, 10),  # filament load/unload -> preparing
    (5, 20),   # auto-leveling outside a print
    (10, 10),  # homing
    (1, 0),    # idle stays idle
])
def test_machine_status_maps_to_display_codes(printer, ms_status, expected):
    printer._cc2_state["machine_status"] = {"status": ms_status, "sub_status": 0}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == expected


def test_machine_status_does_not_override_active_print(printer):
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 2075}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 10, "remaining_time_sec": 100}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == 3


def test_total_layer_falls_back_to_the_sliced_layer_count(printer):
    # The periodic 6000 partial pushes carry current_layer but not total_layer
    # (only the full 1002 frame does — CC2_INTEGRATION.md §4b), so HA showed a
    # flat 0. The sliced layer count from the file metadata (method 1046)
    # fills the gap; verified live: 357 layers at 56 % ≈ the 666-layer file.
    printer._expected_total_layer = 666
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 10,
                                          "remaining_time_sec": 100, "current_layer": 357}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["CurrentLayer"] == 357
    assert printer.status["PrintInfo"]["TotalLayer"] == 666
    assert printer.to_dict()["total_layer"] == 666


@pytest.mark.parametrize("ms,sub,expected_phase", [
    (2, 1405, "Heating bed"),
    (2, 1045, "Heating nozzle"),
    (2, 2801, "Homing"),
    (2, 2901, "Leveling"),
    (5, 2901, "Leveling"),
    (3, 1133, "Loading filament"),
    (4, 1144, "Unloading filament"),
    (10, 2801, "Homing"),
    (8, 0, "Self-check"),
    (14, 0, "Emergency stop"),
    (15, 0, "Recovering after power loss"),
    (1, 0, ""),
])
def test_phase_label_for_busy_states(printer, ms, sub, expected_phase):
    printer._cc2_state["machine_status"] = {"status": ms, "sub_status": sub}
    printer._apply_cc2_status()
    assert printer.phase == expected_phase


def test_phase_empty_while_printing_and_in_to_dict(printer):
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 2075}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 10, "remaining_time_sec": 100}
    printer._apply_cc2_status()
    assert printer.phase == ""
    assert printer.to_dict()["phase"] == ""


# ── heating before a print: state says "printing" but nothing is extruding yet ─

@pytest.mark.parametrize("sub,expected_code,expected_phase", [
    (1045, 15, "Heating nozzle"),   # the real capture: state=printing, duration 0, sub 1045
    (1405, 15, "Heating bed"),
    (2801, 1, "Homing"),
    (2901, 20, "Leveling"),
])
def test_pre_print_phases_win_over_printing_state_while_duration_is_zero(printer, sub, expected_code, expected_phase):
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": sub}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 0, "remaining_time_sec": 2989}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == expected_code
    assert printer.phase == expected_phase
    assert printer.to_dict()["state"] == "preparing"


def test_actual_printing_stays_printing_once_extruding(printer):
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 2075}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 120, "remaining_time_sec": 2800}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == 3 and printer.to_dict()["state"] == "printing"


def test_midprint_reheat_keeps_printing_state_but_shows_phase(printer):
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 1045}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 900, "remaining_time_sec": 2000}
    printer._apply_cc2_status()
    assert printer.to_dict()["state"] == "printing" and printer.phase == "Heating nozzle"


def test_unknown_sub_status_before_extrusion_is_preparing_not_printing(printer, capsys):
    # sub_status 1066 was observed with print_duration 0 during bed leveling.
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 1066}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 0, "remaining_time_sec": 2989}
    printer._apply_cc2_status()
    assert printer.to_dict()["state"] == "preparing"
    printer._apply_cc2_status()   # logged only once
    assert capsys.readouterr().out.count("1066") == 1


def test_known_extruding_sub_status_with_zero_duration_still_printing(printer):
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 2075}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 0, "remaining_time_sec": 100}
    printer._apply_cc2_status()
    assert printer.to_dict()["state"] == "printing"


# ── registration: only our own counts, and a silent printer gets re-registered ──

def _reg(client_id, error="ok"):
    return _FakeMessage("elegoo/SN123/req1/register_response", {"client_id": client_id, "error": error})


def _run(coro):
    import asyncio
    return asyncio.new_event_loop().run_until_complete(coro)


def test_another_clients_registration_does_not_count_as_ours(printer):
    printer._mqtt_registered = False
    _run(printer._handle_mqtt_message(_reg("1_PC_4242")))
    assert printer._mqtt_registered is False


def test_our_own_registration_counts(printer, monkeypatch):
    printer._mqtt_registered = False
    sent = []

    async def fake_send(cmd, data=None):
        sent.append(cmd)
        return True
    monkeypatch.setattr(printer, "send_cmd", fake_send)
    _run(printer._handle_mqtt_message(_reg("cli1")))
    assert printer._mqtt_registered is True and 1002 in sent


def test_answer_resets_the_unanswered_counter(printer):
    printer._unanswered = 5
    _run(printer._handle_mqtt_message(_FakeMessage("elegoo/SN123/cli1/api_response", {"method": 1029, "result": {"error_code": 0}})))
    assert printer._unanswered == 0


def test_reregister_publishes_a_new_request(printer):
    published = []
    topics = []

    class _Client:
        async def subscribe(self, topic):
            topics.append(("subscribe", topic))

        async def unsubscribe(self, topic):
            topics.append(("unsubscribe", topic))

        async def publish(self, topic, payload):
            published.append((topic, json.loads(payload)))
    printer._mqtt_client = _Client()
    old = printer._mqtt_request_id
    _run(printer._reregister())
    topic, body = published[0]
    assert topic == "elegoo/SN123/api_register"
    assert body["client_id"] == "cli1" and body["request_id"] != old
    assert printer._mqtt_registered is False and printer._unanswered == 0
    assert topics == [
        ("subscribe", f"elegoo/SN123/{body['request_id']}/register_response"),
        ("unsubscribe", f"elegoo/SN123/{old}/register_response"),
    ]
    _run(printer._handle_mqtt_message(_reg("cli1")))
    assert not printer._mqtt_registered  # the old request can no longer register this session


def test_cc1_status_20_is_leveling_not_heating():
    """Seen on a real CC1: PrintInfo.Status 20 while leveling, temperatures already at target."""
    from printers.cc1 import CC1Connection
    p = CC1Connection("pid1", "10.0.0.6", "Test CC1", mainboard_id="MB")
    p.status = {"CurrentStatus": [1], "PrintInfo": {"Status": 20}}
    p._update_phase()
    assert p.phase == "Leveling"


def test_zero_duration_at_the_end_of_a_print_does_not_hide_the_end(printer):
    """Regression: the TPU print on a real CC2 never reached history because, as it wrapped up,
    state stayed 'printing' with duration 0, which showed as 'preparing' and so the end wasn't seen."""
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 2075}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 800, "remaining_time_sec": 10}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == 3
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 2999}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 0, "remaining_time_sec": 0}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == 3          # still the same print, not "preparing"
    printer._cc2_state["print_status"] = {"state": "", "print_duration": 0, "remaining_time_sec": 0}
    printer._cc2_state["machine_status"] = {"status": 1, "sub_status": 0}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == 0
    # and the next print's heating is "preparing" again
    printer._cc2_state["machine_status"] = {"status": 2, "sub_status": 1045}
    printer._cc2_state["print_status"] = {"state": "printing", "print_duration": 0, "remaining_time_sec": 900}
    printer._apply_cc2_status()
    assert printer.status["PrintInfo"]["Status"] == 15

def test_phase_is_blank_when_the_printer_is_offline(printer):
    printer._cc2_state["machine_status"] = {"status": 5, "sub_status": 2901}
    printer._apply_cc2_status()
    assert printer.to_dict()["phase"] == "Leveling"
    printer.connected = False
    assert printer.to_dict()["phase"] == "" and printer.to_dict()["state"] == "offline"


def _progress_state(printer, ms_progress, state="printing", sub_status=0):
    printer._cc2_state["print_status"] = {
        "state": state, "print_duration": 126, "remaining_time_sec": 300,
    }
    ms = {"sub_status": sub_status}
    if ms_progress is not None:
        ms["progress"] = ms_progress
    printer._cc2_state["machine_status"] = ms
    printer._apply_cc2_status()
    return printer.status["PrintInfo"]["CurrentTicks"]


def test_progress_uses_printer_reported_percentage(printer):
    # Live capture 2026-10-19: printer said 42 %, time-based estimate gave 30 %.
    assert _progress_state(printer, 42) == 42


def test_progress_falls_back_to_time_estimate_without_reported_value(printer):
    assert _progress_state(printer, None) == 30


@pytest.mark.parametrize("bad", [-1, 101, "42", True])
def test_progress_ignores_invalid_reported_value(printer, bad):
    assert _progress_state(printer, bad) == 30


def test_progress_ignores_reported_value_when_not_printing(printer):
    # Outside printing/paused the reported value is not used (stale after a finished print).
    assert _progress_state(printer, 42, state="") != 42


# ── Standalone fault (a failed bed levelling/calibration run, not a print) ──

@pytest.fixture
def quiet_emit(monkeypatch):
    """Record the Notifications the notify channel builds from the bus
    events (the migration's new path — formerly a patched _emit)."""
    import notify
    push.save_notif_settings({"error": {"enabled": True}})
    features.set_enabled("notifications", True)
    emitted = []
    monkeypatch.setattr(notify, "notify", lambda n: emitted.append(n) or True)
    return emitted


def test_standalone_fault_noticed_while_idle(printer, quiet_emit):
    printer._cc2_state["machine_status"] = {"exception_status": [704]}
    printer._check_standalone_fault("idle")
    assert printer.standalone_fault["code"] == "704"
    assert printer.standalone_fault["message"] == "Leveling failed. Please try again."
    from printers.error_codes import lookup
    [(n)] = quiet_emit
    assert n.event == "printer_fault" and n.title == "Test CC2 — Printer fault"
    assert n.body == ("Leveling failed. Please try again. (code 704) " + lookup(704)["action"])
    assert n.extra["reason"]["category"] == "leveling" and n.extra["reason"]["code"] == "704"


def test_standalone_fault_does_not_renotify_the_same_code(printer, quiet_emit):
    printer._cc2_state["machine_status"] = {"exception_status": [704]}
    printer._check_standalone_fault("idle")
    printer._check_standalone_fault("idle")
    assert len(quiet_emit) == 1


def test_standalone_fault_clears_once_resolved(printer, quiet_emit):
    printer._cc2_state["machine_status"] = {"exception_status": [704]}
    printer._check_standalone_fault("idle")
    printer._cc2_state["machine_status"] = {"exception_status": []}
    printer._check_standalone_fault("idle")
    assert printer.standalone_fault is None


def test_standalone_fault_ignored_during_print_flow_states(printer, quiet_emit):
    # Already covered by the normal print-flow reason (_update_state_reason);
    # this channel must stay out of the way.
    printer._cc2_state["machine_status"] = {"exception_status": [704]}
    for display_state in ("printing", "pausing", "paused", "stopping", "cancelled", "error"):
        printer._check_standalone_fault(display_state)
    assert printer.standalone_fault is None
    assert quiet_emit == []


def test_delete_sends_the_names_as_a_file_path_list(printer, monkeypatch):
    sent = []

    async def fake_send(cmd, data=None):
        sent.append((cmd, data))
        return True
    monkeypatch.setattr(printer, "send_cmd", fake_send)
    assert _run(printer.delete_files(["a.gcode", "b c.gcode"])) is True
    assert sent == [(1047, {"storage_media": "local", "file_path": ["a.gcode", "b c.gcode"]})]


def test_delete_of_one_file_also_sends_the_old_filename_field(printer, monkeypatch):
    sent = []

    async def fake_send(cmd, data=None):
        sent.append((cmd, data))
        return True
    monkeypatch.setattr(printer, "send_cmd", fake_send)
    assert _run(printer.delete_files(["a.gcode"])) is True
    assert sent == [(1047, {"storage_media": "local", "file_path": ["a.gcode"], "filename": "a.gcode"})]


def test_delete_with_no_usable_name_sends_nothing(printer, monkeypatch):
    sent = []

    async def fake_send(cmd, data=None):
        sent.append(cmd)
        return True
    monkeypatch.setattr(printer, "send_cmd", fake_send)
    assert _run(printer.delete_files(["", None, 5])) is False
    assert sent == []


def _start_with(printer, monkeypatch, slot_map):
    sent = []

    async def fake_send(cmd, data=None):
        sent.append((cmd, data))
        return True
    monkeypatch.setattr(printer, "send_cmd", fake_send)
    printer._cc2_state["canvas_info"] = {"canvas_list": [
        {"canvas_id": 0, "connected": 1, "tray_list": [{"tray_id": 0}, {"tray_id": 1}, {"tray_id": 2}, {"tray_id": 3}]}]}
    _run(printer.start_print_file("a.gcode", print_opts={"slot_map": slot_map}))
    return sent[0][1]["config"]


def test_start_print_sends_a_valid_slot_map(printer, monkeypatch):
    cfg = _start_with(printer, monkeypatch, [{"t": 0, "canvas_id": 0, "tray_id": 2}, {"t": 1, "canvas_id": 0, "tray_id": 0}])
    assert cfg["slot_map"] == [{"t": 0, "canvas_id": 0, "tray_id": 2}, {"t": 1, "canvas_id": 0, "tray_id": 0}]


@pytest.mark.parametrize("bad", [
    [{"t": 0, "canvas_id": 0, "tray_id": 9}],                      # tray does not exist
    [{"t": 0, "canvas_id": 0, "tray_id": "1"}],                    # wrong type
    [{"t": 0, "canvas_id": 0, "tray_id": 1}, {"t": 0, "canvas_id": 0, "tray_id": 2}],  # duplicate tool
    [{"t": -1, "canvas_id": 0, "tray_id": 1}],
    "nonsense", [], [1, 2], [{"t": True, "canvas_id": 0, "tray_id": 1}],
])
def test_start_print_drops_a_doubtful_slot_map(printer, monkeypatch, bad):
    assert "slot_map" not in _start_with(printer, monkeypatch, bad)


@pytest.mark.parametrize("leveling", [True, False])
def test_start_print_leveling_sets_both_firmware_flags(printer, monkeypatch, leveling):
    # Sliced files carry their own BED_MESH_CALIBRATE, which the firmware only
    # runs when printer_check is set; bedlevel_force alone is ignored for them.
    sent = []

    async def fake_send(cmd, data=None):
        sent.append((cmd, data))
        return True
    monkeypatch.setattr(printer, "send_cmd", fake_send)
    _run(printer.start_print_file("a.gcode", print_opts={"leveling": leveling}))
    cfg = sent[0][1]["config"]
    assert cfg["bedlevel_force"] is leveling
    assert cfg["printer_check"] is leveling


def test_fan_speeds_are_reported_as_percent():
    from printers.cc2 import _fan_percents
    assert _fan_percents({"fan": {"speed": 255}, "aux_fan": {"speed": 0.5}, "box_fan": {"speed": 0}}) == \
        {"part": 100, "aux": 50, "chamber": 0}
    assert _fan_percents({"fan": {"speed": 128}, "box_fan": {}}) == {"part": 50}


def test_filament_estimate_never_goes_back_when_time_left_is_raised(printer):
    # #62: CC2 sends no filament figure; Spooler estimates it from the share of
    # time done. When the printer raised its time-left estimate the figure fell
    # (71503 -> 59153 mm) and was read as a counter reset, nearly doubling the
    # deduction.
    printer._expected_filament_g = 100.0
    printer._prev_state_str = "printing"
    printer._cc2_state["machine_status"] = {"sub_status": 0}

    def at(duration, remaining):
        printer._cc2_state["print_status"] = {"state": "printing", "print_duration": duration,
                                              "remaining_time_sec": remaining}
        printer._apply_cc2_status()
        return printer.status["PrintInfo"]["TotalExtrusion"]

    before = at(6000, 4000)                         # 60 % of the time
    assert at(6060, 6000) == before                 # time left raised: 50 %, the figure holds
    assert at(9000, 3000) > before                  # 75 %: it climbs again


def _merge_frame(printer, ps=None, ms=None):
    """Emulate one MQTT frame the way _handle_message does: deep-merge the
    frame's dicts into the accumulated state, then apply. Tests must not
    replace the dicts — a partial frame leaves the other keys in place."""
    if ps is not None:
        printer._cc2_state.setdefault("print_status", {}).update(ps)
    if ms is not None:
        printer._cc2_state.setdefault("machine_status", {}).update(ms)
    printer._apply_cc2_status()
    return printer.status["PrintInfo"]["Status"]


def test_terminal_state_wins_over_a_transient_sub_status(printer):
    # If a transient sub_status (2501 pausing / 2503 stopping) lingers in the
    # accumulated state when the completion frame arrives, it must not mask
    # the terminal state: a completed print would otherwise show as pausing.
    assert _merge_frame(printer, ps={"state": "printing", "print_duration": 1700,
                                     "remaining_time_sec": 180},
                        ms={"status": 2, "sub_status": 2075}) == 3
    printer._cc2_state["machine_status"]["sub_status"] = 2501   # a pausing transient lingers
    assert _merge_frame(printer, ps={"state": "complete", "print_duration": 1784,
                                     "remaining_time_sec": 0,
                                     "total_duration": 1859},
                        ms={"status": 1}) == 9
    assert printer.status["PrintInfo"]["PrintTime"] == 1784     # duration kept


def test_end_burst_completes_then_the_idle_reset_is_plain_idle(printer):
    # The captured burst (one second, four partial frames): sub_status 2077
    # (task saved as completed, per the firmware's update_base_status) →
    # a reset frame (durations zeroed, state key absent) → top-level idle →
    # state "complete" → then "" idle frames (the printer's own idle value;
    # a stopped print reaches it the same way).
    assert _merge_frame(printer, ps={"state": "printing", "print_duration": 1700,
                                     "remaining_time_sec": 180},
                        ms={"status": 2, "sub_status": 2075}) == 3
    assert _merge_frame(printer, ms={"sub_status": 2077}) == 3          # state still "printing"
    assert _merge_frame(printer, ps={"print_duration": 0, "remaining_time_sec": 0,
                                     "current_layer": 0}) == 3         # the printer's own reset
    assert _merge_frame(printer, ms={"status": 1, "sub_status": 0}) == 3
    assert _merge_frame(printer, ps={"state": "complete", "print_duration": 1784,
                                     "remaining_time_sec": 0,
                                     "current_layer": 10}) == 9        # the completion frame
    assert _merge_frame(printer, ps={"state": "", "print_duration": 1784,
                                     "remaining_time_sec": 0},
                        ms={"status": 1, "sub_status": 0}) == 0        # idle; 9→0 is a no-op


def test_empty_state_before_any_extrusion_is_plain_idle(printer):
    # A fresh connect (Spooler restarted, printer idle) also reports state "":
    # without a print having run, that must stay idle — not complete.
    assert _merge_frame(printer, ps={"state": "", "print_duration": 0,
                                     "remaining_time_sec": 0},
                        ms={"status": 1, "sub_status": 0}) == 0
# ── Pre-heat-aborted start must not debit the previous print's filament ──────

@pytest.mark.asyncio
async def test_preheat_aborted_start_does_not_debit_the_previous_print(printer, monkeypatch):
    """Regression: a start whose pre-heat phase is cancelled before extrusion
    classifies as a print start (machine_status 2 with a preheating sub_status
    while print_status.state stays "" gives status code 15, which is active).
    The fresh accounting then picks up the CC2 adapter's _last_active_filament_mm
    — the PREVIOUS print's leftover figure, whose reset only fires on a
    state:"printing" transition the pre-heat window never reaches — and the
    cancelled end debits that stale figure to the print's spool."""
    import persistence
    import printers.base as base_mod
    monkeypatch.setattr(base_mod, "get_spool_density", lambda printer_id: 1.24)

    def frame(ps, ms):
        printer._cc2_state["print_status"] = ps
        printer._cc2_state["machine_status"] = ms
        printer._apply_cc2_status()

    # Print A: a real print, method-1046 metadata arrives so the time-share
    # estimate is live, and it accumulates a figure.
    printer._current_filename = "a.gcode"
    frame({"state": "printing", "print_duration": 600, "remaining_time_sec": 400},
          {"status": 2, "sub_status": 0})
    await printer._check_print_transition()          # start: fresh accounting
    printer._expected_filament_g = 100.0             # metadata arrives mid-print
    frame({"state": "printing", "print_duration": 900, "remaining_time_sec": 100},
          {"status": 2, "sub_status": 0})
    await printer._check_print_transition()          # 90 %: the snapshot fills
    assert printer._last_active_filament_mm > 0

    # Print A is cancelled before finishing.
    frame({"state": "", "print_duration": 0, "remaining_time_sec": 0},
          {"status": 1, "sub_status": 0})
    await printer._check_print_transition()
    history = persistence.load_history()
    assert len(history) == 1                         # only print A so far

    # Print B: pre-heat only. print_status.state stays "" the whole time —
    # no state:"printing" transition, so no counter reset happens — and the
    # pre-heat is cancelled before anything is extruded.
    printer._current_filename = "b.gcode"
    frame({"state": "", "print_duration": 0, "remaining_time_sec": 900},
          {"status": 2, "sub_status": 1045})         # heating nozzle
    await printer._check_print_transition()          # classified as a print start
    frame({"state": "", "print_duration": 0, "remaining_time_sec": 890},
          {"status": 2, "sub_status": 1045})
    await printer._check_print_transition()          # accounting sees the stale figure
    frame({"state": "", "print_duration": 0, "remaining_time_sec": 0},
          {"status": 1, "sub_status": 0})            # pre-heat cancelled
    await printer._check_print_transition()

    phantom = [e for e in persistence.load_history() if e["filename"] == "b.gcode"]
    assert len(phantom) == 1, "the cancelled pre-heat must not write a second history entry twice or not at all"
    assert phantom[0]["filament_mm"] == 0.0, \
        f"nothing was extruded, but the entry debits {phantom[0]['filament_mm']} mm — the previous print's figure"
    assert phantom[0]["end_state"] == "cancelled"


async def test_cc2_outage_lines_log_once_while_the_printer_is_off(monkeypatch, capsys):
    """Two failed connect() calls must log the outage lines once, not per
    attempt — the socket layer is stubbed (a refused loopback is not
    guaranteed on this host), the connect path's logging is real."""
    import printers.cc2 as cc2_mod

    class _Refusing:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            raise ConnectionRefusedError("Connection refused (stub broker)")

        async def __aexit__(self, *exc):
            return False

    monkeypatch.setattr(cc2_mod.aiomqtt, "Client", _Refusing)
    p = CC2Connection("p1", "127.0.0.1", "Bench")
    p.connected = False
    await p.connect()
    await p.connect()
    out = capsys.readouterr().out
    assert out.count("Connecting via MQTT") == 1, out
    assert out.count("MQTT failed") == 1, out


def test_a_large_time_left_revision_is_logged_with_its_layer(printer, caplog):
    """A printer revising its estimate by minutes looks like a UI bug; log it
    where it happens instead of guessing later."""
    import logging

    caplog.set_level(logging.INFO)
    printer._cc2_state["print_status"] = {"state": "printing", "remaining_time_sec": 60,
                                          "current_layer": 301, "print_duration": 9000}
    printer._apply_cc2_status()
    assert "jumped" not in caplog.text

    printer._cc2_state["print_status"] = {"state": "printing", "remaining_time_sec": 1320,
                                          "current_layer": 306, "print_duration": 9500}
    printer._apply_cc2_status()
    assert "time-left estimate jumped 60 s -> 1320 s" in caplog.text
    assert "at layer 306" in caplog.text


def test_small_time_left_changes_stay_quiet(printer, caplog):
    import logging

    caplog.set_level(logging.INFO)
    for remaining in (900, 870, 800, 760):
        printer._note_remaining_estimate(remaining)
    assert "jumped" not in caplog.text
