from __future__ import annotations


def hotspot_for_rack(
    rack_id: str,
    inlet_avg_c: float,
    outlet_minus_inlet_c: float,
    rack_average_outlet_minus_inlet_c: float,
    inlet_threshold_c: float = 27.0,
    delta_threshold_c: float = 5.0,
) -> dict:
    inlet_hotspot = inlet_avg_c > inlet_threshold_c
    outlet_delta_hotspot = (
        outlet_minus_inlet_c
        - rack_average_outlet_minus_inlet_c
        > delta_threshold_c
    )
    return {
        "rack_id": rack_id,
        "inlet_avg_c": inlet_avg_c,
        "outlet_minus_inlet_c": outlet_minus_inlet_c,
        "hotspot": inlet_hotspot or outlet_delta_hotspot,
        "reasons": [
            reason
            for reason, active in (
                ("inlet_avg_above_27c", inlet_hotspot),
                ("outlet_inlet_delta_above_rack_average_by_5c", outlet_delta_hotspot),
            )
            if active
        ],
    }


def calculate_pue(
    it_power_kw: float, cooling_power_kw: float
) -> float | None:
    if it_power_kw <= 0:
        return None
    return round((it_power_kw + cooling_power_kw) / it_power_kw, 6)


def heartbeat_alert(last_seen_seconds: float) -> bool:
    return last_seen_seconds > 120.0
