from src.spark_rules import hotspot_for_rack, calculate_pue, heartbeat_alert


def test_hotspot_detected_from_5_minute_inlet_average():
    assert hotspot_for_rack(
        rack_id="RACK-02",
        inlet_avg_c=27.1,
        outlet_minus_inlet_c=8.0,
        rack_average_outlet_minus_inlet_c=2.0,
    )["hotspot"] is True


def test_hotspot_detected_from_outlet_minus_inlet_delta():
    assert hotspot_for_rack(
        rack_id="RACK-02",
        inlet_avg_c=24.0,
        outlet_minus_inlet_c=8.0,
        rack_average_outlet_minus_inlet_c=2.0,
    )["hotspot"] is True


def test_hotspot_uses_master_thresholds_when_provided():
    assert hotspot_for_rack(
        rack_id="RACK-02",
        inlet_avg_c=28.0,
        outlet_minus_inlet_c=3.0,
        rack_average_outlet_minus_inlet_c=2.0,
        inlet_threshold_c=29.0,
        delta_threshold_c=5.0,
    )["hotspot"] is False


def test_pue_uses_it_plus_cooling_over_it():
    assert calculate_pue(it_power_kw=100.0, cooling_power_kw=50.0) == 1.5


def test_pue_is_unavailable_when_it_power_is_not_positive():
    assert calculate_pue(it_power_kw=0.0, cooling_power_kw=50.0) is None


def test_heartbeat_alert_after_more_than_two_minutes():
    assert heartbeat_alert(last_seen_seconds=121) is True
    assert heartbeat_alert(last_seen_seconds=120) is False
