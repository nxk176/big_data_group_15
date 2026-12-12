import importlib.util
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("audit_dirty_data", ROOT / "scripts" / "audit_dirty_data.py")
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


def test_station_types_follow_the_mmsi_prefix():
    assert audit.station_type("367373000") == "ship"
    assert audit.station_type("993661234") == "aid_to_navigation_99x"
    assert audit.station_type("970283911") == "distress_beacon_97x"
    assert audit.station_type("982000000") == "craft_of_a_ship_98x"
    assert audit.station_type("111232500") == "sar_aircraft_111"
    assert audit.station_type("103669999") == "invalid_country_code"


def test_an_isolated_jump_into_a_port_is_counted_once(tmp_path):
    # Vessel A stays near (0, 0); one position jumps 1 degree (about 60 nautical miles) in one
    # minute into port 9001 and back. Vessel B moves slowly and is never flagged.
    rows = []
    for minute, (lon, port) in enumerate([(0.0, None), (0.0, None), (1.0, "9001"), (0.0, None), (0.0, None)]):
        rows.append({"mmsi": "200000001", "event_time": f"2024-01-01T00:0{minute}:00+00:00",
                     "longitude": lon, "latitude": 0.0, "assignment": port})
    for minute in range(5):
        rows.append({"mmsi": "200000002", "event_time": f"2024-01-01T00:0{minute}:00+00:00",
                     "longitude": 0.001 * minute, "latitude": 0.0, "assignment": None})
    pq.write_table(pa.Table.from_pylist(rows), tmp_path / "part-0.parquet")
    result = audit.position_jumps(tmp_path)
    assert result["pairs_over_500_knots"] == 2
    assert result["isolated_spikes"] == 1
    assert result["isolated_spikes_inside_a_port"] == 1
    assert result["spikes_that_enter_a_port_the_neighbours_are_not_in"] == 1
    assert result["_spikes"] == [("200000001", "9001", "2024-01-01T00:02:00+00:00")]
