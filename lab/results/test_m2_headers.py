"""Extra learner check for M2 routing headers (not part of the supplied autograder).

    python lab/tools/test_lab.py lab/results/test_m2_headers.py -v
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import template as lab  # noqa: E402
from pipeline_engine import LocalKafkaBroker, SourceDatabase  # noqa: E402

ORDER = {
    "shipment_id": "LX-HDR-01",
    "depot_id": "HN-CG",
    "cod_amount_vnd": 620000,
    "status": "CREATED",
    "updated_at_ms": 1764665100000,
}


@pytest.mark.parametrize(
    "event_id, event_type",
    [("evt-hdr-01", "ShipmentCreated"), ("evt-hdr-02", "CodCollected")],
)
def test_m2_routed_headers_match_the_committed_outbox_row(event_id, event_type):
    db = SourceDatabase()
    lab.write_order_and_outbox_atomic(db, ORDER, event_id=event_id, event_type=event_type)
    record = db.get_all_outbox_events()[0]

    msg = lab.route_outbox_event(LocalKafkaBroker(), record)

    assert msg.headers == {"event_id": event_id, "event_type": event_type}
    assert msg.topic == "logix.outbox.event.Shipment"
    assert msg.key == ORDER["shipment_id"]
    assert msg.value == ORDER
