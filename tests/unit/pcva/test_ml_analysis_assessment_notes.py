from app.pcva.services.ml_analysis_service import _fetch_location_context, _malaria_pattern_notes
from tests.support.fakes import FakeDB


def test_no_malaria_note_without_fever():
    record = {"id10147": "no", "id10151": "nightly", "id10152": "yes", "id10265": "yes"}
    assert _malaria_pattern_notes(record) == []


def test_no_malaria_note_for_fever_alone():
    record = {"id10147": "yes", "id10151": "continuous", "id10152": "no", "id10265": "no"}
    assert _malaria_pattern_notes(record) == []


def test_no_malaria_note_for_fever_plus_only_one_signal():
    record = {"id10147": "yes", "id10151": "nightly", "id10152": "no", "id10265": "no"}
    assert _malaria_pattern_notes(record) == []


def test_malaria_note_for_fever_plus_two_signals():
    record = {"id10147": "yes", "id10151": "nightly", "id10152": "yes", "id10265": "no"}
    notes = _malaria_pattern_notes(record)
    assert len(notes) == 1
    assert "nightly fever pattern" in notes[0]
    assert "night sweats" in notes[0]
    assert "jaundice" not in notes[0]


def test_malaria_note_for_fever_plus_all_three_signals():
    record = {"id10147": "yes", "id10151": "nightly", "id10152": "yes", "id10265": "yes"}
    notes = _malaria_pattern_notes(record)
    assert len(notes) == 1
    assert "nightly fever pattern" in notes[0]
    assert "night sweats" in notes[0]
    assert "jaundice" in notes[0]


def test_location_context_empty_without_system_config():
    db = FakeDB()
    assert _fetch_location_context(db, {"region": "oromia"}) == []


def test_location_context_reads_field_mapping_and_admin_labels():
    db = FakeDB()
    db.collection("system_configs").insert({
        "_key": "vman_config",
        "field_mapping": {"location_level1": "region", "location_level2": "zone"},
        "system_configs": {"admin_level1": "Region", "admin_level2": "Zone"},
    })
    record = {"region": "Oromia", "zone": "Jimma", "woreda": "Mana"}

    context = _fetch_location_context(db, record)

    assert context == [
        {"label": "Region", "value": "Oromia"},
        {"label": "Zone", "value": "Jimma"},
    ]


def test_location_context_skips_blank_or_unmapped_levels():
    db = FakeDB()
    db.collection("system_configs").insert({
        "_key": "vman_config",
        "field_mapping": {"location_level1": "region", "location_level2": "", "location_level3": "woreda"},
        "system_configs": {"admin_level1": "Region", "admin_level3": "Woreda"},
    })
    record = {"region": "Oromia", "woreda": ""}

    assert _fetch_location_context(db, record) == [{"label": "Region", "value": "Oromia"}]
