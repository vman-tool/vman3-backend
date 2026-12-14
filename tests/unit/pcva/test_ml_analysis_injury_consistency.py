from app.pcva.services.ml_analysis_service import _build_summary, _injury_consistency_notes


def _row(probability=0.8, margin=0.2, entropy=0.2, lower=0.6, upper=0.9, second=None):
    return {
        "pred_probability": probability,
        "pred_margin": margin,
        "pred_entropy": entropy,
        "pred_confidence_lower": lower,
        "pred_confidence_upper": upper,
        "pred_second_prediction": second,
    }


def test_no_notes_when_no_injury_confirmed():
    record = {"id10077": "no", "id10090": "yes"}
    assert _injury_consistency_notes(record) == []


def test_no_notes_for_a_clean_single_mechanism_single_intent_record():
    record = {
        "id10077": "yes",
        "id10093": "yes",   # strangled
        "id10100": "yes",   # inflicted by someone else
    }
    assert _injury_consistency_notes(record) == []


def test_flags_two_mutually_exclusive_mechanisms():
    record = {
        "id10077": "yes",
        "id10082": "yes",   # non-road transport accident
        "id10093": "yes",   # strangled
        "id10098": "no",
        "id10099": "no",
        "id10100": "no",
    }
    notes = _injury_consistency_notes(record)
    assert any("non-road transport accident" in note and "strangulation" in note for note in notes)


def test_flags_no_intent_answered_when_injury_confirmed():
    record = {
        "id10077": "yes",
        "id10093": "yes",
        "id10098": "no",
        "id10099": "no",
        "id10100": "no",
    }
    notes = _injury_consistency_notes(record)
    assert any("none of accidental" in note for note in notes)


def test_flags_more_than_one_intent_answered():
    record = {
        "id10077": "yes",
        "id10093": "yes",
        "id10098": "yes",
        "id10099": "yes",
    }
    notes = _injury_consistency_notes(record)
    assert any("mutually exclusive" in note for note in notes)


def test_build_summary_appends_injury_notes_after_model_points():
    record = {
        "id10077": "yes",
        "id10082": "yes",
        "id10093": "yes",
        "id10098": "no",
        "id10099": "no",
        "id10100": "no",
    }
    summary = _build_summary(_row(), record)

    assert summary["points"][0].startswith("The model assigns")
    assert any("mutually exclusive" in point for point in summary["points"])


def test_build_summary_unaffected_for_a_non_injury_record():
    record = {"id10077": "no"}
    summary = _build_summary(_row(), record)

    assert len(summary["points"]) == 2  # probability line + concentration line, no injury notes
