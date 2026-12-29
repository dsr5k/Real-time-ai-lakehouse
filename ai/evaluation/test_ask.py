import pytest
from ai.agents import ask


def test_grounding(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        ask,
        "snapshot",
        lambda: dict(
            updated="test",
            cities=[dict(city="Delhi", demand=4), dict(city="Pune", demand=2)],
        ),
    )
    result = ask.ask("Delhi demand", lambda q, e: e)
    assert result["all_time_city_metrics"] == [dict(city="Delhi", demand=4)]
    assert '"demand": 4' in result["draft"]
    assert "Only" in ask.ask("today demand")["answer"]
    assert ask.ask("quarantine")["references"]
    assert "Insufficient" in ask.ask("xyzzy")["answer"]
