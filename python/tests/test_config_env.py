import os

from l2brain.config import Settings, _clean_env


def test_clean_env_strips_quotes(monkeypatch):
    monkeypatch.setenv("L2BRAIN_HOST", '"127.0.0.1"')
    monkeypatch.setenv("L2BRAIN_PORT", "7878")
    s = Settings.load()
    assert s.host == "127.0.0.1"
    assert s.port == 7878


def test_clean_env_helper():
    assert _clean_env('  "localhost"  ', "x") == "localhost"