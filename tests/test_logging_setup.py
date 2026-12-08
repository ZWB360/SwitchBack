"""The shared logging setup keeps summaries and quiets per-request library lines."""

from __future__ import annotations

import logging

import pytest

from ridequeues import cli, service
from ridequeues.logging_setup import FORMAT, configure_logging


def test_default_setup_keeps_info_and_quiets_httpx(monkeypatch):
    calls = []
    monkeypatch.setattr(logging, "basicConfig", lambda **kwargs: calls.append(kwargs))
    quiet = logging.getLogger("httpx")
    previous = quiet.level
    try:
        configure_logging()
        assert calls == [{"level": logging.INFO, "format": FORMAT}]
        assert not quiet.isEnabledFor(logging.INFO)
        assert quiet.isEnabledFor(logging.WARNING)
    finally:
        quiet.setLevel(previous)


class Configured(Exception):
    pass


def test_cli_and_service_use_the_shared_setup(monkeypatch):
    def stop(*args, **kwargs):
        raise Configured

    monkeypatch.setattr(cli, "configure_logging", stop)
    monkeypatch.setattr(service, "configure_logging", stop)
    with pytest.raises(Configured):
        cli.main(["status"])
    with pytest.raises(Configured):
        service.main()
