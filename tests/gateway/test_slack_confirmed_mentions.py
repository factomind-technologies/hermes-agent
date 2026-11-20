from types import SimpleNamespace
from typing import cast

from gateway.session import SessionContext, _slack_platform_notes


def test_shared_slack_allows_confirmed_recipient_mappings():
    notes = "\n".join(_slack_platform_notes(cast(SessionContext, SimpleNamespace(shared_multi_user_session=True))))
    assert "explicitly user-confirmed Slack ID mappings" in notes
    assert "only verified current-author mention target" not in notes
    assert "Do not guess Slack IDs" in notes
    assert "current turn's sender prefix" in notes


def test_nonshared_slack_has_no_shared_author_guidance():
    notes = "\n".join(_slack_platform_notes(cast(SessionContext, SimpleNamespace(shared_multi_user_session=False))))
    assert "current turn's sender prefix" not in notes
