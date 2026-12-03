"""Unit tests for DataNodesResolver redirect & Turnstile CAPTCHA handling."""
from unittest.mock import AsyncMock, MagicMock, patch
import pytest

from resolvers.datanodes import DataNodesResolver


def test_datanodes_intermediate_redirect_and_captcha_helpers():
    assert DataNodesResolver.is_intermediate_redirect("https://datanodes.to/download") is True
    assert DataNodesResolver.is_intermediate_redirect("https://cdn1.datanodes.to/d/abc/game.part01.rar") is False

    assert DataNodesResolver.has_captcha_gate(
        '<download-countdown :has-captcha="true" captcha-html="<div class=\'cf-turnstile\'></div>"></download-countdown>'
    ) is True
    assert DataNodesResolver.has_captcha_gate("<html><title>Ready</title></html>") is False


@pytest.mark.anyio
async def test_datanodes_follows_302_download_and_fails_fast_on_turnstile():
    fake_get1 = MagicMock(
        status_code=200,
        url="https://datanodes.to/download",
        text='<input type="hidden" name="op" value="download1"><input type="hidden" name="id" value="abc123">',
    )
    fake_post1 = MagicMock(
        status_code=302,
        headers={"location": "https://datanodes.to/download"},
        text="",
    )
    fake_get2 = MagicMock(
        status_code=200,
        url="https://datanodes.to/download",
        text='<input type="hidden" name="op" value="download2"><input type="hidden" name="id" value="abc123">',
    )
    fake_post2 = MagicMock(
        status_code=200,
        headers={},
        text='<download-countdown :has-captcha="true" class="cf-turnstile"></download-countdown>',
    )

    mock_session = MagicMock()
    mock_session.get = AsyncMock(side_effect=[fake_get1, fake_get2])
    mock_session.post = AsyncMock(side_effect=[fake_post1, fake_post2])

    with patch.object(DataNodesResolver, "_get_session", return_value=mock_session):
        with pytest.raises(ValueError, match="CAPTCHA required on DataNodes"):
            await DataNodesResolver.resolve(
                "https://datanodes.to/abc123/Grand_Theft_Auto_VI_--_part01.rar"
            )
