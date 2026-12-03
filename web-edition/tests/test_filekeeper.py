"""Unit tests for FileKeeperResolver."""
from unittest.mock import AsyncMock, MagicMock, patch
import pytest

from resolvers.filekeeper import FileKeeperResolver


def test_parse_filekeeper_countdown_attrs():
    html = """
    <div id="download-countdown"
         data-countdown="5"
         data-code="5yvbriimv85d"
         data-referer="https://paste.fitgirl-repacks.site/"
         data-rand=""
         data-method="Free download"
         data-has-password="false"
         data-has-captcha="false">
    """
    attrs = FileKeeperResolver.parse_countdown_attrs(html)
    assert attrs["countdown"] == "5"
    assert attrs["code"] == "5yvbriimv85d"
    assert attrs["method"] == "Free download"
    assert attrs["has-captcha"] == "false"


@pytest.mark.anyio
async def test_filekeeper_resolves_cdn_redirect():
    fake_get = MagicMock(
        status_code=200,
        url="https://filekeeper.net/download",
        text='<div id="download-countdown" data-countdown="5" data-code="5yvbriimv85d" data-has-captcha="false" data-has-password="false" data-method="Free download"></div>',
    )
    fake_post = MagicMock(
        status_code=302,
        headers={"location": "https://edge01.fetchio.cc/f/token123?sig=abc"},
        text="",
    )
    mock_session = MagicMock()
    mock_session.get = AsyncMock(return_value=fake_get)
    mock_session.post = AsyncMock(return_value=fake_post)

    with patch.object(FileKeeperResolver, "_get_session", return_value=mock_session):
        direct_url, filename, _size = await FileKeeperResolver.resolve(
            "https://filekeeper.net/5yvbriimv85d/Grand_Theft_Auto_VI_Xbox_Recompile_--_fitgirl-repacks.site_--_.part01.rar"
        )

    assert direct_url == "https://edge01.fetchio.cc/f/token123?sig=abc"
    assert filename == "Grand_Theft_Auto_VI_Xbox_Recompile_--_fitgirl-repacks.site_--_.part01.rar"
    mock_session.post.assert_called_once()
