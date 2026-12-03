"""FileKeeper Link Resolver Module.

Handles resolution of filekeeper.net links (common FitGirl mirror) into
direct HTTP 206 Range-capable CDN streams without browser launch.
"""

import asyncio
import re
import urllib.parse
from typing import Dict, Optional, Tuple
from curl_cffi import requests
from resolvers.datanodes import DataNodesResolver
from resolvers.debrider import RealDebridClient


class FileKeeperResolver:
    """Resolver for filekeeper.net links with per-interface session pooling."""

    DATA_ATTR_REGEX = re.compile(
        r'\bdata-(countdown|code|rand|referer|method|has-password|has-captcha)=["\']([^"\']*)["\']',
        re.IGNORECASE,
    )
    CDN_URL_REGEX = re.compile(
        r'https?://[a-zA-Z0-9.\-]+/[fd]/[a-zA-Z0-9_\-]+[^\s\'"<>]*'
    )
    _PROFILES = ("safari17_0", "chrome124", "chrome")
    _sessions: Dict[Tuple[Optional[str], str], requests.AsyncSession] = {}

    @classmethod
    def _get_session(
        cls, interface: Optional[str] = None, impersonate: str = "safari17_0"
    ) -> requests.AsyncSession:
        key = (interface, impersonate)
        sess = cls._sessions.get(key)
        if sess is None or getattr(sess, "_closed", False):
            kwargs: dict = {"impersonate": impersonate, "max_clients": 12}
            if interface:
                kwargs["interface"] = interface
            sess = requests.AsyncSession(**kwargs)
            cls._sessions[key] = sess
        return sess

    @classmethod
    def _evict_session(
        cls, interface: Optional[str] = None, impersonate: Optional[str] = None
    ) -> None:
        keys = (
            [(interface, impersonate)]
            if impersonate
            else [k for k in cls._sessions if k[0] == interface]
        )
        for key in keys:
            sess = cls._sessions.pop(key, None)
            if sess and not getattr(sess, "_closed", False):
                try:
                    asyncio.create_task(sess.close())
                except Exception:
                    pass

    @classmethod
    async def close_all(cls) -> None:
        for key in list(cls._sessions.keys()):
            sess = cls._sessions.pop(key, None)
            if sess and not getattr(sess, "_closed", False):
                try:
                    await sess.close()
                except Exception:
                    pass

    @classmethod
    def parse_countdown_attrs(cls, html: str) -> Dict[str, str]:
        return {m.group(1).lower(): m.group(2) for m in cls.DATA_ATTR_REGEX.finditer(html)}

    @classmethod
    async def resolve(
        cls,
        url: str,
        debrider: Optional[RealDebridClient] = None,
        interface: Optional[str] = None,
        timeout: int = 20,
    ) -> Tuple[str, str, int]:
        """Resolves a filekeeper.net URL to (direct_url, filename, filesize)."""
        parsed = urllib.parse.urlparse(url)
        path_parts = [p for p in parsed.path.split("/") if p]
        file_id = path_parts[0] if path_parts else ""
        expected_filename = urllib.parse.unquote(path_parts[1]) if len(path_parts) > 1 else ""
        origin = f"{parsed.scheme}://{parsed.netloc}"

        if debrider and debrider.is_configured:
            try:
                direct_url, filename, size = await debrider.unrestrict(
                    url, interface=interface, timeout=timeout
                )
                return direct_url, filename or expected_filename, size
            except Exception:
                pass

        headers = {
            "Referer": "https://paste.fitgirl-repacks.site/",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        }

        last_err: Optional[Exception] = None
        for idx, profile in enumerate(cls._PROFILES):
            session = cls._get_session(interface, impersonate=profile)
            try:
                resp = await session.get(url, headers=headers, timeout=timeout, allow_redirects=True)
                if resp.status_code == 404:
                    raise ValueError("Dead link (HTTP 404): File removed from FileKeeper.")
                if resp.status_code in (403, 429):
                    cls._evict_session(interface, profile)
                    last_err = ValueError(f"FileKeeper returned HTTP {resp.status_code} on {profile}")
                    continue
                if resp.status_code != 200:
                    raise ValueError(f"FileKeeper returned HTTP {resp.status_code}")

                html = resp.text
                if "File Not Found" in html or "file was deleted" in html.lower():
                    raise ValueError("Dead link: File deleted on FileKeeper.")

                attrs = cls.parse_countdown_attrs(html)
                if attrs.get("has-captcha") == "true" or DataNodesResolver.has_captcha_gate(html):
                    raise ValueError(
                        "CAPTCHA required on FileKeeper. Complete verification or use another mirror."
                    )
                if attrs.get("has-password") == "true":
                    raise ValueError("FileKeeper link is password-protected.")

                code_val = attrs.get("code") or file_id
                try:
                    countdown = min(15, max(0, int(attrs.get("countdown") or "5")))
                except ValueError:
                    countdown = 5

                payload = DataNodesResolver._extract_hidden_inputs(html)
                payload.update(
                    {
                        "op": "download2",
                        "id": code_val,
                        "rand": attrs.get("rand", ""),
                        "referer": attrs.get("referer") or url,
                        "method_free": attrs.get("method") or "Free download",
                        "down_direct": "1",
                    }
                )

                page_url = str(getattr(resp, "url", "") or urllib.parse.urljoin(origin, "/download"))
                for post_attempt in range(2):
                    if post_attempt == 1:
                        await asyncio.sleep(max(1, countdown) + 1)

                    post_resp = await session.post(
                        page_url,
                        data=payload,
                        headers={
                            "Referer": page_url,
                            "Origin": origin,
                            "Content-Type": "application/x-www-form-urlencoded",
                        },
                        timeout=timeout,
                        allow_redirects=False,
                    )

                    if post_resp.status_code in (301, 302, 303, 307, 308):
                        location = post_resp.headers.get("location", "").strip()
                        if location:
                            direct_url = urllib.parse.urljoin(page_url, location)
                            if not DataNodesResolver.is_intermediate_redirect(direct_url):
                                filename = expected_filename or urllib.parse.unquote(
                                    urllib.parse.urlparse(direct_url).path.split("/")[-1]
                                )
                                return direct_url, filename or "part.rar", 0

                    post_html = post_resp.text
                    if DataNodesResolver.has_captcha_gate(post_html):
                        raise ValueError("CAPTCHA required on FileKeeper.")
                    m = cls.CDN_URL_REGEX.search(post_html)
                    if m:
                        direct_url = m.group(0)
                        filename = expected_filename or urllib.parse.unquote(direct_url.split("/")[-1])
                        return direct_url, filename or "part.rar", 0

                    last_err = ValueError(f"FileKeeper POST HTTP {post_resp.status_code} returned no CDN URL")
            except ValueError as ve:
                if any(k in str(ve) for k in ("Dead link", "CAPTCHA", "password")):
                    raise
                last_err = ve
                cls._evict_session(interface, profile)
            except Exception as exc:
                last_err = exc
                cls._evict_session(interface, profile)
                if idx == 0:
                    await asyncio.sleep(0.4)

        raise last_err or ValueError("FileKeeper resolution failed.")
