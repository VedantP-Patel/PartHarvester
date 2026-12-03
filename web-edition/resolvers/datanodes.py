"""DataNodes Link Resolver Module.

Handles resolution of datanodes.to links into direct downloadable streams.
Supports unthrottled maximum speed via Real-Debrid API when configured,
with pooled session form submission (op=download2) and 302 redirect capture.
"""

import asyncio
import re
import urllib.parse
from typing import Dict, Optional, Tuple
from curl_cffi import requests
from resolvers.debrider import RealDebridClient


class DataNodesResolver:
    """Resolver for datanodes.to links with per-interface session pooling."""

    DIRECT_URL_REGEX = re.compile(
        r'https?://[a-zA-Z0-9\.\-]+/d/[a-zA-Z0-9_\-]+/[^\s\'"<>]+'
    )
    DOWNLOAD_BTN_REGEX = re.compile(
        r'<a[^>]*href=["\']([^"\']+)["\'][^>]*class=["\'][^"\']*download[^"\']*["\']',
        re.IGNORECASE,
    )
    HIDDEN_INPUT_REGEX = re.compile(
        r'<input[^>]*type=["\']hidden["\'][^>]*>',
        re.IGNORECASE,
    )
    ATTR_NAME_REGEX = re.compile(r'name=["\']([^"\']+)["\']', re.IGNORECASE)
    ATTR_VALUE_REGEX = re.compile(r'value=["\']([^"\']*)["\']', re.IGNORECASE)

    _sessions: Dict[Tuple[Optional[str], str], requests.AsyncSession] = {}
    _PROFILES = ("safari17_0", "chrome124", "chrome")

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
        for iface in list(cls._sessions.keys()):
            sess = cls._sessions.pop(iface, None)
            if sess and not getattr(sess, "_closed", False):
                try:
                    await sess.close()
                except Exception:
                    pass

    @classmethod
    def _extract_hidden_inputs(cls, html: str) -> Dict[str, str]:
        fields: Dict[str, str] = {}
        for tag in cls.HIDDEN_INPUT_REGEX.findall(html):
            name_m = cls.ATTR_NAME_REGEX.search(tag)
            val_m = cls.ATTR_VALUE_REGEX.search(tag)
            if name_m:
                fields[name_m.group(1)] = val_m.group(1) if val_m else ""
        return fields

    @staticmethod
    def is_intermediate_redirect(location_url: str) -> bool:
        parsed = urllib.parse.urlparse(location_url)
        host = (parsed.netloc or "").lower()
        path = (parsed.path or "").lower()
        return (
            ("datanodes." in host or "filekeeper." in host)
            and not path.startswith("/d/")
            and (path == "/download" or path.endswith("/download") or path == "/")
        )

    @staticmethod
    def has_captcha_gate(html: str) -> bool:
        lower = html.lower()
        return any(
            sig in lower
            for sig in (
                "cf-turnstile",
                "challenges.cloudflare.com/turnstile",
                ':has-captcha="true"',
                'has-captcha="true"',
                "g-recaptcha",
                "h-captcha",
            )
        )

    @classmethod
    async def resolve(
        cls,
        url: str,
        debrider: Optional[RealDebridClient] = None,
        interface: Optional[str] = None,
        timeout: int = 20,
    ) -> Tuple[str, str, int]:
        """Resolves a datanodes.to URL to (direct_url, filename, filesize)."""
        parsed = urllib.parse.urlparse(url)
        path_parts = [p for p in parsed.path.split("/") if p]
        file_id = path_parts[0] if path_parts else ""
        expected_filename = urllib.parse.unquote(path_parts[1]) if len(path_parts) > 1 else ""

        # 1. Real-Debrid unrestriction if configured (explicitly surface RD errors rather than hitting Turnstile)
        if debrider and debrider.is_configured:
            direct_url, filename, size = await debrider.unrestrict(
                url, interface=interface, timeout=timeout
            )
            return direct_url, filename or expected_filename, size

        # 2. Free Resolver with TLS profile rotation & 2-step redirect tracking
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
                    raise ValueError("Dead link (HTTP 404): File removed from DataNodes.")
                if resp.status_code in (403, 429):
                    cls._evict_session(interface, profile)
                    last_err = ValueError(f"DataNodes returned HTTP {resp.status_code} on {profile}")
                    continue
                if resp.status_code != 200:
                    raise ValueError(f"DataNodes returned HTTP {resp.status_code}")

                html = resp.text
                if "File Not Found" in html or "file was deleted" in html.lower():
                    raise ValueError("Dead link: File deleted on DataNodes.")
                if cls.has_captcha_gate(html):
                    raise ValueError(
                        "CAPTCHA required on DataNodes (Turnstile). Use FileKeeper / FuckingFast mirrors or add a Real-Debrid token in Settings."
                    )

                step_url = str(getattr(resp, "url", "") or url)
                step_html = html
                for step in range(2):
                    direct_match = cls.DIRECT_URL_REGEX.search(step_html)
                    if direct_match:
                        direct_url = direct_match.group(0)
                        filename = expected_filename or urllib.parse.unquote(direct_url.split("/")[-1])
                        return direct_url, filename, 0

                    payload = cls._extract_hidden_inputs(step_html)
                    payload.setdefault("op", "download1" if step == 0 else "download2")
                    if file_id:
                        payload.setdefault("id", file_id)
                    payload.setdefault("method_free", "Free Download >>")

                    post_resp = await session.post(
                        step_url,
                        data=payload,
                        headers={
                            "Referer": step_url,
                            "Content-Type": "application/x-www-form-urlencoded",
                        },
                        timeout=timeout,
                        allow_redirects=False,
                    )

                    if post_resp.status_code in (301, 302, 303, 307, 308):
                        location = post_resp.headers.get("location", "").strip()
                        if location:
                            next_url = urllib.parse.urljoin(step_url, location)
                            if cls.is_intermediate_redirect(next_url):
                                next_get = await session.get(
                                    next_url, headers={"Referer": step_url}, timeout=timeout
                                )
                                step_url = next_url
                                step_html = next_get.text
                                if cls.has_captcha_gate(step_html):
                                    raise ValueError(
                                        "CAPTCHA required on DataNodes (Turnstile). Add a Real-Debrid token in Settings or use FuckingFast mirrors."
                                    )
                                continue

                            filename = expected_filename or urllib.parse.unquote(
                                urllib.parse.urlparse(next_url).path.split("/")[-1]
                            )
                            return next_url, filename or "part.rar", 0

                    post_html = post_resp.text
                    if cls.has_captcha_gate(post_html):
                        raise ValueError(
                            "CAPTCHA required on DataNodes (Turnstile). Add a Real-Debrid token in Settings or use FuckingFast mirrors."
                        )

                    direct_match = cls.DIRECT_URL_REGEX.search(post_html)
                    if direct_match:
                        direct_url = direct_match.group(0)
                        filename = expected_filename or urllib.parse.unquote(direct_url.split("/")[-1])
                        return direct_url, filename, 0

                    btn_match = cls.DOWNLOAD_BTN_REGEX.search(post_html)
                    if btn_match and "/d/" in btn_match.group(1):
                        direct_url = urllib.parse.urljoin(step_url, btn_match.group(1))
                        filename = expected_filename or urllib.parse.unquote(direct_url.split("/")[-1])
                        return direct_url, filename, 0

                    step_html = post_html

                raise ValueError("DataNodes direct link not found (no redirect or CDN URL returned).")
            except ValueError as ve:
                if "Dead link" in str(ve) or "CAPTCHA" in str(ve):
                    raise
                last_err = ve
                cls._evict_session(interface, profile)
            except Exception as exc:
                last_err = exc
                cls._evict_session(interface, profile)
                if idx == 0:
                    await asyncio.sleep(0.4)

        raise last_err or ValueError("DataNodes resolution failed.")