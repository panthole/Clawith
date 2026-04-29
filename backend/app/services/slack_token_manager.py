"""Slack Token Manager — AdsPower + CDP based xoxc token extraction and refresh.

Uses an AdsPower browser profile with persistent Slack login state.
When the xoxc token expires, launches the profile, extracts fresh tokens
from the loaded Slack page, and updates the database.

Token storage:
  - ChannelConfig.app_secret = "xoxc-..."  (the user token)
  - ChannelConfig.extra_config.d_cookie = "xoxd-..."  (the d= cookie value)
"""

import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
from uuid import UUID

import httpx
from loguru import logger
from sqlalchemy import select

from app.database import async_session
from app.models.channel_config import ChannelConfig

# ── AdsPower Configuration ──
# Inside Docker: use host.docker.internal to reach Mac's AdsPower
# Outside Docker: use local.adspower.net
ADSPOWER_API = os.getenv(
    "ADSPOWER_API_URL",
    "http://host.docker.internal:50325",
)
SLACK_ADS_PROFILE_ID = os.getenv("SLACK_ADS_PROFILE_ID", "")

# CDP debug ports are bound to the host's loopback (127.0.0.1 on the Mac).
# Inside Docker we must reach them via the same host that serves the AdsPower
# API (typically host.docker.internal), NOT the container's own 127.0.0.1.
def _adspower_host() -> str:
    from urllib.parse import urlparse
    return urlparse(ADSPOWER_API).hostname or "127.0.0.1"
ADSPOWER_HOST = _adspower_host()

# JS to extract xoxc token and d cookie from a loaded Slack page
_EXTRACT_TOKEN_JS = """
(async () => {
    const result = { xoxc: null, d_cookie: null, team: null, error: null };

    try {
        // Method 1: boot_data in the page (most reliable)
        const bootDataEl = document.querySelector('[data-boot]');
        if (bootDataEl) {
            try {
                const bd = JSON.parse(bootDataEl.getAttribute('data-boot'));
                if (bd.api_token) result.xoxc = bd.api_token;
                if (bd.team_id) result.team = bd.team_id;
            } catch (e) {}
        }

        // Method 2: window.boot_data
        if (!result.xoxc && window.boot_data && window.boot_data.api_token) {
            result.xoxc = window.boot_data.api_token;
            result.team = window.boot_data.team_id;
        }

        // Method 3: localStorage — regex match for xoxc- anywhere in the value
        // (modern Slack stores it inside localConfig_v2 JSON, not as bare value)
        if (!result.xoxc) {
            for (let i = 0; i < localStorage.length; i++) {
                const key = localStorage.key(i);
                const val = localStorage.getItem(key);
                if (!val) continue;
                const m = val.match(/xoxc-[A-Za-z0-9-]+/);
                if (m) { result.xoxc = m[0]; break; }
            }
        }

        // Method 4: search in page scripts
        if (!result.xoxc) {
            const scripts = document.querySelectorAll('script');
            for (const s of scripts) {
                const text = s.textContent || '';
                const match = text.match(/"token":"(xoxc-[^"]+)"/);
                if (match) {
                    result.xoxc = match[1];
                    break;
                }
            }
        }

        // Extract d= cookie
        const cookies = document.cookie.split(';');
        for (const c of cookies) {
            const trimmed = c.trim();
            if (trimmed.startsWith('d=')) {
                result.d_cookie = trimmed.substring(2);
                break;
            }
        }
    } catch (e) {
        result.error = e.message;
    }

    return JSON.stringify(result);
})()
"""


async def _ads_api(method: str, path: str, **kwargs) -> dict:
    """Call AdsPower Local API."""
    async with httpx.AsyncClient(timeout=30) as client:
        url = f"{ADSPOWER_API}{path}"
        if method == "GET":
            resp = await client.get(url, params=kwargs.get("params"))
        else:
            resp = await client.post(url, json=kwargs.get("json_data"))
        data = resp.json()
        if data.get("code") != 0:
            raise RuntimeError(f"AdsPower API error: {data.get('msg', 'unknown')}")
        return data.get("data", {})


async def _start_browser(profile_id: str) -> tuple[str, int]:
    """Start AdsPower browser, return (ws_url, debug_port)."""
    data = await _ads_api("GET", "/api/v1/browser/start", params={"user_id": profile_id})
    ws_url = data.get("ws", {}).get("puppeteer", "")
    debug_port = data.get("debug_port", "")
    if not ws_url and not debug_port:
        raise RuntimeError(f"Failed to start browser: no ws/debug_port in response")
    if not debug_port and ws_url:
        # Extract port from ws://127.0.0.1:PORT/...
        import re
        m = re.search(r":(\d+)/", ws_url)
        if m:
            debug_port = int(m.group(1))
    return ws_url, int(debug_port)


async def _stop_browser(profile_id: str):
    """Stop AdsPower browser."""
    try:
        await _ads_api("GET", "/api/v1/browser/stop", params={"user_id": profile_id})
    except Exception as e:
        logger.warning(f"[SlackToken] Failed to stop browser: {e}")


async def _cdp_evaluate(debug_port: int, expression: str, timeout: float = 15) -> str:
    """Execute JS in the browser via CDP and return result."""
    import websockets

    # Get page targets
    # Chrome CDP requires Host: localhost or IP — override since we route via host.docker.internal
    cdp_headers = {"Host": f"localhost:{debug_port}"}
    async with httpx.AsyncClient(timeout=10) as client:
        resp = await client.get(f"http://{ADSPOWER_HOST}:{debug_port}/json", headers=cdp_headers)
        targets = resp.json()

    # Find the Slack page target
    page_target = None
    for t in targets:
        if t.get("type") == "page" and "slack.com" in t.get("url", ""):
            page_target = t
            break

    if not page_target:
        # Use the first page target
        for t in targets:
            if t.get("type") == "page":
                page_target = t
                break

    if not page_target:
        raise RuntimeError("No page target found in browser")

    ws_url = page_target["webSocketDebuggerUrl"].replace("ws://127.0.0.1:", f"ws://{ADSPOWER_HOST}:").replace("ws://localhost:", f"ws://{ADSPOWER_HOST}:")

    # Chrome remote debugging: must keep Host=localhost (DNS rebinding protection),
    # but MUST NOT send an Origin header (allowlist excludes ws/http origins by default).
    async with websockets.connect(ws_url, additional_headers={"Host": f"localhost:{debug_port}"}) as ws:
        msg = json.dumps({
            "id": 1,
            "method": "Runtime.evaluate",
            "params": {
                "expression": expression,
                "awaitPromise": True,
                "returnByValue": True,
            },
        })
        await ws.send(msg)

        # Wait for response
        while True:
            resp_text = await asyncio.wait_for(ws.recv(), timeout=timeout)
            resp_data = json.loads(resp_text)
            if resp_data.get("id") == 1:
                result = resp_data.get("result", {}).get("result", {})
                return result.get("value", "")


async def _cdp_get_d_cookie(debug_port: int) -> Optional[str]:
    """Fetch the HttpOnly Slack d= cookie via CDP Network.getCookies."""
    import websockets
    cdp_headers = {"Host": f"localhost:{debug_port}"}
    async with httpx.AsyncClient(timeout=10) as client:
        targets = (await client.get(f"http://{ADSPOWER_HOST}:{debug_port}/json", headers=cdp_headers)).json()
    page_target = next((t for t in targets if t.get("type") == "page" and "slack.com" in t.get("url","")), None)
    if not page_target:
        page_target = next((t for t in targets if t.get("type") == "page"), None)
    if not page_target:
        return None
    ws_url = page_target["webSocketDebuggerUrl"].replace("ws://127.0.0.1:", f"ws://{ADSPOWER_HOST}:").replace("ws://localhost:", f"ws://{ADSPOWER_HOST}:")
    async with websockets.connect(ws_url, additional_headers={"Host": f"localhost:{debug_port}"}) as ws:
        await ws.send(json.dumps({"id": 100, "method": "Network.enable"}))
        while True:
            r = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
            if r.get("id") == 100: break
        await ws.send(json.dumps({"id": 101, "method": "Network.getCookies",
                                  "params": {"urls": ["https://slack.com", "https://app.slack.com"]}}))
        while True:
            r = json.loads(await asyncio.wait_for(ws.recv(), timeout=10))
            if r.get("id") == 101: break
    cookies = r.get("result", {}).get("cookies", [])
    return next((c["value"] for c in cookies if c.get("name") == "d"), None)


async def check_token(token: str, d_cookie: str = "") -> bool:
    """Verify a Slack xoxc token is still valid via auth.test."""
    if not token or not token.startswith("xoxc-"):
        return False

    try:
        headers = {"Authorization": f"Bearer {token}"}
        if d_cookie:
            headers["Cookie"] = f"d={d_cookie}"

        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.post(
                "https://slack.com/api/auth.test",
                headers=headers,
            )
            data = resp.json()
            return data.get("ok", False)
    except Exception as e:
        logger.warning(f"[SlackToken] auth.test failed: {e}")
        return False


async def refresh_token(agent_id: UUID) -> tuple[str, str]:
    """Refresh Slack token via AdsPower browser.

    Returns (xoxc_token, d_cookie) on success.
    Raises RuntimeError on failure.
    """
    if not SLACK_ADS_PROFILE_ID:
        raise RuntimeError(
            "SLACK_ADS_PROFILE_ID not set. Create an AdsPower profile, "
            "login to Slack, and set the profile ID."
        )

    logger.info(f"[SlackToken] Refreshing token for agent {agent_id} via AdsPower profile {SLACK_ADS_PROFILE_ID}")

    ws_url, debug_port = await _start_browser(SLACK_ADS_PROFILE_ID)
    logger.info(f"[SlackToken] Browser started, debug_port={debug_port}")

    try:
        # Wait for page to load
        await asyncio.sleep(5)

        # Navigate to Slack if not already there
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                resp = await client.get(f"http://{ADSPOWER_HOST}:{debug_port}/json", headers={"Host": f"localhost:{debug_port}"})
                targets = resp.json()

            slack_found = any("slack.com" in t.get("url", "") for t in targets if t.get("type") == "page")
            if not slack_found:
                # Navigate the first page to Slack
                page_target = next((t for t in targets if t.get("type") == "page"), None)
                if page_target:
                    ws_target = page_target["webSocketDebuggerUrl"].replace("ws://127.0.0.1:", f"ws://{ADSPOWER_HOST}:").replace("ws://localhost:", f"ws://{ADSPOWER_HOST}:")
                    import websockets
                    async with websockets.connect(ws_target, additional_headers={"Host": f"localhost:{debug_port}"}) as ws:
                        await ws.send(json.dumps({
                            "id": 1,
                            "method": "Page.navigate",
                            "params": {"url": "https://app.slack.com"},
                        }))
                        await asyncio.wait_for(ws.recv(), timeout=10)
                    await asyncio.sleep(8)  # Wait for Slack to load
        except Exception as nav_err:
            logger.warning(f"[SlackToken] Navigation check error: {nav_err}")

        # Extract xoxc token from page JS
        raw_result = await _cdp_evaluate(debug_port, _EXTRACT_TOKEN_JS)
        result = json.loads(raw_result) if isinstance(raw_result, str) else raw_result

        xoxc = result.get("xoxc", "")
        d_cookie = result.get("d_cookie", "")

        # Modern Slack: d cookie is HttpOnly (not visible to document.cookie).
        # Use CDP Network.getCookies as the authoritative source.
        if not d_cookie:
            try:
                d_cookie = await _cdp_get_d_cookie(debug_port) or ""
            except Exception as cerr:
                logger.warning(f"[SlackToken] CDP Network.getCookies failed: {cerr}")

        if not xoxc:
            raise RuntimeError(
                f"Failed to extract xoxc token from Slack page. "
                f"Error: {result.get('error', 'token not found')}. "
                f"May need to manually login in AdsPower profile {SLACK_ADS_PROFILE_ID}."
            )

        logger.info(f"[SlackToken] Successfully extracted token (team={result.get('team', '?')})")

        # Update database
        async with async_session() as db:
            r = await db.execute(
                select(ChannelConfig).where(
                    ChannelConfig.agent_id == agent_id,
                    ChannelConfig.channel_type == "slack",
                )
            )
            config = r.scalar_one_or_none()
            if config:
                config.app_secret = xoxc
                extra = config.extra_config or {}
                extra["d_cookie"] = d_cookie
                extra["refreshed_at"] = datetime.now(timezone.utc).isoformat()
                config.extra_config = extra
                config.is_connected = True
                await db.commit()
                logger.info(f"[SlackToken] Updated ChannelConfig for agent {agent_id}")
            else:
                logger.warning(f"[SlackToken] No Slack ChannelConfig found for agent {agent_id}, creating one")
                new_config = ChannelConfig(
                    agent_id=agent_id,
                    channel_type="slack",
                    app_secret=xoxc,
                    extra_config={"d_cookie": d_cookie, "refreshed_at": datetime.now(timezone.utc).isoformat()},
                    is_configured=True,
                    is_connected=True,
                )
                db.add(new_config)
                await db.commit()

        return xoxc, d_cookie

    finally:
        await _stop_browser(SLACK_ADS_PROFILE_ID)


async def ensure_valid_token(agent_id: UUID) -> bool:
    """Check Slack token validity, refresh if needed. Returns True if valid token available."""
    try:
        async with async_session() as db:
            r = await db.execute(
                select(ChannelConfig).where(
                    ChannelConfig.agent_id == agent_id,
                    ChannelConfig.channel_type == "slack",
                )
            )
            config = r.scalar_one_or_none()

        if not config:
            # No config yet — try to create one by refreshing
            if SLACK_ADS_PROFILE_ID:
                await refresh_token(agent_id)
                return True
            return False

        token = config.app_secret or ""
        d_cookie = (config.extra_config or {}).get("d_cookie", "")

        # Check if token is valid
        if await check_token(token, d_cookie):
            return True

        # Token expired — refresh
        logger.info(f"[SlackToken] Token expired for agent {agent_id}, refreshing...")
        if not SLACK_ADS_PROFILE_ID:
            logger.error("[SlackToken] Cannot refresh: SLACK_ADS_PROFILE_ID not set")
            return False

        await refresh_token(agent_id)
        return True

    except Exception as e:
        logger.exception(f"[SlackToken] ensure_valid_token failed: {e}")
        # Send TG alert on failure
        try:
            from app.services.agent_tools import _send_telegram_message
            await _send_telegram_message(agent_id, {
                "text": f"[Rishi] Slack token refresh failed: {str(e)[:200]}\nPlease manually login in AdsPower profile {SLACK_ADS_PROFILE_ID}."
            })
        except Exception:
            pass
        return False
