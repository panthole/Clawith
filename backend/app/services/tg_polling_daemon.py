"""Telegram Polling Daemon — polls TG Bot API for incoming messages and callback queries.

Runs as a background asyncio task inside the Clawith backend.
Detects:
  - callback_query (inline button clicks, e.g. "同意" approval)
  - message (text replies, treated as modification feedback)

Writes incoming events to ChatMessage table with source_channel="telegram",
enabling the trigger_daemon's on_message triggers to fire.
"""

import asyncio
import uuid as _uuid
from datetime import datetime, timezone

import httpx
from loguru import logger
from sqlalchemy import select

from app.database import async_session
from app.models.tool import Tool, AgentTool

# ── Config ──
POLL_INTERVAL = 15  # seconds between polls
_last_update_id: dict[str, int] = {}  # bot_token -> last processed update_id


async def _get_tg_agents() -> list[dict]:
    """Find all agents that have TG tool configured (bot_token in tool config)."""
    agents = []
    try:
        async with async_session() as db:
            # Find the send_telegram_message tool
            r = await db.execute(select(Tool).where(Tool.name == "send_telegram_message"))
            tg_tool = r.scalar_one_or_none()
            if not tg_tool:
                return []

            # Find all agent assignments for this tool
            r = await db.execute(
                select(AgentTool).where(
                    AgentTool.tool_id == tg_tool.id,
                    AgentTool.enabled == True,
                )
            )
            for at in r.scalars().all():
                config = at.config or tg_tool.config or {}
                bot_token = config.get("bot_token")
                chat_id = config.get("chat_id")
                if bot_token and chat_id:
                    agents.append({
                        "agent_id": at.agent_id,
                        "bot_token": bot_token,
                        "chat_id": chat_id,
                    })
    except Exception as e:
        logger.error(f"[TGPoll] Failed to load TG agents: {e}")
    return agents


async def _poll_updates(bot_token: str) -> list[dict]:
    """Call TG Bot API getUpdates."""
    offset = _last_update_id.get(bot_token, 0) + 1
    try:
        async with httpx.AsyncClient(timeout=35) as client:
            resp = await client.get(
                f"https://api.telegram.org/bot{bot_token}/getUpdates",
                params={
                    "offset": offset,
                    "timeout": 20,  # long polling
                    "allowed_updates": '["message","callback_query"]',
                },
            )
            data = resp.json()
        if data.get("ok"):
            return data.get("result", [])
        else:
            logger.warning(f"[TGPoll] getUpdates error: {data.get('description')}")
            return []
    except Exception as e:
        logger.error(f"[TGPoll] getUpdates failed: {e}")
        return []


async def _answer_callback(bot_token: str, callback_query_id: str, text: str = ""):
    """Answer a callback query to dismiss the loading state on the button."""
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            await client.post(
                f"https://api.telegram.org/bot{bot_token}/answerCallbackQuery",
                json={"callback_query_id": callback_query_id, "text": text or "已收到"},
            )
    except Exception:
        pass


async def _store_message(agent_id, user_display_name: str, content: str, tg_user_id: str, tg_chat_id: str):
    """Store a TG message in ChatMessage table for trigger_daemon to detect.

    Uses raw SQL to avoid ORM foreign key resolution issues (tenants table).
    """
    from sqlalchemy import text

    try:
        async with async_session() as db:
            external_conv_id = f"telegram_{tg_chat_id}_{tg_user_id}"

            # Use the agent's creator as the user (avoids complex user creation with NOT NULL constraints)
            r = await db.execute(text(
                "SELECT creator_id FROM agents WHERE id = :a"
            ), {"a": str(agent_id)})
            row = r.fetchone()
            user_id = str(row[0]) if row else None
            if not user_id:
                logger.error(f"[TGPoll] Agent {agent_id} has no creator_id, cannot store message")
                return

            # Find or create session via raw SQL
            r = await db.execute(text(
                "SELECT id FROM chat_sessions WHERE agent_id = :a AND external_conv_id = :e"
            ), {"a": str(agent_id), "e": external_conv_id})
            row = r.fetchone()
            if row:
                session_id = str(row[0])
            else:
                r = await db.execute(text(
                    "INSERT INTO chat_sessions (id, agent_id, user_id, source_channel, external_conv_id, title) "
                    "VALUES (gen_random_uuid(), :a, :u, 'telegram', :e, :t) RETURNING id"
                ), {"a": str(agent_id), "u": user_id, "e": external_conv_id,
                    "t": f"TG: {user_display_name or tg_user_id}"})
                session_id = str(r.fetchone()[0])

            # Store message
            await db.execute(text(
                "INSERT INTO chat_messages (id, agent_id, conversation_id, role, content, user_id) "
                "VALUES (gen_random_uuid(), :a, :s, 'user', :c, :u)"
            ), {"a": str(agent_id), "s": session_id, "c": content, "u": user_id})

            await db.commit()
            logger.info(f"[TGPoll] Stored message for agent {agent_id}: {content[:50]}...")

    except Exception as e:
        logger.exception(f"[TGPoll] Failed to store message: {e}")


async def _process_update(update: dict, agent_config: dict):
    """Process a single TG update (message or callback_query)."""
    agent_id = agent_config["agent_id"]
    bot_token = agent_config["bot_token"]
    expected_chat_id = str(agent_config["chat_id"])

    # Handle callback_query (button click)
    if "callback_query" in update:
        cq = update["callback_query"]
        callback_data = cq.get("data", "")
        from_user = cq.get("from", {})
        chat = cq.get("message", {}).get("chat", {})
        chat_id = str(chat.get("id", ""))

        # Only process callbacks from the expected chat
        if chat_id != expected_chat_id:
            return

        # Answer the callback to dismiss loading
        await _answer_callback(bot_token, cq["id"], "已确认，正在发送到群聊...")

        # Check if it's an approval callback
        if callback_data.startswith("approve:"):
            user_name = from_user.get("first_name", "") + " " + from_user.get("last_name", "")
            await _store_message(
                agent_id,
                user_name.strip(),
                "[APPROVED]",
                str(from_user.get("id", "")),
                chat_id,
            )
            logger.info(f"[TGPoll] Approval received for agent {agent_id}")
        return

    # Handle regular message (text reply)
    if "message" in update:
        msg = update["message"]
        text = msg.get("text", "").strip()
        if not text:
            return

        chat = msg.get("chat", {})
        chat_id = str(chat.get("id", ""))
        from_user = msg.get("from", {})

        # Only process messages from the expected chat
        if chat_id != expected_chat_id:
            return

        # Skip bot's own messages
        if from_user.get("is_bot"):
            return

        user_name = from_user.get("first_name", "") + " " + from_user.get("last_name", "")
        await _store_message(
            agent_id,
            user_name.strip(),
            text,
            str(from_user.get("id", "")),
            chat_id,
        )


async def _poll_tick():
    """Single polling tick — check all configured TG bots for new updates."""
    agents = await _get_tg_agents()
    if not agents:
        return

    # Group by bot_token (multiple agents could share a bot)
    bots: dict[str, list[dict]] = {}
    for a in agents:
        bots.setdefault(a["bot_token"], []).append(a)

    for bot_token, agent_configs in bots.items():
        updates = await _poll_updates(bot_token)
        for update in updates:
            update_id = update.get("update_id", 0)

            # Process for each agent using this bot
            for agent_config in agent_configs:
                await _process_update(update, agent_config)

            # Track last update_id
            if update_id > _last_update_id.get(bot_token, 0):
                _last_update_id[bot_token] = update_id


async def start_tg_polling_daemon():
    """Start the TG polling daemon as a background task."""
    logger.info(f"📱 TG Polling Daemon started ({POLL_INTERVAL}s interval)")

    while True:
        try:
            await _poll_tick()
        except Exception as e:
            logger.error(f"[TGPoll] Tick error: {e}")
        await asyncio.sleep(POLL_INTERVAL)
