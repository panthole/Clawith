#!/usr/bin/env python3
"""TG Phone Bridge — HTTP service that sends Telegram messages via MobileAgent + Pixel 4.

Runs on the HOST machine (not Docker), listens on port 9876.
Clawith backend calls this via http://host.docker.internal:9876/send

Usage:
    pip install fastapi uvicorn
    python tg_phone_bridge.py
"""

import asyncio
import json
import os
import subprocess
import time
from datetime import datetime

from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="TG Phone Bridge")

# ── Config ──
MOBILE_AGENT_DIR = os.getenv(
    "MOBILE_AGENT_DIR",
    "/Users/panthole/Documents/Code/ai_company/project-zero/infra/MobileAgent",
)
RUN_MOBILE_SH = os.path.join(MOBILE_AGENT_DIR, "run_mobile.sh")
DEFAULT_GROUP = "PO們"
TASK_TIMEOUT = 180  # seconds


class SendRequest(BaseModel):
    group: str = DEFAULT_GROUP
    text: str


class SendResponse(BaseModel):
    success: bool
    message: str
    duration_sec: float = 0


# Simple lock to prevent concurrent phone operations
_phone_lock = asyncio.Lock()


def _build_instruction(group: str, text: str) -> str:
    """Build natural language instruction for MobileAgent."""
    # Truncate text if too long for a single message
    if len(text) > 3000:
        text = text[:2900] + "\n\n...（内容过长已截断）"

    return (
        f"打开Telegram应用，在聊天列表中找到名为'{group}'的群组聊天，"
        f"点击进入该群组，然后点击底部的消息输入框，"
        f"输入以下消息内容并点击发送按钮：\n\n{text}"
    )


def _run_mobile_agent(instruction: str, timeout: int = TASK_TIMEOUT) -> dict:
    """Run MobileAgent via run_mobile.sh (blocking)."""
    if not os.path.exists(RUN_MOBILE_SH):
        return {"success": False, "message": f"run_mobile.sh not found: {RUN_MOBILE_SH}"}

    try:
        result = subprocess.run(
            ["bash", RUN_MOBILE_SH, instruction],
            cwd=MOBILE_AGENT_DIR,
            timeout=timeout,
            capture_output=True,
            text=True,
        )

        if result.returncode == 0:
            return {"success": True, "message": "MobileAgent task completed"}
        else:
            stderr = result.stderr[-500:] if result.stderr else ""
            stdout_tail = result.stdout[-500:] if result.stdout else ""
            return {
                "success": False,
                "message": f"MobileAgent exited with code {result.returncode}. "
                           f"stderr: {stderr} stdout_tail: {stdout_tail}",
            }

    except subprocess.TimeoutExpired:
        return {"success": False, "message": f"MobileAgent timed out after {timeout}s"}
    except Exception as e:
        return {"success": False, "message": f"Error: {str(e)[:300]}"}


@app.post("/send", response_model=SendResponse)
async def send_message(req: SendRequest):
    """Send a message to a Telegram group via MobileAgent + Pixel 4."""
    if not req.text.strip():
        return SendResponse(success=False, message="Empty text")

    # Serialize phone operations
    async with _phone_lock:
        start = time.time()

        instruction = _build_instruction(req.group, req.text)
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Sending to '{req.group}' ({len(req.text)} chars)")

        # Run in thread pool to avoid blocking the event loop
        loop = asyncio.get_event_loop()
        result = await loop.run_in_executor(None, _run_mobile_agent, instruction)

        duration = time.time() - start
        status = "OK" if result["success"] else "FAIL"
        print(f"[{datetime.now().strftime('%H:%M:%S')}] {status} ({duration:.1f}s): {result['message'][:100]}")

        return SendResponse(
            success=result["success"],
            message=result["message"],
            duration_sec=round(duration, 1),
        )


@app.get("/health")
async def health():
    return {"status": "ok", "mobile_agent_dir": MOBILE_AGENT_DIR}


if __name__ == "__main__":
    import uvicorn
    print(f"TG Phone Bridge starting on :9876")
    print(f"MobileAgent dir: {MOBILE_AGENT_DIR}")
    print(f"run_mobile.sh: {RUN_MOBILE_SH}")
    uvicorn.run(app, host="0.0.0.0", port=9876)
