import asyncio, os, uuid
from app.database import async_session
from app.models.trigger import AgentTrigger
from sqlalchemy import select

AGENT_ID = uuid.UUID(os.environ["AGENT_ID"])

async def main():
    # Load the daily_work_plan trigger and manually fire it
    from app.services.trigger_daemon import _invoke_agent_for_triggers
    
    async with async_session() as db:
        r = await db.execute(
            select(AgentTrigger).where(
                AgentTrigger.agent_id == AGENT_ID,
                AgentTrigger.name == "daily_work_plan",
            )
        )
        trigger = r.scalar_one_or_none()
        if not trigger:
            print("Trigger not found!")
            return
        
        print(f"Found trigger: {trigger.name} ({trigger.type})")
        print(f"Invoking agent...")
    
    # Invoke the agent with this trigger
    await _invoke_agent_for_triggers(AGENT_ID, [trigger])
    print("Done!")

asyncio.run(main())
