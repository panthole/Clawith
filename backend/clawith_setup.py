import asyncio
from app.database import async_session
from sqlalchemy import text
import os

AGENT_ID = os.environ["AGENT_ID"]

PLAN_REASON = """读取以下Slack频道今天的消息，提取工作计划打卡内容和频道讨论，按项目维度生成总结并通过TG发送。

频道列表：C0ABR6SNREU(训练站) C0A3TE0EA93(生成站) C0AACJN74SV(多模态打标系统) C0A2KUU6SBT(AI-Labs) C0AQ3A9MZD4(frwclaw) C0AJ88MU73M(训练站核心保障群) C0AHLMSHRHR(生成站应急保障群) C09DX3AG46T(aigf仅关注Ricky模型训练)

格式：#打卡 X月X日 Rishi 工作计划 开头，中文序号，每个项目一段话，不出现人名，不用emoji，FRWClaw和OpenClaw是同一个东西，没有打卡的项目不需要出现。"""

SUMMARY_REASON = """读取以下Slack频道今天的全部消息，重点提取工作总结打卡和频道讨论（技术问题、发版、bug等），按项目维度生成总结并通过TG发送。

频道列表：C0ABR6SNREU(训练站) C0A3TE0EA93(生成站) C0AACJN74SV(多模态打标系统) C0A2KUU6SBT(AI-Labs) C0AQ3A9MZD4(frwclaw) C0AJ88MU73M(训练站核心保障群) C0AHLMSHRHR(生成站应急保障群) C09DX3AG46T(aigf仅关注Ricky模型训练)

格式：#打卡 X月X日 Rishi 工作总结 开头，中文序号，每个项目一段话，结合当天讨论内容，不出现人名，不用emoji，FRWClaw和OpenClaw是同一个东西，没有打卡的项目不需要出现。"""

async def main():
    async with async_session() as db:
        # TG tool
        r = await db.execute(text("SELECT id FROM tools WHERE name = 'send_telegram_message'"))
        row = r.fetchone()
        if not row:
            r = await db.execute(text(
                "INSERT INTO tools (id,name,display_name,description,type,category,enabled,is_default,config) "
                "VALUES (gen_random_uuid(),'send_telegram_message','Send Telegram Message',"
                "'Send message via Telegram bot','builtin','telegram',true,false,"
                "'{\"bot_token\":\"8690408818:AAFqBBYissI4OkyEkSpTaw4yeg3HzmFPnJY\",\"chat_id\":\"6287585643\"}'::jsonb) RETURNING id"))
            tool_id = str(r.fetchone()[0])
            print(f"Created TG tool: {tool_id}")
        else:
            tool_id = str(row[0])
            print(f"TG tool exists: {tool_id}")

        r = await db.execute(text("SELECT id FROM agent_tools WHERE agent_id=:a AND tool_id=:t"), {"a": AGENT_ID, "t": tool_id})
        if not r.fetchone():
            await db.execute(text(
                "INSERT INTO agent_tools (id,agent_id,tool_id,enabled,config) VALUES (gen_random_uuid(),:a,:t,true,"
                "'{\"bot_token\":\"8690408818:AAFqBBYissI4OkyEkSpTaw4yeg3HzmFPnJY\",\"chat_id\":\"6287585643\"}'::jsonb)"),
                {"a": AGENT_ID, "t": tool_id})
            print("Created AgentTool TG")

        # Slack tool
        r = await db.execute(text("SELECT id FROM tools WHERE name = 'slack_read_channel'"))
        row = r.fetchone()
        if not row:
            r = await db.execute(text(
                "INSERT INTO tools (id,name,display_name,description,type,category,enabled,is_default,config) "
                "VALUES (gen_random_uuid(),'slack_read_channel','Read Slack Channel',"
                "'Read messages from Slack channel','builtin','slack',true,false,'{}'::jsonb) RETURNING id"))
            stid = str(r.fetchone()[0])
            print(f"Created Slack tool: {stid}")
        else:
            stid = str(row[0])
            print(f"Slack tool exists: {stid}")

        r = await db.execute(text("SELECT id FROM agent_tools WHERE agent_id=:a AND tool_id=:t"), {"a": AGENT_ID, "t": stid})
        if not r.fetchone():
            await db.execute(text("INSERT INTO agent_tools (id,agent_id,tool_id,enabled) VALUES (gen_random_uuid(),:a,:t,true)"), {"a": AGENT_ID, "t": stid})
            print("Created AgentTool Slack")

        # Triggers
        r = await db.execute(text("SELECT id FROM agent_triggers WHERE agent_id=:a AND name='daily_work_plan'"), {"a": AGENT_ID})
        if not r.fetchone():
            await db.execute(text(
                "INSERT INTO agent_triggers (id,agent_id,name,type,config,reason,is_enabled,cooldown_seconds) "
                "VALUES (gen_random_uuid(),:a,'daily_work_plan','cron',"
                "'{\"expr\":\"0 10 * * *\",\"timezone\":\"Asia/Shanghai\"}'::jsonb,:reason,true,300)"),
                {"a": AGENT_ID, "reason": PLAN_REASON})
            print("Created trigger: daily_work_plan")

        r = await db.execute(text("SELECT id FROM agent_triggers WHERE agent_id=:a AND name='daily_work_summary'"), {"a": AGENT_ID})
        if not r.fetchone():
            await db.execute(text(
                "INSERT INTO agent_triggers (id,agent_id,name,type,config,reason,is_enabled,cooldown_seconds) "
                "VALUES (gen_random_uuid(),:a,'daily_work_summary','cron',"
                "'{\"expr\":\"0 22 * * *\",\"timezone\":\"Asia/Shanghai\"}'::jsonb,:reason,true,300)"),
                {"a": AGENT_ID, "reason": SUMMARY_REASON})
            print("Created trigger: daily_work_summary")

        await db.commit()
        print("All done!")

asyncio.run(main())
