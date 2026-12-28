import asyncio
import sys
import os
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def check():
    params = StdioServerParameters(
        command=sys.executable,
        env={"LAKE": os.getenv("LAKE", "data")},
        args=["-m", "ai.mcp.server"],
    )
    async with stdio_client(params) as streams:
        async with ClientSession(*streams) as client:
            await client.initialize()
            assert {t.name for t in (await client.list_tools()).tools} == {
                "ride_metrics",
                "find_docs",
            }
            for name, args, term in [
                ("ride_metrics", {}, "demand"),
                ("find_docs", {"question": "quarantine"}, "data-flow.md"),
            ]:
                result = await client.call_tool(name, args)
                assert not result.isError and term in str(result.content)


if __name__ == "__main__":
    asyncio.run(check())
