"""Minimal quickstart example using FastVC with Pyrogram and NTgCalls."""

import asyncio
from pyrogram import Client
from fastvc import FastVC, check_fastvc_status


async def main() -> None:
    print("fastvc status:", check_fastvc_status())

    app = Client(
        "assistant",
        api_id=123456,
        api_hash="your_api_hash",
        session_string="your_session_string",
    )
    vc = FastVC(app)

    await app.start()
    chat_id = -1001234567890
    stream_url = "https://example.com/audio.webm"

    # Speculatively prejoin while resolving your track URL
    prejoin_task = asyncio.create_task(vc.prejoin(chat_id))
    await vc.warm_stream(stream_url)
    await prejoin_task

    stats = await vc.join_and_play(chat_id, stream_url)
    print("Streaming live:", stats)


if __name__ == "__main__":
    asyncio.run(main())
