print("👋 Script started")

import asyncio
import logging
import websockets
from charger_handler import handle

from database import init_db

logging.basicConfig(level=logging.INFO)

async def main():
    # Initialize DB tables (idempotent)
    await init_db()

    server = await websockets.serve(
        handle,
        host='0.0.0.0',
        port=9000
    )

    print("OCPP backend server is running on ws://localhost:9000")
    
    await server.wait_closed()

if __name__ == '__main__':
    asyncio.run(main())