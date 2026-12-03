import asyncio
import signal

from minidag.settings import Settings
from minidag.worker import Worker


async def main() -> None:
    worker = Worker(Settings.from_env())
    await worker.start()
    print("ready", flush=True)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stop.set)
    loop.add_signal_handler(signal.SIGINT, stop.set)
    try:
        await worker.run(stop)
    finally:
        await worker.close()


if __name__ == "__main__":
    asyncio.run(main())
