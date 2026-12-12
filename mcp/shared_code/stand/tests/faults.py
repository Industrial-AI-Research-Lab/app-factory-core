"""A tiny TCP proxy that sits between a service and one dependency and misbehaves on demand.

Modes (change at any time with `proxy.mode = ...`):

* `pass`       forward everything unchanged;
* `delay`      forward, but hold every chunk for `proxy.delay` seconds (a slow dependency);
* `blackhole`  accept the connection and never answer (a dependency that hangs);
* `close`      accept and close at once (a dependency that is up but drops requests).
"""

import asyncio
import threading


class FaultProxy:
    def __init__(self, target_host: str, target_port: int, bind: str = "127.0.0.1"):
        self.target, self.bind = (target_host, target_port), bind
        self.mode, self.delay, self.port = "pass", 0.0, 0
        self._loop = asyncio.new_event_loop()
        self._server = None
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self):
        self._thread.start()
        self._ready.wait(10)
        return self

    def __exit__(self, *exc):
        asyncio.run_coroutine_threadsafe(self._shutdown(), self._loop).result(10)
        self._loop.call_soon_threadsafe(self._loop.stop)  # only after the result is delivered
        self._thread.join(5)

    async def _shutdown(self):
        """Cancel open connections (hung ones never finish by themselves) before the loop stops."""
        self._server.close()
        current = asyncio.current_task()
        tasks = [task for task in asyncio.all_tasks() if task is not current]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _run(self):
        asyncio.set_event_loop(self._loop)
        self._server = self._loop.run_until_complete(asyncio.start_server(self._handle, self.bind, 0))
        self.port = self._server.sockets[0].getsockname()[1]
        self._ready.set()
        self._loop.run_forever()
        self._server.close()

    def set_mode(self, mode: str, delay: float = 0.0):
        self.mode, self.delay = mode, delay

    async def _pipe(self, reader, writer):
        try:
            while chunk := await reader.read(65536):
                if self.mode == "delay":
                    await asyncio.sleep(self.delay)
                writer.write(chunk)
                await writer.drain()
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            writer.close()

    async def _handle(self, client_reader, client_writer):
        if self.mode == "close":
            client_writer.close()
            return
        if self.mode == "blackhole":
            try:
                await asyncio.sleep(3600)
            finally:
                client_writer.close()
            return
        try:
            up_reader, up_writer = await asyncio.open_connection(*self.target)
        except OSError:
            client_writer.close()
            return
        await asyncio.gather(self._pipe(client_reader, up_writer), self._pipe(up_reader, client_writer))
