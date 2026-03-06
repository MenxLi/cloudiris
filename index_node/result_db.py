from pathlib import Path
import aiosqlite
import asyncio
import time
from pydantic import BaseModel

class ExecuteResult(BaseModel):
    chunk_id: str
    sample_id: str
    success: bool
    code: int
    message: str

class ResultDatabase:
    def __init__(self, database_path: Path, buffer_size: int = 10000):
        self._database_path = database_path
        self._buffer: list[ExecuteResult] = []
        self._buffer_size = buffer_size
        self._lock = asyncio.Lock()
        self._flush_done = asyncio.Event()
        self._flush_done.set()
        self._last_flush_time = time.monotonic()
        self._flush_idle_interval = 5.0
        self._is_flushing = False
    
    @property
    def is_flushing(self):
        return self._is_flushing

    @property
    def buffered_count(self) -> int:
        return len(self._buffer)

    async def wait_for_flush(self):
        await self._flush_done.wait()

    async def periodic_flush(self, interval: float = 60.0):
        while True:
            await asyncio.sleep(self._flush_idle_interval)
            if time.monotonic() - self._last_flush_time >= interval:
                await self.flush()
    
    async def init(self):
        self._database_path.parent.mkdir(parents=True, exist_ok=True)
        async with aiosqlite.connect(self._database_path) as db:
            await db.execute("""
                CREATE TABLE IF NOT EXISTS results (
                    sample_id TEXT PRIMARY KEY,
                    success BOOLEAN,
                    code INTEGER,
                    message TEXT
                )
            """)
            await db.commit()

    async def save_results(self, results: list[ExecuteResult]):
        batch_to_flush: list[ExecuteResult] | None = None
        async with self._lock:
            self._buffer.extend(results)

            if len(self._buffer) >= self._buffer_size and not self._is_flushing:
                batch_to_flush = self._start_flush_locked()

        if batch_to_flush is not None:
            await self._write_batch(batch_to_flush)
        
    async def flush(self):
        while True:
            batch_to_flush: list[ExecuteResult] | None = None
            wait_for_flush = False

            async with self._lock:
                if self._is_flushing:
                    wait_for_flush = True
                else:
                    batch_to_flush = self._start_flush_locked()
                    if batch_to_flush is None:
                        return

            if wait_for_flush:
                await self._flush_done.wait()
                continue

            if batch_to_flush is None:
                continue

            await self._write_batch(batch_to_flush)

    def _start_flush_locked(self) -> list[ExecuteResult] | None:
        if not self._buffer:
            return None

        self._is_flushing = True
        self._flush_done.clear()
        batch = self._buffer
        self._buffer = []
        return batch

    async def _write_batch(self, batch: list[ExecuteResult]):
        flush_started_at = time.monotonic()
        try:
            async with aiosqlite.connect(self._database_path) as db:
                await db.execute("PRAGMA journal_mode = MEMORY")
                await db.executemany("""
                    INSERT OR REPLACE INTO results (sample_id, success, code, message) VALUES (?, ?, ?, ?)
                """, [(r.sample_id, r.success, r.code, r.message) for r in batch])
                await db.commit()

            flush_duration = time.monotonic() - flush_started_at
            if flush_duration >= 2.0:
                print(
                    f"[result_db] flush completed path={self._database_path.name} "
                    f"batch={len(batch)} duration={flush_duration:.2f}s"
                )

            async with self._lock:
                self._last_flush_time = time.monotonic()
                self._is_flushing = False
                self._flush_done.set()
        except Exception:
            flush_duration = time.monotonic() - flush_started_at
            print(
                f"[result_db] flush failed path={self._database_path.name} "
                f"batch={len(batch)} duration={flush_duration:.2f}s"
            )
            async with self._lock:
                self._buffer = batch + self._buffer
                self._is_flushing = False
                self._flush_done.set()
            raise


class ResultDatabaseReplicated:
    def __init__(self, database_paths: list[Path], buffer_size: int = 10000):
        if not database_paths:
            raise ValueError("database_paths must contain at least one path")
        self._databases = [ResultDatabase(path, buffer_size) for path in database_paths]
        self._save_index = -1
        self._index_lock = asyncio.Lock()
        self._last_all_flushing_log = 0.0
    
    async def init(self):
        await asyncio.gather(*(db.init() for db in self._databases))
    
    async def save_results(self, results: list[ExecuteResult]):
        db = await self._pick_database()
        await db.save_results(results)

    async def _pick_database(self) -> ResultDatabase:
        db_count = len(self._databases)
        while True:
            wait_databases: list[ResultDatabase] = []
            async with self._index_lock:
                for _ in range(db_count):
                    self._save_index = (self._save_index + 1) % db_count
                    candidate = self._databases[self._save_index]
                    if not candidate.is_flushing:
                        return candidate
                    wait_databases.append(candidate)

            now = time.monotonic()
            if now - self._last_all_flushing_log >= 5.0:
                self._last_all_flushing_log = now
                state = ", ".join(
                    f"{db._database_path.name}:buffer={db.buffered_count}"
                    for db in wait_databases
                )
                print(f"[result_db] all replicas flushing; waiting for availability ({state})")

            wait_tasks = [asyncio.create_task(db.wait_for_flush()) for db in wait_databases]
            done, pending = await asyncio.wait(wait_tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            await asyncio.gather(*done, return_exceptions=True)
    
    async def flush_all(self):
        await asyncio.gather(*(db.flush() for db in self._databases))
    
    async def periodic_flush_all(self, interval: float = 120.0) -> list[asyncio.Task]:
        return [asyncio.create_task(db.periodic_flush(interval)) for db in self._databases]
    
    async def merge_to_single_db(self, target_path: Path, remove_source: bool = False):
        print(f"Merging replicated databases into single database at {target_path}...")
        await self.flush_all()   # make sure all buffers are flushed before merging

        target_db = ResultDatabase(target_path)
        await target_db.init()

        for db in self._databases:
            print(f"Merging from source database: {db._database_path}...")
            await db.flush()   # ensure source db is flushed before reading
            async with aiosqlite.connect(db._database_path) as source_conn:
                async with source_conn.execute("SELECT sample_id, success, code, message FROM results") as cursor:
                    batch = []
                    async for row in cursor:
                        batch.append(ExecuteResult(chunk_id="", sample_id=row[0], success=bool(row[1]), code=row[2], message=row[3]))
                        if len(batch) >= 1000:
                            await target_db.save_results(batch)
                            batch.clear()
                    if batch:
                        await target_db.save_results(batch)

            if remove_source:
                db._database_path.unlink()

        await target_db.flush()
        print("Merging completed.")