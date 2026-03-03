from pathlib import Path
import aiosqlite
import asyncio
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
        self._last_flush_time = asyncio.get_event_loop().time()
        self._flush_idle_interval = 5.0

    async def periodic_flush(self, interval: float = 60.0):
        while True:
            await asyncio.sleep(self._flush_idle_interval)
            if asyncio.get_event_loop().time() - self._last_flush_time >= interval:
                await self.flush()
    
    async def init(self):
        self._database_path.parent.mkdir(exist_ok=True)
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
        async with self._lock:
            self._buffer.extend(results)

            if len(self._buffer) >= self._buffer_size:
                await self.flush()
        
    async def flush(self):
        if not self._buffer:
            return
        # print(f"Flushing {len(self._buffer)} results to database...")
        async with aiosqlite.connect(self._database_path) as db:
            await db.execute("PRAGMA journal_mode = MEMORY")
            await db.executemany("""
                INSERT OR REPLACE INTO results (sample_id, success, code, message) VALUES (?, ?, ?, ?)
            """, [(r.sample_id, r.success, r.code, r.message) for r in self._buffer])
            await db.commit()
            self._buffer.clear()
            self._last_flush_time = asyncio.get_event_loop().time()


class ResultDatabaseReplicated:
    def __init__(self, database_paths: list[Path], buffer_size: int = 10000):
        self._databases = [ResultDatabase(path, buffer_size) for path in database_paths]
        self._save_index = 0
    
    async def init(self):
        await asyncio.gather(*(db.init() for db in self._databases))
    
    async def save_results(self, results: list[ExecuteResult]):
        # load balance by round-robin across multiple databases
        db = self._databases[self._save_index]
        await db.save_results(results)
        self._save_index = (self._save_index + 1) % len(self._databases)
    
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