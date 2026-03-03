from pathlib import Path
import aiosqlite
import asyncio
from pydantic import BaseModel

class ExecuteResult(BaseModel):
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
    
    async def periodic_flush(self, interval: float = 60.0):
        while True:
            await asyncio.sleep(interval)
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
        print(f"Flushing {len(self._buffer)} results to database...")
        async with aiosqlite.connect(self._database_path) as db:
            await db.execute("PRAGMA journal_mode = MEMORY")
            await db.executemany("""
                INSERT OR REPLACE INTO results (sample_id, success, code, message) VALUES (?, ?, ?, ?)
            """, [(r.sample_id, r.success, r.code, r.message) for r in self._buffer])
            await db.commit()
            self._buffer.clear()
