from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from dataclasses import dataclass
import typer
import aiosqlite

from contextlib import asynccontextmanager
from asyncio import Lock
from pathlib import Path

from .parquet_lib import ParquetReader

@dataclass
class Config:
    host: str
    port: int
    data_path: Path
    result_path: Path
GLOBAL_CONFIG: Config

class ExecuteResult(BaseModel):
    sample_id: str
    success: bool
    code: int
    message: str

class ResultDatabase:
    def __init__(self, database_path: Path, buffer_size: int = 1000):
        self._database_path = database_path
        self._buffer: list[ExecuteResult] = []
        self._buffer_size = buffer_size
        self._lock = Lock()
    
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

    async def save_result(self, result: ExecuteResult):
        async with self._lock:
            self._buffer.append(result)

            if len(self._buffer) >= self._buffer_size:
                await self.flush()
        
    async def flush(self):
        async with aiosqlite.connect(self._database_path) as db:
            await db.executemany("""
                INSERT OR REPLACE INTO results (sample_id, success, code, message) VALUES (?, ?, ?, ?)
            """, [(r.sample_id, r.success, r.code, r.message) for r in self._buffer])
            await db.commit()
            self._buffer.clear()

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.reader = ParquetReader(GLOBAL_CONFIG.data_path)
    app.state.result_db = ResultDatabase(GLOBAL_CONFIG.result_path)
    await app.state.result_db.init()
    yield
    await app.state.result_db.flush()
    print("Server is shutting down, flushed results to database.")

app = FastAPI(lifespan=lifespan)

@app.get("/next")
async def get_next(count: int = 1):
    reader: ParquetReader = app.state.reader
    records = await reader.get_next(count)
    simplified_records = [{"sample_id": r["sample_id"], "url": r["url"]} for r in records]
    return JSONResponse(content=simplified_records)

@app.get("/record/{sample_id}")
async def get_record(sample_id: str):
    reader: ParquetReader = app.state.reader
    record = await reader.get_record(sample_id)
    if record is None:
        return JSONResponse(content={"error": "Record not found"}, status_code=404)
    return JSONResponse(content=record)

@app.post("/result")
async def post_result(result: ExecuteResult):
    result_db: ResultDatabase = app.state.result_db
    await result_db.save_result(result)
    return JSONResponse(content={"status": "success"})

typer_app = typer.Typer()
@typer_app.command()
def main(
    host: str = "localhost",
    port: int = 12871,
    data_path: Path = Path("/workspace/limengxun/Data/laion-5b/OpenDataLab___LAION-5B/raw/laion2b-en/part-00009-5114fd87-297e-42b0-9d11-50f1df323dfa-c000.snappy.parquet"),
    result_path: Path = Path("./results.db"),
):
    import uvicorn
    global GLOBAL_CONFIG
    GLOBAL_CONFIG = Config(host, port, data_path, result_path)
    uvicorn.run(app, host=host, port=port)

if __name__ == "__main__":
    typer_app()