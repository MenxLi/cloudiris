from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from dataclasses import dataclass
import typer
import aiosqlite
import asyncio

from contextlib import asynccontextmanager
from asyncio import Lock
from pathlib import Path
from tqdm import tqdm
import rich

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
    def __init__(self, database_path: Path, buffer_size: int = 10000):
        self._database_path = database_path
        self._buffer: list[ExecuteResult] = []
        self._buffer_size = buffer_size
        self._lock = Lock()
    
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

    async def save_result(self, result: ExecuteResult):
        async with self._lock:
            self._buffer.append(result)

            if len(self._buffer) >= self._buffer_size:
                await self.flush()
        
    async def flush(self):
        print(f"Flushing {len(self._buffer)} results to database...")
        async with aiosqlite.connect(self._database_path) as db:
            # disable transaction for faster inserts
            await db.execute("PRAGMA journal_mode = OFF;")
            await db.executemany("""
                INSERT OR REPLACE INTO results (sample_id, success, code, message) VALUES (?, ?, ?, ?)
            """, [(r.sample_id, r.success, r.code, r.message) for r in self._buffer])
            await db.commit()
            self._buffer.clear()

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.reader = ParquetReader(GLOBAL_CONFIG.data_path)
    app.state.result_db = ResultDatabase(GLOBAL_CONFIG.result_path)
    app.state.bar = tqdm(
        total=app.state.reader.n_rows(), 
        desc="Indexing progress", 
        unit="rec", 
        unit_scale=True,
    )
    await app.state.result_db.init()
    flush_task_id = asyncio.create_task(app.state.result_db.periodic_flush())
    yield
    flush_task_id.cancel()
    await app.state.result_db.flush()
    print("Server is shutting down, flushed results to database.")

app = FastAPI(lifespan=lifespan)
@app.middleware("http")
async def log_non_200_responses(request: Request, call_next):
    response = await call_next(request)
    if response.status_code != 200:
        rich.print(f"Request: {request.method} {request.url} ({response.status_code})" )
    return response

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

class ExecuteResultRequest(BaseModel):
    results: list[ExecuteResult]

@app.post("/results")
async def post_result(request: ExecuteResultRequest):
    result_db: ResultDatabase = app.state.result_db
    for result in request.results:
        await result_db.save_result(result)
    app.state.bar.update(len(request.results))
    return JSONResponse(content={"status": "success"})

typer_app = typer.Typer()
@typer_app.command()
def main(
    host: str = "localhost",
    port: int = 8000,
    data_path: Path = Path("/workspace/limengxun-remote/laion-2b-multi/part-00001-fc82da14-99c9-4ff6-ab6a-ac853ac82819-c000.snappy.parquet"),
    result_path: Path = Path("./data/results.db"),
):
    import uvicorn
    global GLOBAL_CONFIG
    GLOBAL_CONFIG = Config(host, port, data_path, result_path)
    uvicorn.run(app, host=host, port=port, access_log=False)

if __name__ == "__main__":
    typer_app()