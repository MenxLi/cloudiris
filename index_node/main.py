from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from dataclasses import dataclass
import typer
import asyncio
import psutil

from contextlib import asynccontextmanager
from pathlib import Path
from tqdm import tqdm
import rich

from .parquet_lib import ParquetReader
from .result_db import ResultDatabaseReplicated, ExecuteResult

@dataclass
class Config:
    host: str
    port: int
    data_path: Path
    result_path: Path
    result_buffer_size: int
    start_from: float   # Optional fraction to start indexing from, default to 0.0 (the beginning of the dataset)

GLOBAL_CONFIG: Config

@asynccontextmanager
async def lifespan(app: FastAPI):
    reader = ParquetReader(GLOBAL_CONFIG.data_path)
    bar = tqdm(
        total=reader.n_rows(), 
        desc="Indexing progress", 
        unit="rec", 
        unit_scale=True,
    )

    if GLOBAL_CONFIG.start_from > 0.0:
        rich.print(f"Seeking to {GLOBAL_CONFIG.start_from:.2%} of the dataset...")
        start_index = await reader.progress(GLOBAL_CONFIG.start_from)
        bar.update(start_index)
        rich.print(f"Starting from {GLOBAL_CONFIG.start_from:.2%} ({start_index} records)")

    app.state.bar = bar
    app.state.reader = reader
    app.state.result_db = ResultDatabaseReplicated(
        [GLOBAL_CONFIG.result_path] * 3,    # 3 replication
        buffer_size = GLOBAL_CONFIG.result_buffer_size
        )

    await app.state.result_db.init()
    flush_task_ids = await app.state.result_db.periodic_flush_all()
    yield
    for task_id in flush_task_ids:
        task_id.cancel()
    await app.state.result_db.flush_all()
    print("Server is shutting down, flushed results to database.")

app = FastAPI(
    lifespan=lifespan, 
    docs_url=None,
    redoc_url=None,
    )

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
    result_db: ResultDatabaseReplicated = app.state.result_db
    res_len = len(request.results)
    await result_db.save_results(request.results)
    app.state.bar.update(res_len)
    app.state.bar.set_postfix({"MEM": f"{psutil.Process().memory_info().rss / 1024**2:.2f} MB"})
    return JSONResponse(content={"status": "success"})

typer_app = typer.Typer()
@typer_app.command()
def main(
    host: str = "localhost",
    port: int = 8000,
    data_path: Path = Path("/workspace/limengxun-remote/laion-2b-multi/part-00001-fc82da14-99c9-4ff6-ab6a-ac853ac82819-c000.snappy.parquet"),
    result_path: Path = Path("./data/results.db"),
    result_buffer_size: int = 10000,
    start_from: float = 0.0,
):
    import uvicorn
    global GLOBAL_CONFIG, app
    GLOBAL_CONFIG = Config(
        host, port, data_path, 
        result_path, result_buffer_size, 
        start_from=start_from
        )
    uvicorn.run(app, host=host, port=port, access_log=False)

if __name__ == "__main__":
    typer_app()