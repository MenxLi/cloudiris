from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from dataclasses import dataclass
import typer
import asyncio
import psutil
import signal, os

from contextlib import asynccontextmanager
from pathlib import Path
from tqdm import tqdm
import rich

from .parquet_lib import ParquetReader
# import contextlib
# from pydantic import BaseModel
# from .result_db import ResultDatabaseReplicated, ExecuteResult

@dataclass
class Config:
    host: str
    port: int
    data_path: Path
    result_path: Path
    result_buffer_size: int
    start_from: float   # Optional fraction to start indexing from, default to 0.0 (the beginning of the dataset)
    result_db_replica: int = 5   # Number of replicated databases for concurrent writes

GLOBAL_CONFIG: Config
NO_MORE_RECORDS_FLAG = False
SHUTDOWN_SCHEDULED = False

@asynccontextmanager
async def lifespan(app: FastAPI):
    reader = ParquetReader(GLOBAL_CONFIG.data_path)
    bar = tqdm(
        total=reader.n_rows(), 
        desc="Indexing progress", 
        unit="rec", 
        unit_scale=True,
        smoothing=0.1,
    )

    if GLOBAL_CONFIG.start_from > 0.0:
        rich.print(f"Seeking to {GLOBAL_CONFIG.start_from:.2%} of the dataset...")
        start_index = await reader.progress(GLOBAL_CONFIG.start_from)
        bar.update(start_index)
        rich.print(f"Starting from {GLOBAL_CONFIG.start_from:.2%} ({start_index} records)")

    app.state.bar = bar
    app.state.reader = reader
    # db_replicate_paths = [
    #     GLOBAL_CONFIG.result_path.parent / f"{GLOBAL_CONFIG.result_path.stem}_replica_{idx}.db" 
    #     for idx in range(GLOBAL_CONFIG.result_db_replica)
    #     ]
    # app.state.result_db = ResultDatabaseReplicated(
    #     db_replicate_paths,
    #     buffer_size = GLOBAL_CONFIG.result_buffer_size
    #     )

    # await app.state.result_db.init()
    # flush_task_ids = await app.state.result_db.periodic_flush_all()
    yield
    # for task_id in flush_task_ids:
    #     task_id.cancel()
    # with contextlib.suppress(asyncio.CancelledError):
    #     await asyncio.gather(*flush_task_ids)
    # await app.state.result_db.flush_all()
    # await app.state.result_db.merge_to_single_db(GLOBAL_CONFIG.result_path, remove_source=True)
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
    global NO_MORE_RECORDS_FLAG, SHUTDOWN_SCHEDULED
    if NO_MORE_RECORDS_FLAG:
        # trigger exponential backoff for agents 
        # to reduce load on the server when no more records are available
        return JSONResponse(content=[], status_code=503)

    reader: ParquetReader = app.state.reader
    records = await reader.get_next(count)
    parquet_stem = GLOBAL_CONFIG.data_path.stem

    app.state.bar.update(len(records))
    app.state.bar.set_postfix({
        "CHUNK": parquet_stem[:12],
        "MEM": f"{psutil.Process().memory_info().rss / 1024**2:.2f} MB",
        })

    simplified_records = [{"sample_id": r["sample_id"], "chunk_id": parquet_stem, "url": r["url"]} for r in records]

    if not simplified_records:
        # exit for ochestrator to start a new index_node
        NO_MORE_RECORDS_FLAG = True
        print("No more records to process, waiting for 10 seconds before shutdown...")
        # save a finish flag file to signal the orchestrator
        with open(GLOBAL_CONFIG.result_path.parent / (GLOBAL_CONFIG.result_path.stem + "_finished.flag"), "w") as f:
            f.write("finished")
        if not SHUTDOWN_SCHEDULED:
            SHUTDOWN_SCHEDULED = True
            await asyncio.sleep(10)
            print("Exiting...")
            os.kill(os.getpid(), signal.SIGTERM)

    return JSONResponse(content=simplified_records)

@app.get("/record/{sample_id}")
async def get_record(sample_id: str):
    reader: ParquetReader = app.state.reader
    record = await reader.get_record(sample_id)
    if record is None:
        return JSONResponse(content={"error": "Record not found"}, status_code=404)
    return JSONResponse(content=record)

# class ExecuteResultRequest(BaseModel):
#     results: list[ExecuteResult]

# @app.post("/results")
# async def post_result(request: ExecuteResultRequest):
#     result_db: ResultDatabaseReplicated = app.state.result_db
#     res_len = len(request.results)
#     success_rate = sum(r.success for r in request.results) / res_len if res_len > 0 else 0.0
#     app.state.success_rate_ma.update(success_rate, res_len)
#     app.state.bar.update(res_len)
#     app.state.bar.set_postfix({
#         "CHUNK": request.results[0].chunk_id[:12] if res_len > 0 else "N/A",
#         "SUCCESS_RATE": f"{app.state.success_rate_ma.get():.2f}", 
#         "MEM": f"{psutil.Process().memory_info().rss / 1024**2:.2f} MB",
#         })
#     await result_db.save_results(request.results)
#     return JSONResponse(content={"status": "success"})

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