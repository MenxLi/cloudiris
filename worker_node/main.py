import asyncio, os
from dataclasses import dataclass, field
from typing import Optional
import httpx
from lfss.api import Client
from .image_fetcher import fetch_image, image_extension_from_mime
from .service_client import IndexClient, JudgeClient
from .protocol import ExecuteResult, ImageData, ImageRecordSimple
from .config import GlobalConfig, load_config
from contextlib import asynccontextmanager
import rich

FetchResult = tuple[ExecuteResult, Optional[ImageData]]
FetchResultWImage = tuple[ExecuteResult, ImageData]

def _process_id():
    return f"{os.getpid()}"

def _fmt_exc(e: Exception) -> str:
    return f"{type(e).__name__}: {repr(e)}"

@dataclass
class GlobalState:
    image_record_queue: asyncio.Queue[ImageRecordSimple] = field(default_factory=lambda: asyncio.Queue(maxsize=1024))
    result_pending_queue: asyncio.Queue[ExecuteResult] = field(default_factory=lambda: asyncio.Queue(maxsize=1024))
    judge_pending_queue: asyncio.Queue[FetchResultWImage] = field(default_factory=lambda: asyncio.Queue(maxsize=1024))
    lfss_upload_queue: asyncio.Queue[FetchResultWImage] = field(default_factory=lambda: asyncio.Queue(maxsize=1024))

    def print_queue_capacity(self):
        percent = []
        for q in [self.image_record_queue, self.result_pending_queue, self.judge_pending_queue, self.lfss_upload_queue]:
            percent.append(f"{q.qsize()}/{q.maxsize} ({q.qsize()/q.maxsize:.1%})")
        rich.print(f"[{_process_id()}] Queue capacities: {percent[0]} | {percent[1]} | {percent[2]} | {percent[3]}")

def build_state(config: GlobalConfig) -> GlobalState:
    return GlobalState(
        image_record_queue=asyncio.Queue(maxsize=config.image_record_queue_size),
        result_pending_queue=asyncio.Queue(maxsize=config.result_pending_queue_size),
        judge_pending_queue=asyncio.Queue(maxsize=config.judge_pending_queue_size),
        lfss_upload_queue=asyncio.Queue(maxsize=config.lfss_upload_queue_size),
    )

@asynccontextmanager
async def http_client_context():
    limits = httpx.Limits(max_connections=128, max_keepalive_connections=64)
    timeout = httpx.Timeout(connect=5.0, read=10.0, write=10.0, pool=5.0)
    async with httpx.AsyncClient(limits=limits, timeout=timeout, follow_redirects=True) as client:
        yield client

# this is the hot path for judge_node, we want to minimize latency here
async def index_task(client: httpx.AsyncClient, state: GlobalState, config: GlobalConfig):
    n_failed = 0
    index_client = IndexClient(client, config.index_service_url)
    while True:
        try:
            queue_fill_ratio = state.image_record_queue.qsize() / state.image_record_queue.maxsize
            if queue_fill_ratio >= config.index_high_watermark:
                await asyncio.sleep(config.index_idle_sleep)
                continue

            free_slots = state.image_record_queue.maxsize - state.image_record_queue.qsize()
            if free_slots <= 0:
                await asyncio.sleep(config.index_idle_sleep)
                continue

            fetch_count = min(config.index_batch_size, free_slots)
            records = await index_client.get_next(count=fetch_count)
            for _, record in enumerate(records, start=1):
                await state.image_record_queue.put(record)
                await asyncio.sleep(0)
            n_failed = 0  # Reset failure count on success
        except Exception as e:
            rich.print(f"[{_process_id()}] Error fetching records: {_fmt_exc(e)}, will retry.")
            n_failed += 1
            await asyncio.sleep(min(2 ** n_failed, 60))  # Exponential backoff with a max of 60 seconds

_fetch_success_rate = 0.5
_fetch_success_next_print = 256
_fetch_prev_print_time = 0.0
async def fetch_task(client: httpx.AsyncClient, state: GlobalState, _: GlobalConfig):
    _fetch_success_ma_alpha = 0.95
    while True:
        record = await state.image_record_queue.get()
        exec_res, img_data = await fetch_image(client, record["sample_id"], record["url"])
        if img_data is None:
            await state.result_pending_queue.put(exec_res)
        else:
            await state.judge_pending_queue.put((exec_res, img_data))
        
        # visualize start ========
        global _fetch_success_rate, _fetch_success_next_print, _fetch_prev_print_time
        _fetch_success_rate = _fetch_success_ma_alpha * _fetch_success_rate + (1 - _fetch_success_ma_alpha) * (1.0 if img_data is not None else 0.0)
        _fetch_success_next_print -= 1
        if _fetch_success_next_print <= 0:
            _time_delta = asyncio.get_event_loop().time() - _fetch_prev_print_time
            _fetch_prev_print_time = asyncio.get_event_loop().time()
            rich.print(f"[{_process_id()}] Fetch success rate: {_fetch_success_rate:.2%}, time of this fetch group: {_time_delta:.2f}s")
            _fetch_success_next_print = 100
        # visualize end ==========

        state.image_record_queue.task_done()
        await asyncio.sleep(0)

async def result_upload_task(client: httpx.AsyncClient, state: GlobalState, config: GlobalConfig):
    n_failed = 0
    batch: list[ExecuteResult] = []
    index_client = IndexClient(client, config.index_service_url)
    while True:
        try:
            if len(batch) < config.result_upload_batch_size:
                result = await asyncio.wait_for(state.result_pending_queue.get(), timeout=config.result_upload_wait_timeout)
                batch.append(result)
                continue
        except asyncio.TimeoutError:
            pass

        if not batch:
            continue

        try:
            await index_client.post_results(batch)
            for _ in batch:
                state.result_pending_queue.task_done()
            batch.clear()
            n_failed = 0
        except Exception as e:
            rich.print(f"[{_process_id()}] Error uploading results: {_fmt_exc(e)}, will retry. Batch size: {len(batch)}, ids: {[result['sample_id'] for result in batch[:3]]}...")
            n_failed += 1
            await asyncio.sleep(min(2 ** n_failed, 60))  # Exponential backoff

async def judge_task(client: httpx.AsyncClient, state: GlobalState, config: GlobalConfig):
    n_failed = 0
    batch: list[FetchResultWImage] = []
    judge_client = JudgeClient(client, config.judge_service_url)
    while True:
        try:
            if len(batch) < config.judge_batch_size:
                first_item = await asyncio.wait_for(state.judge_pending_queue.get(), timeout=config.judge_wait_timeout)
                batch.append(first_item)
                continue
        except asyncio.TimeoutError:
            pass

        if not batch:
            continue

        try:
            image_bytes = [item[1].transport_data for item in batch]
            classifications = await judge_client.classify(image_bytes)
            for (exec_res, img_data), is_valid in zip(batch, classifications):
                if not is_valid:
                    await state.result_pending_queue.put(exec_res)
                else:
                    await state.lfss_upload_queue.put((exec_res, img_data))
            for _ in batch:
                state.judge_pending_queue.task_done()
            batch.clear()
            n_failed = 0
        except Exception as e:
            rich.print(f"[{_process_id()}] Error in judge_task: {_fmt_exc(e)}, will retry. Batch size: {len(batch)}, ids: {[item[0]['sample_id'] for item in batch[:3]]}...")
            n_failed += 1
            await asyncio.sleep(min(2 ** n_failed, 60))  # Exponential backoff

async def lfss_upload_task(client: httpx.AsyncClient, state: GlobalState, config: GlobalConfig):
    n_failed = 0
    with Client().session() as lfss_client: 
        index_client = IndexClient(client, config.index_service_url)
        while True:
            exec_res, img_data = await state.lfss_upload_queue.get()
            file_extension = image_extension_from_mime(img_data.mime_type)

            while True:
                try:
                    full_record = await index_client.get_record(exec_res['sample_id'])

                    image_filename = f"{config.lfss_upload_dir}{exec_res['sample_id']}.{file_extension}"
                    record_filename = f"{config.lfss_upload_dir}{exec_res['sample_id']}.json"

                    await asyncio.to_thread(lfss_client.put, image_filename, img_data.data, conflict = 'overwrite')
                    if full_record is not None:
                        await asyncio.to_thread(lfss_client.put_json, record_filename, full_record, conflict = 'overwrite')     # type: ignore

                    await index_client.post_results([exec_res])

                    n_failed = 0
                    state.lfss_upload_queue.task_done()
                    break

                except Exception as e:
                    rich.print(f"[{_process_id()}] Error uploading to LFSS: {_fmt_exc(e)}, will retry. Sample ID: {exec_res['sample_id']}")
                    n_failed += 1
                    await asyncio.sleep(min(2 ** n_failed, 60))  # Exponential backoff

async def main():

    config = load_config()
    state = build_state(config)

    async with http_client_context() as client:
        tasks = []
        for _ in range(config.n_index_workers):
            tasks.append(asyncio.create_task(index_task(client, state, config)))
        for _ in range(config.n_fetch_workers):
            tasks.append(asyncio.create_task(fetch_task(client, state, config)))
        for _ in range(config.n_judge_workers):
            tasks.append(asyncio.create_task(judge_task(client, state, config)))
        for _ in range(config.n_result_upload_workers):
            tasks.append(asyncio.create_task(result_upload_task(client, state, config)))
        for _ in range(config.n_lfss_upload_workers):
            tasks.append(asyncio.create_task(lfss_upload_task(client, state, config)))

        async def print_queue_status():
            while True:
                state.print_queue_capacity()
                await asyncio.sleep(5)

        tasks.append(asyncio.create_task(print_queue_status()))
        await asyncio.gather(*tasks)

if __name__ == "__main__":
    import multiprocessing as mp
    import argparse

    parser = argparse.ArgumentParser(description="Worker node for distributed crawler")
    parser.add_argument("-j", "--jobs", type=int, default=None, help="Number of parallel processes to run")
    args = parser.parse_args()

    n_jobs = args.jobs if args.jobs is not None else mp.cpu_count() 
    rich.print(f"============== Starting worker node with {n_jobs} parallel processes ==============")
    procs = [
        mp.Process(target=lambda: asyncio.run(main()), daemon=True)
        for _ in range(n_jobs)
    ]
    for p in procs:
        p.start()
    
    for p in procs:
        p.join()