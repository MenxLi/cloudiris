import asyncio
from dataclasses import dataclass
from typing import Optional
import httpx
from lfss.api import Client
import json, os
from .image_fetcher import fetch_image, image_extension_from_mime
from .service_client import IndexClient, JudgeClient
from .protocol import ExecuteResult, ImageData, ImageRecordSimple
import rich

FetchResult = tuple[ExecuteResult, Optional[ImageData]]
FetchResultWImage = tuple[ExecuteResult, ImageData]

@dataclass
class GlobalState:
    image_record_queue: asyncio.Queue[ImageRecordSimple] = asyncio.Queue(maxsize=1024)
    fetch_res_queue: asyncio.Queue[FetchResult] = asyncio.Queue(maxsize=1024)
    result_pending_queue: asyncio.Queue[ExecuteResult] = asyncio.Queue(maxsize=1024)
    judge_pending_queue: asyncio.Queue[FetchResultWImage] = asyncio.Queue(maxsize=1024)
    lfss_upload_queue: asyncio.Queue[FetchResultWImage] = asyncio.Queue(maxsize=1024)

    def print_queue_capacity(self):
        percent = []
        for q in [self.image_record_queue, self.fetch_res_queue, self.result_pending_queue, self.judge_pending_queue, self.lfss_upload_queue]:
            percent.append(f"{q.qsize()}/{q.maxsize} ({q.qsize()/q.maxsize:.1%})")
        rich.print(f"Queue capacities: {percent[0]} | {percent[1]} | {percent[2]} | {percent[3]} | {percent[4]}")

@dataclass
class GlobalConfig:
    n_index_workers: int = 2
    index_service_url: str = "http://localhost:8000"
    index_batch_size: int = 64

    n_fetch_workers: int = 16

    n_judge_workers: int = 2
    judge_service_url: str = "http://localhost:8001"
    judge_batch_size: int = 16
    judge_wait_timeout: float = 5.0

    n_result_upload_workers: int = 2
    result_upload_batch_size: int = 32
    result_upload_wait_timeout: float = 5.0

    n_lfss_upload_workers: int = 2
    lfss_upload_dir: str = "d_crawler/images/"

async def index_task(state: GlobalState, config: GlobalConfig):
    n_failed = 0
    async with httpx.AsyncClient() as client:
        index_client = IndexClient(client, config.index_service_url)
        while True:
            try:
                records = await index_client.get_next(count=config.index_batch_size)
                for record in records:
                    await state.image_record_queue.put(record)
                n_failed = 0  # Reset failure count on success
            except Exception as e:
                print(f"Error fetching records: {e}")
                n_failed += 1
                await asyncio.sleep(min(2 ** n_failed, 60))  # Exponential backoff with a max of 60 seconds

_fetch_success_rate = 0.5
_fetch_success_next_print = 256
async def fetch_task(state: GlobalState, _: GlobalConfig):
    _fetch_success_ma_alpha = 0.95
    async with httpx.AsyncClient() as client:
        while True:
            record = await state.image_record_queue.get()
            exec_res, img_data = await fetch_image(client, record["sample_id"], record["url"])
            if img_data is None:
                await state.result_pending_queue.put(exec_res)
            else:
                await state.judge_pending_queue.put((exec_res, img_data))
            
            # visualize start ========
            global _fetch_success_rate, _fetch_success_next_print
            _fetch_success_rate = _fetch_success_ma_alpha * _fetch_success_rate + (1 - _fetch_success_ma_alpha) * (1.0 if img_data is not None else 0.0)
            _fetch_success_next_print -= 1
            if _fetch_success_next_print <= 0:
                rich.print(f"Fetch success rate: {_fetch_success_rate:.2%}")
                _fetch_success_next_print = 100
            # visualize end ==========

            state.image_record_queue.task_done()

async def result_upload_task(state: GlobalState, config: GlobalConfig):
    n_failed = 0
    batch: list[ExecuteResult] = []
    async with httpx.AsyncClient() as client:
        index_client = IndexClient(client, config.index_service_url)
        while True:
            try:
                result = await asyncio.wait_for(state.result_pending_queue.get(), timeout=config.result_upload_wait_timeout)
                batch.append(result)
                state.result_pending_queue.task_done()
                if len(batch) < config.result_upload_batch_size:
                    continue
            except asyncio.TimeoutError:
                pass

            if not batch:
                continue

            try:
                await index_client.post_results(batch)
                n_failed = 0
            except Exception as e:
                print(f"Error uploading results: {e}, will retry. Batch size: {len(batch)}")
                for res in batch:
                    await state.result_pending_queue.put(res)
                n_failed += 1
                await asyncio.sleep(min(2 ** n_failed, 60))  # Exponential backoff
            finally:
                batch.clear()  # Clear batch to avoid duplicate uploads in case of error

async def judge_task(state: GlobalState, config: GlobalConfig):
    n_failed = 0
    batch: list[FetchResultWImage] = []
    async with httpx.AsyncClient() as client:
        judge_client = JudgeClient(client, config.judge_service_url)
        while True:
            try:
                first_item = await asyncio.wait_for(state.judge_pending_queue.get(), timeout=config.judge_wait_timeout)
                batch.append(first_item)
                state.judge_pending_queue.task_done()
                if len(batch) < config.judge_batch_size:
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
                n_failed = 0
            except Exception as e:
                print(f"Error in judge_task: {e}, will retry. Batch size: {len(batch)}")
                for item in batch:
                    await state.judge_pending_queue.put(item)
                n_failed += 1
                await asyncio.sleep(min(2 ** n_failed, 60))  # Exponential backoff
            finally:                
                batch.clear()

async def lfss_upload_task(state: GlobalState, config: GlobalConfig):
    n_failed = 0
    with Client().session() as lfss_client: 
        async with httpx.AsyncClient() as httpx_client:
            index_client = IndexClient(httpx_client, config.index_service_url)
            while True:
                exec_res, img_data = await state.lfss_upload_queue.get()
                file_extension = image_extension_from_mime(img_data.mime_type)

                try:
                    full_record = await index_client.get_record(exec_res['sample_id'])

                    image_filename = f"{config.lfss_upload_dir}{exec_res['sample_id']}.{file_extension}"
                    record_filename = f"{config.lfss_upload_dir}{exec_res['sample_id']}.json"

                    await asyncio.to_thread(lfss_client.put, image_filename, img_data.transport_data, conflict = 'overwrite')
                    if full_record is not None:
                        await asyncio.to_thread(lfss_client.put_json, record_filename, full_record, conflict = 'overwrite')     # type: ignore

                    await index_client.post_results([exec_res]) # may accumulate?

                    n_failed = 0

                except Exception as e:
                    print(f"Error uploading to LFSS: {e}, will retry. Sample ID: {exec_res['sample_id']}")
                    await state.lfss_upload_queue.put((exec_res, img_data))
                    n_failed += 1
                    await asyncio.sleep(min(2 ** n_failed, 60))  # Exponential backoff
                
                finally:
                    state.lfss_upload_queue.task_done()

async def main():
    state = GlobalState()

    __this_dir = os.path.dirname(os.path.abspath(__file__))
    config_file = os.path.join(__this_dir, "config.json")
    if os.path.exists(config_file):
        with open(config_file, "r") as f:
            file_config = json.load(f)
            config = GlobalConfig(**file_config)
            print(f"Loaded config from {config_file}: {config}")
    else:
        config = GlobalConfig()
        print(f"No config file found at {config_file}, using default config: {config}")

    tasks = []
    for _ in range(config.n_index_workers):
        tasks.append(asyncio.create_task(index_task(state, config)))
    for _ in range(config.n_fetch_workers):
        tasks.append(asyncio.create_task(fetch_task(state, config)))
    for _ in range(config.n_judge_workers):
        tasks.append(asyncio.create_task(judge_task(state, config)))
    for _ in range(config.n_result_upload_workers):
        tasks.append(asyncio.create_task(result_upload_task(state, config)))
    for _ in range(config.n_lfss_upload_workers):
        tasks.append(asyncio.create_task(lfss_upload_task(state, config)))

    async def print_queue_status():
        while True:
            state.print_queue_capacity()
            await asyncio.sleep(10)

    tasks.append(asyncio.create_task(print_queue_status()))
    await asyncio.gather(*tasks)

if __name__ == "__main__":
    asyncio.run(main())