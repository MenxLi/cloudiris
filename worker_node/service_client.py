from urllib.parse import urljoin
from typing import Optional
from httpx import AsyncClient
from .protocol import ExecuteResult, ImageRecordSimple, ImageRecordFull

class IndexClient:
    def __init__(self, client: AsyncClient, index_service_url: str = "http://localhost:8000"):
        self.client = client
        self.index_service_url = index_service_url
    
    async def get_next(self, count: int = 1) -> list[ImageRecordSimple]:
        url = urljoin(self.index_service_url, f"/next?count={count}")
        response = await self.client.get(url)
        response.raise_for_status()
        return response.json()
    
    async def get_record(self, sample_id: str) -> Optional[ImageRecordFull]:
        url = urljoin(self.index_service_url, f"/record/{sample_id}")
        response = await self.client.get(url)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()
    
    async def post_results(self, result: list[ExecuteResult]):
        url = urljoin(self.index_service_url, "/results")
        response = await self.client.post(url, json={"results": result})
        response.raise_for_status()

class JudgeClient:
    def __init__(self, client: AsyncClient, judge_service_url: str = "http://localhost:8001"):
        self.client = client
        self.judge_service_url = judge_service_url
    
    async def classify(self, image_bytes: list[bytes]) -> list[bool]:
        bytes_len = [len(b) for b in image_bytes]
        url = urljoin(self.judge_service_url, "/judge-batch?length=" + ",".join(map(str, bytes_len)))
        response = await self.client.post(url, content=b"".join(image_bytes))
        response.raise_for_status()
        return response.json()
