import os
os.environ["OMP_NUM_THREADS"] = "1"

import torch.multiprocessing as mp
mp.set_start_method('spawn', force=True)

import torch
assert torch.cuda.is_available(), "CUDA is not available. Please check your environment."

import time
import asyncio
import torch.nn as nn
from torchvision import transforms
from PIL import Image
from io import BytesIO
from transformers import ViTForImageClassification

from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Depends
from stateful_pool import SPool, SWorker

from fastapi.responses import JSONResponse, PlainTextResponse
import typer

class FormatWorker(SWorker):
    def spawn(self):
        ...

    def execute(self, image_byte_list: list[bytes]) -> torch.Tensor:
        images = []
        for image_bytes in image_byte_list:
            blob_io = BytesIO(image_bytes)
            image = Image.open(blob_io).convert('RGB')
            images.append(image)
        tensors = []
        for img in images:
            img_tensor = transforms.ToTensor()(img)
            img_tensor = transform(img_tensor)
            tensors.append(img_tensor)
        batch = torch.stack(tensors, dim=0)  # (batch, C, H, W)
        return batch

class ModelWorker(SWorker):

    device: torch.device
    model: "ViTL16_224"

    def spawn(self, gpu_id: int, positive_threshold: float = 0.4):
        self.device = torch.device(f"cuda:{gpu_id}")
        self.model = load_model(device=self.device)
        self.positive_threshold = positive_threshold
        print(f"Worker spawned on GPU {gpu_id}")

    def execute(self, batch: torch.Tensor) -> list[bool]:
        batch = batch.to(self.device)
        with torch.no_grad():
            outputs = self.model(batch)  # (batch, 1)
            labels = (outputs > self.positive_threshold).float().cpu().numpy().flatten()
        return [bool(label) for label in labels]

POSITIVE_PROB_THRESHOLD = 0.4
PREPROCESS_WORKER_RATIO = 4
PREPROCESS_POOL = SPool(FormatWorker, queue_size = 100)
POOL = SPool(ModelWorker, queue_size = 100)

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("Loading model...")
    asyncio.gather(*[
        POOL.async_spawn(gpu_id=i, positive_threshold=POSITIVE_PROB_THRESHOLD) for i in range(torch.cuda.device_count())
        ])
    print("Model loaded.")
    _preprocess_workers = torch.cuda.device_count() * PREPROCESS_WORKER_RATIO
    print(f"Spawning {_preprocess_workers} preprocess workers...")
    asyncio.gather(*[ PREPROCESS_POOL.async_spawn() for _ in range(_preprocess_workers) ])
    print("Preprocess workers spawned.")

    yield
    POOL.shutdown()
    torch.cuda.empty_cache()

app = FastAPI(lifespan=lifespan)

@app.middleware("http")
async def log_time(req: Request, call_next):
    start_time = time.perf_counter()
    response = await call_next(req)
    end_time = time.perf_counter()
    print("Response time: ", end_time - start_time)
    return response

class ViTL16_224(ViTForImageClassification):
    def __init__(self, config):
        super().__init__(config)
        self.classifier = nn.Linear(self.classifier.in_features, 1)

    def forward(self, pixel_values, *args, **kwargs):
        pixel_values = pixel_values.to(self.device)
        outputs = self.vit(pixel_values, *args, **kwargs)
        logits = self.classifier(outputs.last_hidden_state[:, 0])
        return logits

MODEL_PATH = "/workspace/limengxun/Code/d_crawler/data/VITL16-224"
WEIGHTS_PATH = "/workspace/limengxun/Code/d_crawler/data/model_ViTL16_224_3.pth"
def load_model(device=torch.device("cuda")):
    model = ViTL16_224.from_pretrained(MODEL_PATH, ignore_mismatched_sizes=True)
    model.classifier = nn.Linear(model.classifier.in_features, 1)
    state_dict = torch.load(WEIGHTS_PATH, map_location=device, weights_only=True)
    new_state_dict = {k.replace("module.", ""): v for k, v in state_dict.items()}
    new_state_dict = {k.replace("model.", ""): v for k, v in new_state_dict.items()}
    model.load_state_dict(new_state_dict)

    print(f"Using {device} for inference.")
    model = model.to(device)
    model.eval()
    print("Compiling model... (首次加载需 10-30 秒)")
    model = torch.compile(model, mode="default")
    print("Model compiled!")
    return model


transform = transforms.Compose([
    transforms.Normalize([0.485, 0.456, 0.406], [0.229, 0.224, 0.225]),
    transforms.Resize((224, 224)),
])

# https://stackoverflow.com/a/70659178/6775765
async def get_body(request: Request):
    return await request.body()

@app.post("/judge-batch")
async def entrypoint(
    length: str,
    body: bytes = Depends(get_body)
    ):
    length_sp: list[int] = list(map(int, length.split(",")))
    image_bytes_list = []
    start = 0
    assert sum(length_sp) == len(body), "Length mismatch: sum of lengths does not match body size"
    for l in length_sp:
        image_bytes_list.append(body[start:start+l])
        start += l
    batch = await PREPROCESS_POOL.async_execute(image_bytes_list)
    results = await POOL.async_execute(batch)
    print(f"Processed batch of {len(image_bytes_list)} images.")
    return JSONResponse(content = results)

@app.get("/status")
async def status():
    return PlainTextResponse(content="OK")

typer_app = typer.Typer()

@typer_app.command()
def main(
    host: str = typer.Option("localhost", envvar="JUDGE_HOST", help="Host to listen on"),
    port: int = typer.Option(8001, envvar="JUDGE_PORT", help="Port to listen on"),
):
    import uvicorn
    print("============ Using positive threshold: ", POSITIVE_PROB_THRESHOLD, " ============")
    uvicorn.run(app, host=host, port=port)

if __name__ == "__main__":
    typer_app()