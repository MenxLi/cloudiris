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

import uvicorn
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Depends
from stateful_pool import SPool, SWorker
from dataclasses import dataclass

from fastapi.responses import JSONResponse, PlainTextResponse
import typer, rich

class FormatWorker(SWorker):
    def spawn(self, preferred_batch_size=32):
        self.preferred_batch_size = preferred_batch_size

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
        if len(tensors) < self.preferred_batch_size:
            # pad with zeros
            for _ in range(self.preferred_batch_size - len(tensors)):
                tensors.append(torch.zeros_like(tensors[0]))

        batch = torch.stack(tensors, dim=0)  # (batch, C, H, W)
        return batch.cpu()

@dataclass
class ModelSpawnConfig:
    gpu_id: int
    positive_threshold: float
    model_path: str
    weights_path: str

class ModelWorker(SWorker):

    device: torch.device
    model: "ViTL16_224"

    def spawn(self, params: ModelSpawnConfig):
        self.params = params
        self.device = torch.device(f"cuda:{params.gpu_id}")
        self.model = load_model(
            device=self.device, 
            model_path=params.model_path, 
            weights_path=params.weights_path
            )
        print(f"Worker spawned on GPU {params.gpu_id}")

    def execute(self, batch: torch.Tensor) -> list[bool]:
        batch = batch.to(self.device)
        with torch.no_grad():
            outputs = self.model(batch)  # (batch, 1)
            labels = (outputs > self.params.positive_threshold).float().cpu().numpy().flatten()
        return [bool(label) for label in labels]

MODEL_PATH = "/workspace/limengxun/Code/d_crawler/data/VITL16-224"
WEIGHTS_PATH = "/workspace/limengxun/Code/d_crawler/data/model_ViTL16_224_3.pth"
POSITIVE_PROB_THRESHOLD = 0.4
PREPROCESS_WORKER_RATIO = 4
PREFERRED_BATCH_SIZE = 32
PREPROCESS_POOL = SPool(FormatWorker, queue_size = 100)
POOL = SPool(ModelWorker, queue_size = 100)

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("Loading model...")
    await asyncio.gather(*[
        POOL.async_spawn(
            ModelSpawnConfig(
                gpu_id=i,
                positive_threshold=POSITIVE_PROB_THRESHOLD,
                model_path=MODEL_PATH,
                weights_path=WEIGHTS_PATH,
            )
            ) for i in range(torch.cuda.device_count())
        ])
    print("Model loaded.")
    _preprocess_workers = torch.cuda.device_count() * PREPROCESS_WORKER_RATIO
    print(f"Spawning {_preprocess_workers} preprocess workers...")
    await asyncio.gather(*[ PREPROCESS_POOL.async_spawn(PREFERRED_BATCH_SIZE) for _ in range(_preprocess_workers) ])
    print("Preprocess workers spawned.")

    yield
    POOL.shutdown()
    torch.cuda.empty_cache()

app = FastAPI(lifespan=lifespan)
@app.middleware("http")
async def access_log(request: Request, call_next):
    start_time = time.perf_counter()
    response = await call_next(request)
    if response.status_code != 200:
        rich.print(f"Request: {request.method} {request.url} ({response.status_code})" )
    end_time = time.perf_counter()
    url_no_query = str(request.url).split("?")[0]
    rich.print(f"[{request.method} {url_no_query}] {end_time - start_time:.4f} seconds")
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

def load_model(device=torch.device("cuda"), model_path=MODEL_PATH, weights_path=WEIGHTS_PATH) -> ViTL16_224:
    # https://docs.pytorch.org/TensorRT/user_guide/runtime.html#multi-device-safe-mode
    import torch_tensorrt
    torch.cuda.set_device(device)
    torch_tensorrt.runtime.set_multi_device_safe_mode(True)     # type: ignore

    model = ViTL16_224.from_pretrained(model_path, ignore_mismatched_sizes=True)
    model.classifier = nn.Linear(model.classifier.in_features, 1)
    state_dict = torch.load(weights_path, map_location=device, weights_only=True)
    new_state_dict = {k.replace("module.", ""): v for k, v in state_dict.items()}
    new_state_dict = {k.replace("model.", ""): v for k, v in new_state_dict.items()}
    model.load_state_dict(new_state_dict)

    print(f"Using {device} for inference.")
    model = model.to(device)     # type: ignore
    model.eval()
    print("Compiling model...")
    model = torch.compile(model, backend="torch_tensorrt")
    print("Model compiled!")
    # warm up
    dummy_input = torch.randn(32, 3, 224, 224).to(device)
    with torch.no_grad():
        model(dummy_input)
    return model    # type: ignore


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
    try:
        batch = await PREPROCESS_POOL.async_execute(image_bytes_list)
    except Exception as e:
        rich.print(f"Warning: failed to preprocess batch with error {e}. This may be caused by corrupted image data. Returning all False for this batch.")
        return JSONResponse(content=[False] * len(image_bytes_list))

    results = await POOL.async_execute(batch)
    if len(image_bytes_list) < PREFERRED_BATCH_SIZE:
        rich.print(f"Warning: received batch of size {len(image_bytes_list)}, which is smaller than preferred batch size {PREFERRED_BATCH_SIZE}. This may lead to suboptimal performance.")
        results = results[:len(image_bytes_list)]
    return JSONResponse(content = results)

@app.get("/status")
async def status():
    return PlainTextResponse(content="OK")

typer_app = typer.Typer()

@typer_app.command()
def main(
    host: str = typer.Option("localhost", envvar="JUDGE_HOST", help="Host to listen on"),
    port: int = typer.Option(8001, envvar="JUDGE_PORT", help="Port to listen on"),
    batch_size: int = typer.Option(PREFERRED_BATCH_SIZE, envvar="BATCH_SIZE", help="Preferred batch size for processing"),
    model_path: str = typer.Option(MODEL_PATH, envvar="MODEL_PATH", help="Path to the ViT model"),
    weights_path: str = typer.Option(WEIGHTS_PATH, envvar="WEIGHTS_PATH", help="Path to the model weights"),
):
    global MODEL_PATH, WEIGHTS_PATH, POSITIVE_PROB_THRESHOLD, PREFERRED_BATCH_SIZE
    MODEL_PATH = model_path
    WEIGHTS_PATH = weights_path
    PREFERRED_BATCH_SIZE = batch_size

    print("============ Using Config ============")
    print(f"Model path: {MODEL_PATH}")
    print(f"Weights path: {WEIGHTS_PATH}")
    print(f"Positive probability threshold: {POSITIVE_PROB_THRESHOLD}")
    print(f"Preferred batch size: {PREFERRED_BATCH_SIZE}")
    print("====================================")

    # disable uvicorn logs
    uvicorn.run(app, host=host, port=port, access_log=False)

if __name__ == "__main__":
    typer_app()