import torch.multiprocessing as mp
mp.set_start_method('spawn', force=True)

import time
import torch
import asyncio
import torch.nn as nn
from torchvision import transforms
from PIL import Image
from io import BytesIO
from transformers import ViTForImageClassification

from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Depends
from stateful_pool import SPool, SWorker

from fastapi.responses import JSONResponse
assert torch.cuda.is_available(), "CUDA is not available. Please check your environment."
import typer

class ModelWorker(SWorker):

    device: torch.device
    model: "ViTL16_224"

    def spawn(self, gpu_id: int):
        self.device = torch.device(f"cuda:{gpu_id}")
        self.model = load_model(device=self.device)
        print(f"Worker spawned on GPU {gpu_id}")

    def execute(self, image_bytes_list: list[bytes]) -> list[bool]:
        return batch_inference(self.device, self.model, image_bytes_list)

POOL = SPool(ModelWorker, queue_size = 100)
POSITIVE_PROB_THRESHOLD = 0.4

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("Loading model...")
    asyncio.gather(*[POOL.async_spawn(gpu_id=i) for i in range(torch.cuda.device_count())])
    print("Model loaded.")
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


def batch_inference(device, model, image_bytes_list: list[bytes]) -> list[bool]:
    images = []
    for image_bytes in image_bytes_list:
        blob_io = BytesIO(image_bytes)
        image = Image.open(blob_io).convert('RGB')
        images.append(image)

    with torch.no_grad():
        tensors = []
        for img in images:
            img_tensor = transforms.ToTensor()(img).to(device)
            img_tensor = transform(img_tensor)
            tensors.append(img_tensor)

        batch = torch.stack(tensors, dim=0)  # (batch, C, H, W)
        outputs = model(batch)  # (batch, 1)
        labels = (outputs > POSITIVE_PROB_THRESHOLD).float().cpu().numpy().flatten()
    return [bool(label) for label in labels]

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
    results = await POOL.async_execute(image_bytes_list)
    print(f"Processed batch of {len(image_bytes_list)} images.")
    return JSONResponse(content = results)


typer_app = typer.Typer()

@typer_app.command()
def main(
    host: str = typer.Option("localhost", envvar="JUDGE_HOST", help="Host to listen on"),
    port: int = typer.Option(8001, envvar="JUDGE_PORT", help="Port to listen on"),
    positive_threshold: float = typer.Option(0.4, envvar="POSITIVE_THRESHOLD", help="Threshold for classifying an image as positive")
):
    import uvicorn
    global POSITIVE_PROB_THRESHOLD
    POSITIVE_PROB_THRESHOLD = positive_threshold
    print("============ Using positive threshold: ", POSITIVE_PROB_THRESHOLD, " ============")
    uvicorn.run(app, host=host, port=port)

if __name__ == "__main__":
    typer_app()