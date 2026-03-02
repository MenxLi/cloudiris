import os
os.environ['OMP_NUM_THREADS'] = '4'

import time
import uuid
import torch
import torch.nn as nn
from queue import Queue
from threading import Thread
from torchvision import models, transforms
from PIL import Image
from io import BytesIO
from transformers import ViTForImageClassification
from torchvision.transforms.functional import normalize, resize

from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Depends
from stateful_pool import SPool, SWorker

assert torch.cuda.is_available(), "CUDA is not available. Please check your environment."

class ModelWorker(SWorker):

    device: torch.device
    model: "ViTL16_224"

    def spawn(self, gpu_id: int):
        self.device = torch.device(f"cuda:{gpu_id}")
        self.model = load_model(device=self.device)

    def execute(self, image_bytes_list: list[bytes]) -> list[bool]:
        return batch_inference(self.device, self.model, image_bytes_list)

POOL = SPool(ModelWorker, queue_size = 100)

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("Loading model...")
    for i in range(torch.cuda.device_count()):
        POOL.spawn(gpu_id=i)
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

def load_model(weights_path='/workspace/wuzhixing/image_capture/frpc/model_ViTL16_224_3.pth', device=torch.device("cuda")):
    model = ViTL16_224.from_pretrained("/workspace/wuzhixing/image_capture/ViTL16-224", ignore_mismatched_sizes=True)
    model.classifier = nn.Linear(model.classifier.in_features, 1)
    state_dict = torch.load(weights_path, map_location=device, weights_only=True)
    new_state_dict = {k.replace("module.", ""): v for k, v in state_dict.items()}
    new_state_dict = {k.replace("model.", ""): v for k, v in new_state_dict.items()}
    model.load_state_dict(new_state_dict)

    print(f"Using {device} for inference.")
    model = model.to(device)
    model.eval()
    # 编译模型以提升推理性能 (PyTorch 2.0+)
    print("Compiling model... (首次加载需 10-30 秒)")
    model = torch.compile(model, mode="default")
    print("Model compiled!")
    return model


def batch_inference(device, model, image_bytes_list: list[bytes]) -> list[bool]:
    # 预处理所有图片
    images = []
    for image_bytes in image_bytes_list:
        blob_io = BytesIO(image_bytes)
        image = Image.open(blob_io).convert('RGB')
        images.append(image)

    # 转换为张量并批次推理
    with torch.no_grad():
        tensors = []
        for img in images:
            img_tensor = transforms.ToTensor()(img).to(device)
            img_tensor = transform(img_tensor)
            tensors.append(img_tensor)

        batch = torch.stack(tensors, dim=0)  # (batch, C, H, W)
        outputs = model(batch)  # (batch, 1)
        labels = (outputs > 0.5).float().cpu().numpy().flatten()
    return [bool(label) for label in labels]

transform = transforms.Compose([
    transforms.Normalize([0.485, 0.456, 0.406], [0.229, 0.224, 0.225]),
    transforms.Resize((224, 224)),
])

# https://stackoverflow.com/a/70659178/6775765
async def get_body(request: Request):
    return await request.body()

@app.post("/judge-batch")
def entrypoint(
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
    results = POOL.execute(image_bytes_list)
    return {"result": results}

if __name__ == '__main__':
    import uvicorn
    import os
    port = int(os.getenv("JUDGE_PORT", "8080"))
    host = os.getenv("JUDGE_HOST", "0.0.0.0")
    uvicorn.run("judge:app", host=host, port=port)