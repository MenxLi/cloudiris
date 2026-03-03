import httpx
from typing import Optional
from io import BytesIO
from PIL import Image
import asyncio
from .protocol import ImageData, ExecuteResult

# no raise, error code: 
# -1: HTTP request failed, 
# -2: Image processing failed (e.g. invalid image, too large dimensions, etc.)
async def fetch_image(
    client: httpx.AsyncClient,
    sample_id: str,
    url: str
    ) -> tuple[ExecuteResult, Optional[ImageData]]:
    try:
        response = await client.get(url, follow_redirects=True, timeout=10.0)
    except Exception as e:
        return ExecuteResult(
            sample_id=sample_id,
            success=False,
            code=-1,
            message=f"HTTP request failed: {str(e)}"
        ), None

    if response.status_code <200 or response.status_code >= 300:
        return ExecuteResult(
            sample_id=sample_id,
            success=False,
            code=response.status_code,
            message=f"Failed to fetch image: {response.text[:1024]}"
        ), None

    def process_image(response: httpx.Response) -> ImageData:
        data = response.content
        header_content = response.headers.get("Content-Type", "")

        image = Image.open(BytesIO(response.content))
        if max(image.size) > 10000:
            raise ValueError("Image dimensions are too large")
        
        image = image.convert("RGB")

        image_area = image.size[0] * image.size[1]
        if image_area < 64 * 64:
            raise ValueError("Image dimensions too small")

        # resize ahead to save bandwidth
        if image_area > 224 * 224:
            image = image.resize((224, 224), resample=Image.Resampling.BILINEAR)
        
        output_buffer = BytesIO()
        image.save(output_buffer, format="JPEG")
        transport_data = output_buffer.getvalue()
        return ImageData(
            mime_type=header_content,
            data=data,
            transport_data=transport_data
        )

    try:
        image_data = process_image(response) # cpu-bound, no need to yield control
        return ExecuteResult(
            sample_id=sample_id,
            success=True,
            code=0,
            message=""
        ), image_data
    
    except Exception as e:
        return ExecuteResult(
            sample_id=sample_id,
            success=False,
            code=-2,
            message=f"Error processing image: {str(e)}"
        ), None
    
def image_extension_from_mime(mime_type: str) -> str:
    if mime_type == "image/jpeg":
        return "jpg"
    elif mime_type == "image/png":
        return "png"
    elif mime_type == "image/gif":
        return "gif"
    elif mime_type == "image/webp":
        return "webp"
    elif mime_type == "image/bmp":
        return "bmp"
    elif mime_type == "image/tiff":
        return "tiff"
    else:
        return "unknown"