import httpx
from typing import Optional
from io import BytesIO
from PIL import Image
from .protocol import ImageData, ExecuteResult

async def fetch_image(
    client: httpx.AsyncClient,
    sample_id: str,
    url: str
    ) -> tuple[ExecuteResult, Optional[ImageData]]:
    response = await client.get(url)
    if response.status_code <200 or response.status_code >= 300:
        return ExecuteResult(
            sample_id=sample_id,
            success=False,
            code=response.status_code,
            message=f"Failed to fetch image: {response.text}"
        ), None
    

    def process_image(response: httpx.Response) -> ImageData:
        data = response.content
        header_content = response.headers.get("Content-Type", "")

        image = Image.open(BytesIO(response.content))
        if max(image.size) > 10000:
            raise ValueError("Image dimensions are too large")
        
        image = image.convert("RGB")

        # resize ahead to save bandwidth
        max_side = max(image.size)
        if max_side > 224:
            image = image.resize((224, 224))
        
        output_buffer = BytesIO()
        image.save(output_buffer, format="JPEG")
        transport_data = output_buffer.getvalue()
        return ImageData(
            mime_type=header_content,
            raw_data=data,
            transport_data=transport_data
        )

    try:
        image_data = process_image(response)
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
            code=-1,
            message=f"Error processing image: {str(e)}"
        ), None
    
