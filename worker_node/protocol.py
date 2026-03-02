from typing import TypedDict
from dataclasses import dataclass

class ImageRecordSimple(TypedDict):
    sample_id: str
    url: str

class ImageRecordFull(ImageRecordSimple):
    ...

class ExecuteResult(TypedDict):
    sample_id: str
    success: bool
    code: int
    message: str

@dataclass
class ImageData:
    mime_type: str
    raw_data: bytes
    transport_data: bytes