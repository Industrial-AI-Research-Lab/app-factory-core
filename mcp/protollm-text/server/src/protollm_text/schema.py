from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator

Text = Annotated[str, Field(strict=True, min_length=1, max_length=100000)]
SourceId = Annotated[str, Field(strict=True, min_length=1, max_length=128)]
ChunkSize = Annotated[int, Field(strict=True, ge=64, le=8192)]


class SplitRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    text: Text
    source_id: SourceId
    chunk_size: ChunkSize

    @field_validator("text", "source_id")
    @classmethod
    def require_content(cls, value):
        if not value.strip() or "\x00" in value:
            raise ValueError("Text must contain non-whitespace characters and no NUL")
        return value
