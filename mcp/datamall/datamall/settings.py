from typing import Annotated
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PositiveInt,
    field_validator,
    model_validator,
)


class Config(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ModelArtifact(Config):
    dataset_id: PositiveInt
    member: str = Field(min_length=1)
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class Calculation(Config):
    image: str = Field(min_length=1)
    registry: str = "DEFAULT"
    timeout: PositiveInt = 600


class Service(Config):
    id: PositiveInt
    image: str = Field(min_length=1)
    service_port: int = Field(gt=0, le=65535)
    service_target_port: int = Field(gt=0, le=65535)


class Profile(Config):
    project_id: PositiveInt
    facade_url: str
    computing_url: str
    kube_url: str
    models: dict[str, ModelArtifact]
    calculations: dict[str, Calculation]
    services: dict[str, Service]
    attachment_read_prefixes: Annotated[list[str], Field(min_length=1)]
    attachment_write_prefix: str
    max_bytes: PositiveInt = 25 * 1024 * 1024

    @field_validator("facade_url", "computing_url", "kube_url")
    @classmethod
    def api_root(cls, value: str) -> str:
        url = urlsplit(value)
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or url.username
            or url.query
            or url.fragment
        ):
            raise ValueError("Expected a DataMall API base URL")
        return value.rstrip("/")

    @model_validator(mode="after")
    def check_scope(self):
        for prefix in [*self.attachment_read_prefixes, self.attachment_write_prefix]:
            url = urlsplit(prefix)
            if (
                url.scheme != "https"
                or not url.hostname
                or url.username
                or url.query
                or url.fragment
                or url.path == "/"
                or not url.path.endswith("/")
            ):
                raise ValueError("Expected an HTTPS attachment path prefix ending in /")
        if len({s.id for s in self.services.values()}) != len(self.services):
            raise ValueError(
                "Each allowed service needs a distinct DataMall service ID"
            )
        return self
