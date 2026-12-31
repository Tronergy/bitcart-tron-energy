from urllib.parse import urlsplit

from pydantic import Field, field_validator

from api.schemas.base import Schema


class EnergySettings(Schema):
    enabled: bool = False
    all_users: bool = False
    api_key: str = Field(default="", repr=False)
    api_url: str = "https://apiv2.tronergy.io/api"
    timeout_seconds: int = Field(default=30, ge=10, le=60)

    @field_validator("api_url")
    @classmethod
    def validate_api_url(cls, value: str) -> str:
        url = urlsplit(value)
        if url.scheme != "https" and not (url.scheme == "http" and url.hostname == "127.0.0.1"):
            raise ValueError("The API key is only sent over https")
        return value.rstrip("/")
