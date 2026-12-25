import tomllib
from pathlib import Path
from typing import ClassVar
from urllib.parse import quote

from pydantic import BaseModel, Field
from pydantic_settings import (
    BaseSettings,
    EnvSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    TomlConfigSettingsSource,
)

BASE_DIR = Path(__file__).resolve().parents[3]
TOML_SETTINGS_PATH = BASE_DIR / "config.toml"

PATHS_SOURCES: list[tuple[Path, type[PydanticBaseSettingsSource]]] = [
    (TOML_SETTINGS_PATH, TomlConfigSettingsSource),
]


class Service(BaseModel):
    name: str = "integrations"
    version: ClassVar[str] = tomllib.loads(
        (BASE_DIR / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]["version"]
    port: int = 8007
    shutdown_timeout: float = Field(default=5, gt=0)
    access_http_timeout: float = Field(default=2, gt=0)
    bind_host: str = "0.0.0.0"
    allowed_origins: frozenset[str] = frozenset({"http://localhost", "https://localhost"})


class Database(BaseModel):
    postgres_host: str = ""
    postgres_port: int = 5432
    postgres_db: str = "integrations"
    postgres_username: str = ""
    postgres_password: str = ""
    pool_size: int = 3
    max_overflow: int = 0
    pool_timeout: float = 0.5

    @property
    def async_database_url(self) -> str:
        user = quote(self.postgres_username, safe="")
        password = quote(self.postgres_password, safe="")
        return f"postgresql+asyncpg://{user}:{password}@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"


class Cache(BaseModel):
    host: str = ""
    port: int = 6379
    password: str = ""
    db: int = 0
    key_prefix: str = "integrations:"

    @property
    def url(self) -> str:
        password = quote(self.password, safe="")
        return f"redis://:{password}@{self.host}:{self.port}/{self.db}"


class Rabbitmq(BaseModel):
    url: str = ""


class Auth(BaseModel):
    url: str = "http://auth.apps:8001"
    client_id: str = "integrations"
    client_secret: str = ""


class Projects(BaseModel):
    url: str = "http://projects.apps:8003"


class Credentials(BaseModel):
    # ключ шифрования кредов коннекторов (AES-256, base64) и его версия;
    # смена ключа — отдельное решение, старые ключи нужны для расшифровки
    key_id: str = ""
    key: str = ""


class ConnectorChecks(BaseModel):
    http_timeout: float = Field(default=5.0, gt=0)
    max_connections: int = Field(default=8, ge=1)
    claim_seconds: int = Field(default=60, ge=1)
    batch_size: int = Field(default=20, ge=1)
    interval_seconds: int = Field(default=300, ge=31)
    history_days: int = Field(default=7, ge=1)


class Telemetry(BaseModel):
    http_timeout: float = Field(default=5.0, gt=0)
    max_connections: int = Field(default=16, ge=1)
    max_response_bytes: int = Field(default=2_000_000, ge=1)
    topology_poll_interval: float = Field(default=300, gt=0)
    topology_scan_minutes: int = Field(default=5, ge=1)
    topology_source_batch_size: int = Field(default=10, ge=1)
    topology_trace_limit: int = Field(default=10, ge=1)


class Tracing(BaseModel):
    otlp_endpoint: str | None = None


class Config(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore",
        toml_file=TOML_SETTINGS_PATH,
        env_nested_delimiter="__",
    )

    service: Service = Service()
    database: Database = Database()
    cache: Cache = Cache()
    rabbitmq: Rabbitmq = Rabbitmq()
    auth: Auth = Auth()
    projects: Projects = Projects()
    credentials: Credentials = Credentials()
    connector_checks: ConnectorChecks = ConnectorChecks()
    telemetry: Telemetry = Telemetry()
    tracing: Tracing = Tracing()

    def check_required(self) -> None:
        settings = {
            "database.postgres_host": self.database.postgres_host,
            "database.postgres_username": self.database.postgres_username,
            "database.postgres_password": self.database.postgres_password,
            "cache.host": self.cache.host,
            "rabbitmq.url": self.rabbitmq.url,
            "auth.client_secret": self.auth.client_secret,
            "credentials.key_id": self.credentials.key_id,
            "credentials.key": self.credentials.key,
        }
        missing = [name for name, value in settings.items() if not value]
        if missing:
            raise RuntimeError(f"Missing settings: {', '.join(missing)}")

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # переменные окружения перебивают config.toml: так хостовой запуск
        # переопределяет адреса кластера, не трогая сам файл
        active_sources = [method(settings_cls) for path, method in PATHS_SOURCES if path.exists()]
        return (EnvSettingsSource(settings_cls), *active_sources)


cfg = Config()  # type: ignore[call-arg]
