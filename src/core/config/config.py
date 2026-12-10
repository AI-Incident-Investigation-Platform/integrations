from pathlib import Path
from urllib.parse import quote

from pydantic import BaseModel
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
    # тег образа, его подставляет сборка; на хосте — dev
    version: str = "dev"
    port: int = 8007
    bind_host: str = "0.0.0.0"
    allowed_origins: frozenset[str] = frozenset({"http://localhost", "https://localhost"})


class Database(BaseModel):
    postgres_host: str = ""
    postgres_port: int = 5432
    postgres_db: str = "integrations"
    postgres_username: str = ""
    postgres_password: str = ""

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
