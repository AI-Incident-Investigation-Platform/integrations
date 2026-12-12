from src.security import validate_url


def public_config(kind: str, config: dict) -> dict:
    allowed: dict[str, set[str]] = {
        "loki": {"url"},
        "prometheus": {"url"},
        "tempo": {"url"},
        "github": {"url"},
        "kubernetes": {"url"},
        "healthcheck": {"url"},
        "deployment": {"url"},
    }
    if set(config) - allowed[kind] or "url" not in config:
        raise ValueError("Unsupported or missing config field")
    if not isinstance(config["url"], str):
        raise ValueError("url must be a string")
    return {"url": validate_url(config["url"])}
