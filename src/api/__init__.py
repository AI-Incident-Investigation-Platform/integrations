from fastapi import APIRouter

from src.api.catalog.router import router as catalog_router
from src.api.integrations.router import router as integrations_router
from src.api.repositories.router import router as repositories_router
from src.api.telemetry.router import router as telemetry_router

router = APIRouter()
router.include_router(catalog_router)
router.include_router(integrations_router)
router.include_router(repositories_router)
router.include_router(telemetry_router)
