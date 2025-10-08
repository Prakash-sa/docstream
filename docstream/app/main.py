from fastapi import FastAPI
from .routes import api
from ..core.config import settings
from ..core.telemetry import telemetry

telemetry.init("api")
app = FastAPI(title="DocStream", version="0.1.0")
app.include_router(api.router, prefix=settings.API_PREFIX)
