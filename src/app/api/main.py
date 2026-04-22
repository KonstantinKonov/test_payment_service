from fastapi import FastAPI

from app.api.routes.payments import router as payments_router
from app.config import get_settings
from app.logging_config import configure_logging


def create_app() -> FastAPI:
    settings = get_settings()
    configure_logging(settings.log_level)

    app = FastAPI(
        title="Payment Service",
        version="0.1.0",
        description="Async payment processing microservice",
    )
    app.include_router(payments_router)

    @app.get("/health", tags=["health"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = create_app()
