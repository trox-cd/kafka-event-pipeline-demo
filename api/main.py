import logging

from fastapi import FastAPI

from routers import dashboard, sales, stats

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)

# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------
app = FastAPI(
    title="Kafka Sales Pipeline API",
    description="Accepts vehicle sales events and publishes them to Kafka.",
    version="1.0.0",
)

app.include_router(sales.router)
app.include_router(stats.router)
app.include_router(dashboard.router)


@app.get("/health")
def health_check():
    return {"status": "ok"}
