import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from fastapi.responses import JSONResponse

from app.database import Base, engine
from app.scheduler import scheduler_loop
from app.routers import auth, projects, queues, jobs, workers, metrics

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

_stop_event = asyncio.Event()


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)  # MVP convenience; use Alembic migrations in production
    task = asyncio.create_task(scheduler_loop(_stop_event))
    yield
    _stop_event.set()
    await task


app = FastAPI(title="Distributed Job Scheduler", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # tighten in production
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(request, exc):
    return JSONResponse(status_code=exc.status_code, content={"error": {"message": exc.detail, "status_code": exc.status_code}})


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request, exc):
    return JSONResponse(status_code=422, content={"error": {"message": "Validation failed", "details": exc.errors()}})


app.include_router(auth.router)
app.include_router(projects.router)
app.include_router(queues.router)
app.include_router(queues.policy_router)
app.include_router(jobs.router)
app.include_router(workers.router)
app.include_router(workers.dlq_router)
app.include_router(metrics.router)


@app.get("/health")
def health():
    return {"status": "ok"}
