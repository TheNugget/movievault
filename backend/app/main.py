from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api.v1.router import router
from app.importers.imdb import mark_interrupted_jobs


@asynccontextmanager
async def lifespan(_: FastAPI):
    await mark_interrupted_jobs()
    yield

app = FastAPI(
    title="MovieVault API",
    version="1.0.0",
    description="Private, self-hosted movie and television metadata API",
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://127.0.0.1:5173", "http://localhost:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.include_router(router, prefix="/api/v1")
