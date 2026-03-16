"""
Social Pipeline — FastAPI Serving Layer
=========================================
Exposes the pipeline's AI-enriched data as REST endpoints.

Routes:
  GET  /health                    Health check
  GET  /posts                     Paginated enriched posts with filters
  GET  /posts/{id}                Single post with full AI enrichment
  GET  /trends                    Latest hourly trend report
  GET  /trends/hashtags           Top trending hashtags
  GET  /stats                     Pipeline statistics
  POST /analyse                   On-demand Claude analysis of any text
"""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from .database import engine, Base
from .routers import posts, trends, stats, analyse


# ── Lifespan ────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Create tables on startup if they don't exist."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield


# ── App ─────────────────────────────────────────────────────────────────────
app = FastAPI(
    title="Social Media AI Pipeline API",
    description=(
        "REST API for the social media AI pipeline. "
        "Exposes real-time enriched posts, trend reports, and on-demand analysis."
    ),
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Routers ─────────────────────────────────────────────────────────────────
app.include_router(posts.router,   prefix="/posts",   tags=["Posts"])
app.include_router(trends.router,  prefix="/trends",  tags=["Trends"])
app.include_router(stats.router,   prefix="/stats",   tags=["Stats"])
app.include_router(analyse.router, prefix="/analyse", tags=["On-demand"])


@app.get("/health", tags=["Health"])
async def health():
    return {"status": "ok", "service": "social-pipeline-api"}
