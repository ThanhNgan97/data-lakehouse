from contextlib import asynccontextmanager
from threading import Thread
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Khởi tạo DB (tạo bảng + seed users mặc định) khi server start."""
    from db.database import init_db
    init_db()
    from services.url_ingestion.manager import resume_pending_imports
    Thread(target=resume_pending_imports, daemon=True, name="url-import-outbox-replay").start()
    yield


app = FastAPI(title="Lakehouse API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Server-Timing"],
)

# Authentication
from api.routes import auth
app.include_router(auth.router, prefix="/api", tags=["Authentication"])

# Upload + Upload History
from api.routes import upload
app.include_router(upload.router, prefix="/api", tags=["Upload"])

from api.routes import url_import
app.include_router(url_import.router, prefix="/api", tags=["URL Import"])

from api.routes import api_sources
app.include_router(api_sources.router, prefix="/api", tags=["API Sources"])
from api.routes import api_model_drafts
app.include_router(api_model_drafts.router, prefix="/api", tags=["API Model Drafts"])
from api.routes import reports
app.include_router(reports.router, prefix="/api", tags=["Reports"])
# Database source onboarding + db-provisioner distribution
from api.routes import database
app.include_router(database.router, prefix="/api", tags=["Database Sources"])

# Catalog (Nessie history / references)
from api.routes import catalog
app.include_router(catalog.router, prefix="/api", tags=["Catalog"])

# Pipeline Data Explorer — prefix="/api/pipeline" để khớp frontend
from api.routes import pipeline_preview
app.include_router(pipeline_preview.router, prefix="/api/pipeline", tags=["Pipeline"])

# User Management (CRUD — admin only, dùng PostgreSQL ORM)
from api.routes import users
app.include_router(users.router, prefix="/api", tags=["Users"])


@app.get("/")
async def root():
    return {"message": "Welcome to Lakehouse API!"}
