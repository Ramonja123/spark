"""API FastAPI : expose le moteur Spark (Gold + modèles MinIO) à l'interface web."""
import os
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from .engine import Engine

FRONT = os.path.join(os.path.dirname(os.path.dirname(__file__)), "frontend")
engine: Engine | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global engine
    engine = Engine()                          # SparkSession + chargement Gold + modèles depuis MinIO
    yield
    engine.spark.stop()


app = FastAPI(title="Prix des matériaux de construction — API Spark", lifespan=lifespan)


class PredictIn(BaseModel):
    ville: str
    item: str
    annee: int


class SimulateIn(PredictIn):
    hausse_materiau: Optional[float] = None
    hausse_activite: Optional[float] = None
    hausse_corps: Optional[float] = None
    variation_locale: Optional[float] = None
    prix_precedent: Optional[float] = None


class BatchIn(BaseModel):
    region: Optional[str] = None
    annee: Optional[int] = None
    choc_pct: float = 0.0
    distribue: bool = False


@app.get("/api/status")
def status():
    return engine.status()


@app.get("/api/catalog")
def catalog():
    return engine.catalog()


@app.get("/api/overview")
def overview():
    return engine.overview()


@app.get("/api/history")
def history(ville: str, item: str):
    return engine.history(ville, item)


@app.post("/api/predict")
def predict(body: PredictIn):
    r = engine.predict(body.ville, body.item, body.annee)
    if r is None:
        raise HTTPException(404, "Aucune observation testable pour cette combinaison ville / matériau / année.")
    return r


@app.post("/api/simulate")
def simulate(body: SimulateIn):
    r = engine.simulate(**body.model_dump())
    if r is None:
        raise HTTPException(404, "Combinaison introuvable.")
    return r


@app.post("/api/batch")
def batch(body: BatchIn):
    return engine.batch(body.region, body.annee, body.choc_pct, body.distribue)


@app.get("/api/estimations")
def estimations(ville: Optional[str] = Query(None)):
    return engine.estimations(ville)


@app.get("/api/projections")
def projections(ville: str, item: str, horizon: int = 2028, custom_pct: Optional[float] = None):
    return engine.projections(ville, item, horizon, custom_pct)


@app.get("/api/zones")
def zones():
    return engine.zones()


@app.middleware("http")
async def no_cache(request, call_next):
    resp = await call_next(request)
    if request.url.path == "/" or request.url.path.startswith("/static"):
        resp.headers["Cache-Control"] = "no-store"          # toujours servir la dernière version de l'interface
    return resp


app.mount("/static", StaticFiles(directory=FRONT), name="static")


@app.get("/")
def index():
    return FileResponse(os.path.join(FRONT, "index.html"))
