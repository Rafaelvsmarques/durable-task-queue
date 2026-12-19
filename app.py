"""Local educational task queue; no arbitrary task execution or remote deployment."""
from pathlib import Path
import os
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, ConfigDict
from queue_store import DurableQueue, QueueConflict, MissingJob

class CreateJob(BaseModel):
    model_config=ConfigDict(extra="forbid")
    title: str = Field(min_length=1,max_length=150)
    key: str = Field(min_length=1,max_length=100)
    max_attempts: int = Field(default=3,ge=1,le=5,strict=True)
class ClaimJob(BaseModel):
    model_config=ConfigDict(extra="forbid")
    worker: str = Field(min_length=1,max_length=60)
    lease_seconds: int = Field(default=30,ge=1,le=300,strict=True)
class FinishJob(BaseModel):
    model_config=ConfigDict(extra="forbid")
    token: str = Field(min_length=32,max_length=32)
    succeeded: bool = Field(strict=True)

def create_app(path):
    store=DurableQueue(path)
    app=FastAPI(title="Durable Task Queue",version="1.0.0")
    @app.get("/",include_in_schema=False)
    def index():
        return FileResponse(Path(__file__).parent/"web"/"index.html")
    @app.get("/api/jobs")
    def list_jobs():
        return store.list_jobs()
    @app.post("/api/jobs")
    def enqueue(body:CreateJob,response:Response):
        try:
            job,created=store.enqueue(body.title,body.key,body.max_attempts)
        except QueueConflict as exc:
            raise HTTPException(409,str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422,str(exc)) from exc
        response.status_code=201 if created else 200
        job.pop("lease_token",None)
        return job
    @app.post("/api/claim")
    def claim(body:ClaimJob):
        try:
            return {"job":store.claim(body.worker,body.lease_seconds)}
        except ValueError as exc:
            raise HTTPException(422,str(exc)) from exc
    @app.post("/api/jobs/{job_id}/finish")
    def finish(job_id:str,body:FinishJob):
        try:
            return store.finish(job_id,body.token,body.succeeded)
        except MissingJob as exc:
            raise HTTPException(404,str(exc)) from exc
        except QueueConflict as exc:
            raise HTTPException(409,str(exc)) from exc
    return app

app=create_app(os.getenv("QUEUE_DB","queue-demo.sqlite3"))
