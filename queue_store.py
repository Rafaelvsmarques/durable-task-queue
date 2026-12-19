"""Fila persistente de laboratório com reserva atômica, tentativas e posse temporária."""
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    dedup_key TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('queued','leased','done','failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    available_at REAL NOT NULL,
    lease_until REAL,
    lease_token TEXT,
    worker TEXT,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_available ON jobs(status,available_at,created_at);
"""
class QueueConflict(ValueError):
    """Operation conflicts with the current state."""
class MissingJob(LookupError):
    pass

class DurableQueue:
    def __init__(self, path, clock=time.time):
        self.path=str(Path(path))
        self.clock=clock
        with self.transaction() as conn:
            conn.executescript(SCHEMA)

    @contextmanager
    def transaction(self):
        conn=sqlite3.connect(self.path, timeout=5, isolation_level=None)
        conn.row_factory=sqlite3.Row
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _row(conn, job_id):
        row=conn.execute("SELECT * FROM jobs WHERE id=?",(job_id,)).fetchone()
        if row is None:
            raise MissingJob("Unknown job")
        return dict(row)

    def _recover_expired(self, conn, now):
        # Uma reserva vencida não pode ser concluída. A recuperação acontece
        # na mesma transação de escrita usada para reservar a próxima tarefa.
        conn.execute("""UPDATE jobs SET status=CASE WHEN attempts>=max_attempts THEN 'failed' ELSE 'queued' END,
                    available_at=?, lease_until=NULL, lease_token=NULL, worker=NULL
                    WHERE status='leased' AND lease_until<=?""",(now,now))

    @staticmethod
    def _public_job(row):
        """Uma consulta ou repetição idempotente não revela o token do trabalhador."""
        job = dict(row)
        job.pop("lease_token", None)
        return job

    def enqueue(self, title, key, max_attempts=3):
        if not isinstance(title, str) or not isinstance(key, str):
            raise ValueError("Job title and idempotency key must be strings")
        title = title.strip()
        key = key.strip()
        if not title or len(title)>150 or not key or len(key)>100 or isinstance(max_attempts,bool) or not isinstance(max_attempts,int) or not 1<=max_attempts<=5:
            raise ValueError("Invalid job title, idempotency key or retry limit")
        with self.transaction() as conn:
            now = self.clock()
            self._recover_expired(conn, now)
            existing=conn.execute("SELECT * FROM jobs WHERE dedup_key=?",(key,)).fetchone()
            if existing:
                if existing["title"]!=title or existing["max_attempts"]!=max_attempts:
                    raise QueueConflict("Idempotency key already exists with a different job")
                return self._public_job(existing), False
            job_id=uuid4().hex
            conn.execute("""INSERT INTO jobs(id,dedup_key,title,status,max_attempts,available_at,created_at)
                         VALUES(?,?,?,'queued',?,?,?)""",(job_id,key,title,max_attempts,now,now))
            return self._public_job(self._row(conn, job_id)), True

    def list_jobs(self):
        with self.transaction() as conn:
            self._recover_expired(conn,self.clock())
            # Só quem reserva a tarefa deve receber o token de posse.
            return [self._public_job(row) for row in conn.execute(
                "SELECT * FROM jobs ORDER BY created_at DESC,id DESC LIMIT 200"
            )]

    def claim(self, worker, lease_seconds=30):
        if not isinstance(worker, str):
            raise ValueError("Worker must be a string")
        worker = worker.strip()
        if not worker or len(worker)>60 or not isinstance(lease_seconds,int) or isinstance(lease_seconds,bool) or not 1<=lease_seconds<=300:
            raise ValueError("Worker and lease duration invalid")
        with self.transaction() as conn:
            # A validade começa após obter a transação, não durante a espera pelo SQLite.
            now = self.clock()
            self._recover_expired(conn, now)
            job=conn.execute("""SELECT id FROM jobs WHERE status='queued' AND available_at<=?
                               ORDER BY available_at,created_at,id LIMIT 1""",(now,)).fetchone()
            if job is None:
                return None
            token=uuid4().hex
            conn.execute("""UPDATE jobs SET status='leased', attempts=attempts+1,
                         lease_until=?,lease_token=?,worker=? WHERE id=?""",(now+lease_seconds,token,worker,job["id"]))
            return self._row(conn,job["id"])

    def finish(self, job_id, token, succeeded):
        if not isinstance(succeeded, bool):
            raise ValueError("Task outcome must be boolean")
        with self.transaction() as conn:
            # A reserva pode vencer enquanto o worker espera pelo bloqueio de escrita.
            now = self.clock()
            row=self._row(conn,job_id)
            if row["status"]!="leased" or row["lease_token"]!=token or row["lease_until"]<=now:
                raise QueueConflict("Lease is no longer active or token does not match")
            if succeeded:
                status,available="done",now
            elif row["attempts"]>=row["max_attempts"]:
                status,available="failed",now
            else:
                # Retentativa com espera exponencial e limite de 60 segundos.
                status,available="queued",now+min(2**(row["attempts"]-1),60)
            conn.execute("""UPDATE jobs SET status=?,available_at=?,lease_until=NULL,lease_token=NULL,worker=NULL
                         WHERE id=?""",(status,available,job_id))
            return self._row(conn,job_id)
