import unittest
from contextlib import contextmanager
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory
from concurrent.futures import ThreadPoolExecutor
from fastapi.testclient import TestClient
from queue_store import DurableQueue, QueueConflict, MissingJob
from app import create_app

class Clock:
    now=1000
    def __call__(self): return self.now

class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"queue.sqlite3";self.clock=Clock();self.queue=DurableQueue(self.path,self.clock)
    def job(self,key="test",max_attempts=3): return self.queue.enqueue("Synthetic task",key,max_attempts)[0]
    def test_idempotent(self):
        a,new=self.queue.enqueue("Synthetic task","x");b,new2=self.queue.enqueue("Synthetic task","x")
        self.assertTrue(new);self.assertFalse(new2);self.assertEqual(a["id"],b["id"])
    def test_conflict(self):
        self.job()
        with self.assertRaises(QueueConflict):self.queue.enqueue("Different","test")
    def test_concurrent_claim(self):
        self.job()
        with ThreadPoolExecutor(max_workers=4) as pool:
            results=list(pool.map(lambda w:self.queue.claim(str(w)),range(4)))
        self.assertEqual(sum(item is not None for item in results),1)
    def test_expired_reclaimed(self):
        self.job();a=self.queue.claim("one",2);self.clock.now+=2;b=self.queue.claim("two",2)
        self.assertEqual(a["id"],b["id"]);self.assertNotEqual(a["lease_token"],b["lease_token"])
        with self.assertRaises(QueueConflict):self.queue.finish(a["id"],a["lease_token"],True)
    def test_claim_lease_starts_after_lock(self):
        self.job()
        transaction = self.queue.transaction

        @contextmanager
        def delayed_transaction():
            # Simula avanço do relógio enquanto a conexão aguarda o bloqueio.
            with transaction() as conn:
                self.clock.now += 4
                yield conn

        with patch.object(self.queue, "transaction", delayed_transaction):
            job = self.queue.claim("worker", 10)
        self.assertEqual(job["lease_until"], self.clock.now + 10)

    def test_finish_rechecks_expiry_after_lock(self):
        self.job()
        lease = self.queue.claim("worker", 3)
        transaction = self.queue.transaction

        @contextmanager
        def delayed_transaction():
            with transaction() as conn:
                self.clock.now += 4
                yield conn

        with patch.object(self.queue, "transaction", delayed_transaction):
            with self.assertRaises(QueueConflict):
                self.queue.finish(lease["id"], lease["lease_token"], True)
        # O resultado antigo não pode concluir o trabalho após o vencimento.
        reclaimed = self.queue.claim("next-worker")
        self.assertEqual(reclaimed["id"], lease["id"])
        self.assertEqual(reclaimed["attempts"], 2)

    def test_retry_backoff(self):
        self.job();a=self.queue.claim("w");out=self.queue.finish(a["id"],a["lease_token"],False)
        self.assertEqual(out["status"],"queued");self.assertIsNone(self.queue.claim("w"));self.clock.now+=1
        self.assertEqual(self.queue.claim("w")["attempts"],2)
    def test_terminal_failure(self):
        self.job(max_attempts=1);a=self.queue.claim("w")
        self.assertEqual(self.queue.finish(a["id"],a["lease_token"],False)["status"],"failed")
        self.assertIsNone(self.queue.claim("w"))
    def test_expiry_exhausts_attempts(self):
        self.job(max_attempts=1);self.queue.claim("w",1);self.clock.now+=1
        self.assertIsNone(self.queue.claim("w"));self.assertEqual(self.queue.list_jobs()[0]["status"],"failed")
    def test_success_and_observer_privacy(self):
        self.job();a=self.queue.claim("w");self.assertNotIn("lease_token",self.queue.list_jobs()[0])
        self.assertEqual(self.queue.finish(a["id"],a["lease_token"],True)["status"],"done")
    def test_idempotent_replay_never_exposes_active_lease(self):
        self.job("replay")
        lease = self.queue.claim("worker")
        repeated, created = self.queue.enqueue("Synthetic task", "replay")
        self.assertFalse(created)
        self.assertEqual(repeated["id"], lease["id"])
        self.assertNotIn("lease_token", repeated)
        self.assertIn("lease_token", lease)

    def test_replay_recovers_expired_lease(self):
        self.job("replay")
        self.queue.claim("worker", 1)
        self.clock.now += 1
        repeated, _ = self.queue.enqueue("Synthetic task", "replay")
        self.assertEqual(repeated["status"], "queued")

    def test_direct_api_rejects_invalid_worker_and_outcome(self):
        self.job()
        with self.assertRaises(ValueError):
            self.queue.claim(None)
        lease = self.queue.claim("worker")
        with self.assertRaises(ValueError):
            self.queue.finish(lease["id"], lease["lease_token"], "false")
        self.assertEqual(self.queue.list_jobs()[0]["status"], "leased")

    def test_persistence(self):
        a=self.job();other=DurableQueue(self.path,self.clock);self.assertEqual(other.list_jobs()[0]["id"],a["id"])
    def test_unknown_job(self):
        with self.assertRaises(MissingJob):self.queue.finish("unknown","token",True)
    def test_api(self):
        client=TestClient(create_app(Path(self.tmp.name)/"api.sqlite3"))
        self.assertEqual(client.get("/").status_code,200)
        body={"title":"Demo","key":"demo","max_attempts":2}
        self.assertEqual(client.post("/api/jobs",json=body).status_code,201)
        self.assertEqual(client.post("/api/jobs",json=body).status_code,200)
        self.assertEqual(client.post("/api/jobs",json={**body,"title":"Different"}).status_code,409)
        lease=client.post("/api/claim",json={"worker":"demo"}).json()["job"]
        self.assertNotIn("lease_token",client.get("/api/jobs").json()[0])
        self.assertNotIn("lease_token",client.post("/api/jobs",json=body).json())
        url=f'/api/jobs/{lease["id"]}/finish'
        self.assertEqual(client.post(url,json={"token":"0"*32,"succeeded":True}).status_code,409)
        self.assertEqual(client.post(url,json={"token":lease["lease_token"],"succeeded":True}).json()["status"],"done")
