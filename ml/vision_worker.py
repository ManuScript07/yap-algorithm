"""Single-slot internal vision worker. Supabase owns all content and visibility."""
from __future__ import annotations

import argparse
import base64
from collections import Counter, OrderedDict
from contextlib import contextmanager
from email.utils import parsedate_to_datetime
import hashlib
from http.client import IncompleteRead
import ipaddress
import json
import os
import random
import re
import threading
import time
from urllib.parse import urlsplit
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener
import uuid

from vision import CudaUnavailable, IMAGE_DEVICES, MAX_IMAGE_BYTES, MODELS, VisionEncoder, artifacts


ROLE = "yap_feed_vision_worker"
PATH = re.compile(r"[a-z0-9-]+(?:/[a-z0-9-]+)*/image\.jpg")
UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


class VisionTokenExpiring(ValueError):
    pass


class VisionStorageKeyRejected(ValueError):
    pass


class InvalidDerivative(ValueError):
    pass


def gateway_retry_after(error):
    if isinstance(error, HTTPError):
        if error.code not in (408, 429) and not 500 <= error.code <= 599:
            return None
        value = (error.headers.get("Retry-After", "") if error.headers else "").strip()
        if not value or len(value) > 64:
            return 0
        if value.isascii() and value.isdecimal():
            return min(300, int(value))
        try:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is not None:
                return min(300, max(0, retry_at.timestamp() - time.time()))
        except (ValueError, OverflowError):
            pass
        return 0
    if isinstance(error, (URLError, TimeoutError, ConnectionError, IncompleteRead)):
        return 0
    return None


def retry_gateway(action, enabled):
    delay = 1
    while True:
        try:
            return action()
        except Exception as error:
            requested = gateway_retry_after(error) if enabled else None
            if requested is None:
                raise
            wait = max(requested, delay * random.uniform(0.8, 1.0))
            print(json.dumps({"gateway_retry_in_seconds": round(wait, 3),
                              "error": type(error).__name__}), flush=True)
            time.sleep(wait)
            delay = min(30, delay * 2)


def loopback(host):
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def claims(token):
    try:
        head, body, signature = token.split(".")
        if not head or not signature:
            raise ValueError
        payload = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
        if not isinstance(payload, dict):
            raise ValueError
        return payload
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("invalid Storage token") from exc


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class PreparedStorage:
    def __init__(self, endpoint, key, token, *, gateway_key=""):
        parts = urlsplit(endpoint)
        if (not parts.hostname or parts.username is not None or parts.path not in ("", "/")
                or parts.query or parts.fragment or not (
                    parts.scheme == "https" or parts.scheme == "http" and loopback(parts.hostname)
                )):
            raise ValueError("invalid Supabase Storage origin")
        if not (key.startswith("sb_publishable_") or claims(key).get("role") == "anon"):
            raise ValueError("a publishable Storage key is required")
        self.endpoint = endpoint.rstrip("/")
        self.headers = {"apikey": key}
        self.client = build_opener(NoRedirect)
        self.gateway = None
        self.expires_at = None
        if gateway_key:
            if token or re.fullmatch(r"[0-9a-f]{64}", gateway_key) is None:
                raise ValueError("configure one credential with a valid vision Storage gateway key")
            self.gateway = self.endpoint + "/functions/v1/feed-worker-storage"
            self.headers["X-Feed-Worker-Key"] = gateway_key
        else:
            payload = claims(token)
            if payload.get("role") != ROLE or type(payload.get("exp")) is not int:
                raise ValueError("a vision-only Storage JWT with an expiry is required")
            self.expires_at = payload["exp"]
            self.require_valid_token()
            self.headers["Authorization"] = "Bearer " + token

    def _open(self, request):
        try:
            return self.client.open(request, timeout=15 if self.gateway else 8)
        except HTTPError as error:
            error.close()
            if self.gateway and error.code in (401, 403):
                raise VisionStorageKeyRejected("vision Storage gateway key rejected") from None
            raise

    def check(self):
        if not self.gateway:
            return
        with self._open(Request(self.gateway + "/ready/vision", headers=self.headers)) as response:
            if response.status != 204:
                raise ValueError("vision Storage gateway readiness check failed")

    def require_valid_token(self):
        # Leave enough time for the 45-second lease to finish.
        if self.expires_at is not None and self.expires_at <= time.time() + 60:
            raise VisionTokenExpiring("renew the vision Storage JWT before restarting")

    def read(self, path, size, job=None):
        if len(path) > 300 or PATH.fullmatch(path) is None or not 1 <= size <= MAX_IMAGE_BYTES:
            raise InvalidDerivative("invalid derivative metadata")
        if self.gateway:
            photo_id = job["id"]
            lease = job["lease"]
            if UUID.fullmatch(photo_id) is None or UUID.fullmatch(lease) is None:
                raise ValueError("invalid vision lease")
            req = Request(self.gateway + "/vision/" + photo_id, headers={**self.headers, "X-Feed-Lease": lease})
        else:
            req = Request(self.endpoint + "/storage/v1/object/authenticated/feed-media/" + path, headers=self.headers)
        try:
            with self._open(req) as response:
                data = response.read(size + 1)
        except HTTPError as error:
            if self.gateway and error.code == 410:
                raise InvalidDerivative("prepared derivative no longer exists") from None
            raise
        if len(data) != size:
            raise InvalidDerivative("prepared derivative size changed")
        return data


def connect(dsn):
    import psycopg
    from psycopg.conninfo import conninfo_to_dict

    values = conninfo_to_dict(dsn)
    host = values.get("host")
    addr = values.get("hostaddr", host)
    if not host or not addr or "," in host or "," in addr or host.startswith("/") or (
        not (loopback(host) and loopback(addr)) and values.get("sslmode") != "verify-full"
    ):
        raise ValueError("database requires an explicit host and verify-full for remote TLS")
    db = psycopg.connect(dsn, autocommit=True, connect_timeout=5, prepare_threshold=None,
                         application_name="yap_vision_worker")
    try:
        safe = db.execute("""
            select not(rolsuper or rolbypassrls or rolcreaterole or rolcreatedb)
              and pg_has_role(current_user,'yap_feed_vision_worker','USAGE')
            from pg_roles where rolname=current_user
        """).fetchone()
        if safe != (True,):
            raise ValueError("database login must inherit the limited vision role")
        db.execute("select set_config('statement_timeout','5s',false)")
    except BaseException:
        db.close()
        raise
    return db


class PostgresVisionQueue:
    def __init__(self, db):
        self.db = db

    def contract(self):
        return self.db.execute("select recsys.vision_contract()").fetchone()[0]

    def claim(self):
        lease = uuid.uuid4()
        job = self.db.execute("select recsys.claim_vision_photo(%s)", (lease,)).fetchone()[0]
        return {**job, "lease": lease} if job is not None else None

    def complete(self, job, vector):
        return self.db.execute("""
            select recsys.complete_vision_photo(%s::uuid,%s,%s,%s,%s::extensions.vector)
        """, (job["id"], job["lease"], job["sha256"], job["space"], vector)).fetchone()[0]

    def retry(self, job, terminal):
        self.db.execute("select recsys.retry_vision_photo(%s::uuid,%s,%s)",
                        (job["id"], job["lease"], terminal))

    def maintenance(self, cleanup=False):
        self.db.execute("select recsys.reconcile_vision_jobs()")
        if cleanup:
            self.db.execute("select recsys.cleanup_vision_pilot()")
        return self.db.execute("select recsys.refresh_vision_pilot()").fetchone()[0]


class HTTPSVisionQueue:
    def __init__(self, storage):
        self.storage = storage

    def _run(self, action, **args):
        request = Request(self.storage.gateway + "/queue/vision/" + action,
                          data=json.dumps(args, separators=(",", ":")).encode(),
                          headers={**self.storage.headers, "Content-Type": "application/json"})
        with self.storage._open(request) as response:
            body = response.read(8193)
        if len(body) > 8192:
            raise ValueError("invalid vision queue response")
        return json.loads(body)

    def contract(self):
        return self._run("contract")

    def claim(self):
        return self._run("claim")

    def complete(self, job, vector):
        return self._run("complete", requested_photo=job["id"], requested_lease=job["lease"],
                         requested_sha=job["sha256"], requested_space=job["space"],
                         requested_vector=vector)

    def retry(self, job, terminal):
        self._run("retry", requested_photo=job["id"], requested_lease=job["lease"],
                  requested_terminal=terminal)

    def maintenance(self, cleanup=False):
        return self._run("maintenance", requested_cleanup=cleanup)


@contextmanager
def configured_queue(storage):
    if storage.gateway:
        yield HTTPSVisionQueue(storage)
    else:
        with connect(os.environ.get("VISION_DATABASE_URL", "")) as db:
            yield PostgresVisionQueue(db)


class Worker:
    def __init__(self, queue, storage, encoder, space):
        self.queue, self.storage, self.encoder, self.space = queue, storage, encoder, space
        self.cache = OrderedDict()

    def _embedding(self, job):
        import onnxruntime as ort

        checksum = job["sha256"]
        if checksum in self.cache:
            self.cache.move_to_end(checksum)
            return self.cache[checksum], True
        image = self.storage.read(job["path"], job["bytes"], job)
        if hashlib.sha256(image).hexdigest() != checksum:
            raise InvalidDerivative("prepared derivative checksum changed")
        opts = ort.RunOptions()

        def cancel():
            opts.terminate = True

        deadline = threading.Timer(8, cancel)
        deadline.start()
        try:
            output = self.encoder.images([image], opts)[0]
        finally:
            deadline.cancel()
            deadline.join()
        vector = "[" + ",".join(str(number) for number in output) + "]"
        self.cache[checksum] = vector
        if len(self.cache) > 256:
            self.cache.popitem(last=False)
        return vector, False

    def once(self):
        from PIL import UnidentifiedImageError

        self.storage.require_valid_token()
        job = self.queue.claim()
        if job is None:
            return "idle"
        try:
            if job["space"] != self.space:
                raise RuntimeError("vision space changed")
            vector, cached = self._embedding(job)
            complete = self.queue.complete(job, vector)
            return ("cached" if cached else "encoded") if complete else "stale"
        except (InvalidDerivative, UnidentifiedImageError):
            self.queue.retry(job, True)
            return "rejected"
        except VisionStorageKeyRejected:
            # A revoked gateway key cannot release a lease. The queue will
            # reclaim this job after its original expiry.
            raise
        except Exception as error:
            if self.storage.gateway and gateway_retry_after(error) is not None:
                # A claim or completion response can be lost. Wait without more
                # requests; Supabase can recover the lease if it still exists.
                raise
            self.queue.retry(job, False)
            return "retry"

def main():
    from model_artifacts import VISION_SPACE

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--threads", type=int, choices=(1, 2), default=2)
    parser.add_argument("--device", choices=IMAGE_DEVICES, default="cpu", help="device for SigLIP2 image inference")
    parser.add_argument("--max-jobs", type=int, help="stop at the given number of jobs or when the queue is idle")
    args = parser.parse_args()
    if args.max_jobs is not None and not 1 <= args.max_jobs <= 128:
        parser.error("--max-jobs must be 1–128")
    os.environ.update(USE_TORCH="0", HF_HUB_OFFLINE="1", HF_HUB_DISABLE_IMPLICIT_TOKEN="1",
                      TRANSFORMERS_VERBOSITY="error", OPENBLAS_NUM_THREADS=str(args.threads))
    model = MODELS["siglip2"]
    storage = PreparedStorage(os.environ.get("SUPABASE_URL", ""), os.environ.get("SUPABASE_ANON_KEY", ""),
                              os.environ.get("SUPABASE_VISION_TOKEN", ""),
                              gateway_key=os.environ.get("VISION_STORAGE_GATEWAY_KEY", ""))
    gateway = bool(storage.gateway)
    retry_gateway(storage.check, gateway)
    with configured_queue(storage) as queue:
        worker = None
        paused = False
        contract_poll_seconds = 30
        next_contract_check = 0
        counts = Counter()
        processed = 0
        max_idle_delay = 4.0 if gateway else 0.5
        while True:
            if worker is None or time.monotonic() >= next_contract_check:
                contract = retry_gateway(queue.contract, gateway)
                if (contract["space"] != VISION_SPACE or contract["dimension"] != model.dimension
                        or type(contract["enabled"]) is not bool):
                    raise ValueError("Supabase vision contract mismatch")
                # Keep a conservative interval during a rolling upgrade of the gateway.
                claim_interval = contract.get("claim_interval_seconds", 5) if gateway else 0
                if type(claim_interval) is not int or gateway and not 5 <= claim_interval <= 60:
                    raise ValueError("invalid vision claim interval")
                if not contract["enabled"]:
                    if not paused:
                        print(json.dumps({"paused": True}), flush=True)
                    worker = None
                    paused = True
                    if args.max_jobs is not None:
                        return
                    time.sleep(contract_poll_seconds)
                    continue
                if worker is None:
                    files, space = artifacts(model, False)
                    if space["id"] != VISION_SPACE:
                        raise ValueError("vision artifact does not match the pinned space")
                    worker = Worker(
                        queue, storage, VisionEncoder(model, files, args.threads, device=args.device), VISION_SPACE,
                    )
                    ready = {"ready": True, "space": VISION_SPACE, "requested_device": args.device,
                             "device": worker.encoder.device}
                    if worker.encoder.cuda_fallback:
                        ready["cuda_fallback"] = worker.encoder.cuda_fallback
                    print(json.dumps(ready), flush=True)
                    retry_gateway(queue.maintenance, gateway)
                    last = cleaned = time.monotonic()
                    idle_delay = 0.5
                    paused = False
                next_contract_check = time.monotonic() + contract_poll_seconds

            status = retry_gateway(worker.once, gateway)
            counts[status] += 1
            processed += status != "idle"
            done = args.max_jobs is not None and (status == "idle" or processed >= args.max_jobs)
            if done or time.monotonic() - last >= 5:
                cleanup = time.monotonic() - cleaned >= 30
                refreshed = retry_gateway(lambda: queue.maintenance(cleanup), gateway)
                if cleanup:
                    cleaned = time.monotonic()
                print(json.dumps({"jobs": counts, "refreshes": refreshed}), flush=True)
                counts.clear()
                last = time.monotonic()
            if done:
                return
            if status == "idle":
                time.sleep(idle_delay)
                idle_delay = min(max_idle_delay, idle_delay * 2)
            else:
                idle_delay = 0.5
                if claim_interval:
                    time.sleep(claim_interval)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
    except (CudaUnavailable, VisionTokenExpiring, VisionStorageKeyRejected) as error:
        raise SystemExit(f"vision worker stopped: {error}") from None
    except Exception as error:
        # Connection errors can include hostnames, paths or SQL values.
        raise SystemExit("vision worker stopped: " + type(error).__name__) from None
