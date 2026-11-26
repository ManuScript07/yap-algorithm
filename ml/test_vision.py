from pathlib import Path
import base64
from contextlib import nullcontext
import json
import os
import time
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch
from urllib.error import HTTPError, URLError

import numpy as np

from benchmark_vision import compare_image_vectors, evaluate, fuse, photo_scores, scenarios
from vision import CPU_PROVIDER, CUDA_PROVIDER, CudaUnavailable, MODELS, VisionEncoder, open_photo, preload_cuda_libraries, project
from vision_worker import (
    PostgresVisionQueue, PreparedStorage, VisionStorageKeyRejected, VisionTokenExpiring, Worker,
    gateway_retry_after, main, retry_gateway,
)


class VisionTests(unittest.TestCase):
    def test_operator_pause_only_polls_contract_and_resumes_without_restart(self):
        from model_artifacts import VISION_SPACE

        contract = {"space": VISION_SPACE, "dimension": MODELS["siglip2"].dimension}
        queue = Mock()
        queue.contract.side_effect = [{**contract, "enabled": False}, {**contract, "enabled": True}]
        storage = Mock(gateway="https://example.org")

        def paused_wait(seconds):
            self.assertEqual(seconds, 30)
            self.assertEqual(queue.contract.call_count, 1)
            queue.claim.assert_not_called()
            queue.maintenance.assert_not_called()
            encoder.assert_not_called()
            artifacts.assert_not_called()

        with (patch("sys.argv", ["vision_worker.py"]), patch.dict(os.environ),
              patch("vision_worker.artifacts", return_value=({}, {"id": VISION_SPACE})) as artifacts,
              patch("vision_worker.PreparedStorage", return_value=storage),
              patch("vision_worker.configured_queue", return_value=nullcontext(queue)),
              patch("vision_worker.VisionEncoder") as encoder,
              patch("vision_worker.time.sleep", side_effect=paused_wait) as wait,
              patch("builtins.print")):
            encoder.return_value = SimpleNamespace(device="cuda", cuda_fallback=None)
            queue.claim.side_effect = KeyboardInterrupt
            with self.assertRaises(KeyboardInterrupt):
                main()
        wait.assert_called_once_with(30)
        self.assertEqual(queue.contract.call_count, 2)
        encoder.assert_called_once()
        queue.maintenance.assert_called_once()
        queue.claim.assert_called_once()

    def test_gateway_retries_transient_readiness_and_stops_on_rejected_key(self):
        storage = PreparedStorage("http://127.0.0.1:55321", "sb_publishable_test", "", gateway_key="a" * 64)
        response = MagicMock()
        response.__enter__.return_value.status = 204
        transient = HTTPError("http://127.0.0.1:55321", 502, "temporary", {}, None)
        with patch.object(storage, "_open", side_effect=[transient, response]) as probe:
            with (patch("vision_worker.time.sleep") as sleep,
                  patch("vision_worker.random.uniform", return_value=1)):
                retry_gateway(storage.check, enabled=True)
            self.assertEqual(probe.call_count, 2)
            sleep.assert_called_once_with(1)
        with patch.object(storage, "_open", side_effect=VisionStorageKeyRejected) as probe:
            with self.assertRaises(VisionStorageKeyRejected):
                retry_gateway(storage.check, enabled=True)
            probe.assert_called_once()

    def test_gateway_backoff_honors_retry_after_and_recovers(self):
        throttled = HTTPError("https://example.org", 429, "busy", {"Retry-After": "17"}, None)
        unavailable = HTTPError("https://example.org", 503, "busy", {}, None)
        operation = Mock(side_effect=[throttled, URLError("DNS unavailable"), unavailable, "ready"])
        with (patch("vision_worker.time.sleep") as sleep,
              patch("vision_worker.random.uniform", return_value=1)):
            self.assertEqual(retry_gateway(operation, enabled=True), "ready")
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [17, 2, 4])
        date = HTTPError("https://example.org", 503, "busy",
                         {"Retry-After": "Thu, 01 Jan 1970 00:01:00 GMT"}, None)
        with patch("vision_worker.time.time", return_value=50):
            self.assertEqual(gateway_retry_after(date), 10)

    def test_gateway_transport_failure_does_not_immediately_send_another_request(self):
        queue, storage = Mock(), Mock(gateway="http://127.0.0.1:55329")
        queue.claim.return_value = {"id": "photo", "space": "pinned", "sha256": "hash",
                                    "path": "photo/image.jpg", "bytes": 1}
        busy = HTTPError("http://127.0.0.1:55329", 429, "busy", {}, None)
        storage.read.side_effect = busy
        worker = Worker(queue, storage, Mock(), "pinned")

        with self.assertRaises(HTTPError):
            worker.once()
        queue.claim.assert_called_once()
        queue.retry.assert_not_called()
        queue.complete.assert_not_called()

    @unittest.skipUnless(os.name == "nt", "Windows DLL search path")
    def test_gateway_gone_rejects_only_the_current_photo(self):
        storage = PreparedStorage("http://127.0.0.1:55321", "sb_publishable_test", "", gateway_key="a" * 64)
        photo_id = "ddbd9177-22f7-4e22-a5ad-713b05c4a846"
        lease = "8f57239e-a641-4f97-820a-48d0a6df969e"
        job = {"id": photo_id, "lease": lease, "space": "pinned", "sha256": "digest",
               "path": "test/image.jpg", "bytes": 1}
        queue, encoder = Mock(), Mock()
        queue.claim.side_effect = [job, None]
        missing = HTTPError("http://127.0.0.1:55321", 410, "gone", {}, None)
        with patch.object(storage.client, "open", side_effect=missing):
            worker = Worker(queue, storage, encoder, "pinned")
            self.assertEqual(worker.once(), "rejected")
            self.assertEqual(worker.once(), "idle")
        queue.retry.assert_called_once_with(job, True)
        queue.complete.assert_not_called()
        encoder.images.assert_not_called()

    def test_cuda_prepares_the_process_search_path_for_packaged_cudnn(self):
        ort = Mock()
        with TemporaryDirectory() as folder, patch("vision.distribution") as distribution, patch.dict(os.environ):
            cudnn_path = Path(folder).resolve()
            distribution.return_value.locate_file.return_value = cudnn_path
            preload_cuda_libraries(ort)
            preload_cuda_libraries(ort)
            entries = os.environ["PATH"].split(os.pathsep)
            self.assertEqual(entries[0], str(cudnn_path))
            self.assertEqual(entries.count(str(cudnn_path)), 1)
            self.assertEqual(ort.preload_dlls.call_count, 2)

    def test_image_device_selection_keeps_cpu_default_and_explicit_cuda_strict(self):
        encoder = VisionEncoder.__new__(VisionEncoder)
        encoder.model = MODELS["siglip2"]
        cpu, cuda = object(), object()
        encoder._session = Mock(return_value=cpu)
        encoder._cuda_session = Mock(return_value=cuda)

        self.assertEqual(encoder._image_session("cpu"), (cpu, "cpu", None))
        encoder._cuda_session.assert_not_called()
        self.assertEqual(encoder._image_session("auto"), (cuda, "cuda", None))
        encoder._cuda_session.side_effect = CudaUnavailable("test startup failure")
        self.assertEqual(encoder._image_session("auto"), (cpu, "cpu", "test startup failure"))
        with self.assertRaisesRegex(CudaUnavailable, "test startup failure"):
            encoder._image_session("cuda")

    def test_cuda_rejects_a_cpu_session_and_probes_before_returning(self):
        import onnxruntime as ort

        encoder = VisionEncoder.__new__(VisionEncoder)
        encoder.model = MODELS["siglip2"]
        session = Mock()
        encoder._session = Mock(return_value=session)
        encoder._project_images = Mock()
        with patch.object(ort, "get_available_providers", return_value=[CPU_PROVIDER]):
            with self.assertRaisesRegex(CudaUnavailable, "provider unavailable"):
                encoder._cuda_session()
            encoder._session.assert_not_called()
        with (patch.object(ort, "get_available_providers", return_value=[CUDA_PROVIDER, CPU_PROVIDER]),
              patch.object(ort, "preload_dlls", create=True)):
            session.get_providers.return_value = [CPU_PROVIDER]
            with self.assertRaisesRegex(CudaUnavailable, "selected CPU"):
                encoder._cuda_session()
            encoder._project_images.assert_not_called()

            session.get_providers.return_value = [CUDA_PROVIDER, CPU_PROVIDER]
            encoder._project_images.side_effect = RuntimeError("test inference failure")
            with self.assertRaisesRegex(CudaUnavailable, "startup inference failed"):
                encoder._cuda_session()
            session.disable_fallback.assert_called_once_with()
            encoder._project_images.side_effect = None
            self.assertIs(encoder._cuda_session(), session)

    def test_inference_failure_retries_the_lease_without_publishing(self):
        import hashlib

        data = b"prepared photo"
        checksum = hashlib.sha256(data).hexdigest()
        job = {"id": "photo", "space": "pinned", "sha256": checksum, "path": "test/image.jpg", "bytes": len(data)}
        db, storage, encoder = Mock(), Mock(), Mock()
        db.execute.return_value.fetchone.return_value = (job,)
        storage.read.return_value = data
        encoder.images.side_effect = RuntimeError("GPU inference failed")
        worker = Worker(PostgresVisionQueue(db), storage, encoder, "pinned")

        self.assertEqual(worker.once(), "retry")
        self.assertEqual(db.execute.call_count, 2)
        claimed_lease = db.execute.call_args_list[0].args[1][0]
        self.assertEqual(db.execute.call_args.args,
                         ("select recsys.retry_vision_photo(%s::uuid,%s,%s)", ("photo", claimed_lease, False)))
        self.assertEqual(worker.cache, {})

    def test_worker_stops_before_claim_when_storage_token_needs_renewal(self):
        token_body = json.dumps({"role": "yap_feed_vision_worker", "exp": 2000}).encode()
        token = "header." + base64.urlsafe_b64encode(token_body).decode().rstrip("=") + ".signature"
        with patch("vision_worker.time.time", return_value=1000):
            storage = PreparedStorage("http://127.0.0.1:54321", "sb_publishable_test", token)
        db = Mock()
        db.execute.return_value.fetchone.return_value = (None,)
        worker = Worker(PostgresVisionQueue(db), storage, Mock(), "pinned")
        with patch("vision_worker.time.time", return_value=1939):
            self.assertEqual(worker.once(), "idle")
        db.reset_mock()
        for now in (1940, 2001):
            with self.subTest(now=now), patch("vision_worker.time.time", return_value=now):
                with self.assertRaises(VisionTokenExpiring):
                    worker.once()
                db.execute.assert_not_called()

    def test_worker_stops_after_storage_key_revoked(self):
        db, storage = Mock(), Mock()
        job = {"id": "photo", "space": "pinned", "sha256": "digest", "path": "image.jpg", "bytes": 1}
        db.execute.return_value.fetchone.return_value = (job,)
        storage.read.side_effect = VisionStorageKeyRejected()
        worker = Worker(PostgresVisionQueue(db), storage, Mock(), "pinned")
        with self.assertRaises(VisionStorageKeyRejected):
            worker.once()
        self.assertEqual(db.execute.call_count, 1)

    def test_vector_comparison_checks_mixed_retrieval(self):
        cpu = np.eye(12, dtype=np.float32)
        self.assertEqual(compare_image_vectors(cpu, cpu)["mixed_top10_overlap_mean"], 1)
        self.assertGreater(compare_image_vectors(cpu, -cpu)["max_cosine_distance"], 1)

    def test_storage_adapter_only_accepts_leased_derivative_path_shape(self):
        def token(role):
            data = json.dumps({"role": role, "exp": int(time.time()) + 3600}).encode()
            return "header." + base64.urlsafe_b64encode(data).decode().rstrip("=") + ".signature"

        key, worker = token("anon"), token("yap_feed_vision_worker")
        storage = PreparedStorage("http://127.0.0.1:54321", key, worker)
        for path in ("../image.jpg", "https://example.org/image.jpg", "a/thumbnail.jpg", "a//image.jpg"):
            with self.assertRaises(ValueError):
                storage.read(path, 1)
        with self.assertRaises(ValueError):
            PreparedStorage("https://example.org/feed-media", key, worker)
        with self.assertRaises(ValueError):
            PreparedStorage("http://127.0.0.1:54321", token("service_role"), worker)
        with self.assertRaises(ValueError):
            PreparedStorage("http://127.0.0.1:54321", key, token("authenticated"))

    def test_photo_similarity_deduplicates_and_caps_photos(self):
        query = np.asarray([[1.0, 0.0]])
        photos = {"a": np.asarray([1.0, 0.0]), "b": np.asarray([0.0, 1.0])}
        for policy in ("max", "mean"):
            with self.subTest(policy=policy):
                one = photo_scores(query, photos, ["a"], policy)
                np.testing.assert_array_equal(one, photo_scores(query, photos, ["a", "a", "a"], policy))
                mixed = photo_scores(query, photos, ["a", "b"], policy)
                self.assertLessEqual(mixed[0], one[0])
                with self.assertRaises(ValueError):
                    photo_scores(query, photos, ["a"] * 4, policy)
        self.assertLess(photo_scores(query, photos, ["a", "b"], "mean")[0], 1.0)

    def test_vision_or_text_can_supply_fallback_without_additive_boost(self):
        text = np.asarray([[5.0, 5.0, np.nan, np.nan], [4.0, 2.0, 1.0, 0.0]])
        vision = np.asarray([[6.0, np.nan, 6.0, np.nan], [40.0, 20.0, 10.0, 0.0]])
        actual = fuse(text, vision)
        np.testing.assert_array_equal(actual[0], [0.5, 0.5, 0.5, 0.0])
        np.testing.assert_array_equal(actual[1], [0.875, 0.625, 0.375, 0.125])

    def test_photo_retrieval_cannot_rank_its_own_example(self):
        query = [{"id": "self", "topic": "cats"}]
        targets = [*query, {"id": "other", "topic": "cats"}, {"id": "dog", "topic": "dogs"}]
        score = [[1.0, 0.1, 0.7]]
        with_self = evaluate(score, query, targets, k=1)
        excluded = evaluate(score, query, targets, exclude_self=True, k=1)
        self.assertEqual(with_self["ndcg"], 1.0)
        self.assertEqual(excluded["ndcg"], 0.0)

    def test_conflicting_caption_does_not_change_photos_or_reference_topic(self):
        case = scenarios({"text": "cats", "photos": ["a", "b", "c"]}, {"text": "dogs", "photos": ["d"]})
        self.assertEqual(case["aligned"].photos, case["caption_conflict"].photos)
        self.assertEqual(case["caption_conflict"].caption, "dogs")
        self.assertEqual(case["mixed_topics"].photos, ("a", "b", "d"))

    def test_projected_output_requires_finite_nonzero_correct_dimension(self):
        inputs = {"pixel_values": np.zeros((1, 3, 224, 224)), "unused": []}

        def session(value):
            def run(outputs, feeds):
                self.assertEqual(outputs, ["pooler_output"])
                self.assertEqual(set(feeds), {"pixel_values"})
                return [value]
            return SimpleNamespace(get_inputs=lambda: [SimpleNamespace(name="pixel_values")], run=run)

        np.testing.assert_allclose(project(session([[3, 4]]), inputs, "pooler_output", 2), [[0.6, 0.8]])
        for bad in ([[0, 0]], [[1]], [[np.inf, 1]]):
            with self.assertRaises(ValueError):
                project(session(bad), inputs, "pooler_output", 2)

    def test_decoder_rejects_animated_png(self):
        from PIL import Image

        with TemporaryDirectory() as folder:
            path = Path(folder) / "animation.png"
            with Image.new("RGB", (4, 4), "red") as red, Image.new("RGB", (4, 4), "blue") as blue:
                red.save(path, save_all=True, append_images=[blue], duration=100)
            with self.assertRaisesRegex(ValueError, "frame count"):
                open_photo(path)
