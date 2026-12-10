import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

from doozerlib.backend.konflux_watcher import KonfluxWatcher
from kubernetes.client import Configuration
from kubernetes.client.exceptions import ApiException
from kubernetes.dynamic.exceptions import ConflictError


class TestKonfluxWatcherTimeouts(unittest.TestCase):
    def setUp(self):
        with (
            patch("doozerlib.backend.konflux_watcher.DynamicClient"),
            patch("doozerlib.backend.konflux_watcher.threading.Thread.start"),
        ):
            self.watcher = KonfluxWatcher("test-namespace", Configuration(), Mock())
        self.api = Mock()
        self.now = datetime.now(timezone.utc)

    def _timestamp(self, hours_ago):
        return (self.now - timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _check_timeout(self, run):
        self.watcher._cancel_if_timed_out("test-run", run, self.api)

    def test_pending_run_has_a_separate_queue_budget(self):
        run = {
            "metadata": {"creationTimestamp": self._timestamp(8), "resourceVersion": "42"},
            "status": {"conditions": [{"type": "Succeeded", "status": "Unknown", "reason": "PipelineRunPending"}]},
        }

        self._check_timeout(run)
        self.api.patch.assert_not_called()

        run["metadata"]["creationTimestamp"] = self._timestamp(13)
        with self.assertLogs(level="ERROR") as logs:
            self._check_timeout(run)
        self.assertIn("exceeded queue timeout", logs.output[0])
        self.api.patch.assert_called_once()
        self.assertEqual(
            self.api.patch.call_args.kwargs["body"],
            {"metadata": {"resourceVersion": "42"}, "spec": {"status": "Cancelled"}},
        )

    def test_running_build_gets_five_hours_after_starting(self):
        run = {
            "metadata": {"creationTimestamp": self._timestamp(15)},
            "status": {"startTime": self._timestamp(4)},
        }

        self._check_timeout(run)
        self.api.patch.assert_not_called()

        run["status"]["startTime"] = self._timestamp(6)
        with self.assertLogs(level="ERROR") as logs:
            self._check_timeout(run)
        self.assertIn("exceeded build timeout", logs.output[0])
        self.api.patch.assert_called_once()

    def test_run_that_starts_during_queue_cancellation_keeps_running(self):
        run = {"metadata": {"creationTimestamp": self._timestamp(13), "resourceVersion": "42"}}
        self.api.patch.side_effect = ConflictError(ApiException(status=409))

        self._check_timeout(run)
        self.api.patch.assert_called_once()

        run["metadata"]["resourceVersion"] = "43"
        run["status"] = {"startTime": self._timestamp(1)}
        self._check_timeout(run)
        self.api.patch.assert_called_once()

    def test_queue_override_applies_before_start_even_with_a_start_timestamp(self):
        run = {
            "metadata": {
                "creationTimestamp": self._timestamp(3),
                "annotations": {"art-queue-timeout-minutes": "120", "art-overall-timeout-minutes": "600"},
            },
            "spec": {"status": "PipelineRunPending"},
            "status": {"startTime": self._timestamp(1)},
        }

        with self.assertLogs(level="ERROR") as logs:
            self._check_timeout(run)
        self.assertIn("exceeded queue timeout 2:00:00", logs.output[0])
        self.api.patch.assert_called_once()

    def test_build_override_applies_after_starting(self):
        run = {
            "metadata": {
                "creationTimestamp": self._timestamp(8),
                "annotations": {"art-queue-timeout-minutes": "60", "art-overall-timeout-minutes": "240"},
            },
            "status": {"startTime": self._timestamp(3)},
        }

        self._check_timeout(run)
        self.api.patch.assert_not_called()

        run["status"]["startTime"] = self._timestamp(4.5)
        with self.assertLogs(level="ERROR") as logs:
            self._check_timeout(run)
        self.assertIn("exceeded build timeout 4:00:00", logs.output[0])
        self.api.patch.assert_called_once()

    def test_build_with_pending_pod_can_still_time_out(self):
        run = {
            "metadata": {"creationTimestamp": self._timestamp(8)},
            "status": {"startTime": self._timestamp(4)},
        }
        pod = {
            "metadata": {"name": "test-pod", "creationTimestamp": self._timestamp(3)},
            "status": {"phase": "Pending"},
        }
        self.watcher._pod_cache["test-run"] = {"test-pod": (pod, {})}

        with self.assertLogs(level="ERROR") as logs:
            self._check_timeout(run)
        self.assertIn("Pod test-pod has been pending", logs.output[0])
        self.api.patch.assert_called_once()
