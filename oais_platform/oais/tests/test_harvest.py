import os
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

from django.utils import timezone
from rest_framework.test import APITestCase

from oais_platform.oais.enums import StepFailureType
from oais_platform.oais.models import Archive, Status, Step, StepName, StepType
from oais_platform.oais.tasks.create_sip import harvest, harvest_manager
from oais_platform.oais.tests.am_utils import AM_INSTANCES
from oais_platform.settings import (
    HARVEST_MAX_RETRY_COUNT,
    HARVEST_PROCESSING_TIME_LIMIT,
    SIP_STORE_BASEPATH,
)

TASK_ID = "test_task_id"


class HarvestTest(APITestCase):
    def setUp(self):
        self.archive = Archive.objects.create(
            recid="1",
            source="test_source",
            original_file_size=100,
        )
        self.step = Step.objects.create(
            archive=self.archive,
            step_name=StepName.HARVEST,
            status=Status.SUBMITTED,
            celery_task_id=TASK_ID,
        )
        self.archive.set_last_step(self.step.id)
        self.step.step_type.size_limit_bytes = 200
        self.step.step_type.concurrency_limit = 1
        self.step.step_type.save()

    @patch("oais_platform.oais.tasks.pipeline_actions.dispatch_task")
    @patch("oais_platform.oais.tasks.utils.hashlib.md5")
    @patch("bagit_create.main.process")
    def test_harvest_success(self, bagit_create, hashlib_mock, dispatch_task):
        sip_folder = "result_folder"
        bagit_create.return_value = {"status": 0, "foldername": sip_folder}
        hashlib_mock.return_value.hexdigest.return_value = (
            "d05f759adf39458dab33ab21b6cd117e"
        )
        fake_file1 = MagicMock()
        fake_file1.stat.return_value.st_size = (
            self.step.step_type.size_limit_bytes - 100
        )

        with patch.object(Path, "rglob", return_value=[fake_file1]):
            result = self._run_harvest()
        self.assertEqual(result["status"], 0)
        self.assertEqual(result["foldername"], sip_folder)
        self.assertEqual(result["artifact"]["artifact_name"], "SIP")
        self.assertEqual(
            result["artifact"]["artifact_localpath"],
            os.path.join(
                SIP_STORE_BASEPATH,
                "test_source",
                "d05f/759a/df39/458d/ab33/ab21/b6cd/117e",
                sip_folder,
            ),
        )
        self.step.refresh_from_db()
        self.assertEqual(self.step.status, Status.COMPLETED)
        self.assertEqual(self.step.step_type.current_size_bytes, 0)
        expected_path = (
            Path(SIP_STORE_BASEPATH)
            / "test_source"
            / "d05f/759a/df39/458d/ab33/ab21/b6cd/117e"
        )
        self.assertTrue(expected_path.exists())
        self.archive.refresh_from_db()
        dispatch_task.assert_called_once_with(
            StepType.get_by_stepname(StepName.VALIDATION),
            self.archive.id,
            self.archive.last_step.id,
        )

    def test_harvest_file_size_exceeded(self):
        self.archive.set_original_file_size(self.step.step_type.size_limit_bytes + 100)

        result = self._run_harvest()
        self.assertEqual(result["status"], 1)
        self.assertEqual(result["errormsg"], "Record is too large to be harvested.")
        self.step.refresh_from_db()
        self.assertEqual(self.step.status, Status.FAILED)
        self.assertEqual(self.step.failure_type, StepFailureType.SIZE_EXCEEDED)
        self.assertEqual(self.step.step_type.current_size_bytes, 0)

    def test_harvest_aggr_file_size_exceeded(self):
        self._create_with_current_size(
            self.step.step_type.size_limit_bytes - self.archive.original_file_size + 1
        )

        result = self._run_harvest()
        self.assertIn("Aggregated file size limit reached", result["message"])
        self.step.refresh_from_db()
        self.assertEqual(self.step.status, Status.WAITING)
        self.assertNotIn("retry_count", self.step.input_data_json or {})
        self.assertEqual(
            self.step.step_type.current_size_bytes,
            self.step.step_type.size_limit_bytes - self.archive.original_file_size + 1,
        )

    @patch("oais_platform.oais.tasks.utils.hashlib.md5")
    @patch("bagit_create.main.process")
    def test_harvest_bagit_exception(self, bagit_create, hashlib_mock):
        exc_msg = "bagit-create exception"
        bagit_create.side_effect = RuntimeError(exc_msg)
        hashlib_mock.return_value.hexdigest.return_value = (
            "d05f759adf39458dab33ab21b6cd117e"
        )

        result = self._run_harvest()
        self.assertEqual(result["status"], 1)
        self.assertEqual(result["errormsg"], exc_msg)
        self.step.refresh_from_db()
        self.assertEqual(self.step.status, Status.FAILED)
        self.assertEqual(self.step.step_type.current_size_bytes, 0)
        expected_path = (
            Path(SIP_STORE_BASEPATH)
            / "test_source"
            / "d05f/759a/df39/458d/ab33/ab21/b6cd/117e"
        )
        self.assertFalse(expected_path.exists())

    @patch("bagit_create.main.process")
    def test_harvest_bagit_redirect(self, bagit_create):
        exc_msg = "Metadata request was redirected"
        bagit_create.side_effect = RuntimeError(exc_msg)

        result = self._run_harvest()
        self.assertEqual(result["status"], 1)
        self.assertEqual(result["errormsg"], exc_msg)
        self.step.refresh_from_db()
        self.assertEqual(self.step.status, Status.FAILED)
        self.assertEqual(self.step.step_type.current_size_bytes, 0)

    @patch("bagit_create.main.process")
    def test_harvest_retry_failed(self, bagit_create):
        bagit_create.return_value = {"status": 1, "errormsg": "502 Bad Gateway"}

        self._run_harvest()
        self.step.refresh_from_db()
        self.assertEqual(self.step.status, Status.WAITING)
        self.assertEqual(self.step.input_data_json["retry_count"], 1)
        self.assertEqual(self.step.output_data_json["details"], "502 Bad Gateway")
        self.assertEqual(self.step.step_type.current_size_bytes, 0)

    @patch("bagit_create.main.process")
    def test_harvest_retries_exceeded(self, bagit_create):
        bagit_create.return_value = {"status": 1, "errormsg": "502 Bad Gateway"}

        self.step.set_input_data_field("retry_count", HARVEST_MAX_RETRY_COUNT)
        result = self._run_harvest()
        self.assertEqual(result["status"], 1)
        self.assertIn("Max retries exceeded", result["errormsg"])
        self.step.refresh_from_db()
        self.assertEqual(self.step.status, Status.FAILED)
        self.assertEqual(self.step.failure_type, StepFailureType.HTTP_502)
        self.assertEqual(self.step.step_type.current_size_bytes, 0)

    @patch("bagit_create.main.process")
    def test_harvest_non_retriable_failed(self, bagit_create):
        self._create_with_current_size(50)
        bagit_create.return_value = {"status": 1, "errormsg": "Error"}

        result = self._run_harvest()
        self.assertEqual(result["status"], 1)
        self.assertEqual(result["errormsg"], "Error")
        self.step.refresh_from_db()
        self.assertEqual(self.step.status, Status.FAILED)
        self.assertEqual(self.step.step_type.current_size_bytes, 50)

    def _run_harvest(self):
        harvest.apply(args=[self.archive.id, self.step.id], task_id=TASK_ID, throw=True)
        self.step.refresh_from_db()
        return self.step.output_data_json

    def _create_with_current_size(self, size):
        archive = Archive.objects.create(
            recid="2", source="test_source", original_file_size=size
        )
        Step.objects.create(
            archive=archive, step_name=StepName.HARVEST, status=Status.IN_PROGRESS
        )
