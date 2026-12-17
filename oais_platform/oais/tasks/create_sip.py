import logging
import os
import re
import shutil
import time
import uuid
from datetime import timedelta

import bagit_create
from celery import shared_task, states
from celery.utils.log import get_task_logger
from django.db import models, transaction
from django.utils import timezone

from oais_platform.celery import app
from oais_platform.oais.enums import StepFailureType
from oais_platform.oais.models import Archive, Status, Step, StepName, StepType
from oais_platform.oais.tasks.pipeline_actions import finalize
from oais_platform.oais.tasks.scheduled_harvest import finalize_finished_batches
from oais_platform.oais.tasks.utils import (
    cleanup_empty_path,
    create_path_artifact,
    generate_directory_structure,
    get_api_key_for_step,
    get_failure_type_from_status_code,
    set_and_return_error,
)
from oais_platform.settings import (
    BIC_WORKDIR,
    HARVEST_MAX_RETRY_COUNT,
    HARVEST_PROCESSING_TIME_LIMIT,
    HARVEST_RETRY_BASE_MINUTES,
    LOCAL_UPLOAD_PATH,
    SIP_STORE_BASEPATH,
    UPLOAD_DELETION_CUTOFF_DAYS,
)

logger = get_task_logger(__name__)

ACTIVE_HARVEST_STATUSES = [Status.SUBMITTED, Status.IN_PROGRESS]


@shared_task(name="harvest_manager", bind=True, ignore_result=True)
def harvest_manager(self):
    """
    Manage the tasks needed for harvesting:
     - finalize harvest batches whose harvest steps are all finished
     - check the submitted and in progress harvests and retry the timed out ones
     - create tasks to start new harvests
    """
    logger.info("Running harvest manager...")
    try:
        finalize_finished_batches()
    except Exception as err:
        logger.error(f"Failed to finalize finished harvest batches: {err}")

    step_type = StepType.objects.get(name=StepName.HARVEST)

    try:
        current_harvests_count = _check_in_progress_harvests()
    except Exception as err:
        logger.error(f"Failed to check ongoing harvests: {err}")
        return

    if step_type.concurrency_limit is None:
        logger.warning(
            "Harvest step type has no concurrency limit set. No new harvests will be triggered."
        )
        return

    if current_harvests_count >= step_type.concurrency_limit:
        logger.info("Maximum number of harvests currently in progress.")
        return

    if step_type.enabled:
        amount = step_type.concurrency_limit - current_harvests_count
        _trigger_new_harvests(amount, step_type)
    else:
        logger.info("Harvest step type is disabled. No new harvests will be triggered.")


@shared_task(name="harvest", bind=True, ignore_result=True)
def harvest(self, archive_id, step_id):
    """
    Run BagIt-Create to harvest data from upstream, preparing a
    Submission Package (SIP)
    """
    bic_version = bagit_create.version.get_version()
    logger.info(
        f"Starting harvest of Archive {archive_id} using BagIt Create {bic_version}"
    )

    step = Step.objects.get(pk=step_id)
    try:
        result = _run_harvest(self, archive_id, step)
    except Exception as err:
        set_and_return_error(step, str(err))
        return

    if result is None:
        return

    finalize(
        self=self,
        current_status=states.SUCCESS,
        retval=result,
        task_id=None,
        args=[archive_id, step_id],
        kwargs=None,
        einfo=None,
    )


def _run_harvest(task, archive_id, step):
    """
    Returns the result of the harvest, or None if the harvest was not run
    to completion (step not submitted for this task, or put back to waiting).
    """
    archive = Archive.objects.get(pk=archive_id)

    with transaction.atomic():
        harvest_step_type = StepType.objects.select_for_update().get(
            name=StepName.HARVEST
        )
        step.refresh_from_db()
        if (
            step.status != Status.SUBMITTED
            or step.celery_task_id != task.request.id
        ):
            logger.warning(
                f"Step {step.id} is in status {step.status} with task {step.celery_task_id}, not starting a harvest"
            )
            return None

        size = archive.original_file_size
        if not size:
            logger.warning(
                f"Archive {archive.id} does not have file size set, skipping size checks."
            )
        elif size > harvest_step_type.size_limit_bytes:
            logger.warning(
                f"Archive {archive.id} exceeds file size limit ({harvest_step_type.size_limit_bytes // (1024**3)}GB)."
            )
            step.set_failure_type(StepFailureType.SIZE_EXCEEDED)
            return {
                "status": 1,
                "errormsg": "Record is too large to be harvested.",
            }
        elif harvest_step_type.current_size_bytes > harvest_step_type.size_limit_bytes:
            logger.warning(
                f"Archive {archive.id} exceeds aggregated file size limit "
                f"({harvest_step_type.size_limit_bytes // (1024**3)}GB), waiting for capacity."
            )
            _set_harvest_waiting(
                step,
                {
                    "status": 0,
                    "message": "Aggregated file size limit reached, waiting to start harvesting",
                },
            )
            return None

        _set_harvest_in_progress(step)

    api_key = get_api_key_for_step(step)

    if not api_key:
        logger.info(
            f"The given source({archive.source}) might requires an API key which was not provided."
        )

    try:
        sip_path = generate_directory_structure(SIP_STORE_BASEPATH, archive)
    except Exception as e:
        return {"status": 1, "errormsg": str(e)}
    try:
        bagit_result = bagit_create.main.process(
            recid=archive.recid,
            source=archive.source,
            loglevel=logging.WARNING,
            target=sip_path,
            token=api_key,
            workdir=BIC_WORKDIR,
        )
    except Exception as e:
        cleanup_empty_path(sip_path, SIP_STORE_BASEPATH, archive.source)
        return {"status": 1, "errormsg": str(e)}

    logger.info(bagit_result)

    if bagit_result["status"] == 1:
        return _handle_bagit_error(archive_id, step, bagit_result)

    return _handle_successful_bagit(archive, bagit_result, sip_path)


@shared_task(
    name="upload", bind=True, ignore_result=True, after_return=finalize, max_retries=5
)
def upload(self, archive_id, step_id):
    """
    Run BagIt-Create to prepare a Submission Package (SIP) from a locally uploaded file
    """
    bic_version = bagit_create.version.get_version()
    logger.info(
        f"Starting processing of Archive {archive_id} using BagIt Create {bic_version}"
    )
    archive = Archive.objects.get(pk=archive_id)
    step = Step.objects.get(pk=step_id)
    step.set_status(Status.IN_PROGRESS)

    if not step.input_data_json:
        step.set_failure_type(StepFailureType.MISSING_INPUT_DATA)
        return {"status": 1, "errormsg": "Missing input data for step"}

    try:
        sip_path = generate_directory_structure(SIP_STORE_BASEPATH, archive)
    except Exception as e:
        return {
            "status": 1,
            "errormsg": str(e),
            "tmp_dir": step.input_data_json.get("tmp_dir"),
            "author": step.input_data_json.get("author"),
        }
    try:
        bagit_result = bagit_create.main.process(
            recid=archive.recid,
            source=archive.source,
            loglevel=logging.WARNING,
            target=sip_path,
            source_path=step.input_data_json.get("tmp_dir"),
            author=step.input_data_json.get("author"),
            workdir=BIC_WORKDIR,
        )
    except Exception as e:
        cleanup_empty_path(sip_path, SIP_STORE_BASEPATH, archive.source)
        return {
            "status": 1,
            "errormsg": str(e),
            "tmp_dir": step.input_data_json.get("tmp_dir"),
            "author": step.input_data_json.get("author"),
        }

    logger.info(bagit_result)

    if bagit_result["status"] == 1:
        return {
            "status": 1,
            "errormsg": str(bagit_result["errormsg"]),
            "tmp_dir": step.input_data_json.get("tmp_dir"),
            "author": step.input_data_json.get("author"),
        }

    _delete_local_upload(step.input_data_json.get("tmp_dir"))

    return _handle_successful_bagit(archive, bagit_result, sip_path)


@shared_task(name="upload_cleanup", bind=True, ignore_result=True)
def upload_cleanup(self):
    if not os.path.exists(LOCAL_UPLOAD_PATH):
        logger.warning("Cannot clean up uploads: local upload path does not exist")
        return

    cutoff_time = time.time() - (UPLOAD_DELETION_CUTOFF_DAYS * 24 * 60 * 60)
    for dir_path, _, filenames in os.walk(LOCAL_UPLOAD_PATH, topdown=False):
        for filename in filenames:
            file_path = os.path.join(dir_path, filename)

            try:
                last_modified = os.path.getmtime(file_path)
                if last_modified < cutoff_time:
                    os.remove(file_path)

            except Exception as e:
                logger.error(f"Error deleting file {file_path}: {e}")

        try:
            dir_last_modified = os.path.getmtime(dir_path)
            if dir_last_modified < cutoff_time or not os.listdir(dir_path):
                os.rmdir(dir_path)
        except Exception as e:
            logger.error(f"Error deleting directory {dir_path}: {e}")


def _check_in_progress_harvests():
    time_limit_cutoff = timezone.now() - timedelta(
        minutes=HARVEST_PROCESSING_TIME_LIMIT
    )
    timed_out_steps = Step.objects.filter(
        step_name=StepName.HARVEST,
        status__in=ACTIVE_HARVEST_STATUSES,
        start_date__lt=time_limit_cutoff,
    )
    timed_out_count = sum(_handle_timed_out_harvest(step) for step in timed_out_steps)
    if timed_out_count:
        logger.info(f"Handled {timed_out_count} timed out harvests.")

    return Step.objects.filter(
        step_name=StepName.HARVEST, status__in=ACTIVE_HARVEST_STATUSES
    ).count()


def _trigger_new_harvests(amount, step_type):
    waiting_steps = (
        Step.objects.filter(
            step_name=StepName.HARVEST,
            status=Status.WAITING,
            archive__last_step_id=models.F("pk"),
        )
        .filter(
            models.Q(input_data_json__retry_after__isnull=True)
            | models.Q(input_data_json__retry_after__lte=timezone.now().isoformat())
        )
        .select_related("archive")
        .order_by("create_date")
    )

    available_size = step_type.size_limit_bytes - step_type.current_size_bytes
    submitted_count = 0
    for step in waiting_steps.iterator():
        if submitted_count >= amount:
            break
        size = step.archive.original_file_size or 0
        if size <= step_type.size_limit_bytes:
            if size > available_size:
                continue
            available_size -= size
        _submit_harvest(step)
        submitted_count += 1

    if submitted_count:
        logger.info(f"Submitted {submitted_count} new harvests.")
    else:
        logger.info("No new harvests: no waiting harvest steps can be started.")


def _submit_harvest(step):
    task_id = str(uuid.uuid4())
    step.set_task(task_id)
    step.set_start_date()
    step.set_status(Status.SUBMITTED)
    harvest.apply_async(args=(step.archive_id, step.id), task_id=task_id)


def _handle_timed_out_harvest(step):
    with transaction.atomic():
        step = Step.objects.select_for_update().get(pk=step.id)
        if step.status not in ACTIVE_HARVEST_STATUSES:
            return False

        logger.warning(
            f"Harvest of Archive {step.archive_id} exceeded the processing time limit ({HARVEST_PROCESSING_TIME_LIMIT} mins)."
        )
        if step.celery_task_id:
            app.control.revoke(step.celery_task_id, terminate=True)

        if not _retry_harvest(step, "processing time limit reached"):
            set_and_return_error(
                step,
                f"Max retries exceeded for harvesting Archive {step.archive_id}. Details: Harvest processing time limit reached.",
                failure_type=StepFailureType.TIMEOUT,
            )
    return True


def _set_harvest_in_progress(step):
    """
    Set the step in progress and clear output data left over from a previous retry attempt.
    """
    step.set_status(Status.IN_PROGRESS)
    step.set_output_data({})


def _set_harvest_waiting(step, output_data):
    step.set_status(Status.WAITING)
    step.set_start_date(reset=True)
    step.set_output_data(output_data)


def _get_retry_count(step):
    return (step.input_data_json or {}).get("retry_count", 0)


def _retry_harvest(step, reason, details=None):
    retry_count = _get_retry_count(step)
    if retry_count >= HARVEST_MAX_RETRY_COUNT:
        logger.info(
            f"Quitting retrying harvest of Archive {step.archive_id} after {retry_count} attempts"
        )
        return False

    delay_minutes = HARVEST_RETRY_BASE_MINUTES * 2**retry_count
    retry_after = timezone.now() + timedelta(minutes=delay_minutes)
    logger.info(
        f"Retrying harvest of Archive {step.archive_id} in {delay_minutes} minutes (attempt {retry_count + 1})"
    )
    step.set_input_data_field("retry_count", retry_count + 1)
    step.set_input_data_field("retry_after", retry_after.isoformat())
    output_data = {
        "status": 0,
        "message": f"Retrying in {delay_minutes} minutes ({reason})",
    }
    if details:
        output_data["details"] = details
    _set_harvest_waiting(step, output_data)
    return True


def _handle_bagit_error(archive_id, step, bagit_result):
    """
    Handles a failed bagit_result, retrying for specific HTTP error codes.
    Returns None if a retry is initiated (step put back to waiting),
    otherwise an error dict (max retries hit or error is not retryable).
    """
    error_msg = str(bagit_result["errormsg"])
    step_failure_type = None
    retry = False
    retry_codes = {
        "429": "Rate limit exceeded.",
        "408": "Request timeout.",
        "502": "Bad gateway",
        "503": "Service unavailable",
        "504": "Gateway timeout",
    }
    if "Metadata request was redirected" in error_msg:
        logger.warning(f"Archive {archive_id}: URL was redirected; skipping download.")
        step.set_failure_type(StepFailureType.HTTP_REDIRECT)
        return {"status": 1, "errormsg": error_msg}
    elif any(key in error_msg for key in retry_codes):
        code = next(key for key in retry_codes if key in error_msg)
        logger.warning(retry_codes[code])
        step_failure_type = get_failure_type_from_status_code(code)
        retry = True

    if retry:
        if _retry_harvest(step, "bagit-create error", error_msg):
            return None

        message = f"Max retries exceeded for harvesting Archive {archive_id}. Details: {error_msg}"
        logger.error(message)
        step.set_failure_type(step_failure_type)
        return {"status": 1, "errormsg": message}

    match = re.search(r"HTTP\s+(\d+)", error_msg)
    if match:
        step_failure_type = get_failure_type_from_status_code(match.group(1))
        step.set_failure_type(step_failure_type)

    logger.warning(f"Harvesting error for Archive {archive_id}: {error_msg}")
    return {"status": 1, "errormsg": error_msg}


def _handle_successful_bagit(archive, bagit_result, sip_path=None):
    """
    Update archive path and size and create the artifact.
    """
    sip_folder_name = bagit_result["foldername"]

    if sip_path:
        sip_folder_name = os.path.join(sip_path, sip_folder_name)

    # Left unzipped: the validate step will zip it
    archive.set_path(sip_folder_name)
    archive.update_sip_size()

    # Create a SIP path artifact
    output_artifact = create_path_artifact(
        "SIP",
        os.path.join(SIP_STORE_BASEPATH, sip_folder_name),
        sip_folder_name,
    )

    bagit_result["artifact"] = output_artifact

    return bagit_result


def _delete_local_upload(upload_path):
    """
    Deletes the folder and its contents on the specified path.
    """
    if not os.path.exists(upload_path):
        logger.warning(f"Attempted to delete non-existent folder: {upload_path}")
        return
    try:
        shutil.rmtree(upload_path)
    except OSError as e:
        logger.error(f"Error deleting folder {upload_path}: {e}")
