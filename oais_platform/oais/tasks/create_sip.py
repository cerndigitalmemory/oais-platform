import logging
import os
import re
import shutil
import time

import bagit_create
from celery import shared_task
from celery.utils.log import get_task_logger
from django.db import transaction

from oais_platform.oais.enums import StepFailureType
from oais_platform.oais.models import Archive, Status, Step, StepName, StepType
from oais_platform.oais.tasks.pipeline_actions import finalize
from oais_platform.oais.tasks.utils import (
    cleanup_empty_path,
    create_path_artifact,
    generate_directory_structure,
    get_api_key_for_step,
    get_failure_type_from_status_code,
)
from oais_platform.settings import (
    BIC_WORKDIR,
    LOCAL_UPLOAD_PATH,
    SIP_STORE_BASEPATH,
    UPLOAD_DELETION_CUTOFF_DAYS,
)

logger = get_task_logger(__name__)

RETRY_INTERVAL_MINUTES = 2


@shared_task(
    name="harvest", bind=True, ignore_result=True, after_return=finalize, max_retries=5
)
def harvest(self, archive_id, step_id):
    """
    Run BagIt-Create to harvest data from upstream, preparing a
    Submission Package (SIP)
    """
    bic_version = bagit_create.version.get_version()
    logger.info(
        f"Starting harvest of Archive {archive_id} using BagIt Create {bic_version}"
    )

    archive = Archive.objects.get(pk=archive_id)
    step = Step.objects.get(pk=step_id)

    size = archive.original_file_size
    if not size:
        logger.warning(
            f"Archive {archive.id} does not have file size set, skipping size checks."
        )
        _set_harvest_in_progress(step)
    else:
        retry = False
        with transaction.atomic():
            harvest_step_type = StepType.objects.select_for_update().get(
                name=StepName.HARVEST
            )
            if size > harvest_step_type.size_limit_bytes:
                logger.warning(
                    f"Archive {archive.id} exceeds file size limit ({harvest_step_type.size_limit_bytes // (1024**3)}GB)."
                )
                step.set_failure_type(StepFailureType.SIZE_EXCEEDED)
                return {
                    "status": 1,
                    "errormsg": "Record is too large to be harvested.",
                }

            if (
                size + harvest_step_type.current_size_bytes
                > harvest_step_type.size_limit_bytes
            ):
                logger.warning(
                    f"Archive {archive.id} exceeds aggregated file size limit "
                    f"({harvest_step_type.size_limit_bytes // (1024**3)}GB)."
                )
                if self.request.retries >= self.max_retries:
                    step.set_failure_type(StepFailureType.AGGR_SIZE_EXCEEDED)
                    return {
                        "status": 1,
                        "errormsg": "Max retries exceeded for aggregated file size limit exceeded.",
                    }
                step.set_status(Status.WAITING)
                step.set_output_data(
                    {
                        "message": f"Retrying in {RETRY_INTERVAL_MINUTES} minutes (aggregated file size limit exceeded)",
                    }
                )
                retry = True
            else:
                _set_harvest_in_progress(step)

        if retry:
            raise self.retry(
                exc=Exception(
                    f"Retrying in {RETRY_INTERVAL_MINUTES} minutes (aggregated file size limit exceeded)"
                ),
                countdown=RETRY_INTERVAL_MINUTES * 60,
            )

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

    if error_response := _handle_bagit_error(self, archive_id, step, bagit_result):
        return error_response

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


def _set_harvest_in_progress(step):
    """
    Set the step in progress and clear output data left over from a previous retry attempt.
    """
    step.set_status(Status.IN_PROGRESS)
    step.set_output_data({})


def _handle_bagit_error(task, archive_id, step, bagit_result):
    """
    Checks the bagit_result for errors and handles retries for specific HTTP error codes.
    Raises task.retry if a retry is initiated.
    Returns an error dict if max retries is hit or error is not retryable.
    """
    if bagit_result["status"] == 1:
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
            logger.warning(
                f"Archive {archive_id}: URL was redirected; skipping download."
            )
            step.set_failure_type(StepFailureType.HTTP_REDIRECT)
            return {"status": 1, "errormsg": error_msg}
        elif any(key in error_msg for key in retry_codes):
            code = next(key for key in retry_codes if key in error_msg)
            logger.warning(retry_codes[code])
            step_failure_type = get_failure_type_from_status_code(code)
            retry = True

        if retry:
            if task.request.retries >= task.max_retries:
                message = f"Max retries exceeded for harvesting Archive {archive_id}. Details: {error_msg}"
                logger.error(message)
                step.set_failure_type(step_failure_type)
                return {"status": 1, "errormsg": message}

            step.set_status(Status.WAITING)
            step.set_output_data(
                {
                    "status": 0,
                    "message": f"Retrying in {RETRY_INTERVAL_MINUTES} minutes (bagit-create error)",
                    "details": error_msg,
                }
            )
            raise task.retry(
                exc=Exception(error_msg), countdown=RETRY_INTERVAL_MINUTES * 60
            )

        match = re.search(r"HTTP\s+(\d+)", error_msg)
        if match:
            step_failure_type = get_failure_type_from_status_code(match.group(1))
            step.set_failure_type(step_failure_type)

        logger.warning(f"Harvesting error for Archive {archive_id}: {error_msg}")
        return {"status": 1, "errormsg": error_msg}

    return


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
