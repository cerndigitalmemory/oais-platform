import hashlib
import logging
import os
import secrets
import shutil
from pathlib import Path

from celery import current_app
from cryptography.fernet import Fernet
from django.contrib.auth.models import User
from django.contrib.postgres.fields import ArrayField
from django.core.exceptions import ObjectDoesNotExist
from django.db import models, transaction
from django.db.models import (
    Avg,
    Case,
    Count,
    DurationField,
    ExpressionWrapper,
    F,
    IntegerField,
    When,
)
from django.db.models.functions import Coalesce
from django.db.models.signals import post_save
from django.dispatch import receiver
from django.utils import timezone
from django_celery_beat.models import PeriodicTask

from oais_platform.oais.enums import (
    COMPLETED_STATUSES,
    RETRY_CONTINUE_STATUSES,
    ArchiveState,
    BatchStatus,
    FilterType,
    Status,
    StepFailureType,
    StepName,
)
from oais_platform.oais.sources.abstract_source import AbstractSource
from oais_platform.settings import ENCRYPT_KEY, INVENIO_SERVER_URL

# re-export for backwards compatibility
__all__ = [
    "ArchiveState",
    "BatchStatus",
    "FilterType",
    "Status",
    "StepName",
    "COMPLETED_STATUSES",
    "RETRY_CONTINUE_STATUSES",
]


class Profile(models.Model):
    # Each profile is linked to a user and identified by the same PK
    #  and it's used to save additional per-user values
    user = models.OneToOneField(User, primary_key=True, on_delete=models.CASCADE)
    department = models.CharField(max_length=10, default=None, null=True)
    system = models.BooleanField(default=False)

    class Meta:
        permissions = [
            ("can_execute_step", "Can execute steps"),
            ("can_upload_file", "Can upload files"),
        ]

        constraints = [
            models.UniqueConstraint(
                fields=["system"],
                condition=models.Q(system=True),
                name="unique_system_user",
            )  # One system user
        ]


@receiver(post_save, sender=User)
def create_user_profile(sender, instance, created, **kwargs):
    # Every time a User is created (post_save), create an attached Profile, too
    if created:
        Profile.objects.create(user=instance)


@receiver(post_save, sender=User)
def save_user_profile(sender, instance, **kwargs):
    instance.profile.save()


class ArchivematicaInstance(models.Model):
    name = models.CharField(max_length=50, primary_key=True)
    url = models.URLField(max_length=250)
    username = models.CharField(max_length=150)
    _api_key = models.TextField(db_column="api_key")
    storage_service_url = models.URLField(max_length=250)
    storage_service_username = models.CharField(max_length=150)
    _storage_service_api_key = models.TextField(db_column="storage_service_api_key")
    sip_upstream_basepath = models.CharField(max_length=250)
    aip_upstream_basepath = models.CharField(max_length=250)
    transfer_source = models.CharField(max_length=255, null=True, blank=True)
    retry_limit = models.PositiveIntegerField(default=2)
    failed_count = models.PositiveIntegerField(default=0)
    enabled = models.BooleanField(default=True)
    version = models.CharField(max_length=32, null=True, blank=True)
    version_checked_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        ordering = ("name",)

    def __str__(self):
        return self.name

    @staticmethod
    def _encrypt(value):
        return Fernet(ENCRYPT_KEY).encrypt(value.encode()).decode()

    @staticmethod
    def _decrypt(value):
        return Fernet(ENCRYPT_KEY).decrypt(value.encode()).decode()

    @property
    def api_key(self):
        return self._decrypt(self._api_key)

    @api_key.setter
    def api_key(self, value):
        self._api_key = self._encrypt(value)

    @property
    def storage_service_api_key(self):
        return self._decrypt(self._storage_service_api_key)

    @storage_service_api_key.setter
    def storage_service_api_key(self, value):
        self._storage_service_api_key = self._encrypt(value)

    def set_transfer_source(self, transfer_source):
        self.transfer_source = transfer_source
        self.save()

    def increment_failed_count(self, failed_blocking_limit=None):
        """Increment this instance's failures within the caller's transaction."""
        instance = type(self).objects.select_for_update().get(pk=self.pk)
        instance.failed_count += 1
        update_fields = ["failed_count"]
        if (
            failed_blocking_limit is not None
            and instance.failed_count >= failed_blocking_limit
            and instance.enabled
        ):
            instance.enabled = False
            update_fields.append("enabled")
            logging.error(
                f"Archivematica instance {instance.name} disabled after reaching the "
                "ARCHIVE step failure limit."
            )
        instance.save(update_fields=update_fields)

        self.failed_count = instance.failed_count
        self.enabled = instance.enabled
        return not instance.enabled


class Archive(models.Model):
    """
    An archival process of a single addressable record in a upstream
    source
    """

    id = models.AutoField(primary_key=True)
    source_url = models.CharField(max_length=100)
    recid = models.CharField(max_length=50)
    source = models.CharField(max_length=50)
    requester = models.ForeignKey(
        User, on_delete=models.PROTECT, null=True, related_name="requested_archives"
    )
    approver = models.ForeignKey(
        User, on_delete=models.PROTECT, null=True, related_name="approved_archives"
    )
    timestamp = models.DateTimeField(default=timezone.now)
    last_modification_timestamp = models.DateTimeField(default=timezone.now)
    last_completed_step = models.ForeignKey(
        # Circular reference, use quoted string used to get a lazy reference
        "Step",
        on_delete=models.SET_NULL,
        null=True,
        related_name="last_completed_step",
    )
    last_step = models.ForeignKey(
        # Circular reference, use quoted string used to get a lazy reference
        "Step",
        on_delete=models.SET_NULL,
        null=True,
        related_name="last_step",
    )
    path_to_sip = models.CharField(max_length=250)
    path_to_aip = models.CharField(max_length=250, null=True)
    pipeline_steps = models.JSONField(default=list)
    manifest = models.JSONField(default=None, null=True)
    staged = models.BooleanField(default=False)
    title = models.TextField(default="")
    restricted = models.BooleanField(default=True)
    # A number we'll increment every time we need to publish a new version on InvenioRDM
    invenio_version = models.IntegerField(default=0)
    # Resource attached to the archive
    resource = models.ForeignKey("Resource", null=True, on_delete=models.CASCADE)
    state = models.IntegerField(choices=ArchiveState.choices, null=True)
    sip_size = models.BigIntegerField(default=0)
    aip_size = models.BigIntegerField(default=0)
    original_file_size = models.BigIntegerField(default=0)
    archivematica_instance = models.ForeignKey(
        ArchivematicaInstance,
        db_column="archivematica_instance",
        on_delete=models.PROTECT,
        null=True,
        related_name="archives",
    )
    # Timestamp from the upstream source
    version_timestamp = models.DateTimeField(default=None, null=True)

    class Meta:
        ordering = ["-id"]
        permissions = (
            ("can_approve_all", "Can approve any record and start the pipeline"),
            ("view_archive_all", "Can view all archives"),
            ("can_edit_all", "Can edit all archives"),
        )

    def set_last_completed_step(self, step_id):
        """
        Set last_completed_step to the given Step
        """
        self.last_completed_step_id = step_id
        self.save()

    def set_last_step(self, step_id):
        """
        Set last_step to the given Step
        """
        self.last_step_id = step_id
        self.save()

    def set_archive_manifest(self, manifest):
        """
        Set manifest to the given object
        """
        self.manifest = manifest
        self.save()

    def get_collections(self):
        return self.archive_collections.all()

    def set_unstaged(self, approver=None):
        self.staged = False
        self.approver = approver
        self.save()

    def set_path(self, new_path):
        self.path_to_sip = new_path
        self.save()

    def set_aip_path(self, new_aip_path):
        self.path_to_aip = new_aip_path
        self.save()

    def set_title(self, title):
        self.title = title
        self.save()

    def update_sip_size(self):
        path = Path(self.path_to_sip)
        if path.is_file():
            self.sip_size = path.stat().st_size
        else:
            self.sip_size = sum(file.stat().st_size for file in path.rglob("*"))
        self.save()

    def update_aip_size(self, aip_size):
        self.aip_size = aip_size
        self.save()

    def set_original_file_size(self, size):
        self.original_file_size = size
        self.save()

    def set_archivematica_instance(self, archivematica_instance):
        self.archivematica_instance_id = archivematica_instance
        self.save()

    def save(self, *args, **kwargs):
        # If the object is being created right now:
        if not self.pk:
            # Check if there is a Resource with the same source+recid
            try:
                resource = Resource.objects.get(source=self.source, recid=self.recid)
            except ObjectDoesNotExist:
                resource = None

            # If the resource does not exists we create it
            if resource is None:
                resource = Resource.objects.create(source=self.source, recid=self.recid)
                resource.save()

            # The resource now exists, so I attach it to the archive
            self.resource = resource

        self.set_state()
        self.last_modification_timestamp = timezone.now()
        # Normal logic of the save method
        super(Archive, self).save(*args, **kwargs)

    def set_state(self):
        try:
            is_sip = self.steps.filter(
                step_type__has_sip=True, status=Status.COMPLETED
            ).exists()
            is_aip = self.steps.filter(
                step_type__has_aip=True,
                status__in=COMPLETED_STATUSES + [Status.OUTDATED],
            ).exists()

            if is_sip and is_aip:
                state = ArchiveState.AIP
            elif is_sip:
                state = ArchiveState.SIP
            else:
                state = ArchiveState.NONE

            self.state = state
        except Exception:
            self.state = ArchiveState.NONE

    def consume_pipeline(self):
        step_name, user_id, harvest_batch_id = self.pipeline_steps.pop(0)
        self.save()

        return Step.objects.create(
            archive=self,
            step_type=StepType.get_by_stepname(step_name),
            status=Status.WAITING,
            initiated_by_user=User.objects.get(pk=user_id) if user_id else None,
            initiated_by_harvest_batch=(
                HarvestBatch.objects.get(pk=harvest_batch_id)
                if harvest_batch_id
                else None
            ),
            input_step=self.last_step,
            input_data=self.last_step.output_data_json if self.last_step else None,
        )

    def add_step_to_pipeline(
        self, step_name, user=None, harvest_batch=None, lock=False
    ):
        archive = self

        try:
            step_type = StepType.objects.get(name=step_name)
        except StepType.DoesNotExist:
            raise Exception(f"Invalid Step type: {step_name}")

        with transaction.atomic():

            if lock:
                archive = Archive.objects.select_for_update().get(pk=self.pk)

            if not archive.pipeline_steps:
                archive.pipeline_steps = []

            archive.pipeline_steps.append(
                (
                    step_type.name,
                    user.id if user else None,
                    harvest_batch.id if harvest_batch else None,
                )
            )
            archive.save()

    def has_completed_step(self, step_name):
        return self.steps.filter(
            step_type__name=step_name, status=Status.COMPLETED
        ).exists()

    def _delete_artifact_from_disk(self, artifact):
        # Imported lazily to avoid a circular import with tasks.utils,
        # which itself imports from this module.
        from oais_platform.oais.tasks.utils import (
            cleanup_empty_path,
            get_matching_base_path,
        )

        artifact_path = artifact.get("artifact_path")
        try:
            if not artifact_path or not os.path.exists(artifact_path):
                return
            path = Path(artifact_path)
            base_path = get_matching_base_path(path)
            if path.is_dir():
                if base_path is None:
                    raise ValueError(
                        f"Artifact path {path} is not under any known base path (Archive {self.id})"
                    )
                shutil.rmtree(path)
            else:
                path.unlink()

            if base_path is not None:
                # SIP directories live under base_path/source/..., AIPs are
                # laid out by Archivematica itself and aren't source-scoped.
                source = self.source if artifact.get("artifact_name") == "SIP" else None
                cleanup_empty_path(path.parent, base_path, source)
        except Exception as e:
            logging.error(f"Failed to delete artifact {artifact_path}: {e}")

    def delete(self, *args, **kwargs):
        for step in self.steps.all():
            artifact = (step.output_data_json or {}).get("artifact")
            if artifact:
                self._delete_artifact_from_disk(artifact)
        return super(Archive, self).delete(*args, **kwargs)


@receiver(post_save, sender=Archive)
def add_archive_to_source_collection(sender, instance, created, **kwargs):
    """Automatically add archive to its source collection"""
    if created:
        collection, _ = Collection.get_or_create_system_collection(
            Collection.get_source_collection_title(instance.source),
            Collection.get_source_collection_description(instance.source),
        )
        collection.add_archive(instance)


def get_task_names():
    return [
        (task, task)
        for task in current_app.tasks.keys()
        if not task.startswith("celery.")
    ]


class StepType(models.Model):
    id = models.AutoField(primary_key=True)
    name = models.CharField(max_length=50, choices=StepName.choices, unique=True)
    label = models.CharField(max_length=100)
    description = models.TextField(max_length=250, null=True, default=None)
    task_name = models.CharField(max_length=50, choices=get_task_names, null=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    failed_count = models.IntegerField(default=0)
    failed_blocking_limit = models.IntegerField(default=None, null=True)
    enabled = models.BooleanField(default=True)
    has_sip = models.BooleanField(default=False)
    has_aip = models.BooleanField(default=False)
    automatic_next_step = models.ForeignKey(
        "self", null=True, on_delete=models.SET_NULL
    )
    size_limit_bytes = models.BigIntegerField(default=None, null=True)
    concurrency_limit = models.IntegerField(default=None, null=True)

    @classmethod
    def get_by_stepname(cls, stepname):
        return cls.objects.get(name=stepname)

    def set_enabled(self, enabled):
        self.enabled = enabled
        self.save()

    @property
    def current_size_bytes(self):
        if self.name == StepName.HARVEST:
            return (
                Step.objects.filter(
                    step_type=self,
                    status__in=[Status.SUBMITTED, Status.IN_PROGRESS],
                ).aggregate(total_size=models.Sum("archive__original_file_size"))[
                    "total_size"
                ]
                or 0
            )

        return (
            Step.objects.filter(
                step_type=self,
                status__in=[Status.IN_PROGRESS, Status.SUBMITTED],
            ).aggregate(total_size=models.Sum("archive__sip_size"))["total_size"]
            or 0
        )

    @property
    def current_count(self):
        return Step.objects.filter(
            step_type=self,
            status__in=[Status.IN_PROGRESS, Status.SUBMITTED],
        ).count()

    def increment_failed_count(self):
        self.failed_count += 1
        if (
            self.failed_blocking_limit is not None
            and self.failed_count >= self.failed_blocking_limit
        ):
            self.enabled = False
            logging.error(
                f"StepType {self.name} disabled due to exceeding failed limit."
            )
        self.save()

    def unblock(self):
        self.failed_count = 0
        self.enabled = True
        self.save()


class StepQuerySet(models.QuerySet):
    def filter(self, *args, **kwargs):
        if "step_name" in kwargs:
            step_name = kwargs.pop("step_name")
            try:
                step_type = StepType.get_by_stepname(step_name)
            except StepType.DoesNotExist:
                return self.none()
            kwargs["step_type"] = step_type
        return super().filter(*args, **kwargs)


class StepManager(models.Manager):
    def create(self, *, step_name: StepName = None, **kwargs):
        # resolve StepType from StepName
        if step_name and "step_type" not in kwargs:
            kwargs["step_type"] = StepType.get_by_stepname(step_name)
        return super().create(**kwargs)

    def get_queryset(self):
        return StepQuerySet(self.model, using=self._db)


class Step(models.Model):
    """
    A single “processing” step in the archival process
    """

    id = models.AutoField(primary_key=True)
    # The archival process this step is in
    archive = models.ForeignKey(Archive, on_delete=models.CASCADE, related_name="steps")
    step_type = models.ForeignKey(
        StepType, on_delete=models.PROTECT, related_name="steps", null=True
    )
    create_date = models.DateTimeField(default=timezone.now)
    start_date = models.DateTimeField(default=None, null=True)
    finish_date = models.DateTimeField(default=None, null=True)
    status = models.IntegerField(choices=Status.choices, default=Status.NOT_RUN)

    initiated_by_user = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True, related_name="steps"
    )
    initiated_by_harvest_batch = models.ForeignKey(
        "HarvestBatch",
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="steps",
    )

    celery_task_id = models.CharField(max_length=50, null=True, default=None)
    input_data = models.TextField(null=True, default=None)
    input_data_json = models.JSONField(default=dict, null=True)
    input_step = models.ForeignKey(
        "self",
        on_delete=models.SET_NULL,
        related_name="step",
        null=True,
        blank=True,
    )
    output_data = models.TextField(null=True, default=None)
    output_data_json = models.JSONField(default=dict, null=True)
    failure_type = models.CharField(
        max_length=50,
        choices=StepFailureType.choices,
        null=True,
        blank=True,
    )

    objects = StepManager()

    class Meta:
        indexes = [
            models.Index(
                fields=["archive", "step_type", "-start_date", "-create_date"]
            ),
            models.Index(fields=["status", "step_type"]),
        ]

    @property
    def is_user_initiated(self):
        """Check if this step was initiated by a user"""
        return self.initiated_by_user is not None

    @property
    def is_batch_initiated(self):
        """Check if this step was initiated by a harvest batch"""
        return self.initiated_by_harvest_batch is not None

    def set_status(self, status):
        if self.status == status:
            return

        if status == Status.FAILED:
            self._increment_failed_count()
            if self.failure_type is None:
                self.failure_type = StepFailureType.OTHER

        with transaction.atomic():
            self.status = status
            self.save(update_fields=["status", "failure_type"])

            if not self.initiated_by_harvest_batch:
                return

            is_terminal = status in ([Status.FAILED] + COMPLETED_STATUSES)

            is_progress_relevant = status == Status.IN_PROGRESS or (
                status == Status.WAITING and self.celery_task_id
            )

            if not is_terminal and not is_progress_relevant:
                return

            try:
                batch = HarvestBatch.objects.select_for_update(skip_locked=True).get(
                    pk=self.initiated_by_harvest_batch.pk
                )
                batch.refresh_status(status)
            except HarvestBatch.DoesNotExist:
                pass  # batch was locked by another transaction

    def _increment_failed_count(self):
        if self.step_type.name != StepName.ARCHIVE:
            self.step_type.increment_failed_count()
            return

        instance_name = (self.input_data_json or {}).get(
            "archivematica_instance"
        ) or self.archive.archivematica_instance_id
        if not instance_name:
            logging.warning(
                f"Unable to increment failure count for archive step {self.id}: "
                "no Archivematica instance is assigned.",
            )
            return

        with transaction.atomic():
            step_type = StepType.objects.select_for_update().get(pk=self.step_type_id)
            try:
                instance = ArchivematicaInstance.objects.get(pk=instance_name)
            except ArchivematicaInstance.DoesNotExist:
                logging.warning(
                    f"Unable to increment failure count for archive step {self.id}: "
                    f"Archivematica instance {instance_name} does not exist."
                )
                return

            instance_disabled = instance.increment_failed_count(
                step_type.failed_blocking_limit
            )
            if (
                instance_disabled
                and step_type.enabled
                and not ArchivematicaInstance.objects.filter(enabled=True).exists()
            ):
                step_type.enabled = False
                step_type.save(update_fields=["enabled"])
                self.step_type.enabled = False
                logging.error(
                    f"StepType {step_type.name} disabled because all Archivematica instances "
                    "are disabled."
                )

    def set_task(self, task_id):
        self.celery_task_id = task_id
        self.save(update_fields=["celery_task_id"])

    def set_input_step(self, input_step):
        self.input_step = input_step
        self.save(update_fields=["input_step"])

    def set_input_data(self, data):
        self.input_data_json = data
        self.save(update_fields=["input_data_json"])

    def set_input_data_field(self, key, value):
        data = self.input_data_json or {}
        data[key] = value
        self.input_data_json = data
        self.save(update_fields=["input_data_json"])

    def remove_input_data_field(self, key):
        data = self.input_data_json or {}
        data.pop(key, None)
        self.input_data_json = data
        self.save(update_fields=["input_data_json"])

    def set_output_data(self, data):
        self.output_data_json = data
        self.save(update_fields=["output_data_json"])

    def set_output_data_field(self, key, value):
        data = self.output_data_json or {}
        data[key] = value
        self.output_data_json = data
        self.save(update_fields=["output_data_json"])

    def set_finish_date(self):
        self.finish_date = timezone.now()
        self.save(update_fields=["finish_date"])

    def set_start_date(self, reset=False):
        if reset:
            self.start_date = None
        else:
            self.start_date = timezone.now()
        self.save(update_fields=["start_date"])

    def set_failure_type(self, failure_type):
        self.failure_type = failure_type
        self.save(update_fields=["failure_type"])

    def save(self, *args, **kwargs):
        super(Step, self).save(*args, **kwargs)
        self.archive.refresh_from_db()
        self.archive.save()


class Resource(models.Model):
    """
    A group of attributes that have in common all the Archives that have the same source+ recid pair
    Different Archives refferring to the same upstream source will refer to the same Resource
    """

    id = models.AutoField(primary_key=True)

    # Source and recid (unique pair)
    source = models.CharField(max_length=50)
    recid = models.CharField(max_length=50)

    # Invenio parameters of the first archive that creates a version
    # Parameters needed for creating new versions
    invenio_id = models.CharField(max_length=50)
    invenio_parent_id = models.CharField(
        max_length=150, default=None, blank=True, null=True
    )
    invenio_parent_url = models.CharField(
        max_length=150, default=None, blank=True, null=True
    )

    # Set invenio_id of the first archive that pushes a version to InvenioRDM
    def set_invenio_id(self, invenio_id):
        self.invenio_id = invenio_id
        self.save()

    # Set the values for both fields that need the invenio_parent_id
    def set_invenio_parent_fields(self, invenio_parent_id):
        self.invenio_parent_id = invenio_parent_id
        self.invenio_parent_url = f"{INVENIO_SERVER_URL}/search?q=parent.id:{invenio_parent_id}&f=allversions:true"
        self.save()

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["source", "recid"], name="resource_source_recid_unique"
            )
        ]


class Collection(models.Model):
    """
    A collection of multiple archives
    """

    id = models.AutoField(primary_key=True)
    title = models.CharField(max_length=50, null=True, default="Untitled")
    description = models.TextField(max_length=1024, null=True, default=None)
    creator = models.ForeignKey(
        User, on_delete=models.PROTECT, null=True, related_name="collections"
    )
    timestamp = models.DateTimeField(default=timezone.now)
    last_modification_date = models.DateTimeField(default=timezone.now)
    archives = models.ManyToManyField(
        Archive, blank=True, related_name="archive_collections"
    )
    internal = models.BooleanField(default=False)

    class Meta:
        ordering = ["-id"]

    def set_title(self, title):
        self.title = title
        self.save()

    def set_description(self, description):
        max_desc_length = self._meta.get_field("description").max_length
        if len(description) > max_desc_length:
            description = description[0 : max_desc_length - 3] + "..."
        self.description = description
        self.save()

    def set_modification_timestamp(self):
        self.last_modification_date = timezone.now()
        self.save()

    def add_archive(self, archive):
        self.archives.add(archive)

    def remove_archive(self, archive):
        self.archives.remove(archive)
        self.save()

    STEP_ORDER_CASE = Case(
        When(step_type__has_sip=True, then=0),
        When(step_type__name=StepName.VALIDATION, then=1),
        When(step_type__name=StepName.EXTRACT_TITLE, then=2),
        When(step_type__name=StepName.ARCHIVE, then=3),
        When(step_type__name=StepName.WARNING_ANALYSIS, then=4),
        When(step_type__name=StepName.NOTIFY_SOURCE, then=5),
        When(step_type__name=StepName.PUSH_TO_CTA, then=6),
        default=99,
        output_field=IntegerField(),
    )

    def get_step_summary(self):
        from oais_platform.oais.statistics import latest_steps

        qs = (
            latest_steps(Step.objects.filter(archive__in=self.archives.all()))
            .annotate(
                step_name=F("step_type__name"),
                step_status=F("status"),
                duration=ExpressionWrapper(
                    Coalesce(
                        F("finish_date") - F("start_date"),
                        timezone.now() - Coalesce(F("start_date"), F("create_date")),
                    ),
                    output_field=DurationField(),
                ),
            )
            .values("step_name", "step_status")
            .annotate(
                count=Count("id"),
                avg_duration=Avg("duration"),
                order_index=self.STEP_ORDER_CASE,
            )
            .order_by("order_index")
        )

        summary = {}
        for row in qs:
            step = row["step_name"]
            status = str(row["step_status"])

            summary.setdefault(step, {})[status] = {
                "count": row["count"],
                "avg_duration": (
                    float(f"{row['avg_duration'].total_seconds():.2f}")
                    if row["avg_duration"]
                    else None
                ),
            }

        return summary

    def _get_failure_type_summary(self, status):
        from oais_platform.oais.statistics import latest_steps

        qs = (
            latest_steps(
                Step.objects.filter(archive__in=self.archives.all(), status=status)
            )
            .values("step_type__name", "failure_type")
            .annotate(
                count=Count("id"),
                order_index=self.STEP_ORDER_CASE,
            )
            .order_by("order_index")
        )

        summary = {}
        for row in qs:
            step_name = row["step_type__name"]
            failure_type = row["failure_type"] or "Unknown"

            summary.setdefault(step_name, []).append(
                {
                    "failure_type": failure_type,
                    "count": row["count"],
                }
            )

        return summary

    def get_failure_summary(self):
        return self._get_failure_type_summary(Status.FAILED)

    def get_warning_summary(self):
        return self._get_failure_type_summary(Status.COMPLETED_WITH_WARNINGS)

    def get_execution_summary(self):
        from oais_platform.oais.statistics import avg_duration_per_day

        summary = {}
        step_names = [StepName.ARCHIVE, StepName.PUSH_TO_CTA]
        for step_name in step_names:
            summary[step_name] = avg_duration_per_day(
                collection_id=self.id, step_name=step_name
            )
        return summary

    def get_size_summary(self):
        stats = self.archives.aggregate(
            sip_total=models.Sum("sip_size"),
            sip_avg=Avg("sip_size", filter=models.Q(sip_size__gt=0)),
            aip_total=models.Sum("aip_size"),
            aip_avg=Avg("aip_size", filter=models.Q(aip_size__gt=0)),
        )
        summary = {}
        for package in ("sip", "aip"):
            average = stats[f"{package}_avg"]
            summary[package] = {
                "total": stats[f"{package}_total"] or 0,
                "avg": round(average) if average is not None else None,
            }
        return summary

    @staticmethod
    def get_source_collection_title(source):
        return f"Source: {source}"

    @staticmethod
    def get_source_collection_description(source):
        return f"All archives from source: {source}"

    @staticmethod
    def get_or_create_system_collection(name, description=None):
        system_user = User.objects.filter(profile__system=True).first()
        if len(name) > Collection._meta.get_field("title").max_length:
            name = name[: Collection._meta.get_field("title").max_length - 3] + "..."
        collection, created = Collection.objects.get_or_create(
            title=name,
            internal=True,
            creator=system_user,
            defaults={"description": description or name},
        )
        return collection, created


def get_source_classnames():
    return [(cls.__name__, cls.__name__) for cls in AbstractSource.__subclasses__()]


class Source(models.Model):
    id = models.AutoField(primary_key=True)
    name = models.CharField(max_length=50, null=False, unique=True)
    longname = models.CharField(max_length=100, null=False, unique=True)
    api_url = models.CharField(max_length=250, null=False, unique=True)
    enabled = models.BooleanField(default=True)
    timestamp = models.DateTimeField(default=timezone.now)
    classname = models.CharField(choices=get_source_classnames, null=False)
    has_restricted_records = models.BooleanField(default=True)
    has_public_records = models.BooleanField(default=True)
    how_to_get_key = models.TextField(max_length=500, null=True)
    description = models.TextField(max_length=500, null=True)
    notification_endpoint = models.CharField(max_length=250, null=True)
    notification_enabled = models.BooleanField(default=False)

    class Meta:
        ordering = ("id",)


class ApiKey(models.Model):
    user = models.ForeignKey(
        User, on_delete=models.CASCADE, null=False, related_name="api_key"
    )
    source = models.ForeignKey(Source, on_delete=models.CASCADE, null=False)
    _key = models.TextField(max_length=500, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["user", "source"], name="unique_user_source"
            )
        ]

    def encrypt(self, text):
        f = Fernet(ENCRYPT_KEY)
        return f.encrypt(text.encode()).decode()

    def decrypt(self, ciphertext) -> str:
        f = Fernet(ENCRYPT_KEY)
        return f.decrypt(ciphertext.encode()).decode()

    def get_key(self):
        return self.decrypt(self._key)

    def set_key(self, val):
        self._key = self.encrypt(val)

    key = property(get_key, set_key)


class PersonalAccessTokenManager(models.Manager):
    def create(self, *, token: str, **kwargs):
        # Hash token
        kwargs["token_hash"] = PersonalAccessToken.hash(token)
        return super().create(**kwargs)


class PersonalAccessToken(models.Model):
    name = models.CharField(max_length=100)
    user = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="personal_access_tokens"
    )
    token_hash = models.CharField(max_length=255, unique=True)
    created_at = models.DateTimeField(auto_now_add=True)
    last_used_at = models.DateTimeField(null=True)
    expires_at = models.DateTimeField(null=True)
    revoked = models.BooleanField(default=False)

    objects = PersonalAccessTokenManager()

    class Meta:
        unique_together = [("user", "name")]

    @classmethod
    def hash(cls, token):
        return hashlib.sha256(token.encode()).hexdigest()

    @classmethod
    def generate_token(cls):
        return secrets.token_urlsafe(32)


class ScheduledHarvest(models.Model):
    """
    This model represents a scheduled harvest job that can be periodically executed.
    The parameters will be used for the next harvest run.
    """

    id = models.AutoField(primary_key=True)
    name = models.CharField(max_length=100, null=False, unique=True)
    source = models.ForeignKey(
        Source, on_delete=models.PROTECT, null=False, related_name="scheduled_harvests"
    )
    scheduling_task = models.ForeignKey(
        PeriodicTask, on_delete=models.SET_NULL, null=True
    )
    enabled = models.BooleanField(default=False)
    pipeline = ArrayField(
        models.CharField(choices=StepName.choices), blank=True, default=list
    )
    filter_type = models.CharField(
        choices=FilterType.choices, default=FilterType.UPDATED
    )
    extra_query = models.CharField(max_length=200, null=True)
    grace_period_days = models.PositiveIntegerField(default=0, null=False)
    batch_size = models.PositiveIntegerField(default=100, null=False)
    batch_delay_minutes = models.PositiveIntegerField(default=15, null=False)
    record_limit = models.PositiveIntegerField(default=0, null=False)

    def set_enabled(self, enabled):
        self.enabled = enabled
        self.save()

    def set_pipeline(self, pipeline):
        self.validate_pipeline(pipeline)
        self.pipeline = pipeline
        self.save()


class HarvestRun(models.Model):
    """
    This model represents a single execution of a ScheduledHarvest.
    It contains all the parameters used for the executed harvest.
    """

    id = models.AutoField(primary_key=True)
    created_at = models.DateTimeField(auto_now_add=True)
    source = models.ForeignKey(
        Source, on_delete=models.PROTECT, null=False, related_name="harvest_runs"
    )
    collection = models.ForeignKey(
        Collection, on_delete=models.PROTECT, null=True, related_name="harvest_runs"
    )
    scheduled_harvest = models.ForeignKey(
        ScheduledHarvest,
        on_delete=models.SET_NULL,
        null=True,
        related_name="harvest_runs",
    )
    pipeline = ArrayField(
        models.CharField(choices=StepName.choices), blank=True, default=list
    )
    query_start_time = models.DateTimeField(default=None, null=True)
    query_end_time = models.DateTimeField(default=None, null=True)
    filter_type = models.CharField(
        choices=FilterType.choices, default=FilterType.UPDATED
    )
    extra_query = models.CharField(max_length=200, null=True)
    grace_period_days = models.PositiveIntegerField(default=0, null=False)
    batch_size = models.PositiveIntegerField(default=100, null=False)
    batch_delay_minutes = models.PositiveIntegerField(default=15, null=False)

    def get_next_pending_batch(self):
        return (
            self.batches.filter(status=BatchStatus.PENDING)
            .order_by("batch_number")
            .first()
        )

    def set_collection(self, collection):
        self.collection = collection
        self.save()

    @property
    def archive_count(self):
        if self.collection is None or self.collection.archives is None:
            return 0
        return self.collection.archives.count()

    @property
    def size(self):
        return sum(batch.size for batch in self.batches.all())

    @property
    def skipped_count(self):
        return sum(batch.skipped_count for batch in self.batches.all())


class HarvestBatch(models.Model):
    """
    This model represents a single batch of records to be harvested in a HarvestRun.
    batch_number is unique per HarvestRun and represents the order of execution.
    If a batch is failed or blocked manually further batches will not be executed.
    """

    id = models.AutoField(primary_key=True)
    batch_number = models.PositiveIntegerField()
    status = models.CharField(choices=BatchStatus.choices, default=BatchStatus.PENDING)
    created_at = models.DateTimeField(auto_now_add=True)
    records = models.JSONField(default=list)
    harvest_run = models.ForeignKey(
        HarvestRun, on_delete=models.CASCADE, related_name="batches"
    )
    skipped_count = models.PositiveIntegerField(default=0)
    archives = models.ManyToManyField(
        Archive, blank=True, related_name="harvest_batches"
    )

    @property
    def size(self):
        return len(self.records or [])

    @property
    def failed(self):
        last_non_waiting_step = (
            Step.objects.filter(
                archive=models.OuterRef("pk"), initiated_by_harvest_batch=self
            )
            .exclude(
                models.Q(status=Status.WAITING) & models.Q(celery_task_id__isnull=True)
            )
            .order_by("-create_date", "-id")
            .values("status")[:1]
        )

        archives_with_status = self.archives.annotate(
            batch_status=models.Subquery(last_non_waiting_step)
        )

        return archives_with_status.filter(batch_status=Status.FAILED).count()

    @property
    def completed(self):
        last_step = (
            Step.objects.filter(
                archive=models.OuterRef("pk"), initiated_by_harvest_batch=self
            )
            .order_by("-create_date", "-id")
            .values("status")[:1]
        )

        archives_with_status = self.archives.annotate(
            batch_status=models.Subquery(last_step)
        )

        return archives_with_status.filter(
            batch_status__in=[Status.COMPLETED, Status.COMPLETED_WITH_WARNINGS]
        ).count()

    class Meta:
        unique_together = ("harvest_run", "batch_number")
        ordering = ["batch_number"]

    def set_status(self, status):
        self.status = status
        self.save()

    def increase_skipped_count(self):
        self.skipped_count += 1
        self.save()

    def add_archive(self, archive):
        self.archives.add(archive)
        self.save()

    def refresh_status(self, step_status=None):
        if step_status is not None:
            no_op = {
                BatchStatus.IN_PROGRESS: {Status.IN_PROGRESS, Status.WAITING},
                BatchStatus.FAILED: {Status.FAILED},
                BatchStatus.COMPLETED: set(COMPLETED_STATUSES),
            }
            if step_status in no_op.get(self.status, ()):
                return

        total = self.archives.count()
        completed = self.completed
        failed = self.failed

        if completed == total:
            new_status = BatchStatus.COMPLETED
            logging.info(f"Batch {self.id} completed")
        elif failed == total:
            new_status = BatchStatus.FAILED
            logging.error(f"Batch {self.id} failed")
        elif completed + failed == total:
            new_status = BatchStatus.PARTIALLY_FAILED
            logging.warning(f"Batch {self.id} partially failed")
        else:
            new_status = BatchStatus.IN_PROGRESS

        if self.status != new_status:
            self.set_status(new_status)
