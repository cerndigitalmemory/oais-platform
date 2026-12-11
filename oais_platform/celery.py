import os
import resource

from celery import Celery
from celery.signals import task_postrun, task_prerun
from celery.utils.log import get_task_logger

# set the default Django settings module for the 'celery' program.
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "oais_platform.settings")

app = Celery("oais_platform")

# Using a string here means the worker doesn't have to serialize
# the configuration object to child processes.
# - namespace='CELERY' means all celery-related configuration keys
#   should have a `CELERY_` prefix.
app.config_from_object("django.conf:settings", namespace="CELERY")

# Load task modules from all registered Django app configs.
app.autodiscover_tasks()

memory_logger = get_task_logger("oais_platform.memory")
rss_before_task = {}


def current_rss_kib():
    try:
        with open("/proc/self/statm") as statm:
            resident_pages = int(statm.read().split()[1])
    except (OSError, IndexError, ValueError):
        return None
    return resident_pages * resource.getpagesize() // 1024


@task_prerun.connect
def record_rss_before_task(task_id=None, **kwargs):
    rss = current_rss_kib()
    if rss is not None:
        rss_before_task[task_id] = rss


@task_postrun.connect
def log_rss_after_task(task_id=None, task=None, **kwargs):
    rss_before = rss_before_task.pop(task_id, None)
    rss_after = current_rss_kib()
    if rss_before is None or rss_after is None:
        return
    memory_logger.info(
        f"Task {task.name}[{task_id}] rss {rss_after} KiB (delta {rss_after - rss_before} KiB)"
    )
