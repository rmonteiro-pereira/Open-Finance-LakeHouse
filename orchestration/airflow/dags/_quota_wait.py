"""One more try for a pod that the cluster refused to create, for the sources that must not be asked twice.

The tasks of those sources have no retries, because a retry would ask the source again. A pod refused by the
namespace's quota is the one failure that cannot have asked: it was never created. So the same task waits for the
other collections to end and tries once more. Every other failure ends the task, also one that leaves a doubt, such
as a connection to the cluster lost before its answer.
"""

from __future__ import annotations

import time

from airflow.exceptions import AirflowException
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client.exceptions import ApiException

# The collections of one night take about eight minutes, so by then they have left room.
WAIT_SECONDS = 600
_FORBIDDEN = 403


def is_refused_by_quota(error: ApiException) -> bool:
    """Whether the cluster answered that the pod does not fit the quota, and so did not create it."""
    return error.status == _FORBIDDEN and "exceeded quota" in str(error.body)


class QuotaWaitPodOperator(KubernetesPodOperator):
    """Creates its pod, and waits once when the quota has no room for it."""

    def get_or_create_pod(self, pod_request_obj, context):
        try:
            return super().get_or_create_pod(pod_request_obj, context)
        except ApiException as error:
            if not is_refused_by_quota(error):
                raise
            self.log.warning(
                "The quota has no room for this pod, so it was not created. Trying once more in %s s.",
                WAIT_SECONDS,
            )
        time.sleep(WAIT_SECONDS)
        # Airflow's stop signal does not end the sleep. Without this, a stopped task would still ask the source.
        if self._killed:
            raise AirflowException("The task was stopped while it waited for room in the quota.")
        return super().get_or_create_pod(pod_request_obj, context)
