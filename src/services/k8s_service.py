from kubernetes import client, config
from src.config import settings
import json

class K8sService:
    def __init__(self):
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.batch_v1 = client.BatchV1Api()
        self.namespace = settings.KUBERNETES_NAMESPACE

    @staticmethod
    def _build_cronjob_spec(name: str, schedule: str, image: str, env_vars: dict, suspend: bool) -> client.V1CronJobSpec:
        """Spec shared by create_cronjob and replace_cronjob, so both make the same worker."""
        container = client.V1Container(
            name="worker",
            image=image,
            image_pull_policy="Always",
            env=[client.V1EnvVar(name=k, value=v) for k, v in env_vars.items()]
        )

        template = client.V1PodTemplateSpec(
            # "app" must differ from the API label, which the API Service selects.
            # The name has its own label: with a prefix it could pass the 63 characters allowed.
            metadata=client.V1ObjectMeta(labels={"app": "inference-pipelines-worker", "pipeline": name}),
            spec=client.V1PodSpec(restart_policy="OnFailure", containers=[container])
        )

        return client.V1CronJobSpec(
            schedule=schedule,
            concurrency_policy="Forbid",
            suspend=suspend,
            job_template=client.V1JobTemplateSpec(
                spec=client.V1JobSpec(
                    template=template,
                    backoff_limit=4,
                    ttl_seconds_after_finished=60
                )
            )
        )

    def create_cronjob(self, name: str, schedule: str, image: str, env_vars: dict, suspend: bool = False):
        cron_job = client.V1CronJob(
            api_version="batch/v1",
            kind="CronJob",
            metadata=client.V1ObjectMeta(name=name),
            spec=self._build_cronjob_spec(name, schedule, image, env_vars, suspend)
        )
        return self.batch_v1.create_namespaced_cron_job(
            namespace=self.namespace,
            body=cron_job
        )

    def _replace_cronjob_spec(self, name: str, spec: client.V1CronJobSpec) -> client.V1CronJobSpec:
        """Replace the spec of an existing CronJob and return the spec it had before.

        Kubernetes needs the current resourceVersion to accept a replace, so the CronJob is read first.
        Running Jobs are not touched: only the next run uses the new spec. A missing CronJob raises
        ApiException with status 404.
        """
        current = self.batch_v1.read_namespaced_cron_job(name=name, namespace=self.namespace)
        body = client.V1CronJob(
            api_version="batch/v1",
            kind="CronJob",
            metadata=client.V1ObjectMeta(
                name=name,
                resource_version=current.metadata.resource_version,
                labels=current.metadata.labels,
                annotations=current.metadata.annotations,
            ),
            spec=spec,
        )
        self.batch_v1.replace_namespaced_cron_job(name=name, namespace=self.namespace, body=body)
        return current.spec

    def replace_cronjob(self, name: str, schedule: str, image: str, env_vars: dict, suspend: bool = False) -> client.V1CronJobSpec:
        """Give an existing CronJob a new configuration. Returns its previous spec, for restore_cronjob."""
        return self._replace_cronjob_spec(name, self._build_cronjob_spec(name, schedule, image, env_vars, suspend))

    def restore_cronjob(self, name: str, previous_spec: client.V1CronJobSpec) -> None:
        """Put back the spec returned by replace_cronjob."""
        self._replace_cronjob_spec(name, previous_spec)

    def delete_cronjob(self, name: str):
        try:
            return self.batch_v1.delete_namespaced_cron_job(
                name=name,
                namespace=self.namespace
            )
        except client.exceptions.ApiException as e:
            if e.status != 404:
                raise e

    def suspend_cronjob(self, name: str, suspend: bool = True):
        body = {"spec": {"suspend": suspend}}
        return self.batch_v1.patch_namespaced_cron_job(
            name=name,
            namespace=self.namespace,
            body=body
        )

    def trigger_job(self, cronjob_name: str):
        # Get the CronJob to copy its job template for immediate execution
        cronjob = self.batch_v1.read_namespaced_cron_job(
            name=cronjob_name,
            namespace=self.namespace
        )
        
        import uuid
        job_name = f"{cronjob_name}-manual-{uuid.uuid4().hex[:6]}"
        
        job = client.V1Job(
            api_version="batch/v1",
            kind="Job",
            metadata=client.V1ObjectMeta(
                name=job_name,
                labels={"cronjob-name": cronjob_name}
            ),
            spec=cronjob.spec.job_template.spec
        )
        
        return self.batch_v1.create_namespaced_job(
            namespace=self.namespace,
            body=job
        )

    def get_job_executions(self, cronjob_name: str):
        # List jobs in the namespace and filter by owner or label to track history
        jobs = self.batch_v1.list_namespaced_job(namespace=self.namespace)
        
        executions = []
        for job in jobs.items:
            # Check if it was created by the CronJob or by our manual trigger
            is_ours = False
            if job.metadata.labels and job.metadata.labels.get("cronjob-name") == cronjob_name:
                is_ours = True
            elif job.metadata.owner_references:
                for owner in job.metadata.owner_references:
                    if owner.kind == "CronJob" and owner.name == cronjob_name:
                        is_ours = True
                        break
            
            if is_ours:
                executions.append({
                    "name": job.metadata.name,
                    "status": "succeeded" if job.status.succeeded else "failed" if job.status.failed else "running",
                    "start_time": job.status.start_time,
                    "completion_time": job.status.completion_time
                })
        
        # Newest first. A Job that has not started has no start time and counts as the newest
        executions.sort(key=lambda x: (x["start_time"] is None, x["start_time"] or 0), reverse=True)
        return executions

k8s_service = K8sService()
