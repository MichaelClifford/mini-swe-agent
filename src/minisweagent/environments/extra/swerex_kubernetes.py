import asyncio
from typing import Any, Literal

from pydantic import BaseModel
from swerex.deployment.kubernetes import KubernetesDeployment
from swerex.runtime.abstract import Command as RexCommand

from minisweagent.exceptions import Submitted
from minisweagent.utils.serialize import recursive_merge


class SwerexKubernetesEnvironmentConfig(BaseModel):
    image: str
    """Container image to deploy (e.g. a SWE-bench environment image)."""
    cwd: str = "/"
    """Working directory in which to execute commands."""
    timeout: int = 30
    """Timeout for executing commands in the pod."""
    namespace: str = "default"
    """Kubernetes namespace to create the pod in."""
    connect_via: Literal["port-forward", "service"] = "port-forward"
    """How to connect to the pod.
    Use 'port-forward' when running from outside the cluster (e.g. your laptop).
    Use 'service' when running from inside the cluster.
    """
    startup_timeout: float = 300.0
    """Time to wait for the pod and runtime to become ready."""
    image_pull_policy: Literal["Always", "IfNotPresent", "Never"] = "IfNotPresent"
    """When to pull the container image."""
    deployment_extra_kwargs: dict[str, Any] = {}
    """Extra kwargs to pass to KubernetesDeployment (e.g. security_context,
    service_account, node_selector, resources, kubeconfig, context, etc.)."""


class SwerexKubernetesEnvironment:
    def __init__(self, **kwargs):
        """Execute bash commands in a Kubernetes pod using SWE-ReX.

        This environment deploys a pod with the given image, starts the
        swerex-remote server inside it, and routes command execution through
        the SWE-ReX RemoteRuntime API.

        See ``SwerexKubernetesEnvironmentConfig`` for available options.
        """
        self.config = SwerexKubernetesEnvironmentConfig(**kwargs)
        self.deployment = KubernetesDeployment(
            image=self.config.image,
            namespace=self.config.namespace,
            connect_via=self.config.connect_via,
            startup_timeout=self.config.startup_timeout,
            image_pull_policy=self.config.image_pull_policy,
            **self.config.deployment_extra_kwargs,
        )
        asyncio.run(self.deployment.start())

    def execute(self, action: dict, cwd: str = "", *, timeout: int | None = None) -> dict[str, Any]:
        """Execute a command in the Kubernetes pod and return the result."""
        command = action.get("command", "")
        try:
            result = asyncio.run(
                self.deployment.runtime.execute(
                    RexCommand(
                        command=command,
                        shell=True,
                        check=False,
                        cwd=cwd or self.config.cwd,
                        timeout=timeout or self.config.timeout,
                        merge_output_streams=True,
                    )
                )
            )
            output = {"output": result.stdout, "returncode": result.exit_code, "exception_info": ""}
        except Exception as e:
            output = {
                "output": str(e) if str(e) else "",
                "returncode": -1,
                "exception_info": f"An error occurred while executing the command: {e}",
                "extra": {"exception_type": type(e).__name__, "exception": str(e)},
            }
        self._check_finished(output)
        return output

    def _check_finished(self, output: dict):
        """Raises Submitted if the output indicates task completion."""
        lines = output.get("output", "").lstrip().splitlines(keepends=True)
        if lines and lines[0].strip() == "COMPLETE_TASK_AND_SUBMIT_FINAL_OUTPUT" and output["returncode"] == 0:
            submission = "".join(lines[1:])
            raise Submitted(
                {
                    "role": "exit",
                    "content": submission,
                    "extra": {"exit_status": "Submitted", "submission": submission},
                }
            )

    def get_template_vars(self, **kwargs) -> dict[str, Any]:
        return recursive_merge(self.config.model_dump(), kwargs)

    def serialize(self) -> dict:
        return {
            "info": {
                "config": {
                    "environment": self.config.model_dump(mode="json"),
                    "environment_type": f"{self.__class__.__module__}.{self.__class__.__name__}",
                }
            }
        }

    def cleanup(self):
        """Stop the deployment and delete the pod."""
        try:
            asyncio.run(self.deployment.stop())
        except Exception:
            pass

    def __del__(self):
        self.cleanup()
