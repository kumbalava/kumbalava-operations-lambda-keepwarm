"""
Lambda keep-warm block controller.

Deploys EventBridge schedule + Lambda that async-invokes functions matching
tag combinations published to SSM.
"""

import json
import os
import textwrap
from pathlib import Path

from nexuscore.core.base import BaseBlockController
from nexuscore.core.exceptions import TealsNexusServerException
from nexuscore.execution import determine_build_environment
from nexuscore.support.aws.cloudformation import CloudFormationManager
from nexuscore.support.logging import get_logger

# CloudFormation ZipFile inline code limit
_ZIPFILE_MAX_CHARS = 4096
# A failed first create holds no resources. CloudFormation refuses to update it.
_FAILED_CREATE_STATUSES = ("ROLLBACK_COMPLETE", "ROLLBACK_FAILED")
_CFN_STACK_TAG = "aws:cloudformation:stack-name"


class LambdaKeepWarmBlockController(BaseBlockController):
    def __init__(self, plan: dict, stage: str, step: str, context):
        super().__init__(plan, stage, step, context)
        self.logger = get_logger(__name__)

    def _get_build_environment(self) -> str:
        meta = self.context.get_metadata("build_environment")
        if meta:
            return meta
        env = os.getenv("BUILD_ENVIRONMENT")
        if env:
            return env
        return determine_build_environment(self.plan)

    def _get_stack_name(self, build_environment: str) -> str:
        return self._prefixed_stack_name("warm", "lambda-keep-warm", build_environment)

    def _default_ssm_parameter_name(self, build_environment: str) -> str:
        return f"/pipeline/{build_environment}/lambda-keep-warm/tag-filters"

    def _validate_tag_filters(self, tag_filters) -> list:
        if not isinstance(tag_filters, list) or not tag_filters:
            raise TealsNexusServerException(
                "tag_filters must be a non-empty list of tag key/value objects"
            )
        normalised = []
        for i, item in enumerate(tag_filters):
            if not isinstance(item, dict) or not item:
                raise TealsNexusServerException(
                    f"tag_filters[{i}] must be a non-empty object of tag key/value pairs"
                )
            normalised.append({str(k): str(v) for k, v in item.items()})
        return normalised

    def _validate_schedule_rate_minutes(self) -> int:
        raw = self.get_property(
            "schedule_rate_minutes",
            raise_exception=False,
            default=5,
        )
        try:
            minutes = int(raw)
        except (TypeError, ValueError) as e:
            raise TealsNexusServerException(
                f"schedule_rate_minutes must be an integer, got: {raw}"
            ) from e
        if minutes < 1:
            raise TealsNexusServerException(f"schedule_rate_minutes must be >= 1, got: {minutes}")
        return minutes

    @staticmethod
    def _schedule_expression(minutes: int) -> str:
        # EventBridge requires singular "minute" when value is 1
        unit = "minute" if minutes == 1 else "minutes"
        return f"rate({minutes} {unit})"

    def _rule_state(self) -> str:
        enabled = self.get_property("enabled", raise_exception=False, default=True)
        if isinstance(enabled, str):
            enabled = enabled.strip().lower() in ("1", "true", "yes", "on")
        return "ENABLED" if enabled else "DISABLED"

    def _load_warmer_zipfile_body(self) -> str:
        warmer_path = Path(__file__).parent / "warmer.py"
        if not warmer_path.exists():
            raise TealsNexusServerException(f"Warmer source not found: {warmer_path}")
        source = warmer_path.read_text(encoding="utf-8")
        # ZipFile body is indented under "ZipFile: |"
        indented = textwrap.indent(source, "          ")
        if len(indented) > _ZIPFILE_MAX_CHARS:
            raise TealsNexusServerException(
                f"Warmer ZipFile body is {len(indented)} chars; CloudFormation limit is "
                f"{_ZIPFILE_MAX_CHARS}. Compact warmer.py."
            )
        return indented

    def _build_template_body(self) -> str:
        template_path = Path(__file__).parent / "stack.yml"
        if not template_path.exists():
            raise TealsNexusServerException(f"CloudFormation template not found: {template_path}")
        template_body = template_path.read_text(encoding="utf-8")
        placeholder = "{{WARMER_CODE}}"
        if placeholder not in template_body:
            raise TealsNexusServerException("stack.yml missing {{WARMER_CODE}} ZipFile placeholder")
        return template_body.replace(placeholder, self._load_warmer_zipfile_body())

    def _build_parameters(self, build_environment: str) -> list:
        tag_filters = self._validate_tag_filters(self.get_property("tag_filters"))
        schedule_minutes = self._validate_schedule_rate_minutes()
        ssm_name = self.get_property(
            "ssm_parameter_name",
            raise_exception=False,
            default=None,
        )
        if not ssm_name or not str(ssm_name).strip():
            ssm_name = self._default_ssm_parameter_name(build_environment)
        else:
            ssm_name = str(ssm_name).strip()
        if not ssm_name.startswith("/"):
            raise TealsNexusServerException(
                f"ssm_parameter_name must start with '/', got: {ssm_name}"
            )

        return [
            {"ParameterKey": "BuildEnv", "ParameterValue": str(build_environment)},
            {
                "ParameterKey": "TagFiltersJson",
                "ParameterValue": json.dumps(tag_filters, separators=(",", ":")),
            },
            {
                "ParameterKey": "ScheduleExpression",
                "ParameterValue": self._schedule_expression(schedule_minutes),
            },
            {"ParameterKey": "SsmParameterName", "ParameterValue": ssm_name},
            {"ParameterKey": "RuleState", "ParameterValue": self._rule_state()},
        ]

    def _ssm_parameter_owner(self, name: str) -> str | None:
        """Stack that owns this parameter.

        None when the parameter does not exist. An empty string when it
        exists and no CloudFormation stack owns it.
        """
        from botocore.exceptions import ClientError

        from nexuscore.support.aws.clients import AWSClientBuilder

        ssm = AWSClientBuilder.get_ssm_client()
        try:
            ssm.get_parameter(Name=name)
        except ClientError as exc:
            code = (exc.response.get("Error") or {}).get("Code", "")
            if code == "ParameterNotFound":
                return None
            raise
        token = None
        while True:
            kwargs = {"ResourceType": "Parameter", "ResourceId": name}
            if token:
                kwargs["NextToken"] = token
            page = ssm.list_tags_for_resource(**kwargs)
            for tag in page.get("TagList") or []:
                if tag.get("Key") == _CFN_STACK_TAG and tag.get("Value"):
                    return str(tag["Value"])
            token = page.get("NextToken")
            if not token:
                return ""

    def _stack_status(self, cfn_manager: CloudFormationManager, stack_name: str) -> str:
        if cfn_manager.stack_exists(stack_name) is not True:
            return ""
        details = cfn_manager.get_stack_details(stack_name)
        stacks = details.get("Stacks") if isinstance(details, dict) else None
        if not stacks or not isinstance(stacks, list):
            return ""
        first = stacks[0]
        if not isinstance(first, dict):
            return ""
        status = first.get("StackStatus")
        return status if isinstance(status, str) else ""

    def _stack_to_update(
        self, cfn_manager: CloudFormationManager, desired: str, ssm_name: str
    ) -> str:
        """The stack this run should create or update.

        A failed create of the desired name is deleted. The tag-filter
        parameter is one per environment. When another stack already owns
        it, that stack is updated so a second warmer is not created.
        """
        if self._stack_status(cfn_manager, desired) in _FAILED_CREATE_STATUSES:
            self.logger.info(
                f"Stack {desired} failed its create and cannot be updated. Deleting it."
            )
            cfn_manager.delete_cfn_stack(desired, wait=True)
        owner = self._ssm_parameter_owner(ssm_name)
        if owner is None or owner == desired:
            return desired
        if not owner:
            raise TealsNexusServerException(
                f"SSM parameter {ssm_name} already exists and is not part of a "
                "CloudFormation stack. Set ssm_parameter_name to a free path."
            )
        if cfn_manager.stack_exists(owner) is not True:
            raise TealsNexusServerException(
                f"SSM parameter {ssm_name} is tagged as part of stack {owner}, "
                "and that stack is not there. Set ssm_parameter_name to a free path."
            )
        self.logger.info(
            f"SSM parameter {ssm_name} already belongs to {owner}. Updating that stack."
        )
        self._instances = [item for item in self._instances if item.get("handle_key") != desired]
        self.record_instance("cloudformation", owner, code="warm")
        return owner

    def create(self) -> None:
        self.logger.info("Creating Lambda keep-warm stack")

        build_environment = self._get_build_environment()
        desired_name = self._get_stack_name(build_environment)
        parameters = self._build_parameters(build_environment)
        ssm_name = next(
            p["ParameterValue"] for p in parameters if p["ParameterKey"] == "SsmParameterName"
        )
        template_body = self._build_template_body()

        tags = [
            {"Key": "ManagedBy", "Value": "TealsNexus"},
            {"Key": "Environment", "Value": build_environment},
            {"Key": "Block", "Value": "lambda-keep-warm"},
        ]

        cfn_manager = CloudFormationManager()

        try:
            stack_name = self._stack_to_update(cfn_manager, desired_name, ssm_name)
            cfn_manager.create_cfn_stack(
                stack_name=stack_name,
                cfn_code=template_body,
                parameters=parameters,
                tags=tags,
                wait=True,
            )
            self.logger.info("Lambda keep-warm stack %s created", stack_name)
            self.report_done(
                metadata={
                    "stack_name": stack_name,
                    "ssm_parameter_name": ssm_name,
                }
            )

        except TealsNexusServerException:
            raise
        except Exception as e:
            self.logger.error("Error creating Lambda keep-warm stack: %s", e)
            self.report_error(metadata={"error": str(e)})
            raise TealsNexusServerException(f"Failed to create Lambda keep-warm stack: {e}") from e

    def update(self) -> None:
        self.logger.info("Updating Lambda keep-warm stack")
        self.create()

    def delete(self) -> None:
        self.logger.info("Deleting Lambda keep-warm stack")

        build_environment = self._get_build_environment()
        stack_name = self._get_stack_name(build_environment)

        cfn_manager = CloudFormationManager()

        try:
            self.logger.info("Deleting stack: %s", stack_name)
            cfn_manager.delete_cfn_stack(stack_name, wait=True)
            self.logger.info("Lambda keep-warm stack %s deleted", stack_name)
            self.report_delete_complete()

        except Exception as e:
            self.logger.error("Error deleting stack %s: %s", stack_name, e)
            raise TealsNexusServerException(f"Failed to delete Lambda keep-warm stack: {e}") from e
