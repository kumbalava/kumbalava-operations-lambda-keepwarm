import json
import os

import boto3
from botocore.exceptions import ClientError

ssm = boto3.client("ssm")
tagging = boto3.client("resourcegroupstaggingapi")
lam = boto3.client("lambda")
DEFAULT_PAYLOAD = '{"source":"lambda-keep-warm"}'


def parse_filters(raw):
    data = json.loads(raw) if isinstance(raw, str) else raw
    if not isinstance(data, list) or not data:
        raise ValueError("tag_filters must be a non-empty list")
    out = []
    for item in data:
        if not isinstance(item, dict) or not item:
            raise ValueError("each filter set must be a non-empty object")
        out.append({str(k): str(v) for k, v in item.items()})
    return out


def to_tag_filters(combo):
    return [{"Key": k, "Values": [v]} for k, v in combo.items()]


def should_skip(arn, self_arn, self_name):
    if not arn:
        return True
    if self_arn and arn == self_arn:
        return True
    if self_name and (arn.endswith(":" + self_name) or arn.endswith("function:" + self_name)):
        return True
    return False


def list_arns(combo):
    arns, token = [], None
    while True:
        kw = {
            "ResourceTypeFilters": ["lambda:function"],
            "TagFilters": to_tag_filters(combo),
        }
        if token:
            kw["PaginationToken"] = token
        resp = tagging.get_resources(**kw)
        for m in resp.get("ResourceTagMappingList") or []:
            a = m.get("ResourceARN")
            if a:
                arns.append(a)
        token = resp.get("PaginationToken") or None
        if not token:
            break
    return arns


def invoke_targets(combos, self_arn, self_name, payload):
    seen, invoked = set(), 0
    for combo in combos:
        try:
            arns = list_arns(combo)
        except Exception as exc:
            print("get_resources failed: " + str(exc))
            continue
        for arn in arns:
            if arn in seen or should_skip(arn, self_arn, self_name):
                continue
            seen.add(arn)
            try:
                lam.invoke(
                    FunctionName=arn,
                    InvocationType="Event",
                    Payload=payload.encode("utf-8"),
                )
                invoked += 1
            except ClientError as exc:
                print("invoke failed " + arn + ": " + str(exc))
    return invoked


def lambda_handler(event, context):
    name = os.environ["SSM_PARAMETER_NAME"]
    payload = os.environ.get("KEEP_WARM_PAYLOAD") or DEFAULT_PAYLOAD
    self_arn = getattr(context, "invoked_function_arn", None)
    self_name = getattr(context, "function_name", None)
    raw = ssm.get_parameter(Name=name)["Parameter"]["Value"]
    invoked = invoke_targets(parse_filters(raw), self_arn, self_name, payload)
    print("invoked " + str(invoked))
    return {"invoked": invoked}
