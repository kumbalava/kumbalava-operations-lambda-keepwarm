# Lambda keep-warm

A scheduled warmer that finds Lambda functions by tags and invokes them so they stay warm, cheaply.

`operations-lambda-keepwarm` · Kumbalava Blocks Catalogue · published by Teals

## What it does

Deploys an EventBridge schedule and a small warmer Lambda (128 MB, no VPC). On each tick the warmer finds functions whose tags match any of the configured combinations and invokes each asynchronously with `{"source": "lambda-keep-warm"}`, so their execution environments stay warm without provisioned concurrency.

The tag combinations are written to SSM so other pipelines can read which tags to put on functions that should stay warm.

## Inputs

| Property | Required | Default | Meaning |
|----------|----------|---------|---------|
| `stack_name_prefix` | yes | | Prefix for the stack name |
| `tag_filters` | yes | | List of tag objects. Tags inside one object must all match; any object in the list matches. Example: `[{"KeepWarm": "true", "Environment": "dev"}]` |
| `schedule_rate_minutes` | no | `5` | Minutes between ticks, at least 1 |
| `ssm_parameter_name` | no | `/pipeline/{env}/lambda-keep-warm/tag-filters` | Where the tag filters are written |
| `enabled` | no | `true` | Turn the schedule on or off |

## Outputs

SSM `/pipeline/{env}/lambda-keep-warm/tag-filters` (or `ssm_parameter_name`) holding the exact `tag_filters` JSON. The warmer function is tagged `KeepWarm=false` so it never warms itself.

## Permissions

CloudFormation, Lambda (create function, and `InvokeFunction` plus `ListFunctions`/`ListTags` for the warmer's role), EventBridge rules, IAM role for the warmer, SSM `PutParameter` on the parameter above.

## Example plan

```json
{
  "plan": {
    "name": "operations-lambda-keepwarm example",
    "action": "create",
    "environment": "dev"
  },
  "stages": {
    "main": {
      "type": "application",
      "steps": {
        "main": {
          "type": "operations-lambda-keepwarm",
          "properties": {
            "stack_name_prefix": "acme-dev",
            "tag_filters": [
              {
                "KeepWarm": "true",
                "Environment": "dev"
              }
            ]
          }
        }
      }
    }
  }
}
```

## Agent notes

- One warmer per environment: if the SSM parameter already belongs to a keep-warm stack, this updates that stack.
- Targets can return early when `event.get("source") == "lambda-keep-warm"` to keep their billed time near zero.
- Tag your functions `KeepWarm=true` and `Environment=<env>` to match the example filter.
- `enabled: false` stops the schedule without deleting anything.
