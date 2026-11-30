# Terraform Plan Diff Approval Workflow (`WP-52`)

Every Terraform plan diff applied to `dev`, `stage`, or `prod` MUST have a
named human approver recorded and validated before `terraform apply` runs.

## Invariants (`WP-52` Done-When)

1. **Named human approver**: `approver_name` must identify a real person (never an
   agent, bot, CI runner, or empty value) and `approver_email` must be valid.
2. **Plan diff integrity**: `plan_diff_sha256` must equal
   `sha256:<hex>` of the canonicalized `terraform show -no-color tfplan` output.
3. **Zero policy findings**: `policy_check_findings` must equal `0`.
4. **Apply gate**: `validate_approvals.py` rejects any missing approval,
   hash mismatch, non-human approver, or non-zero policy finding count.

## Usage

```bash
.venv/bin/python infra/approvals/validate_approvals.py
.venv/bin/python infra/approvals/validate_approvals.py \
  --plan path/to/plan.txt --record path/to/approval.json
```
