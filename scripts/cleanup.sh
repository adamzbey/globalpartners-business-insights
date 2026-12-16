#!/bin/bash
# Removes EVERYTHING this project created, so nothing keeps costing money.
set -uo pipefail
cd "$(dirname "$0")"; source config.sh
read -rp "Delete the whole $PROJECT build in $ACCOUNT/$AWS_REGION? Type yes: " ok; [ "$ok" = yes ] || exit 1
python3 - <<P
import boto3
for b in ["$LAKE", "$ART"]:
    try:
        bk = boto3.resource("s3").Bucket(b); bk.object_versions.delete(); bk.delete(); print("bucket gone:", b)
    except Exception as e: print("skip", b, e.__class__.__name__)
P
aws ecr delete-repository --repository-name ${PROJECT}-dashboard --force >/dev/null 2>&1 && echo "ecr repo gone"
aws cloudformation delete-stack --stack-name $STACK && echo "== deleting stack (about 15 min)..."
aws cloudformation wait stack-delete-complete --stack-name $STACK && echo "stack gone"
for s in $(aws rds describe-db-snapshots --snapshot-type manual --query "DBSnapshots[?contains(DBSnapshotIdentifier,'$PROJECT')].DBSnapshotIdentifier" --output text); do
  aws rds delete-db-snapshot --db-snapshot-identifier $s >/dev/null && echo "snapshot gone: $s"; done
ROLE=${PROJECT}-github-deploy
aws iam detach-role-policy --role-name $ROLE --policy-arn arn:aws:iam::aws:policy/AdministratorAccess 2>/dev/null
aws iam delete-role --role-name $ROLE 2>/dev/null && echo "github role gone"
for g in $(aws logs describe-log-groups --query "logGroups[?contains(logGroupName,'$PROJECT')].logGroupName" --output text); do aws logs delete-log-group --log-group-name $g; done
echo "== cleanup finished (the KMS key is scheduled for deletion by AWS; the GitHub OIDC provider is kept, it's free)"
