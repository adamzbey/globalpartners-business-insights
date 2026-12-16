#!/bin/bash
# STEP 6 - Let GitHub Actions deploy to this account (OIDC: no AWS keys stored in GitHub).
set -euo pipefail
cd "$(dirname "$0")"; source config.sh
REPO=${GITHUB_REPO:-adamzbey/globalpartners-business-insights}
P=arn:aws:iam::$ACCOUNT:oidc-provider/token.actions.githubusercontent.com
aws iam get-open-id-connect-provider --open-id-connect-provider-arn $P >/dev/null 2>&1 || \
  aws iam create-open-id-connect-provider --url https://token.actions.githubusercontent.com --client-id-list sts.amazonaws.com >/dev/null
# GitHub's OIDC subject now carries the owner and repo IDs: repo:owner@ID/name@ID:ref:refs/heads/main.
# Trust exactly main of this repo, in both the new and the older subject format.
IDS=$(curl -s https://api.github.com/repos/$REPO | python3 -c "import json,sys; d=json.load(sys.stdin); print(d['owner']['id'], d['id'])")
read -r OWNER_ID REPO_ID <<< "$IDS"
SUB_NEW="repo:${REPO%%/*}@$OWNER_ID/${REPO##*/}@$REPO_ID:ref:refs/heads/main"
cat > /tmp/trust.json <<J
{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"$P"},"Action":"sts:AssumeRoleWithWebIdentity",
 "Condition":{"StringEquals":{"token.actions.githubusercontent.com:aud":"sts.amazonaws.com",
  "token.actions.githubusercontent.com:sub":["repo:$REPO:ref:refs/heads/main","$SUB_NEW"]}}}]}
J
ROLE=${PROJECT}-github-deploy
if aws iam get-role --role-name $ROLE >/dev/null 2>&1; then
  aws iam update-assume-role-policy --role-name $ROLE --policy-document file:///tmp/trust.json
else
  aws iam create-role --role-name $ROLE --assume-role-policy-document file:///tmp/trust.json >/dev/null
fi
echo "== role trusts: repo:$REPO:ref:refs/heads/main and $SUB_NEW"
# Demo shortcut: admin rights, but ONLY for pushes to main of this one repo. Tighten for production.
aws iam attach-role-policy --role-name $ROLE --policy-arn arn:aws:iam::aws:policy/AdministratorAccess
echo "== In GitHub: Settings > Secrets and variables > Actions"
echo "   secret   AWS_DEPLOY_ROLE_ARN = arn:aws:iam::$ACCOUNT:role/$ROLE"
echo "   variable AWS_REGION          = $AWS_REGION"
