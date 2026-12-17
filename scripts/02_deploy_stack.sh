#!/bin/bash
# STEP 2 - Deploy the whole AWS stack from infra/cloudformation.yaml (about 20 minutes).
set -euo pipefail
cd "$(dirname "$0")"; source config.sh
EMAIL=${ALERT_EMAIL:-}
[ -n "$EMAIL" ] || read -rp "Email for pipeline alerts: " EMAIL

VPC=$(aws ec2 describe-vpcs --filters Name=isDefault,Values=true --query "Vpcs[0].VpcId" --output text)
# one subnet in each of 3 different AZs (Redshift Serverless needs 3)
read -r -a SUBS <<< "$(aws ec2 describe-subnets --filters Name=vpc-id,Values=$VPC --query "sort_by(Subnets,&AvailabilityZone)[].[SubnetId,AvailabilityZone]" --output text \
  | awk '!seen[$2]++ && $2 !~ /e$/ {print $1}' | head -3 | tr '\n' ' ')"
AZ1=$(aws ec2 describe-subnets --subnet-ids ${SUBS[0]} --query "Subnets[0].AvailabilityZone" --output text)
CIDR=$(aws ec2 describe-vpcs --vpc-ids $VPC --query "Vpcs[0].CidrBlock" --output text)
RT=$(aws ec2 describe-route-tables --filters Name=vpc-id,Values=$VPC Name=association.main,Values=true --query "RouteTables[0].RouteTableId" --output text)
echo "== default VPC $VPC, main route table $RT, subnets ${SUBS[*]} (Glue in $AZ1)"

aws cloudformation deploy --stack-name $STACK --template-file ../infra/cloudformation.yaml \
  --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM --no-fail-on-empty-changeset \
  --parameter-overrides ProjectName=$PROJECT VpcId=$VPC SubnetIds=$(IFS=,; echo "${SUBS[*]}") GlueSubnetAz=$AZ1 RouteTableId=$RT VpcCidr=$CIDR AlertEmail=$EMAIL
aws cloudformation describe-stacks --stack-name $STACK --query "Stacks[0].Outputs[].[OutputKey,OutputValue]" --output table
echo "== done. Check your inbox and CONFIRM the AWS Notifications subscription email."
