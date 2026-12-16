# Shared settings for every script. Run scripts from this folder: cd ~/globalpartners-business-insights/scripts
export PROJECT=gp-insights
export AWS_REGION=${AWS_REGION:-us-east-1}
export AWS_DEFAULT_REGION=$AWS_REGION
export ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
export ART=${PROJECT}-artifacts-${ACCOUNT}        # code, config, CSV landing (made by 01)
export LAKE=${PROJECT}-lake-${ACCOUNT}            # raw / silver / gold data lake (made by the stack)
export STACK=$PROJECT
# the 3 source files on Google Drive (from the assessment brief)
export DRIVE_ORDER_ITEMS=1GXRZNgfngU6Yal6hzs5NClDgJoN3vEKZ
export DRIVE_OPTIONS=1l9anZqzpgTsQXe1ZTg-ihhn-9SBsa2H_
export DRIVE_DATE_DIM=1v1rPl4nJp1B_nQmNm_Nrz2ZeBkppKRYh

out() {  # read one CloudFormation output:  out SqlServerHost
  aws cloudformation describe-stacks --stack-name $STACK --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text
}

glue_run() {  # glue_run <job-name> [--arguments json] : start a job, wait, print its result lines
  local job=$1; shift
  local id=$(aws glue start-job-run --job-name "$job" "$@" --query JobRunId --output text)
  echo "started $job ($id)"
  while true; do
    st=$(aws glue get-job-run --job-name "$job" --run-id "$id" --query JobRun.JobRunState --output text)
    case $st in SUCCEEDED) break;; FAILED|ERROR|TIMEOUT|STOPPED)
      echo "== $job $st"; aws glue get-job-run --job-name "$job" --run-id "$id" --query JobRun.ErrorMessage --output text; return 1;; esac
    printf "."; sleep 15
  done
  echo; echo "== $job SUCCEEDED in $(aws glue get-job-run --job-name "$job" --run-id "$id" --query JobRun.ExecutionTime --output text)s"
  aws logs filter-log-events --log-group-name /aws-glue/jobs/output --log-stream-name-prefix "$id" \
    --query "events[].message" --output text 2>/dev/null | tr '\t' '\n' | grep -E "SQL Server|Added|quarantined|wrote|loaded|watermark" || true
}
