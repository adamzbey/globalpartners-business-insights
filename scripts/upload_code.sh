#!/bin/bash
# Copies the pipeline code to the artifact bucket (used by 01 and by the GitHub deploy workflow).
set -euo pipefail
cd "$(dirname "$0")/.."
ART=${ART:?set ART}
(cd src && rm -f ../gp_pipeline.zip && zip -qr ../gp_pipeline.zip gp_pipeline -x '*__pycache__*')
aws s3 cp gp_pipeline.zip s3://$ART/lib/gp_pipeline.zip --only-show-errors
aws s3 sync glue_jobs s3://$ART/glue_jobs --delete --only-show-errors
aws s3 cp config/pipeline_config.json s3://$ART/config/pipeline_config.json --only-show-errors
aws s3 cp orchestration/state_machine.asl.json s3://$ART/orchestration/state_machine.asl.json --only-show-errors
rm -f gp_pipeline.zip
echo "code uploaded to s3://$ART"
