#!/bin/bash
# STEP 1 - Artifact bucket, the 3 source CSVs, and the pipeline code.
set -euo pipefail
cd "$(dirname "$0")"; source config.sh
echo "== account $ACCOUNT, region $AWS_REGION"

if ! aws s3api head-bucket --bucket "$ART" 2>/dev/null; then
  if [ "$AWS_REGION" = us-east-1 ]; then aws s3api create-bucket --bucket "$ART" >/dev/null
  else aws s3api create-bucket --bucket "$ART" --create-bucket-configuration LocationConstraint=$AWS_REGION >/dev/null; fi
  aws s3api put-public-access-block --bucket "$ART" --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
fi
echo "== artifact bucket: $ART"

mkdir -p ~/gp_data && cd ~/gp_data
get() {  # download a shared Google Drive file
  [ -s "$2" ] || curl -sSL -o "$2" "https://drive.usercontent.google.com/download?id=$1&export=download&confirm=t"
  head -c 200 "$2" | grep -qi "<html" && { echo "!! $2 did not download as CSV. Upload it with Actions > Upload file, then move it to ~/gp_data"; exit 1; }
  echo "  $2: $(($(wc -l < "$2") - 1)) lines (+header), $(du -h "$2" | cut -f1)"
}
echo "== downloading the source files"
get $DRIVE_ORDER_ITEMS order_items.csv
get $DRIVE_OPTIONS order_item_options.csv
get $DRIVE_DATE_DIM date_dim.csv
aws s3 cp ~/gp_data/ s3://$ART/landing/ --recursive --exclude "*" --include "*.csv" --only-show-errors
echo "== CSVs in s3://$ART/landing/"

cd - >/dev/null
bash upload_code.sh
echo "== done"
