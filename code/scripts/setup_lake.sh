#!/bin/bash
# AeroForge | Run in AWS CloudShell (us-east-1) from the folder where you unzipped AeroForge_DataPack.
# Creates the two buckets with secure defaults and uploads the raw data + code.
#   Usage:  bash code/scripts/setup_lake.sh <your-initials>        e.g.  bash code/scripts/setup_lake.sh jd
set -euo pipefail
INIT=$(echo "${1:?pass your initials}" | tr '[:upper:]' '[:lower:]')
REGION=${AWS_REGION:-us-east-1}
ACCT=$(aws sts get-caller-identity --query Account --output text)
LAKE="aeroforge-lake-${INIT}-${ACCT}"
OPS="aeroforge-ops-${INIT}-${ACCT}"

for B in "$LAKE" "$OPS"; do
  if ! aws s3api head-bucket --bucket "$B" 2>/dev/null; then
    if [ "$REGION" = "us-east-1" ]; then aws s3api create-bucket --bucket "$B" --region "$REGION";
    else aws s3api create-bucket --bucket "$B" --region "$REGION" --create-bucket-configuration LocationConstraint="$REGION"; fi
  fi
  # Security baseline (AWS CF Module 4 / DE Module 5)
  aws s3api put-public-access-block --bucket "$B" --public-access-block-configuration \
      BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
  aws s3api put-bucket-encryption --bucket "$B" --server-side-encryption-configuration \
      '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'
  aws s3api put-bucket-versioning --bucket "$B" --versioning-configuration Status=Enabled
  aws s3api put-bucket-tagging --bucket "$B" --tagging \
      "TagSet=[{Key=Project,Value=AeroForge},{Key=Owner,Value=${INIT}},{Key=CostCenter,Value=MIS612},{Key=Environment,Value=sandbox}]"
  # Deny any request that is not over TLS
  aws s3api put-bucket-policy --bucket "$B" --policy "{
    \"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"DenyInsecureTransport\",\"Effect\":\"Deny\",\"Principal\":\"*\",
    \"Action\":\"s3:*\",\"Resource\":[\"arn:aws:s3:::${B}\",\"arn:aws:s3:::${B}/*\"],
    \"Condition\":{\"Bool\":{\"aws:SecureTransport\":\"false\"}}}]}"
done

# Lifecycle: raw telemetry -> Standard-IA after 30 days, Glacier Instant Retrieval after 90 (CF Module 7)
aws s3api put-bucket-lifecycle-configuration --bucket "$LAKE" --lifecycle-configuration '{
 "Rules":[{"ID":"raw-tiering","Status":"Enabled","Filter":{"Prefix":"raw/"},
   "Transitions":[{"Days":30,"StorageClass":"STANDARD_IA"},{"Days":90,"StorageClass":"GLACIER_IR"}],
   "NoncurrentVersionExpiration":{"NoncurrentDays":30}},
  {"ID":"athena-results-cleanup","Status":"Enabled","Filter":{"Prefix":"tmp/"},"Expiration":{"Days":7}}]}'
aws s3api put-bucket-lifecycle-configuration --bucket "$OPS" --lifecycle-configuration '{
 "Rules":[{"ID":"athena-results-cleanup","Status":"Enabled","Filter":{"Prefix":"athena-results/"},"Expiration":{"Days":7}}]}'

# Upload raw data and code
aws s3 sync raw/  "s3://${LAKE}/raw/" --only-show-errors
aws s3 sync code/ "s3://${OPS}/code/" --only-show-errors
aws s3 sync docs/ "s3://${OPS}/docs/" --only-show-errors
echo "LAKE_BUCKET=${LAKE}"
echo "OPS_BUCKET=${OPS}"
aws s3 ls "s3://${LAKE}/raw/" --recursive --summarize | tail -2
