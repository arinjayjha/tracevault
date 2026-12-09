#!/bin/bash
# Creates the lakehouse + dlq buckets. Idempotent: existing buckets are left alone.
set -euo pipefail

# aws-cli >= 2.23 sends CRC checksum headers by default; many S3-compatible stores reject them.
export AWS_REQUEST_CHECKSUM_CALCULATION=when_required
export AWS_RESPONSE_CHECKSUM_VALIDATION=when_required

ENDPOINT="http://seaweedfs:8333"
s3() { aws --endpoint-url "$ENDPOINT" "$@"; }

for i in $(seq 1 60); do
  if s3 s3 ls >/dev/null 2>&1; then break; fi
  echo "waiting for S3 API ($i)..."; sleep 2
  if [ "$i" -eq 60 ]; then echo "S3 API never became ready" >&2; exit 1; fi
done

for bucket in lakehouse dlq; do
  if s3 s3api head-bucket --bucket "$bucket" >/dev/null 2>&1; then
    echo "bucket exists: $bucket"
  else
    s3 s3 mb "s3://$bucket"
  fi
done
