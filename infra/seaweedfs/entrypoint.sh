#!/bin/sh
# Writes the S3 identities file from env vars, then starts SeaweedFS in single-process "mini" mode
# (master + volume + filer + S3). Once an identity exists, anonymous S3 access is denied.
set -eu

cat > /tmp/s3.json <<EOF
{
  "identities": [
    {
      "name": "tracevault",
      "credentials": [{ "accessKey": "${S3_ACCESS_KEY}", "secretKey": "${S3_SECRET_KEY}" }],
      "actions": ["Admin", "Read", "Write", "List", "Tagging"]
    }
  ]
}
EOF

exec weed mini -dir=/data -s3.config=/tmp/s3.json
