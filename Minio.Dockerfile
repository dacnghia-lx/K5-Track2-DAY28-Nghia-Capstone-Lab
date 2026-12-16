FROM cgr.dev/chainguard/minio@sha256:4cf4831a2bbcf13ddca09c1cbcc9faff716dd3c4247e0babc32864b8ee8e0034 AS source
FROM python:3.12-slim
COPY --from=source /usr/bin/minio /usr/bin/minio
ENTRYPOINT ["/usr/bin/minio"]
