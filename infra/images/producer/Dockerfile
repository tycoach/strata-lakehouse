# Runs core/producer.py for any pipeline. The code is mounted, not copied.
FROM python:3.13-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --root-user-action=ignore --only-binary=:all: \
      --require-hashes -r /tmp/requirements.txt && rm /tmp/requirements.txt \
    && useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin producer \
    && mkdir /var/lib/producer && chown producer /var/lib/producer
USER 10001
ENTRYPOINT ["python3", "-B", "/opt/work/core/producer.py"]
