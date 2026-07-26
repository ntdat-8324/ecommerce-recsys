# One-shot synthetic-data generator image for the local mini coursework stack.
# The build context is the project root so the image can import src/ecommerce_generator.
FROM python:3.12-slim

WORKDIR /app

COPY generator/requirements-runtime.txt /tmp/requirements-runtime.txt
RUN pip install --no-cache-dir -r /tmp/requirements-runtime.txt

COPY src/ ./src/
COPY config/generator.yaml ./config/generator.yaml
COPY config/storage.yaml ./config/storage.yaml

ENV PYTHONPATH=/app/src

CMD ["python", "-m", "ecommerce_generator.cli", "--checkpoint", "issues"]
