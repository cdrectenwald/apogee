FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY apogee ./apogee
COPY contracts ./contracts
COPY serving ./serving
COPY web ./web
RUN pip install --no-cache-dir .

EXPOSE 8000
CMD ["sh", "-c", "python -m apogee demo --no-serve && python -m apogee serve --host 0.0.0.0"]
