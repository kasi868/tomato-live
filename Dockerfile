FROM python:3.12-slim AS build
WORKDIR /build
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN useradd --system --uid 10001 --no-create-home tomato
COPY --from=build /install /usr/local
WORKDIR /srv
COPY alembic.ini ./
COPY migrations migrations
COPY scripts scripts
COPY app app
USER tomato
EXPOSE 8000
# Default: everything in one container. docker-compose.yml overrides this per role.
CMD ["sh", "scripts/start.sh"]
