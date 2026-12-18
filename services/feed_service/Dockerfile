FROM python:3.12-slim
WORKDIR /service
COPY requirements.txt .
RUN --mount=type=secret,id=ca,target=/run/secrets/ca \
    if [ -f /run/secrets/ca ]; then export PIP_CERT=/run/secrets/ca; fi && \
    pip install --no-cache-dir -r requirements.txt
COPY feed ./feed
ENV FEED_DB=/data/feed.db
EXPOSE 8100
CMD ["uvicorn", "feed.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8100"]
