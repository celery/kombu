FROM redis:latest

COPY entrypoint.sh healthcheck.sh /
RUN chmod +x /entrypoint.sh /healthcheck.sh

ENV REDIS_CLUSTER_PORT=6370
EXPOSE 6370 6371 6372

ENTRYPOINT ["/bin/sh", "/entrypoint.sh"]
