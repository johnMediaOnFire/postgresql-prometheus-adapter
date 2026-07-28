# MAINTAINER Yogesh Sharma <Yogesh.Sharma@CrunchyData.com>
FROM debian:trixie

RUN apt update && apt install -y curl ca-certificates && rm -rf /var/lib/apt/lists/*

COPY postgresql-prometheus-adapter start.sh /

ENTRYPOINT ["/start.sh"]
