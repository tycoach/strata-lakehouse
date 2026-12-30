# Forward proxy: the only way from a producer to the internet.
# Its rules are generated per pipeline by infra/scripts/network_config.py.
FROM ubuntu:24.04
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends squid >/dev/null \
    && rm -rf /var/lib/apt/lists/*
USER proxy
ENTRYPOINT ["squid", "-N", "-d", "1", "-f", "/etc/squid/strata.conf"]
