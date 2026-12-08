ARG PHP_IMAGE=routeros-client-php86
FROM ${PHP_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends rrdcached rrdtool git unzip && rm -rf /var/lib/apt/lists/*
WORKDIR /app
