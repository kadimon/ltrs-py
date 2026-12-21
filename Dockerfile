FROM python:3.13.14-bookworm

RUN apt-get update \
    && apt-get install -y tini \
    && rm -rf /var/lib/apt/lists/*

RUN pip install \
    playwright==1.60.0 \
    cloverlabs-camoufox[geoip] \
    hatchet-sdk==1.46.1 \
    prisma \
    pymongo \
    httpx[socks] \
    dateparser \
    pillow \
    puremagic \
    aiobotocore \
    furl \
    pandas \
    ultimate-sitemap-parser \
    # croniter \
    && pip cache purge

RUN python -m playwright install-deps firefox
# Версия браузера закреплена: с 159.0-beta.47 бинарник переименован в camoucat-bin,
# cloverlabs-camoufox 0.6.0 его не находит. Порядок важен: fetch на чистом каталоге
# стирает конфиг (в т.ч. pin), поэтому сначала fetch версии, потом set.
# Последняя строка валит сборку, если браузер не найден.
RUN python -m camoufox fetch official/159.0-beta.43 \
    && python -m camoufox set official/stable/159.0-beta.43 \
    && python -c "from camoufox.pkgman import launch_path; print(launch_path())"

WORKDIR /app

COPY ./schema.prisma ./
RUN python -m prisma generate --generator client-py

COPY ./workflows/ ./workflows/
COPY ./worker.py \
    ./settings.py \
    ./db.py \
    ./interfaces.py \
    ./workflow_base.py \
    ./utils.py \
    ./

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python3", "worker.py"]
