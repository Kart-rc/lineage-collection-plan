FROM python:3.12-slim@sha256:191083cdf6c7bda8c76158983163ead5d5cf7b77cf3033e805bb0f5296f51b4b
WORKDIR /app
COPY requirements.lock pyproject.toml setup.py MANIFEST.in ./
RUN --mount=type=secret,id=registry_ca \
    if [ -f /run/secrets/registry_ca ]; then export PIP_CERT=/run/secrets/registry_ca; fi; \
    pip install --no-cache-dir -r requirements.lock
COPY src ./src
COPY factory/parameters.yaml ./factory/parameters.yaml
COPY factory/specs ./factory/specs
COPY fixtures/otel-demo-3.1.0/aliases.json ./fixtures/otel-demo-3.1.0/aliases.json
COPY fixtures/otel-demo-3.1.0/catalog.yaml ./fixtures/otel-demo-3.1.0/catalog.yaml
COPY fixtures/otel-demo-3.1.0/contracts ./fixtures/otel-demo-3.1.0/contracts
COPY twin/measure.py ./twin/measure.py
COPY code/observed_edges.py ./code/observed_edges.py
# Defaults refer to the real commit containing these exact fixture bytes.
# Hosted builds override both with a Git-verified binding from their checkout.
ARG LINEAGE_CATALOG_COMMIT=0df76476b2fdd29d38b8e63ccb1f9c1a02db66ca
ARG LINEAGE_CATALOG_BUNDLE_HASH=sha256:3f46d83dcbbb7f25e2be96765c9ac451d2db3aa233b3798a8253f38183973c77
RUN --mount=type=secret,id=registry_ca \
    if [ -f /run/secrets/registry_ca ]; then export PIP_CERT=/run/secrets/registry_ca; fi; \
    pip install --no-cache-dir --no-deps . \
    && python -c "import json,os,re; from pathlib import Path; from lineage.operations import catalog_bundle_hash; p=Path('fixtures/otel-demo-3.1.0'); commit=os.environ['LINEAGE_CATALOG_COMMIT']; expected=os.environ['LINEAGE_CATALOG_BUNDLE_HASH']; actual=catalog_bundle_hash(p/'catalog.yaml',p/'contracts'); assert re.fullmatch('[0-9a-f]{40}',commit) and actual==expected, 'Catalog binding mismatch'; (p/'catalog-binding.json').write_text(json.dumps({'commit':commit,'bundleHash':actual},sort_keys=True)+'\n')" \
    && chmod -R a+rX /app \
    && useradd --uid 1000 --create-home lineage \
    && mkdir /archive /snapshot-archive && chown lineage:lineage /archive /snapshot-archive
ENV LINEAGE_REPO_ROOT=/app
USER lineage
ENTRYPOINT ["python", "-m", "lineage.pipeline"]
