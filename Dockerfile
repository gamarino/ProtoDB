# The public, read-only demonstration of proto_db's agent interface (decision D125).
#
#   docker build -t proto-db-demo .
#   docker run --rm --read-only -p 8000:8000 proto-db-demo
#
# (If the build cannot reach PyPI from docker's default bridge network, build with --network host.)
#
# The image builds the demonstration database at build time (examples/demo/build_demo.py) and serves it over
# Streamable HTTP at http://localhost:8000/mcp: read-only (the storage is opened read-only, and the space is owned by
# root and not writable by the server's user), as a non-root user, with the anonymous principal public-reader (bound
# to the company North).  The analysts' keys are in /srv/demo/keys.json:
#
#   docker run --rm proto-db-demo cat /srv/demo/keys.json
#
# To serve a space of your own instead, mount it read-only over /srv/demo/space (-v /path/to/space:/srv/demo/space:ro)
# and adjust --database and --anonymous.
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /opt/proto_db
COPY pyproject.toml README.md LICENSE MANIFEST.in CHANGELOG.md ./
COPY proto_db ./proto_db
RUN pip install ".[agent-http]"

# The registry modules of the demonstration (their code is what the server imports) and its build script.
COPY examples/tutorial/erp_model.py examples/tutorial/erp_sales.py examples/tutorial/erp_pricing.py \
     examples/tutorial/erp_scopes.py examples/tutorial/erp_demo.py ./examples/tutorial/
COPY examples/demo ./examples/demo

# Build the database deterministically, then make it read-only: root owns it and nobody may write it.
RUN python examples/demo/build_demo.py --out /srv/demo \
    && chown -R root:root /srv/demo \
    && chmod -R a-w,a+rX /srv/demo \
    && useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin demo

USER 10001
WORKDIR /opt/proto_db/examples/tutorial
EXPOSE 8000
CMD ["python", "-m", "proto_db.agent", "--http", "--host", "0.0.0.0", "--port", "8000", \
     "--path", "/srv/demo/space", "--database", "erp", "--anonymous", "public-reader", \
     "--mapping", "erp_model=erp_model", "--mapping", "erp_sales=erp_sales", \
     "--mapping", "erp_pricing=erp_pricing", "--mapping", "erp_scopes=erp_scopes", \
     "--mapping", "erp_demo=erp_demo"]
