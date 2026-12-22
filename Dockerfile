# Python 3.12.16 slim Bookworm, linux/amd64 platform manifest
FROM python@sha256:139b4d7d7a59d354cc889099e972f4b3e1652b71ee03209024e74c76660d8ac7 AS runtime

FROM runtime AS build
WORKDIR /opt/app
COPY pyproject.toml uv.lock README.md ./
COPY src/prima_cell_kg/ src/prima_cell_kg/
RUN python -m pip install --no-cache-dir --no-deps uv==0.13.15 \
    && uv sync --locked --no-dev --no-editable --no-python-downloads --no-cache

FROM runtime
COPY --from=build /opt/app/.venv /opt/app/.venv
COPY containers/probe.py /opt/probe.py
WORKDIR /work
USER 65532:65532
CMD ["/opt/app/.venv/bin/python", "-I", "-B", "/opt/probe.py"]
