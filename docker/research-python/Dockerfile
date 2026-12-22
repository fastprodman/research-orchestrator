FROM python:3.12-slim

COPY requirements.txt /tmp/research-requirements.txt
RUN python -m pip install --no-cache-dir --only-binary=:all: -r /tmp/research-requirements.txt
ENV PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 MPLCONFIGDIR=/tmp/matplotlib
USER 65534:65534
