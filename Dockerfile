# cyan-waterbody (wb-flask and wb-celery) on Docker Hardened Images, Python 3.13 / Debian 13.
#
# Needs BuildKit (the default since Docker 23) for RUN --mount and the heredoc below.
# Prereq (once per machine / CI runner): docker login dhi.io  (a free Docker account works)
#
# The final image has no shell, no package manager and no pip. Everything runs from the
# virtualenv in /app/venv, which is first on PATH, so `celery`, `uwsgi` and `python` work as
# plain commands (compose's `command:` for wb-celery included).

ARG PYTHON_VERSION=3.13
ARG DEBIAN_VERSION=debian13

# ---------------------------------------------------------------------------
# Runtime base: declared first so the builder can see which libraries it already has.
# ---------------------------------------------------------------------------
FROM dhi.io/python:${PYTHON_VERSION}-${DEBIAN_VERSION} AS runtime-base

# ---------------------------------------------------------------------------
# Builder: the -dev variant has a shell, apt and a compiler.
# ---------------------------------------------------------------------------
FROM dhi.io/python:${PYTHON_VERSION}-${DEBIAN_VERSION}-dev AS builder
USER root

#   build-essential -> compiles uWSGI and GDAL's Python bindings (neither has Linux wheels)
#   libgdal-dev     -> Debian's GDAL (3.10 on trixie), for flaskr/raster.py's `from osgeo import gdal`
RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential libgdal-dev \
 && rm -rf /var/lib/apt/lists/*

RUN python -m venv --without-pip /app/venv
COPY requirements.txt /tmp/requirements.txt
# pip runs from the -dev image and installs into the venv (--python goes before the subcommand),
# so pip itself never ends up in the final image.
RUN python -m pip --python /app/venv/bin/python install --no-cache-dir -r /tmp/requirements.txt \
 && python -m pip --python /app/venv/bin/python install --no-cache-dir setuptools wheel \
 && python -m pip --python /app/venv/bin/python install --no-cache-dir --no-build-isolation \
        "GDAL==$(gdal-config --version)" \
 && python -m pip --python /app/venv/bin/python uninstall -y setuptools wheel

# The runtime image has no apt, so every shared library the compiled code needs (libgdal and
# everything it links, ...) is copied over by hand. ldd every ELF file in the venv, stage the
# libraries the runtime image doesn't already have, and bring GDAL's and PROJ's data files.
# Libraries that pip wheels bundle inside the venv travel with the venv and are skipped.
RUN --mount=type=bind,from=runtime-base,source=/,target=/rt <<'EOF'
set -eu
mkdir -p /stage
find /app/venv -type f \( -name '*.so*' -o -perm -u+x \) \
  | while read -r f; do ldd "$f" 2>/dev/null || true; done \
  | awk '$2 == "=>" && $3 ~ /^\// { print $3 }' | sort -u \
  | while read -r lib; do
      case "$lib" in /app/venv/*) continue ;; esac
      # /lib is a symlink to /usr/lib on Debian 13 (merged /usr): stage under the real
      # directory, or COPY would try to replace the symlink with a directory and fail
      dir=$(realpath "$(dirname "$lib")"); name=$(basename "$lib")
      if [ -e "/rt$dir/$name" ] || [ -e "/rt/usr/lib/$name" ] || [ -e "/rt/usr/lib/$(gcc -dumpmachine)/$name" ]; then
        continue
      fi
      mkdir -p "/stage$dir"
      cp -L "$lib" "/stage$dir/$name"
    done
# GDAL and PROJ data, at the paths Debian's libgdal/libproj look in by default (osgeo only;
# rasterio and pyproj use the copies bundled in their wheels)
mkdir -p /stage/usr/share
cp -a /usr/share/gdal /usr/share/proj /stage/usr/share/
plugins="/usr/lib/$(gcc -dumpmachine)/gdalplugins"
if [ -d "$plugins" ]; then mkdir -p "/stage$(dirname "$plugins")"; cp -a "$plugins" "/stage$plugins"; fi
echo "staged $(find /stage -name '*.so*' | wc -l) shared libraries"
EOF

# App code (see .dockerignore), byte-compiled here because the runtime user can't write
# __pycache__ into a read-only layer. The app writes into /src (download-config.json,
# static/temp, ...), so /src belongs to the runtime user, as it did before.
ARG APP_UID=1000
ARG APP_GID=1000
COPY . /src/
RUN /app/venv/bin/python -m compileall -q /src \
 && mkdir -p /src/outputs /src/static/outputs /src/static/raster_plots /src/static/temp \
 && chown -R ${APP_UID}:${APP_GID} /src

# ---------------------------------------------------------------------------
# Final image
# ---------------------------------------------------------------------------
FROM runtime-base

ARG APP_UID=1000
ARG APP_GID=1000

COPY --from=builder /stage/ /
COPY --from=builder /app/venv /app/venv
COPY --from=builder /src /src
COPY uwsgi.ini /etc/uwsgi/uwsgi.ini

ENV PATH="/app/venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    HOME=/tmp \
    MPLCONFIGDIR=/tmp/matplotlib

WORKDIR /src

# Runs as UID/GID 1000, the same user EPA-Cyano's containers use, because wb-celery saves NASA
# images into the AdminTool's media folder (/mnts/images), which belongs to 1000.
USER ${APP_UID}:${APP_GID}

# Fail the build, not the deployment, if a library didn't make it across.
# Exec-form RUN needs no shell, so these work in the shell-less image.
RUN ["python", "-c", "from osgeo import gdal, osr, gdal_array; import rasterio, fiona, geopandas, pyproj, shapely, numpy, pandas, celery, redis, flask, xhtml2pdf, plotly, matplotlib; gdal.UseExceptions(); assert gdal.GetDriverByName('GTiff') and gdal.GetDriverByName('MEM'); osr.SpatialReference().ImportFromEPSG(5070); print('imports ok, GDAL', gdal.__version__)"]
RUN ["celery", "--version"]
RUN ["uwsgi", "--version"]

EXPOSE 8080 8081

# Reset whatever ENTRYPOINT the base image defines so compose's `command:` runs as written.
# wb-flask: uWSGI directly (start_flask.sh needs bash, which isn't in this image).
# wb-celery: compose's `command: celery -A celery_worker.celery worker ...`
ENTRYPOINT []
CMD ["uwsgi", "--ini", "/etc/uwsgi/uwsgi.ini"]
