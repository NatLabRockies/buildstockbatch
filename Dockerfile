ARG OS_VER
FROM --platform=linux/amd64 nrel/openstudio:$OS_VER as buildstockbatch
# Stage ARGs must come after FROM; an ARG declared before FROM is empty inside the stage.
ARG CLOUD_PLATFORM=aws
# Optional: path, inside the image, to a ResStock checkout (or any directory) whose
# postprocessing/ directory should be bundled into the image. Without this,
# publish_annual_results will fail at runtime because resstockpostproc is not
# installable from PyPI. Before building, copy the directory into the context
# (from the buildstockbatch repo root, which `COPY .` puts at /buildstock-batch):
#   mkdir -p resstock-src && cp -r ../resstock/postprocessing resstock-src/
#   docker buildx build --build-arg RESSTOCK_PATH=/buildstock-batch/resstock-src ...
ARG RESSTOCK_PATH=""
ENV DEBIAN_FRONTEND=noninteractive
COPY . /buildstock-batch/
COPY nrel_root_ca.crt /usr/local/share/ca-certificates/
RUN update-ca-certificates

RUN curl -LsSf https://astral.sh/uv/install.sh | sh
# Put the venv on PATH so `python3 -m buildstockbatch...` in the cloud jobs finds the installed package.
ENV VIRTUAL_ENV=/opt/buildstockbatch-venv
ENV PATH="$VIRTUAL_ENV/bin:/root/.local/bin:/root/.cargo/bin:$PATH"
# 3.12: resstockpostproc requires Python >=3.12,<3.13, and CI tests buildstockbatch on 3.12.
RUN uv python install 3.12
RUN uv venv --python 3.12 "$VIRTUAL_ENV" && uv pip install "/buildstock-batch[${CLOUD_PLATFORM}]"
# Bundle resstockpostproc so publish_annual_results works in cloud jobs.
# resstockpostproc is not on PyPI, so it must be installed from a local checkout.
# Resolve it together with buildstockbatch so it can't move buildstockbatch's pins.
RUN if [ -n "$RESSTOCK_PATH" ]; then \
    test -d "$RESSTOCK_PATH/postprocessing" || { echo "RESSTOCK_PATH=$RESSTOCK_PATH has no postprocessing/ directory in the image" >&2; exit 1; }; \
    uv pip install "/buildstock-batch[${CLOUD_PLATFORM}]" "$RESSTOCK_PATH/postprocessing" && uv pip check; \
    fi

# Base plus custom gems
FROM --platform=linux/amd64 buildstockbatch as buildstockbatch-custom-gems
RUN sudo cp /buildstock-batch/Gemfile /var/oscli/
# OpenStudio's docker image sets ENV BUNDLE_WITHOUT=native_ext
# https://github.com/NREL/docker-openstudio/blob/3.2.1/Dockerfile#L12
# which overrides anything set via bundle config commands.
# Unset this so that bundle config commands work properly.
RUN unset BUNDLE_WITHOUT
# Note the addition of 'set' in bundle config commands
RUN bundle config set git.allow_insecure true
RUN bundle config set path /var/oscli/gems/
RUN bundle config set without 'test development native_ext'
RUN bundle install --gemfile /var/oscli/Gemfile
