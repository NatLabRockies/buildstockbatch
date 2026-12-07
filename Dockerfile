ARG OS_VER
# "resstock" build context: ResStock's postprocessing/ directory, bundled so
# publish_annual_results works in cloud jobs (resstockpostproc is not on PyPI).
# Required: pass a clean copy (no .env or .venv), or an empty directory to bundle nothing:
#   docker buildx build --build-context resstock=/path/to/postprocessing-copy ...
# A named context keeps the staged files out of `COPY .`, so the layer cache still works.
# Without the context, the build fails: an empty default let BuildKit reuse a cached ResStock
# COPY layer, which put resstockpostproc into ComStock images.
FROM scratch AS resstock
COPY <<EOF /.no-resstock-context
EOF

FROM --platform=linux/amd64 nrel/openstudio:$OS_VER as buildstockbatch
# Stage ARGs must come after FROM; an ARG declared before FROM is empty inside the stage.
ARG CLOUD_PLATFORM=aws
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
# Bundle resstockpostproc from the resstock build context, if one was given.
# Resolve it together with buildstockbatch so it can't move buildstockbatch's pins.
COPY --from=resstock / /resstock-postprocessing/
RUN test ! -e /resstock-postprocessing/.no-resstock-context || { echo "Pass --build-context resstock=<dir>: ResStock's postprocessing/, or an empty dir to bundle nothing" >&2; exit 1; }; \
    if [ -n "$(ls -A /resstock-postprocessing)" ]; then \
    test -f /resstock-postprocessing/pyproject.toml || { echo "The resstock build context has no pyproject.toml; pass ResStock's postprocessing/ directory" >&2; exit 1; }; \
    uv pip install "/buildstock-batch[${CLOUD_PLATFORM}]" /resstock-postprocessing && uv pip check; \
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
