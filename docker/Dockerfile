FROM python:3.10-slim-bookworm AS base

COPY --from=ghcr.io/astral-sh/uv:0.10.8 /uv /uvx /bin/

ARG PIP_NO_CACHE_DIR=1
ARG UV_NO_CACHE=true

# Add user
RUN useradd --non-unique --uid 1000 --create-home viadot && \
    chown -R viadot /home/viadot && \
    usermod -aG sudo viadot && \
    find /usr/local/lib -type d -exec chmod 777 {} \; && \
    find /usr/local/bin -type d -exec chmod 777 {} \;

# For easy removal of dotfiles. Must be executed with bash.
SHELL ["/bin/bash", "-c"]
RUN shopt -s dotglob
SHELL ["/bin/sh", "-c"]

RUN groupadd docker && \
    usermod -aG docker viadot

# System packages
# unixodbc: used by pyodbc
# libgeos-dev: used by Shapely
# gcc: used by pandas
RUN apt-get update -q && \
    apt-get install -q -y gnupg vim curl git unixodbc libgeos-dev gcc && \
    rm -rf /var/lib/apt/lists/*

# Turn off package manager caches.
ENV PIP_NO_CACHE_DIR=${PIP_NO_CACHE_DIR}
ENV UV_NO_CACHE=${UV_NO_CACHE}

# This one's needed for the SAP RFC connector.
# It must be installed here as the `pyrfc` does not define its dependencies,
# so `pip install pyrfc` breaks if all deps are not already present.
RUN pip install cython==0.29.24

ENV USER=viadot
ENV HOME="/home/$USER"
ENV PATH="$HOME/.local/bin:$PATH"

# Fix for old SQL Servers
RUN cnf=/etc/ssl/openssl.cnf && \
    grep -q '^\[openssl_init\]' "$cnf" && \
    ! grep -q '^ssl_conf' "$cnf" && \
    sed -i '/^\[openssl_init\]/a ssl_conf = ssl_sect' "$cnf" && \
    printf '\n[ssl_sect]\nsystem_default = system_default_sect\n\n[system_default_sect]\nMinProtocol = TLSv1.2\nCipherString = DEFAULT:@SECLEVEL=0\n' >> "$cnf"

# ODBC -- make sure to pin driver version as it's reflected in odbcinst.ini
RUN curl -fsSL -O https://packages.microsoft.com/config/debian/$(grep VERSION_ID /etc/os-release | cut -d '"' -f 2 | cut -d '.' -f 1)/packages-microsoft-prod.deb && \
    dpkg -i packages-microsoft-prod.deb && \
    rm packages-microsoft-prod.deb && \
    apt-get update && \
    apt-get install -q -y libsqliteodbc odbc-postgresql && \
    ACCEPT_EULA=Y apt-get install -y msodbcsql18=18.6.2.1-1 && \
    ACCEPT_EULA=Y apt-get install -y mssql-tools18=18.6.2.1-1 && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* && \
    echo 'export PATH="$PATH:/opt/mssql-tools18/bin"' >> ~/.bashrc

COPY docker/odbcinst.ini /etc

WORKDIR ${HOME}

###################
### viadot-lite ###
###################

FROM base AS viadot-lite

COPY --chown=viadot:viadot ./pyproject.toml ./README.md ./uv.lock ./src/ ./

# Turn off package manager caches.
ENV UV_NO_CACHE=${UV_NO_CACHE}

RUN uv sync --frozen --no-install-project && \
    uv pip install --system .

USER ${USER}

####################
### viadot-azure ###
####################

FROM base AS viadot-azure

ARG INSTALL_DATABRICKS=false
COPY --chown=viadot:viadot ./pyproject.toml ./README.md ./uv.lock ./src/ ./

# Databricks source setup
RUN if [ "$INSTALL_DATABRICKS" = "true" ]; then \
    apt-get update && \
    apt-get install -y wget apt-transport-https && \
    mkdir -p /etc/apt/keyrings && \
    wget -O - https://packages.adoptium.net/artifactory/api/gpg/key/public | tee /etc/apt/keyrings/adoptium.asc && \
    echo "deb [signed-by=/etc/apt/keyrings/adoptium.asc] https://packages.adoptium.net/artifactory/deb $(awk -F= '/^VERSION_CODENAME/{print$2}' /etc/os-release) main" | tee /etc/apt/sources.list.d/adoptium.list && \
    apt-get update && \
    apt-get install -y temurin-11-jdk && \
    find /usr/bin/java -type d -exec chmod 777 {} \; ; \
    fi

ENV SPARK_HOME=/usr/local/lib/python3.10/site-packages/pyspark

# Turn off package manager caches.
ENV UV_NO_CACHE=${UV_NO_CACHE}

RUN uv sync --frozen --extra azure --no-install-project && \
    uv pip install --system .[azure]


RUN if [ "$INSTALL_DATABRICKS" = "true" ]; then \
    pip install ./viadot/.[databricks]; \
    fi

USER ${USER}

##################
### viadot-aws ###
##################

FROM base AS viadot-aws

COPY --chown=viadot:viadot ./pyproject.toml ./README.md ./uv.lock ./src/ ./

# Turn off package manager caches.
ENV UV_NO_CACHE=${UV_NO_CACHE}

RUN uv sync --frozen --extra aws --no-install-project && \
    uv pip install --system .[aws]

USER ${USER}
