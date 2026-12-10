# NiFi image with the pinned PostgreSQL JDBC driver.
#
# The stock apache/nifi image ships no JDBC driver for PostgreSQL, and the phase
# 6 flow needs one for its DBCPConnectionPool controller service. The driver is
# downloaded from Maven Central at build time and verified against a SHA-256
# digest pinned in .env.example, so the resulting image is reproducible without
# committing a binary to the repository (see docs/adr/0010-nifi-postgres-driver.md).
ARG NIFI_BASE_IMAGE=apache/nifi:2.7.2
FROM ${NIFI_BASE_IMAGE}

ARG POSTGRES_JDBC_VERSION=42.7.15
ARG POSTGRES_JDBC_SHA256=9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881

USER root
RUN set -eux; \
    target="/opt/nifi/nifi-current/lib/postgresql-${POSTGRES_JDBC_VERSION}.jar"; \
    curl -fsSL -o "$target" \
        "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"; \
    echo "${POSTGRES_JDBC_SHA256}  ${target}" | sha256sum --check --strict -
USER nifi

# Keep the base image entrypoint and command untouched.
