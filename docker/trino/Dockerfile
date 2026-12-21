FROM trinodb/trino:484

# The shared Iceberg JDBC catalog (tables.Catalogs) and the API's zone metadata (Postgres).
COPY <<'PROPS' /etc/trino/catalog/iceberg.properties
connector.name=iceberg
iceberg.catalog.type=jdbc
iceberg.jdbc-catalog.driver-class=org.postgresql.Driver
iceberg.jdbc-catalog.connection-url=jdbc:postgresql://postgres:5432/iceberg_catalog
iceberg.jdbc-catalog.connection-user=tripstream
iceberg.jdbc-catalog.connection-password=tripstream
iceberg.jdbc-catalog.catalog-name=tripstream
iceberg.jdbc-catalog.default-warehouse-dir=s3://warehouse/
fs.native-s3.enabled=true
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.region=us-east-1
s3.aws-access-key=minioadmin
s3.aws-secret-key=minioadmin
PROPS

COPY <<'PROPS' /etc/trino/catalog/zones.properties
connector.name=postgresql
connection-url=jdbc:postgresql://postgres:5432/zones
connection-user=tripstream
connection-password=tripstream
PROPS

# Default is 30% of the 3.2 GB heap (compose mem_limit); an exact distinct count over a
# month of trips needs more.
RUN printf 'query.max-memory-per-node=2GB\nquery.max-memory=2GB\n' >> /etc/trino/config.properties
