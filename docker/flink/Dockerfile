FROM flink:2.3.1

# Libraries that register JDBC drivers or start JVM-lifetime threads belong on
# Flink's own classpath. Loaded from a job jar, DriverManager keeps the driver
# registered under that job's classloader (the next job gets "No suitable
# driver"), and Hadoop's statistics cleaner and the AWS SDK's connection reaper
# keep running with the job's classes: each submission or restart then pins
# ~120 MB of metaspace until the TaskManager dies. Versions match
# gradle/libs.versions.toml.
ADD --checksum=sha256:9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881 \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar \
    /opt/flink/lib/
ADD --checksum=sha256:c79bbee8792b1115c321e4be99fab3fb36db0bf8fa2bba24b481e6da14416de3 \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-2.3/1.12.0/iceberg-flink-runtime-2.3-1.12.0.jar \
    /opt/flink/lib/
ADD --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
    /opt/flink/lib/
ADD --checksum=sha256:6443332781f26a7199009d9517cd1eb013fbf54ca1c9759a2a9e487542b1d52a \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.3/hadoop-client-api-3.4.3.jar \
    /opt/flink/lib/
ADD --checksum=sha256:bd20267b0555766ae84697dd888f074ca326d8e2ec3c0008928a6ac2966c67de \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.3/hadoop-client-runtime-3.4.3.jar \
    /opt/flink/lib/
