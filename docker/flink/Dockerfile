FROM flink:2.3.1

# JDBC drivers belong on Flink's own classpath. Loaded from a job jar, DriverManager
# keeps the driver registered under that job's classloader: the next job on the
# TaskManager gets "No suitable driver", and every restart pins another copy of the
# job's classes until metaspace runs out. Version matches gradle/libs.versions.toml.
ADD --checksum=sha256:9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881 \
    --chmod=644 \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar \
    /opt/flink/lib/
