FROM apache/superset:4.1.1

USER root

RUN pip install --no-cache-dir \
    "pyhive==0.7.0" \
    "thrift==0.16.0" \
    "thrift-sasl==0.4.3" \
    "pure-sasl==0.6.2" \
    "psycopg2-binary==2.9.10"

USER superset