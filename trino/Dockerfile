FROM trinodb/trino:444

# The catalog and the registration script are copied in rather than mounted,
# so the stack needs no access to the checkout once it is built.
COPY catalog/ /etc/trino/catalog/

# The image's own jvm.config gives the heap 80% of the container's memory,
# which leaves too little for the rest of the JVM in a 1 GB container: Trino
# sat at the limit and was killed under load. This one is the same file with a
# fixed 640 MB heap and a smaller code cache.
COPY jvm.config /etc/trino/jvm.config
COPY register_tables.sh /usr/local/bin/register_tables.sh
