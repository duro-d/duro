#!/bin/sh
set -eu
install -d -m 0700 -o postgres -g postgres /var/lib/postgresql/patroni
exec gosu postgres patroni /etc/patroni.yaml
