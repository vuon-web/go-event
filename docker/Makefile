NATS_USER     ?= survey
NATS_PASSWORD ?= survey123
# nats1/nats2/nats3 are the actual compose service/hostnames (there is no
# "nats" service); listing all three lets the CLI fail over if one node is
# down. Credentials are required since accounts.conf sets auth_required.
NATS_SERVER ?= nats://$(NATS_USER):$(NATS_PASSWORD)@nats1:4222,nats://$(NATS_USER):$(NATS_PASSWORD)@nats2:4222,nats://$(NATS_USER):$(NATS_PASSWORD)@nats3:4222
# server report/monitoring commands require the SYS account (accounts.conf),
# not the APP-account survey user above.
SYS_USER     ?= sys
SYS_PASSWORD ?= sys123
SYS_SERVER   ?= nats://$(SYS_USER):$(SYS_PASSWORD)@nats1:4222,nats://$(SYS_USER):$(SYS_PASSWORD)@nats2:4222,nats://$(SYS_USER):$(SYS_PASSWORD)@nats3:4222
# nats-top talks HTTP monitoring (not the client port above), and defaults to
# 127.0.0.1 — which inside the nats-box container is nats-box itself, not a
# NATS node. Point it at nats1's monitoring endpoint on the compose network.
NATS_HOST ?= nats1
NATS_MONITOR_PORT ?= 8222
NATS_BOX = docker compose exec nats-box

REDIS_PASSWORD ?= redis123

up:
	docker compose up -d

down:
	docker compose down

restart:
	docker compose restart

logs:
	docker compose logs -f

ps:
	docker compose ps

cli:
	docker exec -it nats-box sh

clean:
	rm -rf volumes/*

.PHONY: shell

shell:
	$(NATS_BOX) sh

server:
	$(NATS_BOX) nats --server $(NATS_SERVER) server check connection

streams:
	$(NATS_BOX) nats --server $(NATS_SERVER) stream ls

stream-info:
	$(NATS_BOX) nats --server $(NATS_SERVER) stream info $(STREAM)

consumers:
	$(NATS_BOX) nats --server $(NATS_SERVER) consumer ls $(STREAM)

consumer-info:
	$(NATS_BOX) nats --server $(NATS_SERVER) consumer info $(STREAM) $(CONSUMER)

publish:
	$(NATS_BOX) nats --server $(NATS_SERVER) pub $(SUBJECT) '$(MSG)'

subscribe:
	$(NATS_BOX) nats --server $(NATS_SERVER) sub $(SUBJECT)

request:
	$(NATS_BOX) nats --server $(NATS_SERVER) request $(SUBJECT) '$(MSG)'

reply:
	$(NATS_BOX) nats --server $(NATS_SERVER) reply $(SUBJECT)

top:
	$(NATS_BOX) nats-top -s $(NATS_HOST) -m $(NATS_MONITOR_PORT)

report:
	$(NATS_BOX) nats --server $(SYS_SERVER) server report jetstream

kv:
	$(NATS_BOX) nats --server $(NATS_SERVER) kv ls

objects:
	$(NATS_BOX) nats --server $(NATS_SERVER) object ls

# --- Monitoring stack (Prometheus + Grafana + per-node exporters) --------
# Opt-in via compose profile; not part of `make up`. Grafana at
# http://localhost:3000 (admin/admin, dev-only), Prometheus at
# http://localhost:9090.

monitoring-up:
	docker compose --profile monitoring up -d

monitoring-down:
	docker compose --profile monitoring down

monitoring-logs:
	docker compose --profile monitoring logs -f prometheus grafana nats-exporter-1 nats-exporter-2 nats-exporter-3

# --- Redis Streams: Sentinel-managed primary/replica HA (opt-in) ---------
# Not part of `make up`; see docker-compose.yml's "redis" profile comment.

redis-up:
	docker compose --profile redis up -d

redis-down:
	docker compose --profile redis down

redis-logs:
	docker compose --profile redis logs -f redis-primary redis-replica-1 redis-replica-2 sentinel-1 sentinel-2 sentinel-3

redis-cli:
	docker compose exec redis-primary redis-cli -a $(REDIS_PASSWORD) --no-auth-warning

redis-xpending:
	docker compose exec redis-primary redis-cli -a $(REDIS_PASSWORD) --no-auth-warning xpending $(STREAM) $(GROUP)

# Shows which node each sentinel currently believes is primary, and its
# known replicas — the quickest way to check quorum/replication health or
# watch a failover happen (run this while you `docker stop redis-primary`).
redis-sentinel-status:
	@for s in sentinel-1 sentinel-2 sentinel-3; do \
		echo "=== $$s ==="; \
		docker compose exec $$s redis-cli -p 26379 -a $(REDIS_PASSWORD) --no-auth-warning sentinel master mymaster; \
		docker compose exec $$s redis-cli -p 26379 -a $(REDIS_PASSWORD) --no-auth-warning sentinel replicas mymaster; \
	done
