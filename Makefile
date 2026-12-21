.PHONY: build run test test-integration lint generate migrate migrate-down migrate-status migrate-validate

build:
	go build ./...

define load_env
	tripgo_original_env=$$(export -p); \
	set -a; \
	for tripgo_env_file in $(1); do \
		if [ -f "$$tripgo_env_file" ]; then \
			. "./$$tripgo_env_file"; \
		fi; \
	done; \
	set +a; \
	eval "$$tripgo_original_env"; \
	unset tripgo_original_env tripgo_env_file;
endef

run:
	@set -eu; \
	$(call load_env,.env.example .env) \
	go run ./cmd/trip-service

test:
	@set -eu; \
	tripgo_coverage=$$(mktemp); \
	trap 'rm -f "$$tripgo_coverage"' EXIT; \
	go test -race -count=2 -coverpkg=./internal/domain/...,./internal/usecase/... -coverprofile="$$tripgo_coverage" ./...; \
	go tool cover -func="$$tripgo_coverage"

test-integration:
	@set -eu; \
	$(call load_env,.env) \
	: "$${DATABASE_URL:?Set DATABASE_URL in the environment or .env}"; \
	go test -race -count=2 -tags=integration ./internal/repository/... ./internal/consumer/... ./internal/worker/outbox

lint:
	golangci-lint run ./...

generate:
	go tool oapi-codegen \
		-generate types,chi-server \
		-include-operation-ids createTrip,getTrip,finishTrip,createTripPosition,listTripPositions,health,ready \
		-package api \
		-o internal/generated/api.gen.go \
		contracts/openapi/trip-service.openapi.yaml
	go generate ./internal/usecase/... ./internal/http/... ./internal/grpc/... ./internal/consumer/... ./internal/worker/outbox
	@set -eu; \
	plugins_dir=$$(mktemp -d); \
	trap 'rm -rf "$$plugins_dir"' EXIT; \
	go build -o "$$plugins_dir/" \
		google.golang.org/protobuf/cmd/protoc-gen-go \
		google.golang.org/grpc/cmd/protoc-gen-go-grpc; \
	push_go_package="Mpush/v1/push.proto=$$(go list -m)/internal/generated/push/v1;pushv1"; \
	protoc -I contracts/proto \
		--plugin=protoc-gen-go="$$plugins_dir/protoc-gen-go" \
		--plugin=protoc-gen-go-grpc="$$plugins_dir/protoc-gen-go-grpc" \
		--go_out=internal/generated --go_opt=paths=source_relative --go_opt="$$push_go_package" \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative --go-grpc_opt="$$push_go_package" \
		contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto
	go generate ./internal/gateway/... ./internal/infra/kafka/...

define goose
	@set -eu; \
	$(call load_env,.env) \
	: "$${DATABASE_URL:?Set DATABASE_URL in the environment or .env}"; \
	GOOSE_DRIVER=postgres GOOSE_DBSTRING="$$DATABASE_URL" \
		go tool goose -env none -dir migrations $(1)
endef

migrate:
	$(call goose,up)

migrate-down:
	$(call goose,down)

migrate-status:
	$(call goose,status)

migrate-validate:
	go tool goose -env none -dir migrations validate
