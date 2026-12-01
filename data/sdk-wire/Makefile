# `make gen` is the only way data.pb.go and data_grpc.pb.go change; never hand-edit them.
# Requires protoc 29.x, protoc-gen-go and protoc-gen-go-grpc on PATH; lint/breaking require buf.
PROTOC ?= protoc

BREAKING_AGAINST ?= .git#branch=main

.PHONY: gen
gen:
	$(PROTOC) --proto_path=. --go_out=. --go_opt=paths=source_relative \
	          --go-grpc_out=. --go-grpc_opt=paths=source_relative data.proto

.PHONY: lint
lint:
	buf lint

# Field renames or removals fail this check and require a v2 package.
.PHONY: breaking
breaking:
	buf breaking --against '$(BREAKING_AGAINST)'

.PHONY: clean
clean:
	rm -f data.pb.go data_grpc.pb.go
