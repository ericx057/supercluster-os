# `make gen` is the only way data.pb.go and data_grpc.pb.go change; never hand-edit them.
# Requires protoc, protoc-gen-go and protoc-gen-go-grpc; lint/breaking require buf.
PROTOC := PATH=/opt/homebrew/opt/protobuf@29/bin:$(HOME)/go/bin:$$PATH protoc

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
