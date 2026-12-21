#!/bin/sh
# Regenerates cortadis/types_gen.go (typegen) and cortadis/rest_gen.go (oapi-codegen)
# from the contract. Run it with `go generate ./...` from the repo root.
#
# The contract is the pinned copy in schemas/ (see SCHEMAS_VERSION and
# scripts/sync-schemas). Set CORTADIS_SCHEMAS to generate from another directory.
set -eu
cd "$(dirname "$0")/../.."
if [ -n "${CORTADIS_SCHEMAS:-}" ]; then
	schemas=$CORTADIS_SCHEMAS
else
	schemas=schemas
fi
for f in openapi.json socket.schema.json; do
	[ -f "$schemas/$f" ] || { echo "missing $schemas/$f: run scripts/sync-schemas" >&2; exit 1; }
done
echo "generating from $schemas" >&2
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
go run ./internal/gen/typegen -out cortadis/types_gen.go -pkg cortadis -ids internal/gen/ids.json \
	"$schemas/openapi.json" "$schemas/socket.schema.json"
go run ./internal/gen/specprep -spec "$schemas/openapi.json" \
	-out-spec "$tmp/openapi.json" -out-config "$tmp/oapi.yaml" \
	-templates internal/gen/templates -output cortadis/rest_gen.go \
	-routes cortadis/routes_gen.go -ids internal/gen/ids.json
go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.9.0 \
	-config "$tmp/oapi.yaml" "$tmp/openapi.json"
# The runtime's JSON helpers need runtime >= 1.3 (Go 1.24). This module supports Go
# 1.22, so the generated code uses encoding/json directly.
gofmt -r 'runtime.JSONUnmarshal(a, b) -> json.Unmarshal(a, b)' -w cortadis/rest_gen.go
gofmt -r 'runtime.JSONMarshal(a) -> json.Marshal(a)' -w cortadis/rest_gen.go
# Drop oapi-codegen's package comment; doc.go has the real one.
sed -e '1{/^\/\/ Package cortadis provides/d;}' -e '2{/^\/\/$/d;}' cortadis/rest_gen.go > "$tmp/rest_gen.go"
mv "$tmp/rest_gen.go" cortadis/rest_gen.go
