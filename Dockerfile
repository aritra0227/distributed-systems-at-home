# One image, four binaries: gateway, worker, mockllm, batch (select with `command:`).
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -o /out/gateway ./cmd/gateway \
 && CGO_ENABLED=0 go build -o /out/worker ./cmd/worker \
 && CGO_ENABLED=0 go build -o /out/mockllm ./cmd/mockllm \
 && CGO_ENABLED=0 go build -o /out/batch ./cmd/batch

FROM alpine:3.22
RUN apk add --no-cache ca-certificates wget
COPY --from=build /out/ /usr/local/bin/
ENV MODELS_CONFIG=/etc/llm/models.yaml
