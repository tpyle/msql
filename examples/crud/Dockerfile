# Build from the repository root so the msql module is in the build context:
#
#   docker build -f examples/crud/Dockerfile -t msql-crud .

FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# msql needs no CGO, so the binary is static and runs in an empty image.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/crud ./examples/crud
# Directories the unprivileged runtime user must be able to write to. SQLite
# uses /tmp for temporary files of large queries.
RUN mkdir -p /out/data /out/tmp && chmod 1777 /out/tmp

FROM scratch
COPY --from=build /out/crud /crud
COPY --from=build --chown=65532:65532 /out/data /data
COPY --from=build /out/tmp /tmp
USER 65532:65532
VOLUME /data
EXPOSE 7000 8080
HEALTHCHECK --interval=5s --timeout=4s --start-period=20s --retries=3 CMD ["/crud", "healthcheck"]
ENTRYPOINT ["/crud"]
