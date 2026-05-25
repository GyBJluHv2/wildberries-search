FROM golang:1.22-alpine AS build

WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN go build -o /bin/search-now ./cmd/search-now

FROM alpine:3.20

RUN adduser -D -H app
USER app

COPY --from=build /bin/search-now /bin/search-now

EXPOSE 8080
ENTRYPOINT ["/bin/search-now"]
