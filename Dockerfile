FROM golang:1.27-alpine AS build
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /djps .

FROM alpine:3.22
WORKDIR /app
COPY --from=build /djps /djps
COPY static ./static
EXPOSE 8080
CMD ["/djps"]
