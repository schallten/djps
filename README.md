# DJPS

DJPS is a small distributed job processing system written in Go, built as a learning project.

It takes JSON job definitions over HTTP, stores them in PostgreSQL, and processes them through a queue-backed scheduler. Each job gets a UUID, moves through a clear lifecycle, and its status and result can be read back at any time.

The current version includes a simple Gin API, a PostgreSQL job queue with atomic claiming, retry and lease handling, a few example compute jobs, and a small dashboard for submitting jobs and watching them run.