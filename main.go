package main

import (
	"database/sql"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type TaskPayload struct {
	Start int `json:"start"`
	End   int `json:"end"`
}

type Task struct {
	Type     string      `json:"type"`
	Payload  TaskPayload `json:"payload"`
	Priority int         `json:"priority"`
}

type JobRow struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	Priority   int             `json:"priority"`
	Status     string          `json:"status"`
	Result     json.RawMessage `json:"result"`
	Error      string          `json:"error,omitempty"`
	Attempts   int             `json:"attempts"`
	MaxAttempt int             `json:"max_attempts"`
	ClaimedBy  string          `json:"claimed_by,omitempty"`
	Queue      string          `json:"queue"`
	CreatedAt  time.Time       `json:"created_at"`
	UpdatedAt  time.Time       `json:"updated_at"`
}

type WorkerRow struct {
	ID       string    `json:"id"`
	Name     string    `json:"name"`
	Capacity int       `json:"capacity"`
	Active   int       `json:"active"`
	Status   string    `json:"status"`
	LastSeen time.Time `json:"last_seen"`
}

const jobColumns = `job_id, type, payload, priority, status,
	COALESCE(result, 'null'::jsonb), COALESCE(error, ''), attempts, max_attempts,
	COALESCE(claimed_by::text, ''), queue, created_at, COALESCE(updated_at, created_at)`

var db *sql.DB

func main() {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://djps:djps@localhost:5432/djps?sslmode=disable"
	}

	var err error
	db, err = sql.Open("pgx", dsn)
	if err != nil {
		log.Fatal(err)
	}

	for i := 0; i < 30; i++ {
		if err = db.Ping(); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		log.Fatal("cannot connect to postgres: ", err)
	}

	setupDatabase()

	go startScheduler()
	go startReaper()
	go startHeartbeat()

	r := gin.Default()

	r.GET("/", func(c *gin.Context) {
		c.File("static/index.html")
	})

	r.POST("/api/jobs", func(c *gin.Context) {
		var t Task
		if err := c.ShouldBindJSON(&t); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if t.Type == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "type is required"})
			return
		}
		if !knownType(t.Type) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "unknown task type"})
			return
		}
		if t.Payload.Start > t.Payload.End {
			c.JSON(http.StatusBadRequest, gin.H{"error": "start must be <= end"})
			return
		}
		if t.Priority < 1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "priority must be >= 1"})
			return
		}

		id := uuid.New().String()
		payload, _ := json.Marshal(t.Payload)
		_, err := db.Exec(`INSERT INTO jobs (job_id, type, payload, priority, status, queue)
			VALUES ($1, $2, $3, $4, 'queued', 'default')`, id, t.Type, payload, t.Priority)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusAccepted, gin.H{"id": id, "status": "queued"})
	})

	r.GET("/api/jobs", func(c *gin.Context) {
		rows, err := db.Query("SELECT " + jobColumns + " FROM jobs ORDER BY created_at DESC LIMIT 50")
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		defer rows.Close()

		jobs := []JobRow{}
		for rows.Next() {
			j, err := scanJob(rows)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			jobs = append(jobs, j)
		}
		c.JSON(http.StatusOK, jobs)
	})

	r.GET("/api/jobs/:id", func(c *gin.Context) {
		var j JobRow
		err := db.QueryRow("SELECT "+jobColumns+" FROM jobs WHERE job_id = $1", c.Param("id")).
			Scan(&j.ID, &j.Type, &j.Payload, &j.Priority, &j.Status, &j.Result, &j.Error,
				&j.Attempts, &j.MaxAttempt, &j.ClaimedBy, &j.Queue, &j.CreatedAt, &j.UpdatedAt)
		if err == sql.ErrNoRows {
			c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
			return
		}
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, j)
	})

	r.GET("/api/workers", func(c *gin.Context) {
		rows, err := db.Query(`SELECT id, name, capacity, active, status, last_seen
			FROM workers ORDER BY name`)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		defer rows.Close()

		workers := []WorkerRow{}
		for rows.Next() {
			var w WorkerRow
			if err := rows.Scan(&w.ID, &w.Name, &w.Capacity, &w.Active, &w.Status, &w.LastSeen); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			workers = append(workers, w)
		}

		var queued, running, done, failed int
		_ = db.QueryRow(`SELECT
			count(*) FILTER (WHERE status = 'queued'),
			count(*) FILTER (WHERE status = 'running'),
			count(*) FILTER (WHERE status = 'done'),
			count(*) FILTER (WHERE status = 'failed')
			FROM jobs`).Scan(&queued, &running, &done, &failed)

		status := "idle"
		if queued+running > 0 {
			status = "busy"
		}
		c.JSON(http.StatusOK, gin.H{
			"status": status, "queued": queued, "running": running, "done": done, "failed": failed,
			"workers": workers,
		})
	})

	r.Run(":8080")
}

type rowScanner interface {
	Scan(dest ...interface{}) error
}

func scanJob(row rowScanner) (JobRow, error) {
	var j JobRow
	err := row.Scan(&j.ID, &j.Type, &j.Payload, &j.Priority, &j.Status, &j.Result, &j.Error,
		&j.Attempts, &j.MaxAttempt, &j.ClaimedBy, &j.Queue, &j.CreatedAt, &j.UpdatedAt)
	return j, err
}
