package main

import (
	"encoding/json"
	"log"
	"time"

	"github.com/google/uuid"
)

const workerSlots = 4

const workerName = "worker-1"

var backoffs = []time.Duration{5 * time.Second, 15 * time.Second, 45 * time.Second}

func setupDatabase() {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS jobs (
		job_id UUID PRIMARY KEY,
		type TEXT NOT NULL,
		payload JSONB NOT NULL,
		priority INT NOT NULL,
		status TEXT NOT NULL,
		result JSONB,
		error TEXT,
		queue TEXT DEFAULT 'default',
		attempts INT DEFAULT 0,
		max_attempts INT DEFAULT 3,
		available_at TIMESTAMPTZ DEFAULT now(),
		lease_expires_at TIMESTAMPTZ,
		claimed_by UUID,
		created_at TIMESTAMPTZ DEFAULT now(),
		updated_at TIMESTAMPTZ
	)`)
	fatalIf(err)

	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS workers (
		id UUID PRIMARY KEY,
		name TEXT NOT NULL UNIQUE,
		capacity INT NOT NULL,
		active INT NOT NULL DEFAULT 0,
		status TEXT NOT NULL DEFAULT 'ready',
		last_seen TIMESTAMPTZ DEFAULT now()
	)`)
	fatalIf(err)

	alterTable(`CREATE UNIQUE INDEX IF NOT EXISTS workers_name_key ON workers (name)`)

	alterTable(`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS queue TEXT DEFAULT 'default'`)
	alterTable(`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS attempts INT DEFAULT 0`)
	alterTable(`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS max_attempts INT DEFAULT 3`)
	alterTable(`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS available_at TIMESTAMPTZ DEFAULT now()`)
	alterTable(`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ`)
	alterTable(`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS claimed_by UUID`)
}

func alterTable(q string) {
	_, err := db.Exec(q)
	fatalIf(err)
}

func fatalIf(err error) {
	if err != nil {
		log.Fatal("schema error: ", err)
	}
}

func startScheduler() {
	claimWorker()
	for {
		time.Sleep(500 * time.Millisecond)
		for {
			if runningCount() >= workerSlots {
				break
			}
			job, ok := claimJob()
			if !ok {
				break
			}
			go processJob(job)
		}
	}
}

func runningCount() int {
	var n int
	_ = db.QueryRow("SELECT count(*) FROM jobs WHERE status = 'running'").Scan(&n)
	return n
}

func claimWorker() {
	_, err := db.Exec(`INSERT INTO workers (id, name, capacity, status) VALUES ($1, $2, $3, 'ready')
		ON CONFLICT (name) DO UPDATE SET capacity = EXCLUDED.capacity, status = 'ready', last_seen = now()`,
		uuid.New().String(), workerName, workerSlots)
	fatalIf(err)
}

type claimedJob struct {
	id      string
	jobType string
	payload []byte
}

func claimJob() (claimedJob, bool) {
	var j claimedJob
	err := db.QueryRow(`UPDATE jobs SET
			status = 'running',
			claimed_by = $1,
			attempts = attempts + 1,
			lease_expires_at = now() + interval '30 seconds',
			updated_at = now()
		WHERE job_id = (
			SELECT job_id FROM jobs
			WHERE status = 'queued'
				AND queue = 'default'
				AND available_at <= now()
				AND attempts < max_attempts
			ORDER BY priority DESC, created_at ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING job_id, type, payload`, uuid.New().String()).
		Scan(&j.id, &j.jobType, &j.payload)
	if err != nil {
		return j, false
	}

	_, _ = db.Exec("UPDATE workers SET active = active + 1, last_seen = now() WHERE name = $1", workerName)
	return j, true
}

func processJob(job claimedJob) {
	defer func() {
		_, _ = db.Exec("UPDATE workers SET active = active - 1, last_seen = now() WHERE name = $1", workerName)
	}()

	var p TaskPayload
	if err := json.Unmarshal(job.payload, &p); err != nil {
		failJob(job, err.Error())
		return
	}
	t := Task{Type: job.jobType, Payload: p}

	result, err := runJob(t)
	if err != nil {
		failJob(job, err.Error())
		return
	}

	res, _ := json.Marshal(result)
	_, _ = db.Exec(`UPDATE jobs SET status = 'done', result = $2, error = NULL,
		claimed_by = NULL, lease_expires_at = NULL, updated_at = now() WHERE job_id = $1`, job.id, res)
}

func failJob(job claimedJob, msg string) {
	var attempts, maxAttempts int
	err := db.QueryRow("SELECT attempts, max_attempts FROM jobs WHERE job_id = $1", job.id).
		Scan(&attempts, &maxAttempts)
	if err != nil {
		return
	}

	if attempts >= maxAttempts {
		_, _ = db.Exec(`UPDATE jobs SET status = 'failed', error = $2, claimed_by = NULL,
			lease_expires_at = NULL, updated_at = now() WHERE job_id = $1`, job.id, msg)
		return
	}

	delay := backoffs[attempts-1]
	_, _ = db.Exec(`UPDATE jobs SET status = 'queued', error = $2, claimed_by = NULL,
		lease_expires_at = NULL, available_at = now() + ($3 * interval '1 second'), updated_at = now()
		WHERE job_id = $1`, job.id, msg, int(delay.Seconds()))
}

func startReaper() {
	for {
		time.Sleep(5 * time.Second)
		reapExpired()
	}
}

func reapExpired() {
	rows, err := db.Query(`UPDATE jobs SET
			status = 'queued',
			claimed_by = NULL,
			lease_expires_at = NULL,
			error = 'lease expired',
			available_at = now() + interval '5 seconds',
			updated_at = now()
		WHERE status = 'running' AND lease_expires_at < now()
		RETURNING job_id, attempts, max_attempts`)
	if err != nil {
		return
	}
	defer rows.Close()

	expired := []string{}
	attempts := []int{}
	maxAttempts := []int{}
	for rows.Next() {
		var id string
		var a, m int
		if err := rows.Scan(&id, &a, &m); err != nil {
			return
		}
		expired = append(expired, id)
		attempts = append(attempts, a)
		maxAttempts = append(maxAttempts, m)
	}

	for i, id := range expired {
		if attempts[i] >= maxAttempts[i] {
			_, _ = db.Exec(`UPDATE jobs SET status = 'failed', error = 'lease expired after max attempts',
				updated_at = now() WHERE job_id = $1`, id)
		}
	}
}

func startHeartbeat() {
	for {
		_, _ = db.Exec("UPDATE workers SET last_seen = now() WHERE name = $1", workerName)
		time.Sleep(10 * time.Second)
	}
}
