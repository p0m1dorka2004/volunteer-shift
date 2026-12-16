package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"time"

	"github.com/lib/pq"
	"google.golang.org/protobuf/types/known/timestamppb"

	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

const volunteerSchema = `
CREATE TABLE IF NOT EXISTS volunteers (
	id TEXT PRIMARY KEY,
	full_name TEXT NOT NULL,
	email TEXT NOT NULL,
	city_id TEXT NOT NULL,
	skills TEXT[] NOT NULL DEFAULT '{}',
	active BOOLEAN NOT NULL DEFAULT TRUE,
	total_hours INTEGER NOT NULL DEFAULT 0,
	created_at TIMESTAMPTZ NOT NULL
);`

type Store struct {
	dbs []*sql.DB
}

func NewStore(dsns []string) (*Store, error) {
	if len(dsns) == 0 {
		return nil, errors.New("no database shards configured")
	}

	store := &Store{}
	for _, dsn := range dsns {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("open shard: %w", err)
		}
		if err := db.Ping(); err != nil {
			_ = db.Close()
			_ = store.Close()
			return nil, fmt.Errorf("ping shard: %w", err)
		}
		if _, err := db.Exec(volunteerSchema); err != nil {
			_ = db.Close()
			_ = store.Close()
			return nil, fmt.Errorf("init schema: %w", err)
		}
		store.dbs = append(store.dbs, db)
	}
	return store, nil
}

func (s *Store) Close() error {
	for _, db := range s.dbs {
		if err := db.Close(); err != nil {
			return err
		}
	}
	return nil
}

func shardIndex(id string, count int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return int(h.Sum32() % uint32(count))
}

func (s *Store) shard(id string) *sql.DB {
	return s.dbs[shardIndex(id, len(s.dbs))]
}

func (s *Store) Create(ctx context.Context, v *volunteerv1.Volunteer) error {
	_, err := s.shard(v.Id).ExecContext(ctx, `
		INSERT INTO volunteers (id, full_name, email, city_id, skills, active, total_hours, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		v.Id, v.FullName, v.Email, v.CityId, pq.Array(v.Skills), v.Active, v.TotalHours, v.CreatedAt.AsTime(),
	)
	return err
}

func (s *Store) Get(ctx context.Context, id string) (*volunteerv1.Volunteer, error) {
	row := s.shard(id).QueryRowContext(ctx, `
		SELECT id, full_name, email, city_id, skills, active, total_hours, created_at
		FROM volunteers WHERE id = $1`, id)

	v := &volunteerv1.Volunteer{}
	var skills pq.StringArray
	var createdAt time.Time
	if err := row.Scan(&v.Id, &v.FullName, &v.Email, &v.CityId, &skills, &v.Active, &v.TotalHours, &createdAt); err != nil {
		return nil, err
	}
	v.Skills = []string(skills)
	v.CreatedAt = timestamppb.New(createdAt)
	return v, nil
}

func (s *Store) Leaderboard(ctx context.Context, cityID string, limit int) ([]*volunteerv1.LeaderboardEntry, error) {
	var entries []*volunteerv1.LeaderboardEntry
	for _, db := range s.dbs {
		rows, err := db.QueryContext(ctx, `
			SELECT id, full_name, total_hours
			FROM volunteers
			WHERE city_id = $1
			ORDER BY total_hours DESC, id
			LIMIT $2`, cityID, limit)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			entry := &volunteerv1.LeaderboardEntry{}
			if err := rows.Scan(&entry.VolunteerId, &entry.FullName, &entry.TotalHours); err != nil {
				_ = rows.Close()
				return nil, err
			}
			entries = append(entries, entry)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].TotalHours != entries[j].TotalHours {
			return entries[i].TotalHours > entries[j].TotalHours
		}
		return entries[i].VolunteerId < entries[j].VolunteerId
	})
	if len(entries) > limit {
		entries = entries[:limit]
	}
	for i, entry := range entries {
		entry.Rank = int32(i + 1)
	}
	return entries, nil
}
