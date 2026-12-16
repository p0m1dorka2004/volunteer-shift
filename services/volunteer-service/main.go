package main

import (
	"context"
	"database/sql"
	"errors"
	"hash/fnv"
	"log"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

const schema = `
CREATE TABLE IF NOT EXISTS volunteers (
	id TEXT PRIMARY KEY,
	full_name TEXT NOT NULL,
	email TEXT NOT NULL,
	city_id TEXT NOT NULL,
	skills TEXT NOT NULL DEFAULT '',
	active BOOLEAN NOT NULL DEFAULT TRUE,
	total_hours INTEGER NOT NULL DEFAULT 0,
	created_at TIMESTAMPTZ NOT NULL
);`

type App struct {
	volunteerv1.UnimplementedVolunteerServiceServer
	dbs   []*sql.DB
	redis *redis.Client
}

func NewApp(dsns []string, redisAddr string) (*App, error) {
	if len(dsns) == 0 {
		return nil, errors.New("DB_SHARDS is required")
	}

	app := &App{redis: redis.NewClient(&redis.Options{Addr: redisAddr})}
	for _, dsn := range dsns {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			app.Close()
			return nil, err
		}
		if err := db.Ping(); err != nil {
			_ = db.Close()
			app.Close()
			return nil, err
		}
		if _, err := db.Exec(schema); err != nil {
			_ = db.Close()
			app.Close()
			return nil, err
		}
		app.dbs = append(app.dbs, db)
	}
	return app, nil
}

func (a *App) Close() {
	for _, db := range a.dbs {
		_ = db.Close()
	}
	_ = a.redis.Close()
}

func shardIndex(id string, count int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return int(h.Sum32() % uint32(count))
}

func (a *App) db(id string) *sql.DB {
	return a.dbs[shardIndex(id, len(a.dbs))]
}

func (a *App) CreateVolunteer(ctx context.Context, req *volunteerv1.CreateVolunteerRequest) (*volunteerv1.CreateVolunteerResponse, error) {
	name := strings.TrimSpace(req.FullName)
	email := strings.TrimSpace(req.Email)
	city := strings.TrimSpace(req.CityId)
	if name == "" || email == "" || city == "" {
		return nil, status.Error(codes.InvalidArgument, "full_name, email and city_id are required")
	}

	volunteer := &volunteerv1.Volunteer{
		Id:         uuid.NewString(),
		FullName:   name,
		Email:      email,
		CityId:     city,
		Skills:     req.Skills,
		Active:     true,
		TotalHours: 0,
		CreatedAt:  timestamppb.Now(),
	}

	_, err := a.db(volunteer.Id).ExecContext(ctx, `
		INSERT INTO volunteers (id, full_name, email, city_id, skills, active, total_hours, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		volunteer.Id, volunteer.FullName, volunteer.Email, volunteer.CityId,
		strings.Join(volunteer.Skills, ","), volunteer.Active, volunteer.TotalHours, volunteer.CreatedAt.AsTime(),
	)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create volunteer: %v", err)
	}

	a.cacheSetVolunteer(ctx, volunteer)
	if err := a.redis.ZAdd(ctx, boardKey(volunteer.CityId), redis.Z{Score: 0, Member: volunteer.Id}).Err(); err != nil {
		log.Printf("redis leaderboard: %v", err)
	}
	return &volunteerv1.CreateVolunteerResponse{Volunteer: volunteer}, nil
}

func (a *App) GetVolunteer(ctx context.Context, req *volunteerv1.GetVolunteerRequest) (*volunteerv1.GetVolunteerResponse, error) {
	volunteer, err := a.findVolunteer(ctx, req.VolunteerId)
	if err != nil {
		return nil, err
	}
	return &volunteerv1.GetVolunteerResponse{Volunteer: volunteer}, nil
}

func (a *App) ValidateVolunteerForShift(ctx context.Context, req *volunteerv1.ValidateVolunteerForShiftRequest) (*volunteerv1.ValidateVolunteerForShiftResponse, error) {
	if req.VolunteerId == "" || req.CityId == "" {
		return nil, status.Error(codes.InvalidArgument, "volunteer_id and city_id are required")
	}

	volunteer, err := a.findVolunteer(ctx, req.VolunteerId)
	if err != nil {
		return nil, err
	}
	if !volunteer.Active {
		return &volunteerv1.ValidateVolunteerForShiftResponse{Reason: "volunteer is inactive"}, nil
	}
	if volunteer.CityId != req.CityId {
		return &volunteerv1.ValidateVolunteerForShiftResponse{Reason: "volunteer belongs to another city"}, nil
	}
	missing := missingSkills(volunteer.Skills, req.RequiredSkills)
	if len(missing) > 0 {
		return &volunteerv1.ValidateVolunteerForShiftResponse{Reason: "missing skills: " + strings.Join(missing, ", ")}, nil
	}
	return &volunteerv1.ValidateVolunteerForShiftResponse{Eligible: true}, nil
}

func (a *App) GetLeaderboard(ctx context.Context, req *volunteerv1.GetLeaderboardRequest) (*volunteerv1.GetLeaderboardResponse, error) {
	if req.CityId == "" {
		return nil, status.Error(codes.InvalidArgument, "city_id is required")
	}
	limit := int(req.Limit)
	if limit <= 0 {
		limit = 10
	}

	entries := a.leaderboardFromCache(ctx, req.CityId, limit)
	if len(entries) == 0 {
		var err error
		entries, err = a.leaderboardFromDB(ctx, req.CityId, limit)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "get leaderboard: %v", err)
		}
		a.cacheSetLeaderboard(ctx, req.CityId, entries)
	}
	return &volunteerv1.GetLeaderboardResponse{Entries: entries}, nil
}

func (a *App) findVolunteer(ctx context.Context, id string) (*volunteerv1.Volunteer, error) {
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volunteer_id is required")
	}

	data, err := a.redis.Get(ctx, profileKey(id)).Bytes()
	if err == nil {
		volunteer := &volunteerv1.Volunteer{}
		if err := protojson.Unmarshal(data, volunteer); err == nil {
			return volunteer, nil
		}
	} else if !errors.Is(err, redis.Nil) {
		log.Printf("redis get volunteer: %v", err)
	}

	volunteer, err := a.loadVolunteer(ctx, id)
	if err != nil {
		return nil, err
	}
	a.cacheSetVolunteer(ctx, volunteer)
	return volunteer, nil
}

func (a *App) loadVolunteer(ctx context.Context, id string) (*volunteerv1.Volunteer, error) {
	row := a.db(id).QueryRowContext(ctx, `
		SELECT id, full_name, email, city_id, skills, active, total_hours, created_at
		FROM volunteers WHERE id = $1`, id)

	volunteer := &volunteerv1.Volunteer{}
	var skills string
	var createdAt time.Time
	err := row.Scan(&volunteer.Id, &volunteer.FullName, &volunteer.Email, &volunteer.CityId, &skills, &volunteer.Active, &volunteer.TotalHours, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "volunteer not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get volunteer: %v", err)
	}

	volunteer.Skills = splitSkills(skills)
	volunteer.CreatedAt = timestamppb.New(createdAt)
	return volunteer, nil
}

func (a *App) cacheSetVolunteer(ctx context.Context, volunteer *volunteerv1.Volunteer) {
	data, err := protojson.Marshal(volunteer)
	if err != nil {
		log.Printf("marshal volunteer: %v", err)
		return
	}
	if err := a.redis.Set(ctx, profileKey(volunteer.Id), data, 5*time.Minute).Err(); err != nil {
		log.Printf("redis set volunteer: %v", err)
	}
}

func (a *App) leaderboardFromCache(ctx context.Context, cityID string, limit int) []*volunteerv1.LeaderboardEntry {
	rows, err := a.redis.ZRevRangeWithScores(ctx, boardKey(cityID), 0, int64(limit-1)).Result()
	if err != nil {
		log.Printf("redis leaderboard: %v", err)
		return nil
	}

	var entries []*volunteerv1.LeaderboardEntry
	for _, row := range rows {
		id, ok := row.Member.(string)
		if !ok {
			continue
		}
		volunteer, err := a.findVolunteer(ctx, id)
		if err != nil {
			continue
		}
		entries = append(entries, &volunteerv1.LeaderboardEntry{
			VolunteerId: id,
			FullName:    volunteer.FullName,
			TotalHours:  int32(row.Score),
			Rank:        int32(len(entries) + 1),
		})
	}
	return entries
}

func (a *App) leaderboardFromDB(ctx context.Context, cityID string, limit int) ([]*volunteerv1.LeaderboardEntry, error) {
	var entries []*volunteerv1.LeaderboardEntry
	for _, db := range a.dbs {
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

func (a *App) cacheSetLeaderboard(ctx context.Context, cityID string, entries []*volunteerv1.LeaderboardEntry) {
	if len(entries) == 0 {
		return
	}
	items := make([]redis.Z, 0, len(entries))
	for _, entry := range entries {
		items = append(items, redis.Z{Score: float64(entry.TotalHours), Member: entry.VolunteerId})
	}
	_ = a.redis.Del(ctx, boardKey(cityID)).Err()
	if err := a.redis.ZAdd(ctx, boardKey(cityID), items...).Err(); err != nil {
		log.Printf("redis set leaderboard: %v", err)
	}
}

func profileKey(id string) string {
	return "volunteer:profile:" + id
}

func boardKey(cityID string) string {
	return "leaderboard:" + cityID
}

func splitSkills(value string) []string {
	if value == "" {
		return nil
	}
	return strings.Split(value, ",")
}

func missingSkills(have, required []string) []string {
	available := make(map[string]bool, len(have))
	for _, skill := range have {
		available[skill] = true
	}
	var missing []string
	for _, skill := range required {
		if !available[skill] {
			missing = append(missing, skill)
		}
	}
	return missing
}

func env(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func parseDSNs(value string) []string {
	var dsns []string
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			dsns = append(dsns, part)
		}
	}
	return dsns
}

func main() {
	app, err := NewApp(parseDSNs(os.Getenv("DB_SHARDS")), env("REDIS_ADDR", "redis:6379"))
	if err != nil {
		log.Fatalf("connect services: %v", err)
	}
	defer app.Close()

	if err := app.redis.Ping(context.Background()).Err(); err != nil {
		log.Printf("redis ping: %v", err)
	}

	grpcPort := env("GRPC_PORT", "50051")
	listener, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("listen grpc: %v", err)
	}

	grpcServer := grpc.NewServer()
	volunteerv1.RegisterVolunteerServiceServer(grpcServer, app)
	reflection.Register(grpcServer)
	go func() {
		log.Printf("grpc listening on :%s", grpcPort)
		if err := grpcServer.Serve(listener); err != nil {
			log.Fatalf("serve grpc: %v", err)
		}
	}()

	mux := runtime.NewServeMux()
	if err := volunteerv1.RegisterVolunteerServiceHandlerServer(context.Background(), mux, app); err != nil {
		log.Fatalf("register gateway: %v", err)
	}

	root := http.NewServeMux()
	root.Handle("/", mux)
	root.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	httpPort := env("HTTP_PORT", "8081")
	log.Printf("http listening on :%s", httpPort)
	if err := http.ListenAndServe(":"+httpPort, root); err != nil {
		log.Fatalf("serve http: %v", err)
	}
}
