package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/event/v1"
	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

const (
	schema = `
CREATE TABLE IF NOT EXISTS events (
	id TEXT PRIMARY KEY,
	title TEXT NOT NULL,
	description TEXT NOT NULL DEFAULT '',
	city_id TEXT NOT NULL,
	created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS shifts (
	id TEXT PRIMARY KEY,
	event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
	title TEXT NOT NULL DEFAULT '',
	location TEXT NOT NULL DEFAULT '',
	start_time TIMESTAMPTZ NOT NULL,
	end_time TIMESTAMPTZ NOT NULL,
	capacity INTEGER NOT NULL,
	required_skills TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS applications (
	id TEXT PRIMARY KEY,
	shift_id TEXT NOT NULL REFERENCES shifts(id) ON DELETE CASCADE,
	volunteer_id TEXT NOT NULL,
	status TEXT NOT NULL,
	created_at TIMESTAMPTZ NOT NULL,
	UNIQUE (shift_id, volunteer_id)
);`

	applicationTopic = "volunteer.application.events"
	attendanceTopic  = "volunteer.attendance.events"

	statusPending  = "pending"
	statusAttended = "attended"
	statusNoShow   = "no_show"
	statusCanceled = "canceled"
)

type App struct {
	eventv1.UnimplementedEventServiceServer
	db        *sql.DB
	redis     *redis.Client
	volunteer volunteerv1.VolunteerServiceClient
	conn      *grpc.ClientConn
	kafka     *kafka.Writer
}

type kafkaEvent struct {
	Type          string    `json:"type"`
	ApplicationID string    `json:"application_id"`
	ShiftID       string    `json:"shift_id"`
	VolunteerID   string    `json:"volunteer_id"`
	Attended      bool      `json:"attended,omitempty"`
	Hours         int32     `json:"hours,omitempty"`
	OccurredAt    time.Time `json:"occurred_at"`
}

func NewApp(dbDSN, redisAddr, volunteerAddr, kafkaAddr string) (*App, error) {
	db, err := sql.Open("postgres", dbDSN)
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, err
	}

	conn, err := grpc.NewClient(volunteerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	app := &App{
		db:        db,
		redis:     redis.NewClient(&redis.Options{Addr: redisAddr}),
		volunteer: volunteerv1.NewVolunteerServiceClient(conn),
		conn:      conn,
		kafka:     &kafka.Writer{Addr: kafka.TCP(kafkaAddr), Balancer: &kafka.LeastBytes{}, RequiredAcks: kafka.RequireOne},
	}
	return app, nil
}

func (a *App) Close() {
	_ = a.db.Close()
	_ = a.redis.Close()
	_ = a.conn.Close()
	_ = a.kafka.Close()
}

func (a *App) CreateEvent(ctx context.Context, req *eventv1.CreateEventRequest) (*eventv1.CreateEventResponse, error) {
	title := strings.TrimSpace(req.Title)
	city := strings.TrimSpace(req.CityId)
	if title == "" || city == "" {
		return nil, status.Error(codes.InvalidArgument, "title and city_id are required")
	}

	event := &eventv1.Event{
		Id:          uuid.NewString(),
		Title:       title,
		Description: req.Description,
		CityId:      city,
		CreatedAt:   timestamppb.Now(),
	}
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO events (id, title, description, city_id, created_at)
		VALUES ($1, $2, $3, $4, $5)`,
		event.Id, event.Title, event.Description, event.CityId, event.CreatedAt.AsTime(),
	)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create event: %v", err)
	}
	a.cacheEvent(ctx, event)
	return &eventv1.CreateEventResponse{Event: event}, nil
}

func (a *App) GetEvent(ctx context.Context, req *eventv1.GetEventRequest) (*eventv1.GetEventResponse, error) {
	if req.EventId == "" {
		return nil, status.Error(codes.InvalidArgument, "event_id is required")
	}

	data, err := a.redis.Get(ctx, eventKey(req.EventId)).Bytes()
	if err == nil {
		event := &eventv1.Event{}
		if err := protojson.Unmarshal(data, event); err == nil {
			return &eventv1.GetEventResponse{Event: event}, nil
		}
	} else if !errors.Is(err, redis.Nil) {
		log.Printf("redis get event: %v", err)
	}

	row := a.db.QueryRowContext(ctx, `
		SELECT id, title, description, city_id, created_at
		FROM events WHERE id = $1`, req.EventId)
	event := &eventv1.Event{}
	var createdAt time.Time
	err = row.Scan(&event.Id, &event.Title, &event.Description, &event.CityId, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "event not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get event: %v", err)
	}
	event.CreatedAt = timestamppb.New(createdAt)
	a.cacheEvent(ctx, event)
	return &eventv1.GetEventResponse{Event: event}, nil
}

func (a *App) ListEvents(ctx context.Context, req *eventv1.ListEventsRequest) (*eventv1.ListEventsResponse, error) {
	query := `SELECT id, title, description, city_id, created_at FROM events`
	var args []any
	if city := strings.TrimSpace(req.CityId); city != "" {
		query += ` WHERE city_id = $1`
		args = append(args, city)
	}
	query += ` ORDER BY created_at DESC`

	rows, err := a.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list events: %v", err)
	}
	defer func() { _ = rows.Close() }()

	var events []*eventv1.Event
	for rows.Next() {
		event := &eventv1.Event{}
		var createdAt time.Time
		if err := rows.Scan(&event.Id, &event.Title, &event.Description, &event.CityId, &createdAt); err != nil {
			return nil, status.Errorf(codes.Internal, "scan event: %v", err)
		}
		event.CreatedAt = timestamppb.New(createdAt)
		events = append(events, event)
	}
	return &eventv1.ListEventsResponse{Events: events}, rows.Err()
}

func (a *App) CreateShift(ctx context.Context, req *eventv1.CreateShiftRequest) (*eventv1.CreateShiftResponse, error) {
	if req.EventId == "" || req.StartTime == nil || req.EndTime == nil || req.Capacity <= 0 {
		return nil, status.Error(codes.InvalidArgument, "event_id, start_time, end_time and positive capacity are required")
	}
	start := req.StartTime.AsTime()
	end := req.EndTime.AsTime()
	if !end.After(start) {
		return nil, status.Error(codes.InvalidArgument, "end_time must be after start_time")
	}

	shift := &eventv1.Shift{
		Id:             uuid.NewString(),
		EventId:        req.EventId,
		Title:          req.Title,
		Location:       req.Location,
		StartTime:      timestamppb.New(start),
		EndTime:        timestamppb.New(end),
		Capacity:       req.Capacity,
		RequiredSkills: req.RequiredSkills,
	}
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO shifts (id, event_id, title, location, start_time, end_time, capacity, required_skills)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		shift.Id, shift.EventId, shift.Title, shift.Location, start, end, shift.Capacity,
		strings.Join(shift.RequiredSkills, ","),
	)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create shift: %v", err)
	}
	return &eventv1.CreateShiftResponse{Shift: shift}, nil
}

func (a *App) ListShifts(ctx context.Context, req *eventv1.ListShiftsRequest) (*eventv1.ListShiftsResponse, error) {
	if req.EventId == "" {
		return nil, status.Error(codes.InvalidArgument, "event_id is required")
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT id, event_id, title, location, start_time, end_time, capacity, required_skills
		FROM shifts WHERE event_id = $1 ORDER BY start_time`, req.EventId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list shifts: %v", err)
	}
	defer func() { _ = rows.Close() }()

	var shifts []*eventv1.Shift
	for rows.Next() {
		shift, err := scanShift(rows)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "scan shift: %v", err)
		}
		shifts = append(shifts, shift)
	}
	return &eventv1.ListShiftsResponse{Shifts: shifts}, rows.Err()
}

func (a *App) ApplyToShift(ctx context.Context, req *eventv1.ApplyToShiftRequest) (*eventv1.ApplyToShiftResponse, error) {
	if req.ShiftId == "" || req.VolunteerId == "" {
		return nil, status.Error(codes.InvalidArgument, "shift_id and volunteer_id are required")
	}

	shift, err := a.getShift(ctx, req.ShiftId)
	if err != nil {
		return nil, err
	}
	cityID, err := a.getEventCity(ctx, shift.EventId)
	if err != nil {
		return nil, err
	}

	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	check, err := a.volunteer.ValidateVolunteerForShift(callCtx, &volunteerv1.ValidateVolunteerForShiftRequest{
		VolunteerId:    req.VolunteerId,
		CityId:         cityID,
		RequiredSkills: shift.RequiredSkills,
	})
	if err != nil {
		return nil, err
	}
	if !check.Eligible {
		return nil, status.Error(codes.FailedPrecondition, check.Reason)
	}

	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "begin tx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var capacity int
	if err := tx.QueryRowContext(ctx, `SELECT capacity FROM shifts WHERE id = $1 FOR UPDATE`, shift.Id).Scan(&capacity); err != nil {
		return nil, status.Errorf(codes.Internal, "lock shift: %v", err)
	}

	var existing int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM applications WHERE shift_id = $1 AND volunteer_id = $2`, shift.Id, req.VolunteerId).Scan(&existing); err != nil {
		return nil, status.Errorf(codes.Internal, "check application: %v", err)
	}
	if existing > 0 {
		return nil, status.Error(codes.AlreadyExists, "application already exists")
	}

	var taken int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM applications WHERE shift_id = $1 AND status <> $2`, shift.Id, statusCanceled).Scan(&taken); err != nil {
		return nil, status.Errorf(codes.Internal, "count applications: %v", err)
	}
	if taken >= capacity {
		return nil, status.Error(codes.FailedPrecondition, "shift is full")
	}

	application := &eventv1.Application{
		Id:          uuid.NewString(),
		ShiftId:     shift.Id,
		VolunteerId: req.VolunteerId,
		Status:      eventv1.ApplicationStatus_APPLICATION_STATUS_PENDING,
		CreatedAt:   timestamppb.Now(),
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO applications (id, shift_id, volunteer_id, status, created_at)
		VALUES ($1, $2, $3, $4, $5)`,
		application.Id, application.ShiftId, application.VolunteerId, statusPending, application.CreatedAt.AsTime(),
	)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create application: %v", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, status.Errorf(codes.Internal, "commit application: %v", err)
	}

	a.publish(ctx, applicationTopic, application.Id, kafkaEvent{
		Type:          "application.created",
		ApplicationID: application.Id,
		ShiftID:       application.ShiftId,
		VolunteerID:   application.VolunteerId,
		OccurredAt:    time.Now().UTC(),
	})
	return &eventv1.ApplyToShiftResponse{Application: application}, nil
}

func (a *App) CancelApplication(ctx context.Context, req *eventv1.CancelApplicationRequest) (*eventv1.CancelApplicationResponse, error) {
	if req.ApplicationId == "" {
		return nil, status.Error(codes.InvalidArgument, "application_id is required")
	}
	application, err := a.getApplication(ctx, req.ApplicationId)
	if err != nil {
		return nil, err
	}
	if application.Status != eventv1.ApplicationStatus_APPLICATION_STATUS_PENDING {
		return nil, status.Error(codes.FailedPrecondition, "only pending application can be canceled")
	}

	_, err = a.db.ExecContext(ctx, `UPDATE applications SET status = $1 WHERE id = $2`, statusCanceled, application.Id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "cancel application: %v", err)
	}
	application.Status = eventv1.ApplicationStatus_APPLICATION_STATUS_CANCELED

	a.publish(ctx, applicationTopic, application.Id, kafkaEvent{
		Type:          "application.canceled",
		ApplicationID: application.Id,
		ShiftID:       application.ShiftId,
		VolunteerID:   application.VolunteerId,
		OccurredAt:    time.Now().UTC(),
	})
	return &eventv1.CancelApplicationResponse{Application: application}, nil
}

func (a *App) ConfirmAttendance(ctx context.Context, req *eventv1.ConfirmAttendanceRequest) (*eventv1.ConfirmAttendanceResponse, error) {
	if req.ApplicationId == "" {
		return nil, status.Error(codes.InvalidArgument, "application_id is required")
	}

	row := a.db.QueryRowContext(ctx, `
		SELECT a.id, a.shift_id, a.volunteer_id, a.status, a.created_at, s.start_time, s.end_time
		FROM applications a
		JOIN shifts s ON s.id = a.shift_id
		WHERE a.id = $1`, req.ApplicationId)
	application := &eventv1.Application{}
	var appStatus string
	var createdAt, startTime, endTime time.Time
	err := row.Scan(&application.Id, &application.ShiftId, &application.VolunteerId, &appStatus, &createdAt, &startTime, &endTime)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "application not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get application: %v", err)
	}
	application.CreatedAt = timestamppb.New(createdAt)
	application.Status = statusFromString(appStatus)
	if application.Status != eventv1.ApplicationStatus_APPLICATION_STATUS_PENDING {
		return nil, status.Error(codes.FailedPrecondition, "application is already processed")
	}

	newStatus := statusNoShow
	protoStatus := eventv1.ApplicationStatus_APPLICATION_STATUS_NO_SHOW
	if req.Attended {
		newStatus = statusAttended
		protoStatus = eventv1.ApplicationStatus_APPLICATION_STATUS_ATTENDED
	}
	_, err = a.db.ExecContext(ctx, `UPDATE applications SET status = $1 WHERE id = $2`, newStatus, application.Id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "update attendance: %v", err)
	}
	application.Status = protoStatus

	hours := int32(endTime.Sub(startTime).Hours())
	if hours < 0 {
		hours = 0
	}
	a.publish(ctx, attendanceTopic, application.Id, kafkaEvent{
		Type:          "attendance.confirmed",
		ApplicationID: application.Id,
		ShiftID:       application.ShiftId,
		VolunteerID:   application.VolunteerId,
		Attended:      req.Attended,
		Hours:         hours,
		OccurredAt:    time.Now().UTC(),
	})
	return &eventv1.ConfirmAttendanceResponse{Application: application}, nil
}

func (a *App) ListApplications(ctx context.Context, req *eventv1.ListApplicationsRequest) (*eventv1.ListApplicationsResponse, error) {
	query := `SELECT id, shift_id, volunteer_id, status, created_at FROM applications`
	var conditions []string
	var args []any
	if req.ShiftId != "" {
		args = append(args, req.ShiftId)
		conditions = append(conditions, "shift_id = $"+strconv.Itoa(len(args)))
	}
	if req.VolunteerId != "" {
		args = append(args, req.VolunteerId)
		conditions = append(conditions, "volunteer_id = $"+strconv.Itoa(len(args)))
	}
	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}
	query += " ORDER BY created_at DESC"

	rows, err := a.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list applications: %v", err)
	}
	defer func() { _ = rows.Close() }()

	var applications []*eventv1.Application
	for rows.Next() {
		application := &eventv1.Application{}
		var appStatus string
		var createdAt time.Time
		if err := rows.Scan(&application.Id, &application.ShiftId, &application.VolunteerId, &appStatus, &createdAt); err != nil {
			return nil, status.Errorf(codes.Internal, "scan application: %v", err)
		}
		application.Status = statusFromString(appStatus)
		application.CreatedAt = timestamppb.New(createdAt)
		applications = append(applications, application)
	}
	return &eventv1.ListApplicationsResponse{Applications: applications}, rows.Err()
}

func (a *App) getShift(ctx context.Context, id string) (*eventv1.Shift, error) {
	row := a.db.QueryRowContext(ctx, `
		SELECT id, event_id, title, location, start_time, end_time, capacity, required_skills
		FROM shifts WHERE id = $1`, id)
	shift, err := scanShift(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "shift not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get shift: %v", err)
	}
	return shift, nil
}

func (a *App) getEventCity(ctx context.Context, eventID string) (string, error) {
	var cityID string
	err := a.db.QueryRowContext(ctx, `SELECT city_id FROM events WHERE id = $1`, eventID).Scan(&cityID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", status.Error(codes.NotFound, "event not found")
	}
	if err != nil {
		return "", status.Errorf(codes.Internal, "get event city: %v", err)
	}
	return cityID, nil
}

func (a *App) getApplication(ctx context.Context, id string) (*eventv1.Application, error) {
	row := a.db.QueryRowContext(ctx, `
		SELECT id, shift_id, volunteer_id, status, created_at
		FROM applications WHERE id = $1`, id)
	application := &eventv1.Application{}
	var appStatus string
	var createdAt time.Time
	err := row.Scan(&application.Id, &application.ShiftId, &application.VolunteerId, &appStatus, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "application not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get application: %v", err)
	}
	application.Status = statusFromString(appStatus)
	application.CreatedAt = timestamppb.New(createdAt)
	return application, nil
}

func (a *App) cacheEvent(ctx context.Context, event *eventv1.Event) {
	data, err := protojson.Marshal(event)
	if err != nil {
		log.Printf("marshal event: %v", err)
		return
	}
	if err := a.redis.Set(ctx, eventKey(event.Id), data, 5*time.Minute).Err(); err != nil {
		log.Printf("redis set event: %v", err)
	}
}

func (a *App) publish(ctx context.Context, topic, key string, event kafkaEvent) {
	data, err := json.Marshal(event)
	if err != nil {
		log.Printf("marshal kafka event: %v", err)
		return
	}
	err = a.kafka.WriteMessages(ctx, kafka.Message{Topic: topic, Key: []byte(key), Value: data})
	if err != nil {
		log.Printf("kafka publish %s: %v", topic, err)
	}
}

func scanShift(row interface{ Scan(dest ...any) error }) (*eventv1.Shift, error) {
	shift := &eventv1.Shift{}
	var start, end time.Time
	var skills string
	err := row.Scan(&shift.Id, &shift.EventId, &shift.Title, &shift.Location, &start, &end, &shift.Capacity, &skills)
	if err != nil {
		return nil, err
	}
	shift.StartTime = timestamppb.New(start)
	shift.EndTime = timestamppb.New(end)
	shift.RequiredSkills = splitList(skills)
	return shift, nil
}

func statusFromString(value string) eventv1.ApplicationStatus {
	switch value {
	case statusPending:
		return eventv1.ApplicationStatus_APPLICATION_STATUS_PENDING
	case statusAttended:
		return eventv1.ApplicationStatus_APPLICATION_STATUS_ATTENDED
	case statusNoShow:
		return eventv1.ApplicationStatus_APPLICATION_STATUS_NO_SHOW
	case statusCanceled:
		return eventv1.ApplicationStatus_APPLICATION_STATUS_CANCELED
	default:
		return eventv1.ApplicationStatus_APPLICATION_STATUS_UNSPECIFIED
	}
}

func splitList(value string) []string {
	if value == "" {
		return nil
	}
	return strings.Split(value, ",")
}

func eventKey(id string) string {
	return "event:card:" + id
}

func env(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func main() {
	app, err := NewApp(
		env("EVENT_DB_DSN", "postgres://event:event@event-db:5432/event?sslmode=disable"),
		env("REDIS_ADDR", "redis:6379"),
		env("VOLUNTEER_GRPC_ADDR", "volunteer-service:50051"),
		env("KAFKA_ADDR", "kafka:9092"),
	)
	if err != nil {
		log.Fatalf("connect services: %v", err)
	}
	defer app.Close()

	if err := app.redis.Ping(context.Background()).Err(); err != nil {
		log.Printf("redis ping: %v", err)
	}

	grpcPort := env("GRPC_PORT", "50052")
	listener, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("listen grpc: %v", err)
	}

	grpcServer := grpc.NewServer()
	eventv1.RegisterEventServiceServer(grpcServer, app)
	reflection.Register(grpcServer)
	go func() {
		log.Printf("grpc listening on :%s", grpcPort)
		if err := grpcServer.Serve(listener); err != nil {
			log.Fatalf("serve grpc: %v", err)
		}
	}()

	mux := runtime.NewServeMux()
	if err := eventv1.RegisterEventServiceHandlerServer(context.Background(), mux, app); err != nil {
		log.Fatalf("register gateway: %v", err)
	}

	root := http.NewServeMux()
	root.Handle("/", mux)
	root.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	httpPort := env("HTTP_PORT", "8082")
	log.Printf("http listening on :%s", httpPort)
	if err := http.ListenAndServe(":"+httpPort, root); err != nil {
		log.Fatalf("serve http: %v", err)
	}
}
