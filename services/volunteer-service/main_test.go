package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

const testDSNs = "postgres://volunteer:volunteer@volunteer-db-0:5432/volunteer?sslmode=disable,postgres://volunteer:volunteer@volunteer-db-1:5432/volunteer?sslmode=disable"

func testApp(t *testing.T) *App {
	t.Helper()
	dsns := parseDSNs(env("TEST_DB_SHARDS", testDSNs))

	app, err := NewApp(dsns, env("TEST_REDIS_ADDR", "redis:6379"))
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	if err := app.redis.Ping(context.Background()).Err(); err != nil {
		app.Close()
		t.Fatalf("redis ping: %v", err)
	}
	t.Cleanup(app.Close)
	return app
}

func TestHelpers(t *testing.T) {
	if got := splitSkills(""); got != nil {
		t.Fatalf("expected nil, got %#v", got)
	}
	if got := splitSkills("lifting,first aid"); len(got) != 2 || got[1] != "first aid" {
		t.Fatalf("unexpected skills: %#v", got)
	}
	missing := missingSkills([]string{"lifting"}, []string{"driver", "lifting", "first aid"})
	if len(missing) != 2 || missing[0] != "driver" || missing[1] != "first aid" {
		t.Fatalf("unexpected missing skills: %#v", missing)
	}
	dsns := parseDSNs(" postgres://one , , postgres://two ")
	if len(dsns) != 2 || dsns[0] != "postgres://one" || dsns[1] != "postgres://two" {
		t.Fatalf("unexpected dsns: %#v", dsns)
	}
	first := shardIndex("volunteer-1", 3)
	second := shardIndex("volunteer-1", 3)
	if shardIndex("volunteer-1", 1) != 0 || first != second || first < 0 || first >= 3 {
		t.Fatal("unexpected shard index")
	}
}

func TestCreateGetAndValidate(t *testing.T) {
	app := testApp(t)
	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	cityID := "test-city-" + suffix

	if _, err := app.CreateVolunteer(ctx, &volunteerv1.CreateVolunteerRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}

	created, err := app.CreateVolunteer(ctx, &volunteerv1.CreateVolunteerRequest{
		FullName: " Ivan Petrov ",
		Email:    "ivan@example.com",
		CityId:   cityID,
		Skills:   []string{"lifting", "first aid"},
	})
	if err != nil {
		t.Fatalf("CreateVolunteer: %v", err)
	}
	id := created.Volunteer.Id
	t.Cleanup(func() {
		_, _ = app.db(id).Exec("DELETE FROM volunteers WHERE id = $1", id)
		_ = app.redis.Del(ctx, profileKey(id), boardKey(cityID)).Err()
	})
	if id == "" || created.Volunteer.FullName != "Ivan Petrov" || !created.Volunteer.Active {
		t.Fatalf("unexpected volunteer: %+v", created.Volunteer)
	}

	_ = app.redis.Del(ctx, profileKey(id)).Err()
	got, err := app.GetVolunteer(ctx, &volunteerv1.GetVolunteerRequest{VolunteerId: id})
	if err != nil {
		t.Fatalf("GetVolunteer: %v", err)
	}
	if len(got.Volunteer.Skills) != 2 || got.Volunteer.CityId != cityID {
		t.Fatalf("unexpected volunteer: %+v", got.Volunteer)
	}

	ok, err := app.ValidateVolunteerForShift(ctx, &volunteerv1.ValidateVolunteerForShiftRequest{
		VolunteerId:    id,
		CityId:         cityID,
		RequiredSkills: []string{"first aid"},
	})
	if err != nil || !ok.Eligible {
		t.Fatalf("expected eligible, got %+v err=%v", ok, err)
	}

	bad, err := app.ValidateVolunteerForShift(ctx, &volunteerv1.ValidateVolunteerForShiftRequest{
		VolunteerId:    id,
		CityId:         "other-city",
		RequiredSkills: []string{"driver"},
	})
	if err != nil || bad.Eligible || bad.Reason != "volunteer belongs to another city" {
		t.Fatalf("unexpected validation result: %+v err=%v", bad, err)
	}

	_, err = app.GetVolunteer(ctx, &volunteerv1.GetVolunteerRequest{VolunteerId: "missing-" + suffix})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", err)
	}
}

func TestLeaderboard(t *testing.T) {
	app := testApp(t)
	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	cityID := "test-city-" + suffix

	first, err := app.CreateVolunteer(ctx, &volunteerv1.CreateVolunteerRequest{FullName: "Ivan", Email: "ivan@example.com", CityId: cityID})
	if err != nil {
		t.Fatalf("create first: %v", err)
	}
	second, err := app.CreateVolunteer(ctx, &volunteerv1.CreateVolunteerRequest{FullName: "Petr", Email: "petr@example.com", CityId: cityID})
	if err != nil {
		t.Fatalf("create second: %v", err)
	}
	t.Cleanup(func() {
		_, _ = app.db(first.Volunteer.Id).Exec("DELETE FROM volunteers WHERE id = $1", first.Volunteer.Id)
		_, _ = app.db(second.Volunteer.Id).Exec("DELETE FROM volunteers WHERE id = $1", second.Volunteer.Id)
		_ = app.redis.Del(ctx, profileKey(first.Volunteer.Id), profileKey(second.Volunteer.Id), boardKey(cityID)).Err()
	})

	_, _ = app.db(second.Volunteer.Id).Exec("UPDATE volunteers SET total_hours = 5 WHERE id = $1", second.Volunteer.Id)
	_ = app.redis.Del(ctx, boardKey(cityID)).Err()

	board, err := app.GetLeaderboard(ctx, &volunteerv1.GetLeaderboardRequest{CityId: cityID, Limit: 10})
	if err != nil {
		t.Fatalf("GetLeaderboard: %v", err)
	}
	if len(board.Entries) != 2 || board.Entries[0].FullName != "Petr" || board.Entries[0].TotalHours != 5 || board.Entries[0].Rank != 1 {
		t.Fatalf("unexpected leaderboard: %+v", board.Entries)
	}

	if _, err := app.GetLeaderboard(ctx, &volunteerv1.GetLeaderboardRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
}
