package main

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

type fakeRepo struct {
	volunteers map[string]*volunteerv1.Volunteer
	board      []*volunteerv1.LeaderboardEntry
	createErr  error
	getErr     error
	boardErr   error
	getCalls   int
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{volunteers: make(map[string]*volunteerv1.Volunteer)}
}

func (f *fakeRepo) Create(ctx context.Context, v *volunteerv1.Volunteer) error {
	if f.createErr != nil {
		return f.createErr
	}
	f.volunteers[v.Id] = v
	return nil
}

func (f *fakeRepo) Get(ctx context.Context, id string) (*volunteerv1.Volunteer, error) {
	f.getCalls++
	if f.getErr != nil {
		return nil, f.getErr
	}
	volunteer, ok := f.volunteers[id]
	if !ok {
		return nil, sql.ErrNoRows
	}
	return volunteer, nil
}

func (f *fakeRepo) Leaderboard(ctx context.Context, cityID string, limit int) ([]*volunteerv1.LeaderboardEntry, error) {
	if f.boardErr != nil {
		return nil, f.boardErr
	}
	if len(f.board) > limit {
		return f.board[:limit], nil
	}
	return f.board, nil
}

type fakeCache struct {
	volunteers     map[string]*volunteerv1.Volunteer
	board          map[string][]LeaderboardItem
	getErr         error
	setErr         error
	addErr         error
	getBoardErr    error
	setBoardErr    error
	setCalls       int
	addCalls       int
	setBoardCalls  int
	lastVolunteer  string
	lastCity       string
	lastHours      int32
	lastBoardLimit int
}

func newFakeCache() *fakeCache {
	return &fakeCache{
		volunteers: make(map[string]*volunteerv1.Volunteer),
		board:      make(map[string][]LeaderboardItem),
	}
}

func (f *fakeCache) GetVolunteer(ctx context.Context, id string) (*volunteerv1.Volunteer, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.volunteers[id], nil
}

func (f *fakeCache) SetVolunteer(ctx context.Context, v *volunteerv1.Volunteer) error {
	f.setCalls++
	if f.setErr != nil {
		return f.setErr
	}
	f.volunteers[v.Id] = v
	return nil
}

func (f *fakeCache) AddToLeaderboard(ctx context.Context, cityID, volunteerID string, hours int32) error {
	f.addCalls++
	f.lastCity = cityID
	f.lastVolunteer = volunteerID
	f.lastHours = hours
	if f.addErr != nil {
		return f.addErr
	}
	f.board[cityID] = append(f.board[cityID], LeaderboardItem{VolunteerID: volunteerID, Hours: hours})
	return nil
}

func (f *fakeCache) GetLeaderboard(ctx context.Context, cityID string, limit int) ([]LeaderboardItem, error) {
	f.lastBoardLimit = limit
	if f.getBoardErr != nil {
		return nil, f.getBoardErr
	}
	items := f.board[cityID]
	if len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (f *fakeCache) SetLeaderboard(ctx context.Context, cityID string, entries []*volunteerv1.LeaderboardEntry) error {
	f.setBoardCalls++
	if f.setBoardErr != nil {
		return f.setBoardErr
	}
	items := make([]LeaderboardItem, 0, len(entries))
	for _, entry := range entries {
		items = append(items, LeaderboardItem{VolunteerID: entry.VolunteerId, Hours: entry.TotalHours})
	}
	f.board[cityID] = items
	return nil
}

func testVolunteer(id, cityID string, skills ...string) *volunteerv1.Volunteer {
	return &volunteerv1.Volunteer{
		Id:         id,
		FullName:   "Test Volunteer",
		Email:      "volunteer@example.com",
		CityId:     cityID,
		Skills:     skills,
		Active:     true,
		TotalHours: 0,
		CreatedAt:  timestamppb.Now(),
	}
}

func TestCreateVolunteer(t *testing.T) {
	repo := newFakeRepo()
	cache := newFakeCache()
	service := NewService(repo, cache)

	resp, err := service.CreateVolunteer(context.Background(), &volunteerv1.CreateVolunteerRequest{
		FullName: " Ivan ",
		Email:    "ivan@example.com",
		CityId:   "moscow",
		Skills:   []string{"lifting"},
	})
	if err != nil {
		t.Fatalf("CreateVolunteer returned error: %v", err)
	}
	if resp.Volunteer.Id == "" {
		t.Fatal("expected generated id")
	}
	if resp.Volunteer.FullName != "Ivan" {
		t.Fatalf("expected trimmed name, got %q", resp.Volunteer.FullName)
	}
	if !resp.Volunteer.Active || resp.Volunteer.TotalHours != 0 {
		t.Fatalf("unexpected initial state: %+v", resp.Volunteer)
	}
	if _, ok := repo.volunteers[resp.Volunteer.Id]; !ok {
		t.Fatal("volunteer was not saved")
	}
	if cache.setCalls != 1 || cache.addCalls != 1 {
		t.Fatalf("expected cache calls, got set=%d add=%d", cache.setCalls, cache.addCalls)
	}
	if cache.lastCity != "moscow" || cache.lastVolunteer != resp.Volunteer.Id || cache.lastHours != 0 {
		t.Fatalf("unexpected leaderboard cache arguments: %+v", cache)
	}
}

func TestCreateVolunteerValidation(t *testing.T) {
	service := NewService(newFakeRepo(), newFakeCache())
	_, err := service.CreateVolunteer(context.Background(), &volunteerv1.CreateVolunteerRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
}

func TestCreateVolunteerRepositoryError(t *testing.T) {
	repo := newFakeRepo()
	repo.createErr = errors.New("db is down")
	service := NewService(repo, newFakeCache())

	_, err := service.CreateVolunteer(context.Background(), &volunteerv1.CreateVolunteerRequest{
		FullName: "Ivan",
		Email:    "ivan@example.com",
		CityId:   "moscow",
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal, got %v", err)
	}
}

func TestGetVolunteerFromCache(t *testing.T) {
	repo := newFakeRepo()
	cache := newFakeCache()
	volunteer := testVolunteer("v1", "moscow")
	cache.volunteers[volunteer.Id] = volunteer
	service := NewService(repo, cache)

	resp, err := service.GetVolunteer(context.Background(), &volunteerv1.GetVolunteerRequest{VolunteerId: "v1"})
	if err != nil {
		t.Fatalf("GetVolunteer returned error: %v", err)
	}
	if resp.Volunteer.Id != "v1" {
		t.Fatalf("unexpected volunteer id: %s", resp.Volunteer.Id)
	}
	if repo.getCalls != 0 {
		t.Fatalf("repository should not be called, got %d calls", repo.getCalls)
	}
}

func TestGetVolunteerFromRepository(t *testing.T) {
	repo := newFakeRepo()
	cache := newFakeCache()
	volunteer := testVolunteer("v2", "moscow")
	repo.volunteers[volunteer.Id] = volunteer
	service := NewService(repo, cache)

	resp, err := service.GetVolunteer(context.Background(), &volunteerv1.GetVolunteerRequest{VolunteerId: "v2"})
	if err != nil {
		t.Fatalf("GetVolunteer returned error: %v", err)
	}
	if resp.Volunteer.Id != "v2" {
		t.Fatalf("unexpected volunteer id: %s", resp.Volunteer.Id)
	}
	if repo.getCalls != 1 || cache.setCalls != 1 {
		t.Fatalf("expected repository and cache calls, got repo=%d cache=%d", repo.getCalls, cache.setCalls)
	}
}

func TestGetVolunteerNotFound(t *testing.T) {
	service := NewService(newFakeRepo(), newFakeCache())
	_, err := service.GetVolunteer(context.Background(), &volunteerv1.GetVolunteerRequest{VolunteerId: "missing"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", err)
	}
}

func TestGetVolunteerInvalidID(t *testing.T) {
	service := NewService(newFakeRepo(), newFakeCache())
	_, err := service.GetVolunteer(context.Background(), &volunteerv1.GetVolunteerRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
}

func TestGetVolunteerCacheFallback(t *testing.T) {
	repo := newFakeRepo()
	cache := newFakeCache()
	cache.getErr = errors.New("redis is down")
	volunteer := testVolunteer("v3", "moscow")
	repo.volunteers[volunteer.Id] = volunteer
	service := NewService(repo, cache)

	resp, err := service.GetVolunteer(context.Background(), &volunteerv1.GetVolunteerRequest{VolunteerId: "v3"})
	if err != nil {
		t.Fatalf("GetVolunteer returned error: %v", err)
	}
	if resp.Volunteer.Id != "v3" {
		t.Fatalf("unexpected volunteer id: %s", resp.Volunteer.Id)
	}
}

func TestValidateVolunteerForShift(t *testing.T) {
	tests := []struct {
		name       string
		volunteer  *volunteerv1.Volunteer
		req        *volunteerv1.ValidateVolunteerForShiftRequest
		eligible   bool
		reasonPart string
	}{
		{
			name:      "eligible",
			volunteer: testVolunteer("v1", "moscow", "lifting", "first aid"),
			req:       &volunteerv1.ValidateVolunteerForShiftRequest{VolunteerId: "v1", CityId: "moscow", RequiredSkills: []string{"first aid"}},
			eligible:  true,
		},
		{
			name: "inactive",
			volunteer: func() *volunteerv1.Volunteer {
				v := testVolunteer("v1", "moscow")
				v.Active = false
				return v
			}(),
			req:        &volunteerv1.ValidateVolunteerForShiftRequest{VolunteerId: "v1", CityId: "moscow"},
			reasonPart: "inactive",
		},
		{
			name:       "another city",
			volunteer:  testVolunteer("v1", "moscow"),
			req:        &volunteerv1.ValidateVolunteerForShiftRequest{VolunteerId: "v1", CityId: "kazan"},
			reasonPart: "another city",
		},
		{
			name:       "missing skills",
			volunteer:  testVolunteer("v1", "moscow", "lifting"),
			req:        &volunteerv1.ValidateVolunteerForShiftRequest{VolunteerId: "v1", CityId: "moscow", RequiredSkills: []string{"driver", "first aid"}},
			reasonPart: "missing skills: driver, first aid",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := newFakeRepo()
			repo.volunteers[tc.volunteer.Id] = tc.volunteer
			service := NewService(repo, newFakeCache())

			resp, err := service.ValidateVolunteerForShift(context.Background(), tc.req)
			if err != nil {
				t.Fatalf("ValidateVolunteerForShift returned error: %v", err)
			}
			if resp.Eligible != tc.eligible {
				t.Fatalf("expected eligible=%v, got %v", tc.eligible, resp.Eligible)
			}
			if tc.reasonPart != "" && !strings.Contains(resp.Reason, tc.reasonPart) {
				t.Fatalf("expected reason containing %q, got %q", tc.reasonPart, resp.Reason)
			}
		})
	}
}

func TestValidateVolunteerForShiftInvalidRequest(t *testing.T) {
	service := NewService(newFakeRepo(), newFakeCache())
	_, err := service.ValidateVolunteerForShift(context.Background(), &volunteerv1.ValidateVolunteerForShiftRequest{VolunteerId: "v1"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
}

func TestValidateVolunteerForShiftNotFound(t *testing.T) {
	service := NewService(newFakeRepo(), newFakeCache())
	_, err := service.ValidateVolunteerForShift(context.Background(), &volunteerv1.ValidateVolunteerForShiftRequest{VolunteerId: "missing", CityId: "moscow"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", err)
	}
}

func TestGetLeaderboardFromCache(t *testing.T) {
	repo := newFakeRepo()
	cache := newFakeCache()
	volunteer := testVolunteer("v1", "moscow")
	volunteer.FullName = "Ivan"
	repo.volunteers[volunteer.Id] = volunteer
	cache.board["moscow"] = []LeaderboardItem{{VolunteerID: "v1", Hours: 12}}
	service := NewService(repo, cache)

	resp, err := service.GetLeaderboard(context.Background(), &volunteerv1.GetLeaderboardRequest{CityId: "moscow"})
	if err != nil {
		t.Fatalf("GetLeaderboard returned error: %v", err)
	}
	if len(resp.Entries) != 1 || resp.Entries[0].FullName != "Ivan" || resp.Entries[0].TotalHours != 12 || resp.Entries[0].Rank != 1 {
		t.Fatalf("unexpected leaderboard: %+v", resp.Entries)
	}
	if cache.lastBoardLimit != 10 {
		t.Fatalf("expected default limit 10, got %d", cache.lastBoardLimit)
	}
}

func TestGetLeaderboardFromRepository(t *testing.T) {
	repo := newFakeRepo()
	cache := newFakeCache()
	cache.getBoardErr = errors.New("redis is down")
	repo.board = []*volunteerv1.LeaderboardEntry{
		{VolunteerId: "v2", FullName: "Petr", TotalHours: 20, Rank: 1},
		{VolunteerId: "v1", FullName: "Ivan", TotalHours: 10, Rank: 2},
	}
	service := NewService(repo, cache)

	resp, err := service.GetLeaderboard(context.Background(), &volunteerv1.GetLeaderboardRequest{CityId: "moscow", Limit: 5})
	if err != nil {
		t.Fatalf("GetLeaderboard returned error: %v", err)
	}
	if len(resp.Entries) != 2 || resp.Entries[0].VolunteerId != "v2" {
		t.Fatalf("unexpected leaderboard: %+v", resp.Entries)
	}
	if cache.setBoardCalls != 1 {
		t.Fatalf("expected leaderboard cache rebuild, got %d", cache.setBoardCalls)
	}
}

func TestGetLeaderboardValidation(t *testing.T) {
	service := NewService(newFakeRepo(), newFakeCache())
	_, err := service.GetLeaderboard(context.Background(), &volunteerv1.GetLeaderboardRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
}

func TestGetLeaderboardRepositoryError(t *testing.T) {
	repo := newFakeRepo()
	repo.boardErr = errors.New("db is down")
	service := NewService(repo, newFakeCache())
	_, err := service.GetLeaderboard(context.Background(), &volunteerv1.GetLeaderboardRequest{CityId: "moscow"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal, got %v", err)
	}
}

func TestShardIndex(t *testing.T) {
	if got := shardIndex("volunteer-1", 1); got != 0 {
		t.Fatalf("expected 0 for one shard, got %d", got)
	}
	first := shardIndex("volunteer-1", 3)
	second := shardIndex("volunteer-1", 3)
	if first != second {
		t.Fatalf("shard index must be deterministic: %d != %d", first, second)
	}
	if first < 0 || first >= 3 {
		t.Fatalf("shard index out of range: %d", first)
	}
}

func TestParseDSNs(t *testing.T) {
	dsns := parseDSNs(" postgres://one , , postgres://two ")
	if len(dsns) != 2 || dsns[0] != "postgres://one" || dsns[1] != "postgres://two" {
		t.Fatalf("unexpected dsns: %#v", dsns)
	}
}
