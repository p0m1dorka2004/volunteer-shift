package main

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

func idForShard(prefix string, shard, count int) string {
	for i := 0; ; i++ {
		id := fmt.Sprintf("%s-%d", prefix, i)
		if shardIndex(id, count) == shard {
			return id
		}
	}
}

func TestStoreWithPostgres(t *testing.T) {
	dsns := parseDSNs(os.Getenv("TEST_DB_SHARDS"))
	if len(dsns) == 0 {
		t.Skip("TEST_DB_SHARDS is not set")
	}

	store, err := NewStore(dsns)
	if err != nil {
		t.Fatalf("NewStore returned error: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	cityID := "test-city-" + suffix
	count := len(store.dbs)

	firstID := idForShard("test-"+suffix+"-first", 0, count)
	secondID := idForShard("test-"+suffix+"-second", count-1, count)
	first := &volunteerv1.Volunteer{
		Id:         firstID,
		FullName:   "Ivan",
		Email:      "ivan@example.com",
		CityId:     cityID,
		Skills:     []string{"lifting", "first aid"},
		Active:     true,
		TotalHours: 10,
		CreatedAt:  timestamppb.Now(),
	}
	second := &volunteerv1.Volunteer{
		Id:         secondID,
		FullName:   "Petr",
		Email:      "petr@example.com",
		CityId:     cityID,
		Skills:     []string{"driver"},
		Active:     true,
		TotalHours: 20,
		CreatedAt:  timestamppb.Now(),
	}
	t.Cleanup(func() {
		_, _ = store.shard(first.Id).Exec("DELETE FROM volunteers WHERE id = $1", first.Id)
		_, _ = store.shard(second.Id).Exec("DELETE FROM volunteers WHERE id = $1", second.Id)
	})

	if err := store.Create(ctx, first); err != nil {
		t.Fatalf("create first volunteer: %v", err)
	}
	if err := store.Create(ctx, second); err != nil {
		t.Fatalf("create second volunteer: %v", err)
	}

	got, err := store.Get(ctx, first.Id)
	if err != nil {
		t.Fatalf("get volunteer: %v", err)
	}
	if got.FullName != first.FullName || len(got.Skills) != 2 || got.TotalHours != 10 {
		t.Fatalf("unexpected volunteer: %+v", got)
	}

	entries, err := store.Leaderboard(ctx, cityID, 10)
	if err != nil {
		t.Fatalf("leaderboard: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 leaderboard entries, got %d", len(entries))
	}
	if entries[0].VolunteerId != second.Id || entries[0].Rank != 1 || entries[1].VolunteerId != first.Id || entries[1].Rank != 2 {
		t.Fatalf("unexpected leaderboard order: %+v", entries)
	}
}

func TestStoreWithoutDSN(t *testing.T) {
	if _, err := NewStore(nil); err == nil {
		t.Fatal("expected error for empty shard list")
	}
}

func TestCacheWithRedis(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR is not set")
	}

	cache := NewCache(addr)
	t.Cleanup(func() { _ = cache.Close() })

	ctx := context.Background()
	if err := cache.Ping(ctx); err != nil {
		t.Fatalf("redis ping: %v", err)
	}

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	volunteer := testVolunteer("test-"+suffix, "city-"+suffix, "lifting")
	cityID := volunteer.CityId
	t.Cleanup(func() {
		cache.client.Del(ctx, profileKey(volunteer.Id), leaderboardKey(cityID))
	})

	got, err := cache.GetVolunteer(ctx, volunteer.Id)
	if err != nil || got != nil {
		t.Fatalf("expected cache miss, got volunteer=%v err=%v", got, err)
	}
	if err := cache.SetVolunteer(ctx, volunteer); err != nil {
		t.Fatalf("set volunteer: %v", err)
	}
	got, err = cache.GetVolunteer(ctx, volunteer.Id)
	if err != nil || got == nil || got.Id != volunteer.Id || got.FullName != volunteer.FullName {
		t.Fatalf("unexpected cached volunteer: %+v err=%v", got, err)
	}

	if err := cache.AddToLeaderboard(ctx, cityID, volunteer.Id, 7); err != nil {
		t.Fatalf("add to leaderboard: %v", err)
	}
	items, err := cache.GetLeaderboard(ctx, cityID, 10)
	if err != nil || len(items) != 1 || items[0].VolunteerID != volunteer.Id || items[0].Hours != 7 {
		t.Fatalf("unexpected leaderboard items: %+v err=%v", items, err)
	}

	entries := []*volunteerv1.LeaderboardEntry{
		{VolunteerId: "a", FullName: "A", TotalHours: 15, Rank: 1},
		{VolunteerId: "b", FullName: "B", TotalHours: 5, Rank: 2},
	}
	if err := cache.SetLeaderboard(ctx, cityID, entries); err != nil {
		t.Fatalf("set leaderboard: %v", err)
	}
	items, err = cache.GetLeaderboard(ctx, cityID, 2)
	if err != nil || len(items) != 2 || items[0].VolunteerID != "a" || items[0].Hours != 15 || items[1].VolunteerID != "b" {
		t.Fatalf("unexpected rebuilt leaderboard: %+v err=%v", items, err)
	}
}
