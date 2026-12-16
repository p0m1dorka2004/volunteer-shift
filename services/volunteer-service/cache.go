package main

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/encoding/protojson"

	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

const profileTTL = 5 * time.Minute

type LeaderboardItem struct {
	VolunteerID string
	Hours       int32
}

type Cache struct {
	client *redis.Client
}

func NewCache(addr string) *Cache {
	return &Cache{client: redis.NewClient(&redis.Options{Addr: addr})}
}

func (c *Cache) Close() error {
	return c.client.Close()
}

func (c *Cache) Ping(ctx context.Context) error {
	return c.client.Ping(ctx).Err()
}

func profileKey(id string) string {
	return "volunteer:profile:" + id
}

func leaderboardKey(cityID string) string {
	return "leaderboard:" + cityID
}

func (c *Cache) GetVolunteer(ctx context.Context, id string) (*volunteerv1.Volunteer, error) {
	data, err := c.client.Get(ctx, profileKey(id)).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	v := &volunteerv1.Volunteer{}
	if err := protojson.Unmarshal(data, v); err != nil {
		return nil, err
	}
	return v, nil
}

func (c *Cache) SetVolunteer(ctx context.Context, v *volunteerv1.Volunteer) error {
	data, err := protojson.Marshal(v)
	if err != nil {
		return err
	}
	return c.client.Set(ctx, profileKey(v.Id), data, profileTTL).Err()
}

func (c *Cache) AddToLeaderboard(ctx context.Context, cityID, volunteerID string, hours int32) error {
	return c.client.ZAdd(ctx, leaderboardKey(cityID), redis.Z{
		Score:  float64(hours),
		Member: volunteerID,
	}).Err()
}

func (c *Cache) GetLeaderboard(ctx context.Context, cityID string, limit int) ([]LeaderboardItem, error) {
	rows, err := c.client.ZRevRangeWithScores(ctx, leaderboardKey(cityID), 0, int64(limit-1)).Result()
	if err != nil {
		return nil, err
	}

	items := make([]LeaderboardItem, 0, len(rows))
	for _, row := range rows {
		id, ok := row.Member.(string)
		if !ok {
			continue
		}
		items = append(items, LeaderboardItem{VolunteerID: id, Hours: int32(row.Score)})
	}
	return items, nil
}

func (c *Cache) SetLeaderboard(ctx context.Context, cityID string, entries []*volunteerv1.LeaderboardEntry) error {
	if len(entries) == 0 {
		return nil
	}
	items := make([]redis.Z, 0, len(entries))
	for _, entry := range entries {
		items = append(items, redis.Z{Score: float64(entry.TotalHours), Member: entry.VolunteerId})
	}
	key := leaderboardKey(cityID)
	pipe := c.client.TxPipeline()
	pipe.Del(ctx, key)
	pipe.ZAdd(ctx, key, items...)
	_, err := pipe.Exec(ctx)
	return err
}
