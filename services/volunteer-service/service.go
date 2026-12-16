package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

type Repository interface {
	Create(ctx context.Context, v *volunteerv1.Volunteer) error
	Get(ctx context.Context, id string) (*volunteerv1.Volunteer, error)
	Leaderboard(ctx context.Context, cityID string, limit int) ([]*volunteerv1.LeaderboardEntry, error)
}

type CacheStore interface {
	GetVolunteer(ctx context.Context, id string) (*volunteerv1.Volunteer, error)
	SetVolunteer(ctx context.Context, v *volunteerv1.Volunteer) error
	AddToLeaderboard(ctx context.Context, cityID, volunteerID string, hours int32) error
	GetLeaderboard(ctx context.Context, cityID string, limit int) ([]LeaderboardItem, error)
	SetLeaderboard(ctx context.Context, cityID string, entries []*volunteerv1.LeaderboardEntry) error
}

type Service struct {
	volunteerv1.UnimplementedVolunteerServiceServer
	repo  Repository
	cache CacheStore
}

func NewService(repo Repository, cache CacheStore) *Service {
	return &Service{repo: repo, cache: cache}
}

func (s *Service) CreateVolunteer(ctx context.Context, req *volunteerv1.CreateVolunteerRequest) (*volunteerv1.CreateVolunteerResponse, error) {
	if strings.TrimSpace(req.FullName) == "" || strings.TrimSpace(req.Email) == "" || strings.TrimSpace(req.CityId) == "" {
		return nil, status.Error(codes.InvalidArgument, "full_name, email and city_id are required")
	}

	volunteer := &volunteerv1.Volunteer{
		Id:         uuid.NewString(),
		FullName:   strings.TrimSpace(req.FullName),
		Email:      strings.TrimSpace(req.Email),
		CityId:     strings.TrimSpace(req.CityId),
		Skills:     req.Skills,
		Active:     true,
		TotalHours: 0,
		CreatedAt:  timestamppb.Now(),
	}

	if err := s.repo.Create(ctx, volunteer); err != nil {
		return nil, status.Errorf(codes.Internal, "create volunteer: %v", err)
	}
	if err := s.cache.SetVolunteer(ctx, volunteer); err != nil {
		log.Printf("cache volunteer: %v", err)
	}
	if err := s.cache.AddToLeaderboard(ctx, volunteer.CityId, volunteer.Id, 0); err != nil {
		log.Printf("cache leaderboard: %v", err)
	}

	return &volunteerv1.CreateVolunteerResponse{Volunteer: volunteer}, nil
}

func (s *Service) GetVolunteer(ctx context.Context, req *volunteerv1.GetVolunteerRequest) (*volunteerv1.GetVolunteerResponse, error) {
	volunteer, err := s.findVolunteer(ctx, req.VolunteerId)
	if err != nil {
		return nil, err
	}
	return &volunteerv1.GetVolunteerResponse{Volunteer: volunteer}, nil
}

func (s *Service) ValidateVolunteerForShift(ctx context.Context, req *volunteerv1.ValidateVolunteerForShiftRequest) (*volunteerv1.ValidateVolunteerForShiftResponse, error) {
	if req.VolunteerId == "" || req.CityId == "" {
		return nil, status.Error(codes.InvalidArgument, "volunteer_id and city_id are required")
	}

	volunteer, err := s.findVolunteer(ctx, req.VolunteerId)
	if err != nil {
		return nil, err
	}

	if !volunteer.Active {
		return &volunteerv1.ValidateVolunteerForShiftResponse{Eligible: false, Reason: "volunteer is inactive"}, nil
	}
	if volunteer.CityId != req.CityId {
		return &volunteerv1.ValidateVolunteerForShiftResponse{Eligible: false, Reason: "volunteer belongs to another city"}, nil
	}

	missing := missingSkills(volunteer.Skills, req.RequiredSkills)
	if len(missing) > 0 {
		return &volunteerv1.ValidateVolunteerForShiftResponse{
			Eligible: false,
			Reason:   "missing skills: " + strings.Join(missing, ", "),
		}, nil
	}

	return &volunteerv1.ValidateVolunteerForShiftResponse{Eligible: true}, nil
}

func (s *Service) GetLeaderboard(ctx context.Context, req *volunteerv1.GetLeaderboardRequest) (*volunteerv1.GetLeaderboardResponse, error) {
	if req.CityId == "" {
		return nil, status.Error(codes.InvalidArgument, "city_id is required")
	}
	limit := int(req.Limit)
	if limit <= 0 {
		limit = 10
	}

	items, err := s.cache.GetLeaderboard(ctx, req.CityId, limit)
	if err == nil && len(items) > 0 {
		entries := make([]*volunteerv1.LeaderboardEntry, 0, len(items))
		for _, item := range items {
			volunteer, err := s.findVolunteer(ctx, item.VolunteerID)
			if err != nil {
				log.Printf("leaderboard volunteer %s: %v", item.VolunteerID, err)
				continue
			}
			entries = append(entries, &volunteerv1.LeaderboardEntry{
				VolunteerId: volunteer.Id,
				FullName:    volunteer.FullName,
				TotalHours:  item.Hours,
				Rank:        int32(len(entries) + 1),
			})
		}
		if len(entries) > 0 {
			return &volunteerv1.GetLeaderboardResponse{Entries: entries}, nil
		}
	}
	if err != nil {
		log.Printf("cache leaderboard: %v", err)
	}

	entries, err := s.repo.Leaderboard(ctx, req.CityId, limit)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get leaderboard: %v", err)
	}
	if err := s.cache.SetLeaderboard(ctx, req.CityId, entries); err != nil {
		log.Printf("cache leaderboard: %v", err)
	}
	return &volunteerv1.GetLeaderboardResponse{Entries: entries}, nil
}

func (s *Service) findVolunteer(ctx context.Context, id string) (*volunteerv1.Volunteer, error) {
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "volunteer_id is required")
	}

	cached, err := s.cache.GetVolunteer(ctx, id)
	if err != nil {
		log.Printf("cache volunteer: %v", err)
	} else if cached != nil {
		return cached, nil
	}

	volunteer, err := s.repo.Get(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "volunteer not found")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get volunteer: %v", err)
	}

	if err := s.cache.SetVolunteer(ctx, volunteer); err != nil {
		log.Printf("cache volunteer: %v", err)
	}
	return volunteer, nil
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
