package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/event/v1"
	volunteerv1 "github.com/p0m1dorka2004/volunteer-shift/gen/go/volunteer/v1"
)

const testDBDSN = "postgres://event:event@event-db:5432/event?sslmode=disable"

func testApp(t *testing.T) *App {
	t.Helper()
	app, err := NewApp(
		env("TEST_EVENT_DB_DSN", testDBDSN),
		env("TEST_REDIS_ADDR", "redis:6379"),
		env("TEST_VOLUNTEER_GRPC_ADDR", "volunteer-service:50051"),
		env("TEST_KAFKA_ADDR", "kafka:9092"),
	)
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
	if got := splitList(""); got != nil {
		t.Fatalf("expected nil, got %#v", got)
	}
	if got := splitList("lifting,first aid"); len(got) != 2 || got[1] != "first aid" {
		t.Fatalf("unexpected split result: %#v", got)
	}
	if statusFromString(statusPending) != eventv1.ApplicationStatus_APPLICATION_STATUS_PENDING {
		t.Fatal("unexpected pending status")
	}
	if statusFromString("unknown") != eventv1.ApplicationStatus_APPLICATION_STATUS_UNSPECIFIED {
		t.Fatal("unexpected unknown status")
	}
	if eventKey("1") != "event:card:1" {
		t.Fatal("unexpected event key")
	}
}

func TestEventShiftAndApplication(t *testing.T) {
	app := testApp(t)
	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	cityID := "test-city-" + suffix

	if _, err := app.CreateEvent(ctx, &eventv1.CreateEventRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}

	volunteer, err := app.volunteer.CreateVolunteer(ctx, &volunteerv1.CreateVolunteerRequest{
		FullName: "Ivan Petrov",
		Email:    "ivan-" + suffix + "@example.com",
		CityId:   cityID,
		Skills:   []string{"lifting"},
	})
	if err != nil {
		t.Fatalf("create volunteer: %v", err)
	}

	event, err := app.CreateEvent(ctx, &eventv1.CreateEventRequest{
		Title:       "City clean-up",
		Description: "Park cleanup",
		CityId:      cityID,
	})
	if err != nil {
		t.Fatalf("CreateEvent: %v", err)
	}
	eventID := event.Event.Id
	t.Cleanup(func() {
		_, _ = app.db.Exec("DELETE FROM events WHERE id = $1", eventID)
		_ = app.redis.Del(ctx, eventKey(eventID)).Err()
	})

	gotEvent, err := app.GetEvent(ctx, &eventv1.GetEventRequest{EventId: eventID})
	if err != nil || gotEvent.Event.Title != "City clean-up" {
		t.Fatalf("GetEvent: %+v err=%v", gotEvent, err)
	}
	if app.redis.Exists(ctx, eventKey(eventID)).Val() != 1 {
		t.Fatal("event was not cached")
	}

	events, err := app.ListEvents(ctx, &eventv1.ListEventsRequest{CityId: cityID})
	if err != nil || len(events.Events) != 1 {
		t.Fatalf("ListEvents: %+v err=%v", events, err)
	}

	start := time.Now().Add(time.Hour).Truncate(time.Second)
	shiftResp, err := app.CreateShift(ctx, &eventv1.CreateShiftRequest{
		EventId:        eventID,
		Title:          "Morning shift",
		Location:       "Central park",
		StartTime:      timestamppb.New(start),
		EndTime:        timestamppb.New(start.Add(2 * time.Hour)),
		Capacity:       1,
		RequiredSkills: []string{"lifting"},
	})
	if err != nil {
		t.Fatalf("CreateShift: %v", err)
	}
	shiftID := shiftResp.Shift.Id

	shifts, err := app.ListShifts(ctx, &eventv1.ListShiftsRequest{EventId: eventID})
	if err != nil || len(shifts.Shifts) != 1 {
		t.Fatalf("ListShifts: %+v err=%v", shifts, err)
	}

	applied, err := app.ApplyToShift(ctx, &eventv1.ApplyToShiftRequest{ShiftId: shiftID, VolunteerId: volunteer.Volunteer.Id})
	if err != nil {
		t.Fatalf("ApplyToShift: %v", err)
	}
	if applied.Application.Status != eventv1.ApplicationStatus_APPLICATION_STATUS_PENDING {
		t.Fatalf("unexpected status: %v", applied.Application.Status)
	}
	applicationID := applied.Application.Id

	if _, err := app.ApplyToShift(ctx, &eventv1.ApplyToShiftRequest{ShiftId: shiftID, VolunteerId: volunteer.Volunteer.Id}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists, got %v", err)
	}

	second, err := app.volunteer.CreateVolunteer(ctx, &volunteerv1.CreateVolunteerRequest{
		FullName: "Petr Ivanov",
		Email:    "petr-" + suffix + "@example.com",
		CityId:   cityID,
		Skills:   []string{"lifting"},
	})
	if err != nil {
		t.Fatalf("create second volunteer: %v", err)
	}
	if _, err := app.ApplyToShift(ctx, &eventv1.ApplyToShiftRequest{ShiftId: shiftID, VolunteerId: second.Volunteer.Id}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for full shift, got %v", err)
	}

	applications, err := app.ListApplications(ctx, &eventv1.ListApplicationsRequest{ShiftId: shiftID})
	if err != nil || len(applications.Applications) != 1 {
		t.Fatalf("ListApplications: %+v err=%v", applications, err)
	}

	confirmed, err := app.ConfirmAttendance(ctx, &eventv1.ConfirmAttendanceRequest{ApplicationId: applicationID, Attended: true})
	if err != nil || confirmed.Application.Status != eventv1.ApplicationStatus_APPLICATION_STATUS_ATTENDED {
		t.Fatalf("ConfirmAttendance: %+v err=%v", confirmed, err)
	}
	if _, err := app.ConfirmAttendance(ctx, &eventv1.ConfirmAttendanceRequest{ApplicationId: applicationID, Attended: false}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %v", err)
	}
	if _, err := app.CancelApplication(ctx, &eventv1.CancelApplicationRequest{ApplicationId: applicationID}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for attended application, got %v", err)
	}

	otherShift, err := app.CreateShift(ctx, &eventv1.CreateShiftRequest{
		EventId:   eventID,
		Title:     "Evening shift",
		StartTime: timestamppb.New(start.Add(4 * time.Hour)),
		EndTime:   timestamppb.New(start.Add(5 * time.Hour)),
		Capacity:  1,
	})
	if err != nil {
		t.Fatalf("create second shift: %v", err)
	}
	appliedAgain, err := app.ApplyToShift(ctx, &eventv1.ApplyToShiftRequest{ShiftId: otherShift.Shift.Id, VolunteerId: volunteer.Volunteer.Id})
	if err != nil {
		t.Fatalf("apply to second shift: %v", err)
	}
	canceled, err := app.CancelApplication(ctx, &eventv1.CancelApplicationRequest{ApplicationId: appliedAgain.Application.Id})
	if err != nil || canceled.Application.Status != eventv1.ApplicationStatus_APPLICATION_STATUS_CANCELED {
		t.Fatalf("CancelApplication: %+v err=%v", canceled, err)
	}

	_, err = app.ApplyToShift(ctx, &eventv1.ApplyToShiftRequest{ShiftId: otherShift.Shift.Id, VolunteerId: "missing-" + suffix})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound from volunteer service, got %v", err)
	}

	skillShift, err := app.CreateShift(ctx, &eventv1.CreateShiftRequest{
		EventId:        eventID,
		Title:          "Driver shift",
		StartTime:      timestamppb.New(start.Add(6 * time.Hour)),
		EndTime:        timestamppb.New(start.Add(7 * time.Hour)),
		Capacity:       2,
		RequiredSkills: []string{"driver"},
	})
	if err != nil {
		t.Fatalf("create skill shift: %v", err)
	}
	_, err = app.ApplyToShift(ctx, &eventv1.ApplyToShiftRequest{ShiftId: skillShift.Shift.Id, VolunteerId: volunteer.Volunteer.Id})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "missing skills") {
		t.Fatalf("expected missing skills error, got %v", err)
	}
}
