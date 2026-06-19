package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestRentalRequestApprovalDispatchReturnFlow(t *testing.T) {
	store, err := loadStore(filepath.Join(t.TempDir(), "store.json"))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(withCORS(routes(store)))
	defer server.Close()

	var vehicles struct {
		Vehicles []Vehicle `json:"vehicles"`
	}
	doJSON(t, http.MethodGet, server.URL+"/api/vehicles", nil, &vehicles, http.StatusOK)
	if len(vehicles.Vehicles) == 0 {
		t.Fatal("expected seeded vehicles")
	}
	vehicle := vehicles.Vehicles[0]

	createPayload := createRequestPayload{
		Requester:   "ApiUser",
		Department:  "Ops",
		Phone:       "13800000000",
		Destination: "Depot",
		Purpose:     "Check",
		VehicleType: vehicle.Type,
		StartAt:     "2026-06-22T09:00",
		EndAt:       "2026-06-22T11:00",
	}
	var created RentalRequest
	doJSON(t, http.MethodPost, server.URL+"/api/requests", createPayload, &created, http.StatusCreated)
	if created.Status != "pending" {
		t.Fatalf("created status = %s, want pending", created.Status)
	}

	var approved RentalRequest
	doJSON(t, http.MethodPost, server.URL+"/api/requests/"+created.ID+"/approve", actionPayload{Actor: "Lead", Note: "ok"}, &approved, http.StatusOK)
	if approved.Status != "approved" {
		t.Fatalf("approved status = %s, want approved", approved.Status)
	}

	var dispatched RentalRequest
	doJSON(t, http.MethodPost, server.URL+"/api/requests/"+created.ID+"/dispatch", actionPayload{Actor: "Dispatcher", VehicleID: vehicle.ID, Note: "ok"}, &dispatched, http.StatusOK)
	if dispatched.Status != "dispatched" || dispatched.VehicleID != vehicle.ID {
		t.Fatalf("dispatch result = %#v", dispatched)
	}

	var completed RentalRequest
	doJSON(t, http.MethodPost, server.URL+"/api/requests/"+created.ID+"/return", actionPayload{Actor: "Dispatcher", Note: "done"}, &completed, http.StatusOK)
	if completed.Status != "completed" {
		t.Fatalf("completed status = %s, want completed", completed.Status)
	}

	var overview map[string]int
	doJSON(t, http.MethodGet, server.URL+"/api/overview", nil, &overview, http.StatusOK)
	if overview["completed"] != 1 || overview["availableCars"] != len(vehicles.Vehicles) {
		t.Fatalf("unexpected overview: %#v", overview)
	}
}

func doJSON(t *testing.T, method, url string, payload any, target any, wantStatus int) {
	t.Helper()

	var body bytes.Buffer
	if payload != nil {
		if err := json.NewEncoder(&body).Encode(payload); err != nil {
			t.Fatal(err)
		}
	}

	req, err := http.NewRequest(method, url, &body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != wantStatus {
		var errBody map[string]string
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		t.Fatalf("%s %s status = %d, want %d, body = %#v", method, url, resp.StatusCode, wantStatus, errBody)
	}
	if target != nil {
		if err := json.NewDecoder(resp.Body).Decode(target); err != nil {
			t.Fatal(err)
		}
	}
}
