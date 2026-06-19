package main

import (
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const timeLayout = "2006-01-02T15:04"

type Store struct {
	mu            sync.Mutex
	path          string
	Requests      []RentalRequest `json:"requests"`
	Vehicles      []Vehicle       `json:"vehicles"`
	Logs          []AuditLog      `json:"logs"`
	Notifications []Notification  `json:"notifications"`
	hub           *Hub
}

type Notification struct {
	ID             string `json:"id"`
	Account        string `json:"account"`
	ChangeType     string `json:"changeType"`
	RequestID      string `json:"requestId"`
	Title          string `json:"title"`
	Content        string `json:"content"`
	Read           bool   `json:"read"`
	Channels       string `json:"channels"`
	Extra          string `json:"extra,omitempty"`
	CreatedAt      string `json:"createdAt"`
	ReadAt         string `json:"readAt,omitempty"`
}

type RentalRequest struct {
	ID           string `json:"id"`
	Requester    string `json:"requester"`
	Department   string `json:"department"`
	Phone        string `json:"phone"`
	Destination  string `json:"destination"`
	Purpose      string `json:"purpose"`
	VehicleType  string `json:"vehicleType"`
	StartAt      string `json:"startAt"`
	EndAt        string `json:"endAt"`
	Status       string `json:"status"`
	VehicleID    string `json:"vehicleId,omitempty"`
	RejectReason string `json:"rejectReason,omitempty"`
	CreatedAt    string `json:"createdAt"`
	UpdatedAt    string `json:"updatedAt"`
}

type Vehicle struct {
	ID        string `json:"id"`
	PlateNo   string `json:"plateNo"`
	Name      string `json:"name"`
	Type      string `json:"type"`
	Seats     int    `json:"seats"`
	Status    string `json:"status"`
	Driver    string `json:"driver"`
	Mileage   int    `json:"mileage"`
	UpdatedAt string `json:"updatedAt"`
}

type AuditLog struct {
	ID        string `json:"id"`
	RequestID string `json:"requestId"`
	Actor     string `json:"actor"`
	Action    string `json:"action"`
	Note      string `json:"note"`
	CreatedAt string `json:"createdAt"`
}

type createRequestPayload struct {
	Requester   string `json:"requester"`
	Department  string `json:"department"`
	Phone       string `json:"phone"`
	Destination string `json:"destination"`
	Purpose     string `json:"purpose"`
	VehicleType string `json:"vehicleType"`
	StartAt     string `json:"startAt"`
	EndAt       string `json:"endAt"`
}

type actionPayload struct {
	Actor     string `json:"actor"`
	Note      string `json:"note"`
	VehicleID string `json:"vehicleId"`
}

type batchActionPayload struct {
	RequestIDs []string `json:"requestIds"`
	Action     string   `json:"action"`
	Actor      string   `json:"actor"`
	Note       string   `json:"note"`
	VehicleID  string   `json:"vehicleId"`
}

type batchResult struct {
	RequestID string `json:"requestId"`
	Success   bool   `json:"success"`
	Error     string `json:"error,omitempty"`
}

type WSEvent struct {
	Type      string `json:"type"`
	Timestamp string `json:"timestamp"`
}

type Hub struct {
	clients    map[chan []byte]struct{}
	broadcast  chan []byte
	register   chan chan []byte
	unregister chan chan []byte
	mu         sync.RWMutex
}

func newHub() *Hub {
	return &Hub{
		clients:    make(map[chan []byte]struct{}),
		broadcast:  make(chan []byte, 64),
		register:   make(chan chan []byte),
		unregister: make(chan chan []byte),
	}
}

func (h *Hub) run() {
	for {
		select {
		case ch := <-h.register:
			h.mu.Lock()
			h.clients[ch] = struct{}{}
			h.mu.Unlock()
		case ch := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[ch]; ok {
				delete(h.clients, ch)
				close(ch)
			}
			h.mu.Unlock()
		case msg := <-h.broadcast:
			h.mu.RLock()
			for ch := range h.clients {
				select {
				case ch <- msg:
				default:
					h.mu.RUnlock()
					h.mu.Lock()
					delete(h.clients, ch)
					close(ch)
					h.mu.Unlock()
					h.mu.RLock()
				}
			}
			h.mu.RUnlock()
		}
	}
}

func (h *Hub) emit(eventType string) {
	event := WSEvent{
		Type:      eventType,
		Timestamp: time.Now().Format(time.RFC3339),
	}
	data, err := json.Marshal(event)
	if err != nil {
		return
	}
	select {
	case h.broadcast <- data:
	default:
	}
}

func (s *Store) handleWS(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Upgrade") != "websocket" {
		writeError(w, http.StatusBadRequest, "expected websocket upgrade")
		return
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		writeError(w, http.StatusBadRequest, "missing Sec-WebSocket-Key")
		return
	}
	acceptHash := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	acceptKey := base64.StdEncoding.EncodeToString(acceptHash[:])

	w.Header().Set("Upgrade", "websocket")
	w.Header().Set("Connection", "Upgrade")
	w.Header().Set("Sec-WebSocket-Accept", acceptKey)
	w.WriteHeader(http.StatusSwitchingProtocols)

	hj, ok := w.(http.Hijacker)
	if !ok {
		return
	}
	conn, _, err := hj.Hijack()
	if err != nil {
		return
	}

	send := make(chan []byte, 16)
	s.hub.register <- send

	defer func() {
		s.hub.unregister <- send
		conn.Close()
	}()

	go func() {
		buf := make([]byte, 4096)
		for {
			_, err := conn.Read(buf)
			if err != nil {
				s.hub.unregister <- send
				return
			}
		}
	}()

	ticker := time.NewTicker(25 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case msg, ok := <-send:
			if !ok {
				return
			}
			if err := writeWSFrame(conn, msg); err != nil {
				return
			}
		case <-ticker.C:
			if err := writeWSFrame(conn, []byte(`{"type":"ping"}`)); err != nil {
				return
			}
		}
	}
}

func writeWSFrame(conn interface{ Write([]byte) (int, error) }, payload []byte) error {
	frame := []byte{0x81}
	n := len(payload)
	if n < 126 {
		frame = append(frame, byte(n))
	} else if n < 65536 {
		frame = append(frame, 126, byte(n>>8), byte(n))
	} else {
		frame = append(frame, 127)
		for i := 7; i >= 0; i-- {
			frame = append(frame, byte(n>>(i*8)))
		}
	}
	frame = append(frame, payload...)
	_, err := conn.Write(frame)
	return err
}

func main() {
	storePath := os.Getenv("FLEETRENT_STORE")
	if storePath == "" {
		storePath = filepath.Join("data", "store.json")
	}

	store, err := loadStore(storePath)
	if err != nil {
		log.Fatal(err)
	}
	store.hub = newHub()
	go store.hub.run()

	mux := routes(store)

	addr := listenAddr()
	log.Printf("rw-fleetrent listening on http://127.0.0.1%s", addr)
	log.Fatal(http.ListenAndServe(addr, withCORS(mux)))
}

func listenAddr() string {
	port := strings.TrimSpace(os.Getenv("FLEETRENT_PORT"))
	if port == "" {
		port = "8096"
	}
	if strings.HasPrefix(port, ":") {
		return port
	}
	return ":" + port
}

func routes(store *Store) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", store.handleWS)
	mux.HandleFunc("/api/overview", store.handleOverview)
	mux.HandleFunc("/api/requests/batch", store.handleBatchRequestAction)
	mux.HandleFunc("/api/requests/batch/", store.handleBatchRequestAction)
	mux.HandleFunc("/api/requests", store.handleRequests)
	mux.HandleFunc("/api/requests/", store.handleRequestAction)
	mux.HandleFunc("/api/vehicles", store.handleVehicles)
	mux.HandleFunc("/api/notifications", store.handleNotifications)
	mux.HandleFunc("/api/notifications/", store.handleNotificationAction)
	mux.HandleFunc("/", staticHandler())
	return mux
}

func loadStore(path string) (*Store, error) {
	store := &Store{path: path}
	if data, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(data, store); err != nil {
			return nil, err
		}
		return store, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	now := time.Now().Format(time.RFC3339)
	store.Vehicles = []Vehicle{
		{ID: "veh-001", PlateNo: "沪A-RW102", Name: "商务七座", Type: "商务车", Seats: 7, Status: "available", Driver: "周航", Mileage: 48200, UpdatedAt: now},
		{ID: "veh-002", PlateNo: "沪A-RW215", Name: "城市轿车", Type: "轿车", Seats: 5, Status: "available", Driver: "李然", Mileage: 31540, UpdatedAt: now},
		{ID: "veh-003", PlateNo: "沪A-RW318", Name: "新能源厢货", Type: "厢货", Seats: 2, Status: "available", Driver: "陈路", Mileage: 62910, UpdatedAt: now},
	}
	store.Requests = []RentalRequest{
		{ID: "req-1001", Requester: "王晨", Department: "市场部", Phone: "13800001001", Destination: "苏州客户现场", Purpose: "客户复盘会议", VehicleType: "商务车", StartAt: "2026-06-20T09:00", EndAt: "2026-06-20T18:30", Status: "pending", CreatedAt: now, UpdatedAt: now},
		{ID: "req-1002", Requester: "林雨", Department: "仓配组", Phone: "13800001002", Destination: "嘉定仓", Purpose: "临时物料转运", VehicleType: "厢货", StartAt: "2026-06-21T08:30", EndAt: "2026-06-21T16:00", Status: "approved", CreatedAt: now, UpdatedAt: now},
	}
	store.Logs = []AuditLog{
		{ID: newID("log"), RequestID: "req-1001", Actor: "系统", Action: "created", Note: "导入待审批申请", CreatedAt: now},
		{ID: newID("log"), RequestID: "req-1002", Actor: "车队主管", Action: "approved", Note: "用途和时间已确认", CreatedAt: now},
	}
	return store, store.saveLocked()
}

func (s *Store) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(s.path, data, 0644); err != nil {
		return err
	}
	if s.hub != nil {
		s.hub.emit("dataUpdated")
	}
	return nil
}

func (s *Store) handleOverview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	overview := map[string]int{
		"totalRequests": len(s.Requests),
		"pending":       0,
		"approved":      0,
		"dispatched":    0,
		"completed":     0,
		"rejected":      0,
		"availableCars": 0,
	}
	for _, req := range s.Requests {
		overview[req.Status]++
	}
	for _, vehicle := range s.Vehicles {
		if vehicle.Status == "available" {
			overview["availableCars"]++
		}
	}
	writeJSON(w, overview)
}

func (s *Store) handleRequests(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.listRequests(w, r)
	case http.MethodPost:
		s.createRequest(w, r)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Store) listRequests(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	s.mu.Lock()
	defer s.mu.Unlock()

	requests := append([]RentalRequest(nil), s.Requests...)
	sort.Slice(requests, func(i, j int) bool {
		return requests[i].CreatedAt > requests[j].CreatedAt
	})
	if status != "" {
		filtered := requests[:0]
		for _, req := range requests {
			if req.Status == status {
				filtered = append(filtered, req)
			}
		}
		requests = filtered
	}

	writeJSON(w, map[string]any{
		"requests": requests,
		"logs":     s.Logs,
	})
}

func (s *Store) createRequest(w http.ResponseWriter, r *http.Request) {
	var payload createRequestPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "请求体格式不正确")
		return
	}
	if err := validateCreate(payload); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().Format(time.RFC3339)
	req := RentalRequest{
		ID:          newID("req"),
		Requester:   strings.TrimSpace(payload.Requester),
		Department:  strings.TrimSpace(payload.Department),
		Phone:       strings.TrimSpace(payload.Phone),
		Destination: strings.TrimSpace(payload.Destination),
		Purpose:     strings.TrimSpace(payload.Purpose),
		VehicleType: strings.TrimSpace(payload.VehicleType),
		StartAt:     payload.StartAt,
		EndAt:       payload.EndAt,
		Status:      "pending",
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	s.Requests = append(s.Requests, req)
	s.appendLog(req.ID, "申请人", "created", "提交租赁用车申请")
	if err := s.saveLocked(); err != nil {
		writeError(w, http.StatusInternalServerError, "保存失败")
		return
	}
	writeJSONStatus(w, http.StatusCreated, req)
}

func (s *Store) handleVehicles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	vehicles := append([]Vehicle(nil), s.Vehicles...)
	sort.Slice(vehicles, func(i, j int) bool {
		if vehicles[i].Status == vehicles[j].Status {
			return vehicles[i].PlateNo < vehicles[j].PlateNo
		}
		return vehicles[i].Status < vehicles[j].Status
	})
	writeJSON(w, map[string]any{"vehicles": vehicles})
}

func (s *Store) handleNotifications(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	account := strings.TrimSpace(r.URL.Query().Get("account"))
	if account == "" {
		writeError(w, http.StatusBadRequest, "account不能为空")
		return
	}
	onlyUnread := r.URL.Query().Get("unread") == "1"

	s.mu.Lock()
	defer s.mu.Unlock()

	var notifications []Notification
	for _, n := range s.Notifications {
		if n.Account != account {
			continue
		}
		if onlyUnread && n.Read {
			continue
		}
		notifications = append(notifications, n)
	}
	sort.Slice(notifications, func(i, j int) bool {
		return notifications[i].CreatedAt > notifications[j].CreatedAt
	})

	unreadCount := 0
	for _, n := range s.Notifications {
		if n.Account == account && !n.Read {
			unreadCount++
		}
	}

	writeJSON(w, map[string]any{
		"notifications": notifications,
		"unreadCount":   unreadCount,
	})
}

func (s *Store) handleNotificationAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 4 || parts[0] != "api" || parts[1] != "notifications" {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	notifID, action := parts[2], parts[3]
	if action != "read" {
		writeError(w, http.StatusNotFound, "操作不存在")
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().Format(time.RFC3339)
	found := false
	for i := range s.Notifications {
		if s.Notifications[i].ID == notifID {
			s.Notifications[i].Read = true
			s.Notifications[i].ReadAt = now
			found = true
			break
		}
	}
	if !found {
		writeError(w, http.StatusNotFound, "通知不存在")
		return
	}
	if err := s.saveLocked(); err != nil {
		writeError(w, http.StatusInternalServerError, "保存失败")
		return
	}
	writeJSON(w, map[string]string{"status": "ok"})
}

func (s *Store) handleRequestAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	trimmedPath := strings.Trim(r.URL.Path, "/")
	if strings.HasPrefix(trimmedPath, "api/requests/batch") {
		writeError(w, http.StatusBadRequest, "批量操作请使用 /api/requests/batch 接口")
		return
	}

	parts := strings.Split(trimmedPath, "/")
	if len(parts) != 4 || parts[0] != "api" || parts[1] != "requests" {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	requestID, action := parts[2], parts[3]
	var payload actionPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "请求体格式不正确")
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	reqIndex := s.findRequest(requestID)
	if reqIndex < 0 {
		writeError(w, http.StatusNotFound, "申请不存在")
		return
	}

	var err error
	switch action {
	case "approve":
		err = s.approve(reqIndex, payload)
	case "reject":
		err = s.reject(reqIndex, payload)
	case "dispatch":
		err = s.dispatch(reqIndex, payload)
	case "return":
		err = s.returnVehicle(reqIndex, payload)
	default:
		writeError(w, http.StatusNotFound, "操作不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.saveLocked(); err != nil {
		writeError(w, http.StatusInternalServerError, "保存失败")
		return
	}
	writeJSON(w, s.Requests[reqIndex])
}

func (s *Store) handleBatchRequestAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var payload batchActionPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "请求体格式不正确")
		return
	}
	if len(payload.RequestIDs) == 0 {
		writeError(w, http.StatusBadRequest, "请选择要操作的申请")
		return
	}
	if payload.Action == "" {
		writeError(w, http.StatusBadRequest, "请指定操作类型")
		return
	}

	singlePayload := actionPayload{
		Actor:     payload.Actor,
		Note:      payload.Note,
		VehicleID: payload.VehicleID,
	}
	if payload.Action == "reject" && strings.TrimSpace(singlePayload.Note) == "" {
		singlePayload.Note = "批量驳回：申请不符合当前调度安排"
	}
	if payload.Action == "dispatch" && strings.TrimSpace(singlePayload.Note) == "" {
		singlePayload.Note = "批量派车完成"
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	results := make([]batchResult, 0, len(payload.RequestIDs))
	successCount := 0

	for _, requestID := range payload.RequestIDs {
		reqIndex := s.findRequest(requestID)
		if reqIndex < 0 {
			results = append(results, batchResult{
				RequestID: requestID,
				Success:   false,
				Error:     "申请不存在",
			})
			continue
		}

		var err error
		switch payload.Action {
		case "approve":
			err = s.approve(reqIndex, singlePayload)
		case "reject":
			err = s.reject(reqIndex, singlePayload)
		case "dispatch":
			err = s.dispatch(reqIndex, singlePayload)
		case "return":
			err = s.returnVehicle(reqIndex, singlePayload)
		default:
			results = append(results, batchResult{
				RequestID: requestID,
				Success:   false,
				Error:     "操作不存在",
			})
			continue
		}

		if err != nil {
			results = append(results, batchResult{
				RequestID: requestID,
				Success:   false,
				Error:     err.Error(),
			})
		} else {
			results = append(results, batchResult{
				RequestID: requestID,
				Success:   true,
			})
			successCount++
		}
	}

	if successCount > 0 {
		if err := s.saveLocked(); err != nil {
			writeError(w, http.StatusInternalServerError, "保存失败")
			return
		}
	}

	writeJSON(w, map[string]any{
		"total":   len(payload.RequestIDs),
		"success": successCount,
		"failed":  len(payload.RequestIDs) - successCount,
		"results": results,
	})
}

func (s *Store) approve(index int, payload actionPayload) error {
	req := &s.Requests[index]
	if req.Status != "pending" {
		return errors.New("只有待审批申请可以通过")
	}
	req.Status = "approved"
	req.RejectReason = ""
	req.UpdatedAt = time.Now().Format(time.RFC3339)
	s.appendLog(req.ID, actorOrDefault(payload.Actor, "车队主管"), "approved", noteOrDefault(payload.Note, "审批通过"))
	s.appendNotification(
		req.Requester,
		"approved",
		req.ID,
		"申请已审批通过",
		fmt.Sprintf("您前往%s的用车申请已通过审批，等待派车。", req.Destination),
		fmt.Sprintf(`{"actor":"%s","note":"%s"}`, actorOrDefault(payload.Actor, "车队主管"), noteOrDefault(payload.Note, "审批通过")),
	)
	return nil
}

func (s *Store) reject(index int, payload actionPayload) error {
	req := &s.Requests[index]
	if req.Status != "pending" && req.Status != "approved" {
		return errors.New("只有待审批或已审批申请可以驳回")
	}
	note := strings.TrimSpace(payload.Note)
	if note == "" {
		return errors.New("驳回时必须填写原因")
	}
	req.Status = "rejected"
	req.RejectReason = note
	req.VehicleID = ""
	req.UpdatedAt = time.Now().Format(time.RFC3339)
	s.appendLog(req.ID, actorOrDefault(payload.Actor, "审批人"), "rejected", note)
	s.appendNotification(
		req.Requester,
		"rejected",
		req.ID,
		"申请已被驳回",
		fmt.Sprintf("您前往%s的用车申请已被驳回，原因：%s", req.Destination, note),
		fmt.Sprintf(`{"actor":"%s","note":"%s"}`, actorOrDefault(payload.Actor, "审批人"), note),
	)
	return nil
}

func (s *Store) dispatch(index int, payload actionPayload) error {
	req := &s.Requests[index]
	if req.Status != "approved" {
		return errors.New("只有已审批申请可以派车")
	}
	vehicleIndex := s.findVehicle(payload.VehicleID)
	if vehicleIndex < 0 {
		return errors.New("请选择有效车辆")
	}
	vehicle := &s.Vehicles[vehicleIndex]
	if vehicle.Status != "available" {
		return errors.New("车辆当前不可用")
	}
	if vehicle.Type != req.VehicleType {
		return fmt.Errorf("车辆类型不匹配，申请需要%s", req.VehicleType)
	}
	if s.hasVehicleConflict(vehicle.ID, req.StartAt, req.EndAt, req.ID) {
		return errors.New("该车辆在申请时间段已有派车记录")
	}

	now := time.Now().Format(time.RFC3339)
	req.Status = "dispatched"
	req.VehicleID = vehicle.ID
	req.UpdatedAt = now
	vehicle.Status = "busy"
	vehicle.UpdatedAt = now
	s.appendLog(req.ID, actorOrDefault(payload.Actor, "调度员"), "dispatched", noteOrDefault(payload.Note, "完成派车"))
	s.appendNotification(
		req.Requester,
		"dispatched",
		req.ID,
		"车辆已派出",
		fmt.Sprintf("您前往%s的用车已派车：%s（%s），司机：%s。", req.Destination, vehicle.PlateNo, vehicle.Name, vehicle.Driver),
		fmt.Sprintf(`{"actor":"%s","note":"%s","vehicleId":"%s","plateNo":"%s","driver":"%s"}`, actorOrDefault(payload.Actor, "调度员"), noteOrDefault(payload.Note, "完成派车"), vehicle.ID, vehicle.PlateNo, vehicle.Driver),
	)
	return nil
}

func (s *Store) returnVehicle(index int, payload actionPayload) error {
	req := &s.Requests[index]
	if req.Status != "dispatched" {
		return errors.New("只有已派车申请可以归还")
	}
	vehicleIndex := s.findVehicle(req.VehicleID)
	if vehicleIndex < 0 {
		return errors.New("派车车辆不存在")
	}
	now := time.Now().Format(time.RFC3339)
	req.Status = "completed"
	req.UpdatedAt = now
	s.Vehicles[vehicleIndex].Status = "available"
	s.Vehicles[vehicleIndex].UpdatedAt = now
	s.appendLog(req.ID, actorOrDefault(payload.Actor, "调度员"), "completed", noteOrDefault(payload.Note, "车辆已归还"))
	s.appendNotification(
		req.Requester,
		"completed",
		req.ID,
		"行程已完成",
		fmt.Sprintf("您前往%s的用车行程已完成，车辆已归还。", req.Destination),
		fmt.Sprintf(`{"actor":"%s","note":"%s"}`, actorOrDefault(payload.Actor, "调度员"), noteOrDefault(payload.Note, "车辆已归还")),
	)
	return nil
}

func validateCreate(payload createRequestPayload) error {
	required := map[string]string{
		"申请人":  payload.Requester,
		"部门":   payload.Department,
		"电话":   payload.Phone,
		"目的地":  payload.Destination,
		"用车事由": payload.Purpose,
		"车型":   payload.VehicleType,
		"开始时间": payload.StartAt,
		"结束时间": payload.EndAt,
	}
	for name, value := range required {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s不能为空", name)
		}
	}
	start, err := time.Parse(timeLayout, payload.StartAt)
	if err != nil {
		return errors.New("开始时间格式不正确")
	}
	end, err := time.Parse(timeLayout, payload.EndAt)
	if err != nil {
		return errors.New("结束时间格式不正确")
	}
	if !end.After(start) {
		return errors.New("结束时间必须晚于开始时间")
	}
	return nil
}

func (s *Store) appendLog(requestID, actor, action, note string) {
	s.Logs = append(s.Logs, AuditLog{
		ID:        newID("log"),
		RequestID: requestID,
		Actor:     actor,
		Action:    action,
		Note:      note,
		CreatedAt: time.Now().Format(time.RFC3339),
	})
}

var changeTypeText = map[string]string{
	"approved":   "审批通过",
	"rejected":   "申请驳回",
	"dispatched": "车辆已派",
	"completed":  "行程完成",
}

func (s *Store) appendNotification(account, changeType, requestID, title, content, extra string) {
	s.Notifications = append(s.Notifications, Notification{
		ID:         newID("notif"),
		Account:    account,
		ChangeType: changeType,
		RequestID:  requestID,
		Title:      title,
		Content:    content,
		Read:       false,
		Channels:   "inapp",
		Extra:      extra,
		CreatedAt:  time.Now().Format(time.RFC3339),
	})
}

func (s *Store) findRequest(id string) int {
	for i, req := range s.Requests {
		if req.ID == id {
			return i
		}
	}
	return -1
}

func (s *Store) findVehicle(id string) int {
	for i, vehicle := range s.Vehicles {
		if vehicle.ID == id {
			return i
		}
	}
	return -1
}

func (s *Store) hasVehicleConflict(vehicleID, startAt, endAt, currentRequestID string) bool {
	start, _ := time.Parse(timeLayout, startAt)
	end, _ := time.Parse(timeLayout, endAt)
	for _, req := range s.Requests {
		if req.ID == currentRequestID || req.VehicleID != vehicleID || req.Status != "dispatched" {
			continue
		}
		existingStart, err1 := time.Parse(timeLayout, req.StartAt)
		existingEnd, err2 := time.Parse(timeLayout, req.EndAt)
		if err1 == nil && err2 == nil && start.Before(existingEnd) && end.After(existingStart) {
			return true
		}
	}
	return false
}

func staticHandler() http.HandlerFunc {
	root := filepath.Join("..", "frontend")
	fs := http.FileServer(http.Dir(root))
	return func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			writeError(w, http.StatusNotFound, "not found")
			return
		}
		if r.URL.Path == "/" {
			http.ServeFile(w, r, filepath.Join(root, "index.html"))
			return
		}
		fs.ServeHTTP(w, r)
	}
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, value any) {
	writeJSONStatus(w, http.StatusOK, value)
}

func writeJSONStatus(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSONStatus(w, status, map[string]string{"error": message})
}

func newID(prefix string) string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b[:]))
}

func actorOrDefault(actor, fallback string) string {
	if strings.TrimSpace(actor) == "" {
		return fallback
	}
	return strings.TrimSpace(actor)
}

func noteOrDefault(note, fallback string) string {
	if strings.TrimSpace(note) == "" {
		return fallback
	}
	return strings.TrimSpace(note)
}
