CREATE TABLE rental_requests (
  id TEXT PRIMARY KEY,
  requester TEXT NOT NULL,
  department TEXT NOT NULL,
  phone TEXT NOT NULL,
  destination TEXT NOT NULL,
  purpose TEXT NOT NULL,
  vehicle_type TEXT NOT NULL,
  start_at TEXT NOT NULL,
  end_at TEXT NOT NULL,
  status TEXT NOT NULL,
  vehicle_id TEXT,
  reject_reason TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX idx_rental_requests_status ON rental_requests(status);
CREATE INDEX idx_rental_requests_time ON rental_requests(start_at, end_at);

CREATE TABLE vehicles (
  id TEXT PRIMARY KEY,
  plate_no TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  type TEXT NOT NULL,
  seats INTEGER NOT NULL,
  status TEXT NOT NULL,
  driver TEXT NOT NULL,
  mileage INTEGER NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE INDEX idx_vehicles_type_status ON vehicles(type, status);

CREATE TABLE request_audit_logs (
  id TEXT PRIMARY KEY,
  request_id TEXT NOT NULL,
  actor TEXT NOT NULL,
  action TEXT NOT NULL,
  note TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY (request_id) REFERENCES rental_requests(id)
);

INSERT INTO vehicles (id, plate_no, name, type, seats, status, driver, mileage, updated_at) VALUES
('veh-001', '沪A-RW102', '商务七座', '商务车', 7, 'available', '周航', 48200, CURRENT_TIMESTAMP),
('veh-002', '沪A-RW215', '城市轿车', '轿车', 5, 'available', '李然', 31540, CURRENT_TIMESTAMP),
('veh-003', '沪A-RW318', '新能源厢货', '厢货', 2, 'available', '陈路', 62910, CURRENT_TIMESTAMP);

CREATE TABLE notifications (
  id TEXT PRIMARY KEY,
  account TEXT NOT NULL,
  change_type TEXT NOT NULL,
  request_id TEXT NOT NULL,
  title TEXT NOT NULL,
  content TEXT NOT NULL,
  read INTEGER NOT NULL DEFAULT 0,
  channels TEXT NOT NULL DEFAULT 'inapp',
  extra TEXT,
  created_at TEXT NOT NULL,
  read_at TEXT,
  FOREIGN KEY (request_id) REFERENCES rental_requests(id)
);

CREATE INDEX idx_notifications_account_read ON notifications(account, read);
CREATE INDEX idx_notifications_created_at ON notifications(created_at DESC);
