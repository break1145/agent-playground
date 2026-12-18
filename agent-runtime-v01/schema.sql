CREATE TABLE IF NOT EXISTS turns (
    turn_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'CANCELLED', 'FAILED')),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_turns_session_created
    ON turns (session_id, created_at);

CREATE UNIQUE INDEX IF NOT EXISTS idx_turns_one_running_per_session
    ON turns (session_id)
    WHERE status = 'RUNNING';

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    turn_id TEXT NOT NULL REFERENCES turns (turn_id),
    step_idx INTEGER NOT NULL DEFAULT 0,
    role TEXT NOT NULL CHECK (role IN ('user', 'assistant', 'tool')),
    content TEXT,
    tool_calls_json TEXT,
    tool_call_id TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_messages_session_id
    ON messages (session_id, id);

CREATE INDEX IF NOT EXISTS idx_messages_turn_step
    ON messages (turn_id, step_idx, id);

CREATE TRIGGER IF NOT EXISTS trg_messages_no_update
BEFORE UPDATE ON messages
BEGIN
    SELECT RAISE(ABORT, 'messages is append-only: UPDATE is not allowed');
END;

CREATE TRIGGER IF NOT EXISTS trg_messages_no_delete
BEFORE DELETE ON messages
BEGIN
    SELECT RAISE(ABORT, 'messages is append-only: DELETE is not allowed');
END;

CREATE TABLE IF NOT EXISTS turn_events (
    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    turn_id TEXT NOT NULL REFERENCES turns (turn_id),
    event_type TEXT NOT NULL CHECK (event_type IN (
        'text_delta',
        'tool_start',
        'tool_done',
        'tool_fail',
        'turn_done',
        'turn_cancelled',
        'error'
    )),
    payload_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_turn_events_turn_seq
    ON turn_events (turn_id, seq_id);
