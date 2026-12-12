package store

import (
	"context"
	"fmt"
)

// LogEntry is one HTTP execution, as written to delivery_logs.
type LogEntry struct {
	AttemptNumber  int
	RequestHeaders map[string]string // lowercase names, never webhook-signature
	ResponseStatus *int
	BodySnippet    *string
	DurationMS     int
	ErrorMessage   *string
}

const insertDeliveryLogSQL = `
INSERT INTO delivery_logs (tenant_id, attempt_id, endpoint_id, attempt_number, request_headers,
                           response_status, response_body_snip, duration_ms, error_message, lease_lost)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`

func insertDeliveryLog(ctx context.Context, db DBTX, c Claimed, l LogEntry, leaseLost bool) error {
	headers := l.RequestHeaders
	if headers == nil {
		headers = map[string]string{}
	}
	_, err := db.Exec(ctx, insertDeliveryLogSQL, c.TenantID, c.AttemptID, c.EndpointID, l.AttemptNumber, headers,
		l.ResponseStatus, l.BodySnippet, l.DurationMS, l.ErrorMessage, leaseLost)
	if err != nil {
		return fmt.Errorf("insert delivery log: %w", err)
	}
	return nil
}
