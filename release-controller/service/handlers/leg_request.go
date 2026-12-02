package handlers

import (
	"fmt"

	"github.com/carolsimone/continuo/pkg/events"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/google/uuid"
)

// legRequestEntry returns the outbox row that asks execution-controller for one
// leg of releaseID's release check: body on streamName, stored under the tenant
// the leg runs for (pkgoutbox.WrapTenant), whose envelope execution-controller
// reads to store the leg's attempts and publish its result under that tenant.
// release-controller keeps no tenants, so every leg runs for
// events.DefaultTenantID.
func legRequestEntry(releaseID, eventType, streamName string, body []byte) (*pkgoutbox.Entry, error) {
	payload, err := pkgoutbox.WrapTenant(events.DefaultTenantID, body)
	if err != nil {
		return nil, fmt.Errorf("wrap the %s payload: %w", streamName, err)
	}
	return &pkgoutbox.Entry{
		ID:            uuid.New(),
		AggregateType: "release-controller",
		AggregateID:   AggregateIDForRelease(releaseID),
		EventType:     eventType,
		Payload:       payload,
		StreamName:    streamName,
		Status:        "pending",
	}, nil
}
